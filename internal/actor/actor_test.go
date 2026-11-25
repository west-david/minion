package actor

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	omprpc "github.com/can1357/oh-my-pi/sdk/go/omp-rpc"

	"github.com/west-david/minion/internal/domain"
)

// fakeControl is the actor's controller, in memory.
type fakeControl struct {
	mu         sync.Mutex
	workspace  []byte
	role       []byte
	events     []domain.Event
	failPush   bool
	actions    map[string]ActionState
	tools      []string
	heartbeats []Heartbeat
	artifacts  map[string][]byte
}

func (f *fakeControl) Workspace(context.Context, string) ([]byte, string, error) {
	return f.workspace, shaHex(f.workspace), nil
}

func (f *fakeControl) RoleBundle(context.Context, string) ([]byte, string, error) {
	return f.role, shaHex(f.role), nil
}

func (f *fakeControl) PushEvents(_ context.Context, _ string, events []domain.Event) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failPush {
		return fmt.Errorf("controller unavailable")
	}
	f.events = append(f.events, events...)
	return nil
}

func (f *fakeControl) Heartbeat(_ context.Context, _ string, hb Heartbeat) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heartbeats = append(f.heartbeats, hb)
	return nil
}

func (f *fakeControl) UploadArtifact(_ context.Context, _ string, kind, name, sha string, body []byte) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id := kind + "-" + name
	if f.artifacts == nil {
		f.artifacts = map[string][]byte{}
	}
	f.artifacts[id] = body
	return id, nil
}

func (f *fakeControl) Tool(_ context.Context, _ string, tool string, _ any) (json.RawMessage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tools = append(f.tools, tool)
	return json.RawMessage(`{"ok":true}`), nil
}

func (f *fakeControl) Children(context.Context, string) (json.RawMessage, error) {
	return json.RawMessage(`{"children":[]}`), nil
}

func (f *fakeControl) LookupActions(_ context.Context, _ string, ids []string) (map[string]ActionState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]ActionState{}
	for _, id := range ids {
		if st, ok := f.actions[id]; ok {
			out[id] = st
		} else {
			out[id] = ActionState{}
		}
	}
	return out, nil
}

func (f *fakeControl) Artifact(_ context.Context, id string, _ int64) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.artifacts[id], nil
}

func (f *fakeControl) toolCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.tools...)
}

// scriptedOMP is a fake RPC server over pipes.
type scriptedOMP struct {
	mu       sync.Mutex
	prompts  []string
	opened   int
	resumed  bool
	session  string
	state    []map[string]any
	tools    []string
	serverIn <-chan struct{}
}

func (s *scriptedOMP) promptsSeen() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.prompts...)
}

func (s *scriptedOMP) setDumpTools(names ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tools = names
}

// launch returns a Launcher wired to a scripted server for one supervisor.
func (s *scriptedOMP) launch(ctx context.Context) Launcher {
	return func(_ context.Context, spec ompLaunch) (*omprpc.Client, error) {
		clientRead, serverWrite := io.Pipe()
		serverRead, clientWrite := io.Pipe()
		options := []omprpc.Option{omprpc.WithHostTools(spec.Tools...)}
		go s.serve(bufio.NewReader(serverRead), serverWrite)
		client, err := omprpc.NewClient(ctx, clientRead, clientWrite, options...)
		if err != nil {
			return nil, err
		}
		return client, nil
	}
}

func (s *scriptedOMP) serve(r *bufio.Reader, w io.WriteCloser) {
	defer w.Close()
	fmt.Fprintln(w, `{"type":"ready"}`)
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64<<10), 8<<20)
	for scanner.Scan() {
		line := scanner.Bytes()
		var frame struct {
			Type    string `json:"type"`
			ID      string `json:"id"`
			Message string `json:"message"`
			Tools   []struct {
				Name string `json:"name"`
			} `json:"tools"`
		}
		if err := json.Unmarshal(line, &frame); err != nil {
			continue
		}
		switch frame.Type {
		case "set_host_tools":
			names := make([]string, 0, len(frame.Tools))
			for _, t := range frame.Tools {
				names = append(names, t.Name)
			}
			s.mu.Lock()
			for _, n := range names {
				found := false
				for _, have := range s.tools {
					if have == n {
						found = true
					}
				}
				if !found {
					s.tools = append(s.tools, n)
				}
			}
			s.mu.Unlock()
			writeFrame(w, map[string]any{"type": "response", "id": frame.ID, "command": "set_host_tools",
				"success": true, "data": map[string]any{"toolNames": names}})
		case "open_session":
			s.mu.Lock()
			s.opened++
			session := s.session
			resumed := s.resumed
			s.mu.Unlock()
			writeFrame(w, map[string]any{"type": "response", "id": frame.ID, "command": "open_session",
				"success": true, "data": map[string]any{"cancelled": false, "resumed": resumed, "sessionId": session}})
		case "get_state":
			s.mu.Lock()
			tools := append([]string(nil), s.tools...)
			session := s.session
			s.mu.Unlock()
			dump := make([]map[string]any, 0, len(tools))
			for _, name := range tools {
				dump = append(dump, map[string]any{"name": name, "description": "scripted"})
			}
			writeFrame(w, map[string]any{"type": "response", "id": frame.ID, "command": "get_state",
				"success": true, "data": map[string]any{
					"sessionId": session, "dumpTools": dump, "isSettled": true,
				}})
		case "get_session_stats":
			s.mu.Lock()
			session := s.session
			s.mu.Unlock()
			writeFrame(w, map[string]any{"type": "response", "id": frame.ID, "command": "get_session_stats",
				"success": true, "data": map[string]any{
					"sessionId": session, "userMessages": 1, "assistantMessages": 1,
					"toolCalls": 0, "toolResults": 0, "totalMessages": 2,
					"tokens":          map[string]any{"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0, "reasoning": 0},
					"premiumRequests": 0, "cost": 0.42,
				}})
		case "prompt":
			s.mu.Lock()
			s.prompts = append(s.prompts, frame.Message)
			s.mu.Unlock()
			writeFrame(w, map[string]any{"type": "response", "id": frame.ID, "command": "prompt",
				"success": true, "data": map[string]any{"agentInvoked": true}})
			writeFrame(w, map[string]any{"type": "prompt_result", "id": frame.ID,
				"agentInvoked": true, "status": "completed", "sessionSettled": true})
			writeFrame(w, map[string]any{"type": "session_settled"})
		case "abort":
			writeFrame(w, map[string]any{"type": "response", "id": frame.ID, "command": "abort", "success": true})
		default:
			writeFrame(w, map[string]any{"type": "response", "id": frame.ID, "command": frame.Type, "success": true, "data": map[string]any{}})
		}
	}
}

func writeFrame(w io.Writer, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		return
	}
	fmt.Fprintf(w, "%s\n", b)
}

func shaHex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

type actorHarness struct {
	root    string
	control *fakeControl
	omp     *scriptedOMP
	sup     *Supervisor
	spec    domain.RunSpec
}

func newActorHarness(t *testing.T, root string, control *fakeControl, omp *scriptedOMP, spec domain.RunSpec) *actorHarness {
	t.Helper()
	if root == "" {
		root = t.TempDir()
	}
	identity := filepath.Join(root, "identity")
	if err := os.MkdirAll(identity, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]string{
		"actor-name": "ag-test", "atespace": "minion", "actor-uid": "uid-test",
	} {
		if _, err := os.Stat(filepath.Join(identity, name)); err == nil {
			continue
		}
		if err := os.WriteFile(filepath.Join(identity, name), []byte(value), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	sup, err := New(Config{
		Root: root, IdentityDir: identity, ControlURL: "http://controller.invalid",
		Control: control, Launch: omp.launch(context.Background()),
		PromptTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	return &actorHarness{root: root, control: control, omp: omp, sup: sup, spec: spec}
}

func (h *actorHarness) init(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := h.sup.initRun(ctx, h.spec); err != nil {
		t.Fatalf("init run: %v", err)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// fixtureBundles builds a real Git bundle and a role bundle.
func fixtureBundles(t *testing.T) (workspace []byte, role []byte) {
	t.Helper()
	dir := t.TempDir()
	repo := filepath.Join(dir, "repo")
	if err := os.MkdirAll(repo, 0o755); err != nil {
		t.Fatal(err)
	}
	run := func(args ...string) string {
		cmd := exec.Command("git", append([]string{"-c", "user.email=t@example.com", "-c", "user.name=t"}, args...)...)
		cmd.Dir = repo
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v (%s)", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	run("init", "--initial-branch=main")
	if err := os.WriteFile(filepath.Join(repo, "README.md"), []byte("# fixture\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run("add", ".")
	run("commit", "-m", "init")
	bundlePath := filepath.Join(dir, "ws.bundle")
	run("bundle", "create", bundlePath, "HEAD")
	ws, err := os.ReadFile(bundlePath)
	if err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	role = buildRoleBundle(t, &buf)
	return ws, role
}

func buildRoleBundle(t *testing.T, buf *bytes.Buffer) []byte {
	t.Helper()
	gz := gzip.NewWriter(buf)
	tw := tar.NewWriter(gz)
	addTar := func(name, body string) {
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(body)), Typeflag: tar.TypeReg}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	addTar("templates/coder.yaml", `name: coder
role: coder
model: litellm/fireworks/kimi-k3p1-pro
thinking: auto
tools: [read, write, edit, bash, glob, grep, web_search]
may_spawn: true
spawnable_by_agent: true
prompt: prompts/coder.md
`)
	addTar("prompts/coder.md", "# Coder\n\nImplement and publish.\n")
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestPromptDedupeOutboxReplayAndRecovery(t *testing.T) {
	root := t.TempDir()
	ws, role := fixtureBundles(t)
	control := &fakeControl{workspace: ws, role: role, actions: map[string]ActionState{}}
	omp := &scriptedOMP{session: "sess-1"}
	spec := domain.RunSpec{
		IntentID: "in-1", AgentID: "ag-test", Role: domain.RoleCoder, Depth: 1,
		Objective: "implement greet", Acceptance: []string{"go test ./... passes"},
		Repo: "fixture/repo", BaseBranch: "main", Branch: "minion/x/ag-test",
		MaxCostUSD: 10, MaxTimeSeconds: 600,
	}
	h := newActorHarness(t, root, control, omp, spec)

	// A host tool that started and never finished, with the controller having
	// recorded it: recovery must reconcile, not repeat.
	journal := &actionJournal{path: filepath.Join(root, "actions.jsonl")}
	if err := journal.write(actionRecord{ToolCallID: "call-1", Name: "spawn_agent", ArgsSHA: "deadbeef", StartedAt: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	control.actions["call-1"] = ActionState{Done: true, Result: "child ag-xyz created"}

	h.init(t)
	defer h.sup.closeOMP()
	waitFor(t, "initial prompt", func() bool { return len(omp.promptsSeen()) == 1 })
	if !strings.Contains(omp.promptsSeen()[0], "implement greet") {
		t.Fatalf("initial prompt missing objective: %q", omp.promptsSeen()[0])
	}

	// The same request id twice reaches the model once.
	server := httptest.NewServer(h.sup.Handler())
	defer server.Close()
	post := func(id, message string) {
		body := fmt.Sprintf(`{"request_id":%q,"message":%q}`, id, message)
		resp, err := http.Post(server.URL+"/actor/v1/prompts", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusAccepted {
			raw, _ := io.ReadAll(resp.Body)
			t.Fatalf("prompt %s: %s %s", id, resp.Status, raw)
		}
	}
	post("req-1", "first message")
	post("req-1", "first message")
	waitFor(t, "second prompt", func() bool { return len(omp.promptsSeen()) == 2 })
	time.Sleep(50 * time.Millisecond)
	if got := len(omp.promptsSeen()); got != 2 {
		t.Fatalf("prompts = %d, want 2 (initial + one deduped)", got)
	}

	// Outbox: an event written before the controller is reachable survives and
	// is pushed once the controller answers.
	control.mu.Lock()
	control.failPush = true
	control.mu.Unlock()
	ev := domain.Event{EventUID: "ev-1", IntentID: "in-1", AgentID: "ag-test", Type: "minion.test", SourceQuality: domain.SourceSystem}
	if err := h.sup.outbox.Put(ev); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := h.sup.FlushOutbox(ctx); err == nil {
		t.Fatal("flush succeeded while the controller was down")
	}
	cancel()
	if _, err := os.Stat(filepath.Join(h.root, "outbox", "ev-1.json")); err != nil {
		t.Fatalf("unacknowledged event was not kept: %v", err)
	}
	control.mu.Lock()
	control.failPush = false
	control.mu.Unlock()
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	if err := h.sup.FlushOutbox(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err := os.Stat(filepath.Join(h.root, "outbox", "ev-1.json")); !os.IsNotExist(err) {
		t.Fatalf("ev-1.json survived acknowledgement: %v", err)
	}
	control.mu.Lock()
	replayed := false
	for _, e := range control.events {
		if e.EventUID == "ev-1" {
			replayed = true
		}
	}
	control.mu.Unlock()
	if !replayed {
		t.Fatal("controller never received the replayed event")
	}

	h.sup.closeOMP()

	// Restart: same root, same session, one continuation prompt.
	omp2 := &scriptedOMP{session: "sess-1", resumed: true}
	h2 := newActorHarness(t, root, control, omp2, spec)
	h2.init(t)
	waitFor(t, "recovery prompt", func() bool { return len(omp2.promptsSeen()) == 1 })
	time.Sleep(100 * time.Millisecond)
	if got := len(omp2.promptsSeen()); got != 1 {
		t.Fatalf("recovery prompts = %d, want exactly 1", got)
	}
	if !strings.Contains(omp2.promptsSeen()[0], "already recorded by the controller") {
		t.Fatalf("continuation does not reflect the reconciled call: %q", omp2.promptsSeen()[0])
	}
	if strings.Contains(omp2.promptsSeen()[0], "spawn_agent (tool call") {
		t.Fatal("continuation lists a call the controller already recorded")
	}
	snap := h2.sup.snapshot(context.Background())
	if snap.SessionID != "sess-1" {
		t.Fatalf("session id = %q, want sess-1", snap.SessionID)
	}
	if !snap.Recovered {
		t.Fatal("snapshot does not report recovery")
	}
	pending, err := journal.pending()
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 0 {
		t.Fatalf("journal still pending: %+v", pending)
	}
	if calls := control.toolCalls(); len(calls) != 0 {
		t.Fatalf("recovery repeated host tools: %v", calls)
	}
}

func TestInitRejectsAWrongActorIdentity(t *testing.T) {
	root := t.TempDir()
	ws, role := fixtureBundles(t)
	control := &fakeControl{workspace: ws, role: role, actions: map[string]ActionState{}}
	omp := &scriptedOMP{session: "sess-1"}
	h := newActorHarness(t, root, control, omp, domain.RunSpec{
		IntentID: "in-1", AgentID: "ag-other", Role: domain.RoleCoder, Objective: "x",
		Acceptance: []string{"y"}, Repo: "fixture/repo", BaseBranch: "main",
		MaxCostUSD: 1, MaxTimeSeconds: 60,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.sup.initRun(ctx, h.sup.run2("ag-other")); err == nil {
		t.Fatal("init accepted a run naming another actor")
	}
}

// run2 is a helper to hand initRun a spec without touching the harness default.
func (s *Supervisor) run2(agentID string) domain.RunSpec {
	if s.run != nil {
		out := *s.run
		out.AgentID = agentID
		return out
	}
	return domain.RunSpec{AgentID: agentID, IntentID: "in-1", Role: domain.RoleCoder}
}

// TestIdentityIsReReadOnRunInit covers a process resumed from a golden
// snapshot: the supervisor cached the golden actor's identity, but the
// projected files are per actor and must win.
func TestIdentityIsReReadOnRunInit(t *testing.T) {
	root := t.TempDir()
	ws, role := fixtureBundles(t)
	control := &fakeControl{workspace: ws, role: role, actions: map[string]ActionState{}}
	omp := &scriptedOMP{session: "sess-golden"}
	h := newActorHarness(t, root, control, omp, domain.RunSpec{
		IntentID: "in-1", AgentID: "ag-test", Role: domain.RoleCoder,
		Objective: "x", Acceptance: []string{"y"}, Repo: "fixture/repo",
		BaseBranch: "main", Branch: "minion/x/ag-test", MaxCostUSD: 1, MaxTimeSeconds: 60,
	})
	// The golden process cached ag-test; the kubelet now projects ag-real.
	if err := os.WriteFile(filepath.Join(root, "identity", "actor-name"), []byte("ag-real"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "identity", "actor-uid"), []byte("uid-real"), 0o644); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	spec := h.spec
	spec.AgentID = "ag-real"
	if err := h.sup.initRun(ctx, spec); err != nil {
		t.Fatalf("init after identity change: %v", err)
	}
	defer h.sup.closeOMP()
	if got := h.sup.Identity(); got.Name != "ag-real" || got.UID != "uid-real" {
		t.Fatalf("identity = %+v, want the projected actor", got)
	}
}

// Every host tool schema is a JSON object whose "required" is an array: a
// provider validates the schema and rejects a null "required".
func TestHostToolSchemasAreWellFormed(t *testing.T) {
	sup := &Supervisor{
		cfg:     Config{Clock: time.Now},
		journal: &actionJournal{path: filepath.Join(t.TempDir(), "actions.jsonl")},
		run:     &domain.RunSpec{AgentID: "ag-x", IntentID: "in-x", Role: domain.RoleCoordinator},
	}
	for _, role := range []string{domain.RoleCoordinator, domain.RoleCoder, domain.RoleReviewer, domain.RoleDistiller} {
		sup.run.Role = role
		tools := sup.hostTools(&roleBundle{})
		if len(tools) == 0 {
			t.Fatalf("%s exposes no host tools", role)
		}
		for _, tool := range tools {
			for _, field := range []string{"type", "properties", "required"} {
				raw, ok := tool.Definition.Parameters[field]
				if !ok {
					t.Fatalf("%s/%s has no %s", role, tool.Definition.Name, field)
				}
				if string(raw) == "null" {
					t.Fatalf("%s/%s %s is null", role, tool.Definition.Name, field)
				}
			}
			if got := string(tool.Definition.Parameters["required"]); got[0] != '[' {
				t.Fatalf("%s/%s required = %s, want an array", role, tool.Definition.Name, got)
			}
			if got := string(tool.Definition.Parameters["properties"]); got[0] != '{' {
				t.Fatalf("%s/%s properties = %s, want an object", role, tool.Definition.Name, got)
			}
		}
	}
}

// The ticket key is run context, not a rule: the prompt carries it so a
// ruleset can act on it, and an intent without one adds no line.
func TestTaskPromptCarriesTheJiraKey(t *testing.T) {
	sup := &Supervisor{
		cfg: Config{Clock: time.Now},
		run: &domain.RunSpec{
			AgentID: "ag-a", IntentID: "in-a", Role: domain.RoleCoder,
			Repo: "fixture/repo", BaseBranch: "main", Branch: "minion/x/ag-a",
			Objective: "fix the lookup", Acceptance: []string{"go test ./... passes"},
			Ticket: "BULL-71000", MaxCostUSD: 1,
		},
	}
	got := sup.taskPrompt(&roleBundle{Prompt: "P"}, "")
	if !strings.Contains(got, "- jira key: BULL-71000\n") {
		t.Fatalf("prompt has no jira key line:\n%s", got)
	}
	sup.run.Ticket = ""
	if got := sup.taskPrompt(&roleBundle{Prompt: "P"}, ""); strings.Contains(got, "jira key") {
		t.Fatalf("a keyless run wrote a jira key line:\n%s", got)
	}
}

// A non-empty workspace is never re-cloned: an uncommitted file survives a
// cold recovery, and only an empty directory is seeded from the bundle.
func TestMaterializeWorkspaceKeepsExistingFilesAndSkipsReseeding(t *testing.T) {
	root := t.TempDir()
	ws, role := fixtureBundles(t)
	control := &fakeControl{workspace: ws, role: role, actions: map[string]ActionState{}}
	omp := &scriptedOMP{session: "sess-1"}
	h := newActorHarness(t, root, control, omp, domain.RunSpec{
		IntentID: "in-1", AgentID: "ag-test", Role: domain.RoleCoder,
		Objective: "x", Acceptance: []string{"y"}, Repo: "fixture/repo",
		BaseBranch: "main", Branch: "minion/x/ag-test", MaxCostUSD: 1, MaxTimeSeconds: 60,
	})
	h.init(t)
	defer h.sup.closeOMP()
	work := h.sup.cfg.WorkspaceDir
	if err := os.WriteFile(filepath.Join(work, ".resume-marker"), []byte("resume-proof"), 0o644); err != nil {
		t.Fatal(err)
	}
	// A second materialization with the same bundle must leave the tree alone.
	if err := h.sup.materializeWorkspace(ws, shaHex(ws)); err != nil {
		t.Fatalf("second materialize: %v", err)
	}
	if _, err := os.Stat(filepath.Join(work, ".resume-marker")); err != nil {
		t.Fatalf("uncommitted file was lost: %v", err)
	}
	if _, err := os.Stat(filepath.Join(work, ".git")); err != nil {
		t.Fatalf("git directory was replaced: %v", err)
	}
}

func TestAssertToolsRefusesTaskAndEval(t *testing.T) {
	coder := []omprpc.ToolDescriptor{
		{Name: "spawn_agent"}, {Name: "list_children"}, {Name: "message_agent"},
		{Name: "publish_result"}, {Name: "ask_human"}, {Name: "read_artifact"},
		{Name: "read"}, {Name: "write"}, {Name: "edit"}, {Name: "bash"},
	}
	if err := assertTools(coder, domain.RoleCoder, true); err != nil {
		t.Fatalf("valid coder toolset rejected: %v", err)
	}
	withTask := append(append([]omprpc.ToolDescriptor{}, coder...), omprpc.ToolDescriptor{Name: "task"})
	if err := assertTools(withTask, domain.RoleCoder, true); err == nil {
		t.Fatal("task was accepted")
	}
	withEval := append(append([]omprpc.ToolDescriptor{}, coder...), omprpc.ToolDescriptor{Name: "eval"})
	if err := assertTools(withEval, domain.RoleCoder, true); err == nil {
		t.Fatal("eval was accepted")
	}
	coordinator := []omprpc.ToolDescriptor{
		{Name: "spawn_agent"}, {Name: "list_children"}, {Name: "message_agent"},
		{Name: "ask_human"}, {Name: "complete_intent"}, {Name: "read_artifact"},
		{Name: "read"}, {Name: "grep"}, {Name: "glob"}, {Name: "find"}, {Name: "bash"},
	}
	if err := assertTools(coordinator, domain.RoleCoordinator, false); err == nil {
		t.Fatal("bash survived a coordinator fallback configuration")
	}
}

func TestResolveKeyMismatchIsDetected(t *testing.T) {
	// A tool result for another actor must not be accepted as this actor's.
	root := t.TempDir()
	dir := filepath.Join(root, "identity")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]string{"actor-name": "ag-a", "atespace": "minion", "actor-uid": "u"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(value), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	sup, err := New(Config{Root: root, IdentityDir: dir, Control: &fakeControl{}, ControlURL: "http://x"})
	if err != nil {
		t.Fatal(err)
	}
	if err := sup.initRun(context.Background(), domain.RunSpec{AgentID: "ag-b", IntentID: "in", Role: domain.RoleCoder}); err == nil {
		t.Fatal("init accepted another actor's run")
	}
}
