package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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

	"github.com/west-david/minion/internal/ate"
	"github.com/west-david/minion/internal/cli"
	"github.com/west-david/minion/internal/domain"
	"github.com/west-david/minion/internal/forge"
	"github.com/west-david/minion/internal/registry"
	"github.com/west-david/minion/internal/store"
	"github.com/west-david/minion/internal/userconfig"
	registryassets "github.com/west-david/minion/registry"
)

// fakeRuntime records actor lifecycle calls and serves the supervisor's HTTP
// surface from memory.
type fakeRuntime struct {
	mu          sync.Mutex
	template    int
	created     map[string]string
	runs        map[string]domain.RunSpec
	prompts     map[string][]string
	promptIDs   map[string][]string
	states      map[string]ate.State
	reverts     map[string]int
	suspendable map[string]bool
	suspended   map[string]bool
	evictions   map[string]bool
	cleared     map[string]int
	invokes     []string
	resumeAt    time.Duration
	revertErr   error
	createErr   error
}

func newFakeRuntime() *fakeRuntime {
	return &fakeRuntime{
		created: map[string]string{}, runs: map[string]domain.RunSpec{},
		prompts: map[string][]string{}, promptIDs: map[string][]string{}, states: map[string]ate.State{},
		reverts: map[string]int{}, suspendable: map[string]bool{}, suspended: map[string]bool{},
		evictions: map[string]bool{}, cleared: map[string]int{},
	}
}

func (f *fakeRuntime) EnsureTemplate(context.Context) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.template++
	return "tpl", nil
}

func (f *fakeRuntime) CreateAgent(_ context.Context, agentID string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.createErr != nil {
		return "", f.createErr
	}
	uid := "uid-" + agentID
	f.created[agentID] = uid
	f.states[agentID] = ate.StateRunning
	return uid, nil
}

func (f *fakeRuntime) Resume(ctx context.Context, agentID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if deadline, ok := ctx.Deadline(); ok {
		f.resumeAt = time.Until(deadline)
	}
	f.states[agentID] = ate.StateRunning
	f.suspended[agentID] = false
	return nil
}

func (f *fakeRuntime) Suspend(_ context.Context, agentID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.states[agentID] = ate.StateSuspended
	f.suspended[agentID] = true
	return nil
}

func (f *fakeRuntime) Revert(_ context.Context, agentID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.revertErr != nil {
		err := f.revertErr
		f.revertErr = nil
		return err
	}
	f.reverts[agentID]++
	f.states[agentID] = ate.StateSuspended
	return nil
}

func (f *fakeRuntime) Delete(_ context.Context, agentID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.created, agentID)
	return nil
}

func (f *fakeRuntime) State(_ context.Context, agentID string) (ate.State, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if s, ok := f.states[agentID]; ok {
		return s, nil
	}
	return ate.StateUnknown, nil
}

func (f *fakeRuntime) Invoke(_ context.Context, agentID string, req ate.InvokeRequest) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.invokes = append(f.invokes, agentID+" "+req.Method+" "+req.Path)
	respond := func(code int, body any) *http.Response {
		b, _ := json.Marshal(body)
		return &http.Response{StatusCode: code, Body: io.NopCloser(bytes.NewReader(b)), Header: http.Header{}}
	}
	switch {
	case strings.HasSuffix(req.Path, "/runs"):
		var spec domain.RunSpec
		if err := json.Unmarshal(req.Body, &spec); err != nil {
			return respond(http.StatusBadRequest, map[string]string{"error": err.Error()}), nil
		}
		f.runs[agentID] = spec
		return respond(http.StatusOK, map[string]any{"ok": true, "session_id": "sess-" + agentID}), nil
	case strings.HasSuffix(req.Path, "/prompts"):
		var p struct {
			RequestID string `json:"request_id"`
			Message   string `json:"message"`
		}
		_ = json.Unmarshal(req.Body, &p)
		f.prompts[agentID] = append(f.prompts[agentID], p.Message)
		f.promptIDs[agentID] = append(f.promptIDs[agentID], p.RequestID)
		return respond(http.StatusAccepted, map[string]any{"accepted": true}), nil
	case strings.HasSuffix(req.Path, "/state"):
		suspendable := f.suspendable[agentID]
		return respond(http.StatusOK, map[string]any{
			"session_id": "sess-" + agentID, "settled": suspendable, "suspendable": suspendable,
			"activity": "idle", "cost_usd": 0.01, "eviction_requested": f.evictions[agentID],
		}), nil
	case strings.HasSuffix(req.Path, "/eviction/clear"):
		f.evictions[agentID] = false
		f.cleared[agentID]++
		return respond(http.StatusOK, map[string]any{"ok": true}), nil
	case strings.HasSuffix(req.Path, "/abort"):
		return respond(http.StatusOK, map[string]any{"aborted": true}), nil
	}
	return respond(http.StatusNotFound, map[string]string{"error": "unknown actor route"}), nil
}

type fakeVerifier struct {
	atespace string
	uids     map[string]string
}

func (v fakeVerifier) Verify(_ context.Context, bearer string) (ate.Identity, error) {
	id := strings.TrimSpace(strings.TrimPrefix(bearer, "Bearer "))
	if id == "" {
		return ate.Identity{}, errors.New("no token")
	}
	return ate.Identity{
		Subject: "actor/minion/" + id, Atespace: v.atespace, ActorName: id, ActorUID: v.uids[id],
	}, nil
}

type harness struct {
	svc     *Service
	store   *store.Store
	runtime *fakeRuntime
	forge   *forge.FixtureForge
	dir     string
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	dir := t.TempDir()
	db, err := store.Open(filepath.Join(dir, "minion.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	fx := &forge.FixtureForge{Root: filepath.Join(dir, "fixture"), Mirror: &forge.Mirror{Dir: filepath.Join(dir, "repos")}}
	reg, err := registry.NewManager(registryassets.FS(), "fixture/registry", "main", filepath.Join(dir, "registry"), fx, fx)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := reg.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	rt := newFakeRuntime()
	svc, err := NewService(Config{
		Store: db, Forge: fx, Runtime: rt,
		Verifier:     fakeVerifier{atespace: "minion", uids: map[string]string{}},
		Registry:     reg,
		ArtifactDir:  filepath.Join(dir, "artifacts"),
		RegistryRepo: "fixture/registry",
		Model:        domain.RoleModel,
	})
	if err != nil {
		t.Fatal(err)
	}
	return &harness{svc: svc, store: db, runtime: rt, forge: fx, dir: dir}
}

// stopTimers cancels every coalescing timer, so a delivery runs only when the
// test asks for it.
func (h *harness) stopTimers() {
	h.svc.notifyMu.Lock()
	defer h.svc.notifyMu.Unlock()
	for id, timer := range h.svc.notify {
		timer.Stop()
		delete(h.svc.notify, id)
	}
}

func (h *harness) submit(t *testing.T) domain.Intent {
	t.Helper()
	now := time.Now().UTC()
	spec := domain.IntentSpec{
		Objective: "Add greet(name string) string", Repo: "fixture/repo", BaseBranch: "main",
		Acceptance: []string{"go test ./... passes"},
		Limits:     domain.DefaultLimits(now),
	}
	in, err := h.svc.Submit(context.Background(), spec)
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	return in
}

// startRoot moves the root out of pending, as the reconciler does before an
// actor can call a host tool.
func (h *harness) startRoot(t *testing.T, in domain.Intent) domain.Agent {
	t.Helper()
	root := h.rootOf(t, in.ID)
	if err := h.store.SetAgentPhase(context.Background(), root.ID, domain.AgentRunning); err != nil {
		t.Fatal(err)
	}
	root.Phase = domain.AgentRunning
	return root
}

func (h *harness) rootOf(t *testing.T, intentID string) domain.Agent {
	t.Helper()
	agents, err := h.store.AgentsByIntent(context.Background(), intentID)
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range agents {
		if a.Role == domain.RoleCoordinator && a.ParentAgentID == nil {
			return a
		}
	}
	t.Fatalf("no root agent for %s", intentID)
	return domain.Agent{}
}

func TestDuplicateSpawnToolCallCreatesOneChild(t *testing.T) {
	h := newHarness(t)
	in := h.submit(t)
	root := h.startRoot(t, in)
	payload := SpawnPayload{Objective: "implement greet", Acceptance: []string{"go test ./... passes"}, ToolCallID: "call-1"}
	first, err := h.svc.Spawn(context.Background(), root.ID, payload)
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}
	second, err := h.svc.Spawn(context.Background(), root.ID, payload)
	if err != nil {
		t.Fatalf("retry spawn: %v", err)
	}
	var a, b struct {
		AgentID string `json:"agent_id"`
		Created bool   `json:"created"`
	}
	_ = json.Unmarshal(first, &a)
	_ = json.Unmarshal(second, &b)
	if a.AgentID == "" || a.AgentID != b.AgentID {
		t.Fatalf("ids differ: %q vs %q", a.AgentID, b.AgentID)
	}
	if b.Created {
		t.Fatal("retry reported a new child")
	}
	agents, _ := h.store.AgentsByIntent(context.Background(), in.ID)
	if len(agents) != 2 {
		t.Fatalf("agents = %d, want 2", len(agents))
	}
}

// A coordinator that paraphrases an objective is asking for the same job: the
// second spawn is denied and names the live coder, instead of burning a second
// actor and pull request on work already in flight.
func TestParaphrasedObjectiveIsDeniedAsADuplicateSpawn(t *testing.T) {
	h := newHarness(t)
	in := h.submit(t)
	root := h.startRoot(t, in)
	ctx := context.Background()
	first, err := h.svc.Spawn(ctx, root.ID, SpawnPayload{
		Objective: "fix the lookup path", Acceptance: []string{"go test ./... passes"}, ToolCallID: "call-1",
	})
	if err != nil {
		t.Fatalf("first spawn: %v", err)
	}
	var spawned struct {
		AgentID string `json:"agent_id"`
	}
	_ = json.Unmarshal(first, &spawned)
	_, err = h.svc.Spawn(ctx, root.ID, SpawnPayload{
		Objective: "Fix the lookup path.", Acceptance: []string{"go test ./... passes"}, ToolCallID: "call-2",
	})
	var te ToolError
	if !errors.As(err, &te) || te.Code != "duplicate_spawn" {
		t.Fatalf("paraphrased spawn = %v, want duplicate_spawn", err)
	}
	if !strings.Contains(te.Message, spawned.AgentID) {
		t.Fatalf("denial %q does not name the live coder %q", te.Message, spawned.AgentID)
	}
	agents, _ := h.store.AgentsByIntent(ctx, in.ID)
	if len(agents) != 2 {
		t.Fatalf("agents = %d, want root + one coder", len(agents))
	}
	// A coder that crashed no longer holds the objective.
	if err := h.store.SetAgentPhase(ctx, spawned.AgentID, domain.AgentCrashed); err != nil {
		t.Fatal(err)
	}
	if _, err := h.svc.Spawn(ctx, root.ID, SpawnPayload{
		Objective: "Fix the lookup path.", Acceptance: []string{"go test ./... passes"}, ToolCallID: "call-3",
	}); err != nil {
		t.Fatalf("spawn after the sibling crashed: %v", err)
	}
	// A distinct objective is never collateral.
	if _, err := h.svc.Spawn(ctx, root.ID, SpawnPayload{
		Objective: "add a readme", Acceptance: []string{"go test ./... passes"}, ToolCallID: "call-4",
	}); err != nil {
		t.Fatalf("distinct objective: %v", err)
	}
}

// A restart drops the in-memory notify timer. The child's result is durable,
// so the next reconcile has to re-issue the parent update from state alone.
func TestReconcileReissuesAChildUpdateAfterARestart(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	root := h.startRoot(t, in)
	if _, err := h.store.AdmitSpawn(ctx, store.SpawnInput{
		IntentID: in.ID, ParentAgentID: root.ID, ToolCallID: "c1",
		ChildID: "ag-coder", Role: domain.RoleCoder, Template: domain.RoleCoder,
		Branch: "minion/x/ag-coder", Objective: "implement greet", Limits: in.Limits,
	}); err != nil {
		t.Fatal(err)
	}
	// The coder published and its turn ended; no timer exists, as after a rollout.
	if err := h.store.SetAgentPhase(ctx, "ag-coder", domain.AgentSuspended); err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.AppendEvents(ctx, []domain.Event{{
		EventUID: "ev-result", IntentID: in.ID, AgentID: "ag-coder", Type: "result_published",
		SourceQuality: domain.SourceAttested, Payload: []byte(`{}`),
		CreatedAt: time.Now().UTC().Add(-time.Second),
	}}); err != nil {
		t.Fatal(err)
	}
	h.svc.reconcileAll(ctx)
	pending, err := h.store.PendingPrompts(ctx, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 {
		t.Fatalf("pending prompts = %d, want the rebuilt child update", len(pending))
	}
	if !strings.Contains(pending[0].Message, "Child agents reported") {
		t.Fatalf("prompt is not a child update: %q", pending[0].Message)
	}
	// The next tick delivers it and must not queue a second copy.
	h.svc.reconcileAll(ctx)
	h.runtime.mu.Lock()
	sent := append([]string(nil), h.runtime.prompts[root.ID]...)
	h.runtime.mu.Unlock()
	if len(sent) != 1 {
		t.Fatalf("parent received %d prompts, want exactly one: %v", len(sent), sent)
	}
}

// The key is intent metadata the whole tree sees: the actor's run spec carries
// it, which is where a ruleset can read it and what commit subjects must cite.
func TestSubmittedTicketReachesTheActorsRunSpec(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	now := time.Now().UTC()
	spec := domain.IntentSpec{
		Objective: "fix the lookup path", Repo: "fixture/repo", BaseBranch: "main",
		Acceptance: []string{"go test ./... passes"}, Ticket: "BULL-71000",
		Limits: domain.DefaultLimits(now),
	}
	in, err := h.svc.Submit(ctx, spec)
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if in.Ticket != "BULL-71000" {
		t.Fatalf("submitted intent ticket = %q", in.Ticket)
	}
	h.svc.reconcileAll(ctx)
	root := h.rootOf(t, in.ID)
	h.runtime.mu.Lock()
	run, ok := h.runtime.runs[root.ID]
	h.runtime.mu.Unlock()
	if !ok {
		t.Fatal("the root actor never received a run spec")
	}
	if run.Ticket != "BULL-71000" {
		t.Fatalf("run spec ticket = %q, want BULL-71000", run.Ticket)
	}
}

func TestReviewerCannotPublishResult(t *testing.T) {
	h := newHarness(t)
	in := h.submit(t)
	root := h.startRoot(t, in)
	coderID := "ag-coder"
	reviewerID := "ag-reviewer"
	if _, err := h.store.AdmitSpawn(context.Background(), store.SpawnInput{
		IntentID: in.ID, ParentAgentID: root.ID, ToolCallID: "c1",
		ChildID: coderID, Role: domain.RoleCoder, Template: domain.RoleCoder,
		Branch: "minion/x/coder", Objective: "o", Limits: in.Limits,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.AdmitSpawn(context.Background(), store.SpawnInput{
		IntentID: in.ID, ParentAgentID: root.ID, ToolCallID: "c2",
		ChildID: reviewerID, ReviewOf: &coderID, Role: domain.RoleReviewer,
		Template: domain.RoleReviewer, Branch: "minion/x/rev", Objective: "review", Limits: in.Limits,
	}); err != nil {
		t.Fatal(err)
	}
	_, err := h.svc.PublishResult(context.Background(), reviewerID, PublishResultPayload{
		Summary: "s", Title: "t", HeadSHA: "sha", BundleArtifact: "art",
	})
	var te ToolError
	if !errors.As(err, &te) || te.Code != "role_not_allowed" {
		t.Fatalf("err = %v, want role_not_allowed", err)
	}
}

// A scheduler refusal must be recorded, not swallowed: a queued agent is
// otherwise indistinguishable from a broken one.
func TestCapacityRefusalIsRecordedAsAQueuedEvent(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	root := h.rootOf(t, in.ID) // still pending: the reconciler must start it
	h.runtime.mu.Lock()
	h.runtime.createErr = ate.ErrExhausted
	h.runtime.mu.Unlock()
	agent, err := h.store.GetAgent(ctx, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	h.svc.reconcileAll(ctx)
	events, err := h.store.EventsForIntent(ctx, in.ID)
	if err != nil {
		t.Fatal(err)
	}
	var queued bool
	for _, e := range events {
		if e.Type != "agent_queued" {
			continue
		}
		var payload struct {
			Reason string `json:"reason"`
		}
		if err := json.Unmarshal(e.Payload, &payload); err != nil {
			t.Fatal(err)
		}
		if payload.Reason == "no_worker_capacity" {
			queued = true
		}
	}
	if !queued {
		t.Fatalf("no agent_queued event with no_worker_capacity; events=%d", len(events))
	}
	got, err := h.store.GetAgent(ctx, agent.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Phase != domain.AgentPending || got.Activity != domain.ActivityOffline {
		t.Fatalf("queued agent = %s/%s, want pending/offline", got.Phase, got.Activity)
	}
}

func TestSecondCrashOpensIntervention(t *testing.T) {
	h := newHarness(t)
	in := h.submit(t)
	root := h.startRoot(t, in)
	ctx := context.Background()
	if err := h.svc.handleCrash(ctx, in, root); err != nil {
		t.Fatalf("first crash: %v", err)
	}
	if h.runtime.reverts[root.ID] != 1 {
		t.Fatalf("reverts = %d, want 1", h.runtime.reverts[root.ID])
	}
	if err := h.svc.handleCrash(ctx, in, root); err != nil {
		t.Fatalf("second crash: %v", err)
	}
	ivs, err := h.store.Interventions(ctx, in.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(ivs) != 1 || !strings.HasPrefix(ivs[0].Question, "actor_crashed") {
		t.Fatalf("interventions = %+v, want one actor_crashed", ivs)
	}
	if h.runtime.reverts[root.ID] != 1 {
		t.Fatalf("reverts = %d, want still 1", h.runtime.reverts[root.ID])
	}
}

// seedReviewable builds a coder with a result at head and a reviewer.
func (h *harness) seedReviewable(t *testing.T, in domain.Intent) (coder, reviewer domain.Agent) {
	t.Helper()
	ctx := context.Background()
	root := h.startRoot(t, in)
	coderID, reviewerID := "ag-coder", "ag-rev"
	if _, err := h.store.AdmitSpawn(ctx, store.SpawnInput{
		IntentID: in.ID, ParentAgentID: root.ID, ToolCallID: "c1",
		ChildID: coderID, Role: domain.RoleCoder, Template: domain.RoleCoder,
		Branch: "minion/x/coder", Objective: "o", Limits: in.Limits,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.AdmitSpawn(ctx, store.SpawnInput{
		IntentID: in.ID, ParentAgentID: root.ID, ToolCallID: "c2",
		ChildID: reviewerID, ReviewOf: &coderID, Role: domain.RoleReviewer,
		Template: domain.RoleReviewer, Branch: "minion/x/rev", Objective: "review", Limits: in.Limits,
	}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{coderID, reviewerID} {
		if err := h.store.SetAgentPhase(ctx, id, domain.AgentSuspended); err != nil {
			t.Fatal(err)
		}
		if err := h.store.SetAgentActivity(ctx, id, domain.ActivityCompleted); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.store.SetAgentHead(ctx, coderID, "sha-1", "fixture://minion/fixture/repo/pull/1"); err != nil {
		t.Fatal(err)
	}
	if err := h.store.SetAgentHead(ctx, reviewerID, "sha-1", ""); err != nil {
		t.Fatal(err)
	}
	if err := h.store.PutResult(ctx, store.Result{
		ID: "res-" + coderID, IntentID: in.ID, AgentID: coderID,
		Summary: "done", Title: "greet", HeadSHA: "sha-1", Evidence: "{}",
	}); err != nil {
		t.Fatal(err)
	}
	coder, _ = h.store.GetAgent(ctx, coderID)
	reviewer, _ = h.store.GetAgent(ctx, reviewerID)
	return coder, reviewer
}

func TestCompletionGateRefusesUntilEveryConditionHolds(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	coder, reviewer := h.seedReviewable(t, in)

	cases := []struct {
		name  string
		setup func()
		want  string
	}{
		{
			name:  "missing review",
			setup: func() {},
			want:  "has no review",
		},
		{
			name: "review at a different sha",
			setup: func() {
				_ = h.store.PutReview(ctx, store.Review{
					CoderAgentID: coder.ID, HeadSHA: "other-sha", ReviewAgentID: reviewer.ID,
					Verdict: VerdictApprove, Summary: "ok",
				})
			},
			want: "has no review",
		},
		{
			name: "approve at the head but failing checks",
			setup: func() {
				_ = h.store.PutReview(ctx, store.Review{
					CoderAgentID: coder.ID, HeadSHA: coder.HeadSHA, ReviewAgentID: reviewer.ID,
					Verdict: VerdictApprove, Summary: "ok",
				})
				_ = h.store.PutChecks(ctx, in.Repo, coder.HeadSHA, []store.Check{
					{Name: "build", Status: "completed", Conclusion: "failure"},
				})
			},
			want: "checks are not green",
		},
		{
			name: "approve with no checks",
			setup: func() {
				_ = h.store.PutChecks(ctx, in.Repo, coder.HeadSHA, nil)
			},
			want: "no reported checks",
		},
		{
			name: "neutral and skipped are not success",
			setup: func() {
				_ = h.store.PutChecks(ctx, in.Repo, coder.HeadSHA, []store.Check{
					{Name: "lint", Status: "completed", Conclusion: "neutral"},
					{Name: "docs", Status: "completed", Conclusion: "skipped"},
				})
			},
			want: "checks are not green",
		},
		{
			name: "one green check",
			setup: func() {
				_ = h.store.PutChecks(ctx, in.Repo, coder.HeadSHA, []store.Check{
					{Name: "test", Status: "completed", Conclusion: "success"},
				})
			},
			want: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.setup()
			gate, err := h.svc.EvaluateCompletion(ctx, in)
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == "" {
				if !gate.Ready {
					t.Fatalf("gate not ready: %v", gate.Missing)
				}
				return
			}
			joined := strings.Join(gate.Missing, "; ")
			if !strings.Contains(joined, tc.want) {
				t.Fatalf("missing = %q, want it to contain %q", joined, tc.want)
			}
		})
	}

	// A pending check also blocks readiness.
	if err := h.store.PutChecks(ctx, in.Repo, coder.HeadSHA, []store.Check{
		{Name: "test", Status: "in_progress"},
	}); err != nil {
		t.Fatal(err)
	}
	gate, err := h.svc.EvaluateCompletion(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	if gate.Ready {
		t.Fatal("gate ready with a pending check")
	}
}

func TestCompleteIntentMarksReadyOnlyThroughTheGate(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	coder, reviewer := h.seedReviewable(t, in)
	root := h.startRoot(t, in)
	if _, err := h.svc.CompleteIntent(ctx, root.ID, "done"); err == nil {
		t.Fatal("completed without a review")
	}
	if err := h.store.PutReview(ctx, store.Review{
		CoderAgentID: coder.ID, HeadSHA: coder.HeadSHA, ReviewAgentID: reviewer.ID,
		Verdict: VerdictApprove, Summary: "ok",
	}); err != nil {
		t.Fatal(err)
	}
	if err := h.store.PutChecks(ctx, in.Repo, coder.HeadSHA, []store.Check{
		{Name: "test", Status: "completed", Conclusion: "success"},
	}); err != nil {
		t.Fatal(err)
	}
	// The first attempt reported that the repository has no checks; a human
	// resolves that before the gate can pass.
	ivs, err := h.store.Interventions(ctx, in.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, iv := range ivs {
		if iv.Status == domain.InterventionOpen {
			if err := h.store.ResolveIntervention(ctx, iv.ID, "checks are configured now"); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := h.svc.CompleteIntent(ctx, root.ID, "done"); err != nil {
		t.Fatalf("complete: %v", err)
	}
	got, _ := h.store.GetIntent(ctx, in.ID)
	if got.Phase != domain.IntentReady {
		t.Fatalf("phase = %s, want ready", got.Phase)
	}
}

// gitIn runs a git command in dir for test fixture setup.
func gitIn(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-c", "user.email=t@example.com", "-c", "user.name=t"}, args...)...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v (%s)", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestPublishResultCreatesDraftPRAndReviewer(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	root := h.startRoot(t, in)
	bundle, baseSHA, err := h.forge.SeedBundle(ctx, in.Repo, in.BaseBranch)
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	work := filepath.Join(h.dir, "work")
	if err := os.MkdirAll(work, 0o755); err != nil {
		t.Fatal(err)
	}
	bundlePath := filepath.Join(work, "seed.bundle")
	if err := os.WriteFile(bundlePath, bundle, 0o644); err != nil {
		t.Fatal(err)
	}
	repo := filepath.Join(work, "repo")
	gitIn(t, work, "clone", bundlePath, "repo")
	// The bundle carries the commit but no checkout; start from the seeded base.
	gitIn(t, repo, "checkout", "-B", "main", baseSHA)
	if err := os.WriteFile(filepath.Join(repo, "greet.go"), []byte("package greet\n\nfunc Greet(n string) string { return \"Hello, \" + n + \"!\" }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "greet_test.go"), []byte("package greet\n\nimport \"testing\"\n\nfunc TestGreet(t *testing.T) {\n\tif Greet(\"a\") != \"Hello, a!\" {\n\t\tt.Fatal(\"bad\")\n\t}\n}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitIn(t, repo, "add", ".")
	gitIn(t, repo, "commit", "-m", "add greet")
	head := gitIn(t, repo, "rev-parse", "HEAD")
	t.Logf("base=%s head=%s log=%s", baseSHA, head, gitIn(t, repo, "log", "--oneline", "--all"))
	outBundle := filepath.Join(work, "head.bundle")
	gitIn(t, repo, "bundle", "create", outBundle, "HEAD")
	headBundle, err := os.ReadFile(outBundle)
	if err != nil {
		t.Fatal(err)
	}

	coderID := "ag-coder"
	if _, err := h.store.AdmitSpawn(ctx, store.SpawnInput{
		IntentID: in.ID, ParentAgentID: root.ID, ToolCallID: "c1",
		ChildID: coderID, Role: domain.RoleCoder, Template: domain.RoleCoder,
		Branch: "minion/x/coder", Objective: "implement greet", Limits: in.Limits,
	}); err != nil {
		t.Fatal(err)
	}
	if err := h.store.SetAgentPhase(ctx, coderID, domain.AgentRunning); err != nil {
		t.Fatal(err)
	}
	if err := h.store.SetAgentBase(ctx, coderID, baseSHA); err != nil {
		t.Fatal(err)
	}
	artifact, err := h.svc.PutArtifact(ctx, in, coderID, "result", "result.bundle", "application/x-git-bundle", headBundle)
	if err != nil {
		t.Fatal(err)
	}
	out, err := h.svc.PublishResult(ctx, coderID, PublishResultPayload{
		Summary: "adds greet", Title: "feat: add greet", HeadSHA: head,
		Evidence: json.RawMessage(`{"command":"go test ./..."}`), BundleArtifact: artifact.ID,
	})
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	var published struct {
		PRURL      string `json:"pr_url"`
		Draft      bool   `json:"draft"`
		ReviewerID string `json:"reviewer_agent_id"`
	}
	if err := json.Unmarshal(out, &published); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(published.PRURL, "fixture://minion/") || !published.Draft {
		t.Fatalf("published = %+v, want a draft fixture PR", published)
	}
	updated, _ := h.store.GetAgent(ctx, coderID)
	if updated.HeadSHA != head || updated.PRURL == "" {
		t.Fatalf("coder head/pr not stored: %+v", updated)
	}
	reviewer, err := h.store.GetAgent(ctx, published.ReviewerID)
	if err != nil {
		t.Fatal(err)
	}
	if reviewer.ReviewOf == nil || *reviewer.ReviewOf != coderID || reviewer.HeadSHA != head {
		t.Fatalf("reviewer = %+v, want review of coder at head", reviewer)
	}
	results, err := h.store.Results(ctx, in.ID)
	if err != nil || len(results) != 1 || results[0].HeadSHA != head {
		t.Fatalf("results = %+v err=%v", results, err)
	}
}

func TestPublishRejectsHeadMismatch(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	root := h.startRoot(t, in)
	coderID := "ag-coder"
	if _, err := h.store.AdmitSpawn(ctx, store.SpawnInput{
		IntentID: in.ID, ParentAgentID: root.ID, ToolCallID: "c1",
		ChildID: coderID, Role: domain.RoleCoder, Template: domain.RoleCoder,
		Branch: "minion/x/coder", Objective: "o", Limits: in.Limits,
	}); err != nil {
		t.Fatal(err)
	}
	artifact, err := h.svc.PutArtifact(ctx, in, coderID, "result", "r.bundle", "application/x-git-bundle", []byte("not a bundle"))
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.svc.PublishResult(ctx, coderID, PublishResultPayload{
		Summary: "s", Title: "t", HeadSHA: "sha-does-not-exist", BundleArtifact: artifact.ID,
	})
	if err == nil {
		t.Fatal("publish succeeded with a bogus bundle")
	}
	updated, _ := h.store.GetAgent(ctx, coderID)
	if updated.PRURL != "" {
		t.Fatalf("PR was recorded for a rejected publish: %s", updated.PRURL)
	}
}

// A ready intent still has one live role: the distiller. It must be
// provisioned like any other actor.
func TestReadyIntentStartsItsDistiller(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	root := h.startRoot(t, in)
	distillerID := "ag-distiller"
	if _, err := h.store.AdmitSpawn(ctx, store.SpawnInput{
		IntentID: in.ID, ParentAgentID: root.ID, ToolCallID: "distill",
		ChildID: distillerID, Role: domain.RoleDistiller, Template: domain.RoleDistiller,
		Branch: "minion/x/distiller", Objective: "distill", Limits: in.Limits,
	}); err != nil {
		t.Fatal(err)
	}
	if err := h.store.SetIntentPhase(ctx, in.ID, domain.IntentReady, "done"); err != nil {
		t.Fatal(err)
	}
	ready, err := h.store.GetIntent(ctx, in.ID)
	if err != nil {
		t.Fatal(err)
	}
	h.svc.reconcileAll(ctx)
	if _, ok := h.runtime.runs[distillerID]; !ok {
		t.Fatalf("distiller was not initialized; runs=%v", h.runtime.runs)
	}
	agent, _ := h.store.GetAgent(ctx, distillerID)
	if agent.Phase != domain.AgentRunning {
		t.Fatalf("distiller phase = %s, want running", agent.Phase)
	}
	_ = ready
}

// The distiller's proposal is validated against its bundle, so the bundle is
// ingested into the mirror before the shape rule runs. This covers the whole
// publish path end to end.
func TestPublishEvolutionValidatesAndOpensADraftProposal(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	root := h.startRoot(t, in)

	seed, base, err := h.forge.SeedBundle(ctx, "fixture/registry", "main")
	if err != nil {
		t.Fatal(err)
	}
	work := filepath.Join(h.dir, "distill")
	if err := os.MkdirAll(work, 0o755); err != nil {
		t.Fatal(err)
	}
	seedPath := filepath.Join(h.dir, "registry.bundle")
	if err := os.WriteFile(seedPath, seed, 0o644); err != nil {
		t.Fatal(err)
	}
	gitIn(t, h.dir, "clone", seedPath, "distill")
	gitIn(t, work, "checkout", "-B", "main", base)
	if err := os.MkdirAll(filepath.Join(work, "registry", "skills", "greet"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(work, "registry", "skills", "greet", "SKILL.md"), []byte("# greet\n\nUse for a single greeting function.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitIn(t, work, "add", ".")
	gitIn(t, work, "commit", "-m", "skill: greet")
	head := gitIn(t, work, "rev-parse", "HEAD")
	out := filepath.Join(h.dir, "proposal.bundle")
	gitIn(t, work, "bundle", "create", out, "HEAD")
	body, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}

	distillerID := "ag-distiller"
	if _, err := h.store.AdmitSpawn(ctx, store.SpawnInput{
		IntentID: in.ID, ParentAgentID: root.ID, ToolCallID: "distill",
		ChildID: distillerID, Role: domain.RoleDistiller, Template: domain.RoleDistiller,
		Branch: "minion/x/greet-skill", Objective: "distill", Limits: in.Limits,
	}); err != nil {
		t.Fatal(err)
	}
	if err := h.store.SetAgentPhase(ctx, distillerID, domain.AgentRunning); err != nil {
		t.Fatal(err)
	}
	if err := h.store.SetAgentBase(ctx, distillerID, base); err != nil {
		t.Fatal(err)
	}
	artifact, err := h.svc.PutArtifact(ctx, in, distillerID, "evolution", "proposal.bundle", "application/x-git-bundle", body)
	if err != nil {
		t.Fatal(err)
	}
	got, err := h.svc.PublishEvolution(ctx, distillerID, EvolutionPayload{
		Summary: "A reusable greeting skill.", Title: "skill: greet",
		HeadSHA: head, Kind: "skill", Name: "greet", Artifact: artifact.ID,
	})
	if err != nil {
		t.Fatalf("publish evolution: %v", err)
	}
	var published struct {
		ProposalID string `json:"proposal_id"`
		PRURL      string `json:"pr_url"`
	}
	if err := json.Unmarshal(got, &published); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(published.PRURL, "fixture://minion/") || published.ProposalID == "" {
		t.Fatalf("published = %+v, want a draft fixture proposal", published)
	}
	proposals, err := h.store.Proposals(ctx)
	if err != nil || len(proposals) != 1 || proposals[0].Name != "greet" || proposals[0].Status != "proposed" {
		t.Fatalf("proposals = %+v err=%v", proposals, err)
	}
	// A mismatched kind is refused with the shape rule, and no second proposal
	// is recorded.
	if _, err := h.svc.PublishEvolution(ctx, distillerID, EvolutionPayload{
		Summary: "x", Title: "y", HeadSHA: head, Kind: "template", Name: "greet", Artifact: artifact.ID,
	}); err == nil {
		t.Fatal("a template claim for a skill diff was accepted")
	}
	if after, _ := h.store.Proposals(ctx); len(after) != 1 {
		t.Fatalf("proposals after a refused publish = %d, want 1", len(after))
	}
}

func TestCheckGreenRequiresSuccess(t *testing.T) {
	cases := []struct {
		name   string
		checks []store.Check
		want   bool
	}{
		{"success", []store.Check{{Name: "t", Status: "completed", Conclusion: "success"}}, true},
		{"neutral only", []store.Check{{Name: "t", Status: "completed", Conclusion: "neutral"}}, false},
		{"skipped only", []store.Check{{Name: "t", Status: "completed", Conclusion: "skipped"}}, false},
		{"pending", []store.Check{{Name: "t", Status: "in_progress", Conclusion: ""}}, false},
		{"mixed", []store.Check{
			{Name: "a", Status: "completed", Conclusion: "success"},
			{Name: "b", Status: "completed", Conclusion: "failure"},
		}, false},
		{"empty", nil, false},
	}
	for _, tc := range cases {
		if got := CheckGreen(tc.checks); got != tc.want {
			t.Errorf("%s: CheckGreen = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// A wake that carries a snapshot the parent already has is not a decision.
func TestParentUpdateIsSkippedWhenTheSnapshotIsUnchanged(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	root := h.startRoot(t, in)
	if _, err := h.store.AdmitSpawn(ctx, store.SpawnInput{
		IntentID: in.ID, ParentAgentID: root.ID, ToolCallID: "c1",
		ChildID: "ag-coder", Role: domain.RoleCoder, Template: domain.RoleCoder,
		Branch: "minion/x/ag-coder", Objective: "implement greet", Limits: in.Limits,
	}); err != nil {
		t.Fatal(err)
	}
	count := func() int {
		t.Helper()
		pending, err := h.store.PendingPrompts(ctx, root.ID)
		if err != nil {
			t.Fatal(err)
		}
		return len(pending)
	}
	for range 2 {
		h.stopTimers()
		if err := h.svc.deliverParentUpdate(ctx, in.ID, root.ID); err != nil {
			t.Fatalf("deliver: %v", err)
		}
	}
	if got := count(); got != 1 {
		t.Fatalf("pending prompts = %d, want the second delivery skipped", got)
	}
	// A state change the parent can act on delivers again.
	if err := h.store.SetAgentHead(ctx, "ag-coder", "sha-2", "fixture://minion/fixture/repo/pull/2"); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.deliverParentUpdate(ctx, in.ID, root.ID); err != nil {
		t.Fatalf("deliver after a head change: %v", err)
	}
	if got := count(); got != 2 {
		t.Fatalf("pending prompts = %d, want a second one for the new head", got)
	}
}

// Only a milestone the parent can act on arms a wakeup.
func TestNonMilestoneEventsDoNotWakeTheParent(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	root := h.startRoot(t, in)
	h.svc.scheduleParentUpdate(in.ID, root.ID, "agent_activity")
	if armed := len(h.svc.notify); armed != 0 {
		t.Fatalf("timers armed = %d, want none for an activity change", armed)
	}
	if pending, err := h.store.PendingPrompts(ctx, root.ID); err != nil || len(pending) != 0 {
		t.Fatalf("pending prompts = %d err=%v, want none", len(pending), err)
	}
	h.svc.scheduleParentUpdate(in.ID, root.ID, "result_published")
	if armed := len(h.svc.notify); armed != 1 {
		t.Fatalf("timers armed = %d, want one for a published result", armed)
	}
	h.stopTimers()
}

// An in-progress check set is traffic, not a decision; a concluded one is.
func TestInProgressChecksDoNotWakeTheParent(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	coder, _ := h.seedReviewable(t, in)
	root := h.rootOf(t, in.ID)
	if err := h.forge.SetCheck(ctx, in.Repo, coder.HeadSHA, "test", "in_progress", "", ""); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.RefreshChecks(ctx, in, coder); err != nil {
		t.Fatalf("refresh checks: %v", err)
	}
	if armed := len(h.svc.notify); armed != 0 {
		t.Fatalf("timers armed = %d, want none while checks are in progress", armed)
	}
	if pending, err := h.store.PendingPrompts(ctx, root.ID); err != nil || len(pending) != 0 {
		t.Fatalf("pending prompts = %d err=%v, want none", len(pending), err)
	}
	if err := h.forge.SetCheck(ctx, in.Repo, coder.HeadSHA, "test", "completed", "success", "ok"); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.RefreshChecks(ctx, in, coder); err != nil {
		t.Fatalf("refresh concluded checks: %v", err)
	}
	if armed := len(h.svc.notify); armed != 1 {
		t.Fatalf("timers armed = %d, want one for the concluded set", armed)
	}
	h.stopTimers()
	if err := h.svc.deliverParentUpdate(ctx, in.ID, root.ID); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	pending, err := h.store.PendingPrompts(ctx, root.ID)
	if err != nil || len(pending) != 1 {
		t.Fatalf("pending prompts = %d err=%v, want one", len(pending), err)
	}
	if !strings.Contains(pending[0].Message, "checks=test") {
		t.Fatalf("the update does not carry the check set: %q", pending[0].Message)
	}
}

// A ready intent's gates held at the head they were read at. Polling its checks
// afterwards spends forge calls and logs a line per head per tick.
func TestReadyIntentDoesNotPollChecks(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	coder, _ := h.seedReviewable(t, in)
	if err := h.forge.SetCheck(ctx, in.Repo, coder.HeadSHA, "test", "completed", "success", "ok"); err != nil {
		t.Fatal(err)
	}
	stale := []store.Check{{Repo: in.Repo, HeadSHA: coder.HeadSHA, Name: "stale", Status: "completed", Conclusion: "failure"}}
	if err := h.store.PutChecks(ctx, in.Repo, coder.HeadSHA, stale); err != nil {
		t.Fatal(err)
	}
	if err := h.store.SetIntentPhase(ctx, in.ID, domain.IntentReady, "every gate holds"); err != nil {
		t.Fatal(err)
	}
	h.svc.pollAllChecks(ctx)
	if got, err := h.store.Checks(ctx, in.Repo, coder.HeadSHA); err != nil || len(got) != 1 || got[0].Name != "stale" {
		t.Fatalf("checks after polling a ready intent = %+v err=%v, want the stored set untouched", got, err)
	}
	// A running intent is still polled.
	if err := h.store.SetIntentPhase(ctx, in.ID, domain.IntentRunning, ""); err != nil {
		t.Fatal(err)
	}
	h.svc.pollAllChecks(ctx)
	if got, err := h.store.Checks(ctx, in.Repo, coder.HeadSHA); err != nil || len(got) != 1 || got[0].Name != "test" {
		t.Fatalf("checks after polling a running intent = %+v err=%v, want the forge's set", got, err)
	}
	h.stopTimers()
}

// The operator's model for a role outranks the shipped template; a role it
// does not name keeps the template's model.
func TestCoordinatorModelComesFromTheOperatorConfig(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	root := h.startRoot(t, in)
	coder, _ := h.seedReviewable(t, in)
	h.svc.cfg.ModelForRole = func(role string) string {
		if role == domain.RoleCoordinator {
			return "cheap/model"
		}
		return ""
	}
	spec, err := h.svc.buildRunSpec(ctx, in, root)
	if err != nil {
		t.Fatal(err)
	}
	if spec.Model != "cheap/model" {
		t.Fatalf("coordinator model = %q, want the operator's", spec.Model)
	}
	spec, err = h.svc.buildRunSpec(ctx, in, coder)
	if err != nil {
		t.Fatal(err)
	}
	if spec.Model == "cheap/model" {
		t.Fatalf("coder inherited the coordinator's model: %q", spec.Model)
	}
}

// The operator's path end to end: `minion config models.coordinator=…` writes
// the file through the API, and the next coordinator run spec carries it.
func TestConfigCommandSetsTheCoordinatorModel(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	root := h.startRoot(t, in)
	coder, _ := h.seedReviewable(t, in)
	h.svc.cfg.UserConfigPath = filepath.Join(h.dir, "config.json")
	h.svc.cfg.ModelForRole = userconfig.Models(h.svc.cfg.UserConfigPath)
	server := httptest.NewServer(h.svc.PublicHandler(nil))
	defer server.Close()
	client := &cli.Client{Base: server.URL, HTTP: server.Client()}

	var out bytes.Buffer
	if err := cli.RunConfig(&out, client, []string{"models.coordinator=cheap/model"}); err != nil {
		t.Fatalf("config: %v", err)
	}
	if !strings.Contains(out.String(), `"coordinator": "cheap/model"`) {
		t.Fatalf("config output does not carry the override:\n%s", out.String())
	}
	stored, err := userconfig.Load(h.svc.cfg.UserConfigPath)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Models["coordinator"] != "cheap/model" {
		t.Fatalf("stored models = %+v", stored.Models)
	}
	spec, err := h.svc.buildRunSpec(ctx, in, root)
	if err != nil {
		t.Fatal(err)
	}
	if spec.Model != "cheap/model" {
		t.Fatalf("coordinator run spec model = %q, want the file's", spec.Model)
	}
	spec, err = h.svc.buildRunSpec(ctx, in, coder)
	if err != nil {
		t.Fatal(err)
	}
	coderTemplate, err := h.svc.cfg.Registry.Template(domain.RoleCoder)
	if err != nil {
		t.Fatal(err)
	}
	if spec.Model != coderTemplate.Model {
		t.Fatalf("coder model = %q, want its template's %q", spec.Model, coderTemplate.Model)
	}
}
