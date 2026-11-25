package actor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"time"

	omprpc "github.com/can1357/oh-my-pi/sdk/go/omp-rpc"
	"github.com/oklog/ulid/v2"

	"github.com/west-david/minion/internal/domain"
)

// ompLaunch is everything a launcher needs to start one OMP process.
type ompLaunch struct {
	Args  []string
	Env   []string
	Dir   string
	Tools []omprpc.HostTool
}

// Launcher starts OMP and connects to it. Tests replace it with an in-process
// scripted server over pipes.
type Launcher func(ctx context.Context, spec ompLaunch) (*omprpc.Client, error)

// ExecLauncher runs the real binary.
func ExecLauncher(ctx context.Context, spec ompLaunch) (*omprpc.Client, error) {
	bin := os.Getenv("MINION_OMP_BIN")
	if bin == "" {
		found, err := exec.LookPath("omp")
		if err != nil {
			for _, candidate := range []string{"/root/.bun/bin/omp", "/usr/local/bin/omp"} {
				if st, err := os.Stat(candidate); err == nil && !st.IsDir() {
					found = candidate
					err = nil
					break
				}
			}
		}
		if err != nil {
			return nil, fmt.Errorf("omp binary: %w", err)
		}
		bin = found
	}
	cmd := exec.Command(bin, spec.Args...)
	cmd.Dir = spec.Dir
	cmd.Env = spec.Env
	cmd.Stderr = os.Stderr
	return omprpc.Start(ctx, cmd, omprpc.WithHostTools(spec.Tools...))
}

// hostToolNames is the full set an actor must have, independent of role.
var hostToolNames = []string{
	"spawn_agent", "list_children", "message_agent", "publish_result",
	"submit_review", "ask_human", "complete_intent", "publish_evolution",
	"read_artifact",
}

// allowedHostTools is the role's subset.
func allowedHostTools(role string) map[string]bool {
	switch role {
	case domain.RoleCoordinator:
		return setOf("spawn_agent", "list_children", "message_agent", "ask_human", "complete_intent", "read_artifact")
	case domain.RoleCoder:
		return setOf("spawn_agent", "list_children", "message_agent", "publish_result", "ask_human", "read_artifact")
	case domain.RoleReviewer:
		return setOf("submit_review", "ask_human", "read_artifact")
	case domain.RoleDistiller:
		return setOf("publish_evolution", "ask_human", "read_artifact")
	}
	return setOf("ask_human", "read_artifact")
}

func setOf(names ...string) map[string]bool {
	out := make(map[string]bool, len(names))
	for _, n := range names {
		out[n] = true
	}
	return out
}

// startOMP brings up the supervised process and binds it to the run's session
// directory. A tool-allowlist attempt that filters host tools is retried
// without --tools and with the direct file and shell tools disabled.
func (s *Supervisor) startOMP(ctx context.Context, role *roleBundle) error {
	tools := s.hostTools(role)
	var firstErr error
	for _, withTools := range []bool{true, false} {
		client, err := s.tryStartOMP(ctx, role, tools, withTools)
		if err == nil {
			s.mu.Lock()
			s.omp = client
			s.withTools = withTools
			s.mu.Unlock()
			go s.drainFrames(client)
			return nil
		}
		firstErr = errors.Join(firstErr, err)
	}
	return fmt.Errorf("start omp: %w", firstErr)
}

func (s *Supervisor) tryStartOMP(ctx context.Context, role *roleBundle, tools []omprpc.HostTool, withTools bool) (*omprpc.Client, error) {
	overlay, err := s.writeOverlay(role, withTools)
	if err != nil {
		return nil, err
	}
	// The controller resolved this role's model from the operator's file, the
	// role template, and the default, in that order; its run spec is what
	// actually runs the actor.
	model := s.run.Model
	if model == "" {
		model = role.Template.Model
	}
	if model == "" {
		model = domain.RoleModel
	}
	remaining := s.remainingBudget()
	if remaining <= 0 {
		return nil, errors.New("no budget left to start omp")
	}
	args := []string{
		"--mode", "rpc",
		"--no-ui",
		"--cwd", s.cfg.WorkspaceDir,
		"--session-dir", s.cfg.SessionDir,
		"--config", overlay,
		"--auto-approve",
		"--no-extensions",
		"--model", model,
		"--max-cost", fmt.Sprintf("%.4f", remaining),
		"--max-time", fmt.Sprintf("%d", s.run.MaxTimeSeconds),
	}
	if withTools {
		// --tools accepts built-in names only; host tools registered over RPC
		// are added to the enabled set afterwards. Listing a host tool here
		// makes omp refuse to start.
		args = append(args, "--tools", strings.Join(role.Template.Tools, ","))
	}
	env := append(os.Environ(),
		"PI_PY=0",
		"PI_JS=0",
		"PI_NO_TITLE=1",
		"MINION_AGENT_ID="+s.run.AgentID,
		"MINION_ROLE="+s.run.Role,
	)
	client, err := s.launch(ctx, ompLaunch{Args: args, Env: env, Dir: s.cfg.WorkspaceDir, Tools: tools})
	if err != nil {
		return nil, fmt.Errorf("launch (tools=%v): %w", withTools, err)
	}
	opened, err := client.OpenSession(ctx, omprpc.OpenSessionCommand{SessionDir: s.cfg.SessionDir})
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("open_session: %w", err)
	}
	state, err := client.GetState(ctx)
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("get_state: %w", err)
	}
	if err := assertTools(state.DumpTools, s.run.Role, withTools); err != nil {
		client.Close()
		return nil, err
	}
	s.mu.Lock()
	s.sessionID = state.SessionID
	s.recovered = opened.Resumed
	s.mu.Unlock()
	if err := s.persistSession(state.SessionID); err != nil {
		client.Close()
		return nil, err
	}
	return client, nil
}

// assertTools fails when a required tool is missing or a forbidden capability
// is present. This is the check that stops an in-process subagent from
// standing in for an ATE child actor.
func assertTools(have []omprpc.ToolDescriptor, role string, withTools bool) error {
	present := map[string]bool{}
	for _, t := range have {
		present[t.Name] = true
	}
	for _, name := range hostToolNames {
		if !allowedHostTools(role)[name] {
			continue
		}
		if !present[name] {
			return fmt.Errorf("omp tool %q is missing", name)
		}
	}
	for _, forbidden := range []string{"task", "eval"} {
		if present[forbidden] {
			return fmt.Errorf("omp tool %q must not be available", forbidden)
		}
	}
	if withTools {
		return nil
	}
	switch role {
	case domain.RoleCoordinator:
		for _, off := range []string{"bash", "write", "edit"} {
			if present[off] {
				return fmt.Errorf("coordinator without --tools still has %q", off)
			}
		}
	case domain.RoleReviewer:
		for _, off := range []string{"write", "edit"} {
			if present[off] {
				return fmt.Errorf("reviewer without --tools still has %q", off)
			}
		}
	}
	return nil
}

// drainFrames records every server frame and keeps the activity projection
// current. It must consume the channel for the client to make progress.
func (s *Supervisor) drainFrames(client *omprpc.Client) {
	for frame := range client.Frames() {
		s.recordFrame(frame)
	}
	s.mu.Lock()
	live := s.omp == client
	if live {
		s.omp = nil
	}
	s.mu.Unlock()
	if live {
		s.emit("omp.disconnected", raw(map[string]any{"reason": errorText(client.Err())}))
	}
}

func (s *Supervisor) recordFrame(frame omprpc.RpcServerFrame) {
	value := frame.Value
	typ := "omp." + typeName(value)
	switch v := value.(type) {
	case omprpc.AgentStartEvent:
		// A turn just started, so nothing about settlement carries over.
		s.setSettled(false)
		s.setActivity(domain.ActivityThinking)
	case omprpc.ToolExecutionStartEvent:
		s.mu.Lock()
		s.activeTools++
		s.mu.Unlock()
		s.setSettled(false)
		s.setActivity(domain.ActivityExecuting)
		_ = v
	case omprpc.ToolExecutionEndEvent:
		s.mu.Lock()
		if s.activeTools > 0 {
			s.activeTools--
		}
		s.mu.Unlock()
	case omprpc.AgentEndEvent:
		s.refreshActivity()
	case omprpc.SessionSettledEvent:
		s.setSettled(true)
		s.setActivity(domain.ActivityIdle)
		s.refreshCost(frameContext())
		s.heartbeatNow()
	case omprpc.PromptResultEvent:
		s.refreshCost(frameContext())
		s.heartbeatNow()
	case omprpc.UnknownNotification:
		// Recorded as an event; no projection change.
	case omprpc.MessageStartEvent, omprpc.MessageUpdateEvent, omprpc.TurnStartEvent:
		// Streaming frames are transport, not history. MessageEnd carries the
		// finished text, and persisting every delta buries the log it feeds.
		return
	}
	payload, err := json.Marshal(value)
	if err != nil || len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	s.emit(typ, json.RawMessage(payload))
}

func typeName(v any) string {
	if v == nil {
		return "notification"
	}
	t := reflect.TypeOf(v)
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	return t.Name()
}

// raw marshals a payload for emit.
func raw(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		return json.RawMessage(`{}`)
	}
	return json.RawMessage(b)
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// emit writes an event to the outbox before anything else can observe it.
func (s *Supervisor) emit(typ string, payload json.RawMessage) {
	ev := domain.Event{
		EventUID:      ulid.Make().String(),
		IntentID:      s.run.IntentID,
		AgentID:       s.run.AgentID,
		Type:          typ,
		SourceQuality: domain.SourceSystem,
		CreatedAt:     s.cfg.Clock(),
	}
	if len(payload) > domain.MaxEventPayload {
		sha, id, err := s.stashLargePayload(payload)
		if err == nil {
			payload = json.RawMessage(fmt.Sprintf(`{"truncated":true,"artifact_id":%q,"sha256":%q,"bytes":%d}`, id, sha, len(payload)))
		} else {
			payload = json.RawMessage(fmt.Sprintf(`{"truncated":true,"dropped_bytes":%d}`, len(payload)))
		}
	}
	ev.Payload = payload
	if err := s.outbox.Put(ev); err != nil {
		s.logf("outbox write failed: %v", err)
	}
}

func (s *Supervisor) stashLargePayload(payload []byte) (string, string, error) {
	sum := sha256Hex(payload)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	id, err := s.control.UploadArtifact(ctx, s.run.AgentID, "event", "omp-event-"+sum[:12], sum, payload)
	if err != nil {
		return "", "", err
	}
	return sum, id, nil
}

// persistSession records the OMP session id so a cold recovery can prove it
// reopened the same conversation.
func (s *Supervisor) persistSession(id string) error {
	return writeJSONAtomic(filepath.Join(s.cfg.Root, "session.json"), map[string]string{"session_id": id})
}
