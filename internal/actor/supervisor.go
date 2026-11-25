package actor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	omprpc "github.com/can1357/oh-my-pi/sdk/go/omp-rpc"

	"github.com/west-david/minion/internal/domain"
)

// Identity is what the actor learns about itself from ATE's projected
// metadata, never from a request.
type Identity struct {
	Name     string
	Atespace string
	UID      string
}

// Config is the actor's process configuration.
type Config struct {
	Root          string
	Addr          string
	IngressAddr   string
	IdentityDir   string
	WorkspaceDir  string
	RoleDir       string
	SessionDir    string
	ControlURL    string
	Model         string
	PromptTimeout time.Duration
	Control       Control
	Launch        Launcher
	Clock         func() time.Time
}

// Supervisor owns one agent's run: the OMP process, the durable inbox and
// outbox, and the host tools the controller executes.
type Supervisor struct {
	cfg      Config
	identity Identity
	control  Control
	launch   Launcher
	journal  *actionJournal
	outbox   *outbox

	mu          sync.Mutex
	initMu      sync.Mutex
	run         *domain.RunSpec
	role        *roleBundle
	omp         *omprpc.Client
	sessionID   string
	recovered   bool
	withTools   bool
	activeTools int
	cost        float64
	activity    string
	settled     bool
	baseSHA     string
	// evicting records that ATE asked for this actor's process. The process
	// keeps serving so the platform can capture it; only the controller
	// writes the phase that follows.
	evicting bool
	// runReady is true only after OMP and a durable prompt queue exist. A
	// /runs retry that finds it false sets the run up again rather than
	// reporting a success with nothing behind it.
	runReady bool
	// lifecycleCtx belongs to the process, not to the /runs request that
	// started it: the prompt loop outlives that response.
	lifecycleCtx   context.Context
	promptLoopOnce sync.Once

	promptWake    chan struct{}
	heartbeatWake chan struct{}
}

type promptRequest struct {
	ID       string
	Message  string
	Recovery bool
	// CreatedAt orders the durable inbox. A retry keeps the original time, so
	// queueing the same request twice cannot reorder it.
	CreatedAt time.Time
}

// New builds the supervisor and reads its identity.
func New(cfg Config) (*Supervisor, error) {
	if cfg.Root == "" {
		cfg.Root = "/var/lib/minion"
	}
	if cfg.Addr == "" {
		cfg.Addr = ":8080"
	}
	if cfg.IngressAddr == "" {
		cfg.IngressAddr = ":80"
	}
	if cfg.IdentityDir == "" {
		cfg.IdentityDir = "/run/ate/actor"
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.PromptTimeout == 0 {
		cfg.PromptTimeout = 2 * time.Hour
	}
	if cfg.Control == nil {
		if cfg.ControlURL == "" {
			return nil, errors.New("actor: control URL is required")
		}
		cfg.Control = NewHTTPControl(cfg.ControlURL)
	}
	if cfg.Launch == nil {
		cfg.Launch = ExecLauncher
	}
	id, err := readIdentity(cfg.IdentityDir)
	if err != nil {
		return nil, err
	}
	if cfg.WorkspaceDir == "" {
		cfg.WorkspaceDir = filepath.Join(cfg.Root, "workspace")
	}
	if cfg.RoleDir == "" {
		cfg.RoleDir = filepath.Join(cfg.Root, "role")
	}
	if cfg.SessionDir == "" {
		cfg.SessionDir = filepath.Join(cfg.Root, "omp")
	}
	for _, dir := range []string{
		cfg.Root, cfg.WorkspaceDir, cfg.RoleDir, cfg.SessionDir,
		filepath.Join(cfg.Root, "inbox"), filepath.Join(cfg.Root, "sent"),
		filepath.Join(cfg.Root, "recovery"),
	} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}
	box, err := newOutbox(filepath.Join(cfg.Root, "outbox"))
	if err != nil {
		return nil, err
	}
	return &Supervisor{
		cfg:      cfg,
		identity: id,
		control:  cfg.Control,
		launch:   cfg.Launch,
		journal:  &actionJournal{path: filepath.Join(cfg.Root, "actions.jsonl")},
		outbox:   box,
		activity: domain.ActivityOffline,
		// A caller that drives initRun directly has no Run context; the
		// process replaces this before it serves /runs.
		lifecycleCtx:  context.Background(),
		promptWake:    make(chan struct{}, 1),
		heartbeatWake: make(chan struct{}, 1),
	}, nil
}

func readIdentity(dir string) (Identity, error) {
	read := func(name string) (string, error) {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return "", fmt.Errorf("actor: read %s: %w", name, err)
		}
		return strings.TrimSpace(string(b)), nil
	}
	name, err := read("actor-name")
	if err != nil {
		return Identity{}, err
	}
	atespace, err := read("atespace")
	if err != nil {
		return Identity{}, err
	}
	uid, err := read("actor-uid")
	if err != nil {
		return Identity{}, err
	}
	if name == "" || atespace == "" || uid == "" {
		return Identity{}, errors.New("actor: projected identity is incomplete")
	}
	return Identity{Name: name, Atespace: atespace, UID: uid}, nil
}

// Identity returns the actor's own identity.
func (s *Supervisor) Identity() Identity { return s.identity }

// Handler is the actor's HTTP surface. Reachability is bounded by the egress
// policy: only the controller can open these routes.
func (s *Supervisor) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "actor": s.identity.Name})
	})
	mux.HandleFunc("POST /actor/v1/runs", s.handleRun)
	mux.HandleFunc("POST /actor/v1/prompts", s.handlePrompt)
	mux.HandleFunc("POST /actor/v1/abort", s.handleAbort)
	mux.HandleFunc("POST /actor/v1/eviction/clear", s.handleClearEviction)
	mux.HandleFunc("GET /actor/v1/state", s.handleState)
	mux.HandleFunc("GET /actor/v1/workspace", s.handleWorkspace)
	return mux
}

// Run serves until the context is canceled, pushing the outbox and reporting
// heartbeats underneath.
func (s *Supervisor) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s.mu.Lock()
	s.lifecycleCtx = ctx
	s.mu.Unlock()
	go s.heartbeatLoop(ctx)
	go s.outbox.pump(ctx, s)
	// The router forwards a plain HTTP(S) call to the actor's port 80, while
	// the template's wakeup probe targets 8080: serve the same surface on both.
	handler := s.Handler()
	server := &http.Server{
		Addr:              s.cfg.Addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}
	ingress := &http.Server{
		Addr:              s.cfg.IngressAddr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}
	errCh := make(chan error, 2)
	go func() {
		errCh <- server.ListenAndServe()
	}()
	if s.cfg.IngressAddr != s.cfg.Addr {
		go func() {
			errCh <- ingress.ListenAndServe()
		}()
	}
	select {
	case <-ctx.Done():
		stopCtx, stop := context.WithTimeout(context.Background(), 20*time.Second)
		defer stop()
		_ = server.Shutdown(stopCtx)
		_ = ingress.Shutdown(stopCtx)
		s.closeOMP()
		return nil
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func (s *Supervisor) handleRun(w http.ResponseWriter, r *http.Request) {
	var spec domain.RunSpec
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&spec); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Minute)
	defer cancel()
	if err := s.initRun(ctx, spec); err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	s.mu.Lock()
	session := s.sessionID
	recovered := s.recovered
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "session_id": session, "recovered": recovered})
}

// initRun is idempotent: a second call for the same agent returns the live run
// unchanged, which is what a resumed controller retries into.
func (s *Supervisor) initRun(ctx context.Context, spec domain.RunSpec) error {
	s.initMu.Lock()
	defer s.initMu.Unlock()
	// A process resumed from a golden snapshot inherited the golden actor's
	// cached identity. The projected files are per actor, so re-read them
	// here: they, not process memory, say which actor this is.
	current, err := readIdentity(s.cfg.IdentityDir)
	if err != nil {
		return err
	}
	if spec.AgentID != current.Name {
		return fmt.Errorf("actor: run names %s but this actor is %s", spec.AgentID, current.Name)
	}
	s.mu.Lock()
	s.identity = current
	s.mu.Unlock()
	if spec.IntentID == "" || spec.Role == "" {
		return errors.New("actor: run needs intent_id and role")
	}
	s.mu.Lock()
	bound := s.run
	ready := s.runReady && s.omp != nil && s.sessionID != ""
	session := s.sessionID
	s.mu.Unlock()
	if bound != nil {
		if bound.IntentID != spec.IntentID || bound.AgentID != spec.AgentID {
			return errors.New("actor: already bound to another run")
		}
		if ready {
			// The run is live. A retry that names a crash reconciles once per
			// crash id; a retry of the same id is a no-op.
			if spec.RecoveryID != "" {
				return s.recover(ctx, session, spec.RecoveryID)
			}
			return nil
		}
		// A previous attempt failed part way through. Its leftovers are not a
		// run, so set the run up again instead of reporting success with no
		// OMP process and no prompt queue.
	}
	if err := s.setupRun(ctx, spec); err != nil {
		s.closeOMP()
		s.mu.Lock()
		s.runReady = false
		s.mu.Unlock()
		return err
	}
	return nil
}

// setupRun provisions the workspace and role, starts OMP, and makes prompt
// processing durable. Everything that can fail happens before runReady, so a
// controller retry either finds a complete run or sets one up again.
func (s *Supervisor) setupRun(ctx context.Context, spec domain.RunSpec) error {
	s.mu.Lock()
	s.run = &spec
	s.mu.Unlock()

	recovered := false
	var saved struct {
		IntentID  string `json:"intent_id"`
		AgentID   string `json:"agent_id"`
		BaseSHA   string `json:"base_sha"`
		SessionID string `json:"session_id"`
	}
	runPath := filepath.Join(s.cfg.Root, "run.json")
	if raw, err := os.ReadFile(runPath); err == nil {
		if err := json.Unmarshal(raw, &saved); err == nil && saved.IntentID == spec.IntentID && saved.AgentID == spec.AgentID {
			recovered = true
			s.mu.Lock()
			s.baseSHA = saved.BaseSHA
			s.mu.Unlock()
		}
	}

	workspace, wsha, err := s.control.Workspace(ctx, spec.AgentID)
	if err != nil {
		return err
	}
	if err := s.materializeWorkspace(workspace, wsha); err != nil {
		return err
	}
	roleBytes, rsha, err := s.control.RoleBundle(ctx, spec.AgentID)
	if err != nil {
		return err
	}
	role, err := s.materializeRole(roleBytes, rsha)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.role = &role
	if s.baseSHA == "" {
		switch {
		case spec.BaseSHA != "":
			s.baseSHA = spec.BaseSHA
		default:
			head, err := s.headSHA()
			if err != nil {
				s.mu.Unlock()
				return err
			}
			s.baseSHA = head
		}
	}
	s.mu.Unlock()
	base := s.base()
	if err := writeJSONAtomic(runPath, map[string]string{
		"intent_id": spec.IntentID,
		"agent_id":  spec.AgentID,
		"base_sha":  base,
	}); err != nil {
		return err
	}

	if err := s.startOMP(ctx, &role); err != nil {
		return err
	}
	s.mu.Lock()
	s.recovered = recovered
	session := s.sessionID
	s.mu.Unlock()

	// Durable work before traffic: reconciliation and the first prompt land in
	// the inbox before the loop can deliver anything, so a setup that fails
	// here costs a retry rather than a model turn nobody recorded.
	if recovered {
		if spec.RecoveryID == "" {
			// Cold boot: the controller requeues every prompt it believed was
			// delivered, because the actor lost whatever it had not finished.
			if err := s.control.Recover(ctx, spec.AgentID); err != nil {
				return err
			}
		}
		if err := s.recover(ctx, session, spec.RecoveryID); err != nil {
			return err
		}
	} else if err := s.enqueuePrompt(promptRequest{
		ID:      "initial-" + session,
		Message: s.taskPrompt(&role, ""),
	}); err != nil {
		return err
	}
	s.setActivity(domain.ActivityIdle)
	s.mu.Lock()
	s.runReady = true
	s.mu.Unlock()
	s.startPromptLoop()
	return nil
}

// recover reconciles host calls that were in flight when the process died and
// then queues exactly one continuation prompt per crash id. The marker is
// written after the prompt is durable, so a retry of the same crash never
// queues a second one.
func (s *Supervisor) recover(ctx context.Context, sessionID, recoveryID string) error {
	if recoveryID == "" {
		recoveryID = "cold-" + sessionID
	}
	marker := filepath.Join(s.cfg.Root, "recovery", recoveryID)
	if _, err := os.Stat(marker); err == nil {
		return nil
	}
	continuation := s.reconcile(ctx)
	s.mu.Lock()
	role := s.role
	s.mu.Unlock()
	if role == nil {
		return errors.New("actor: recovery has no role bundle")
	}
	if err := s.enqueuePrompt(promptRequest{
		ID:       "recovery-" + recoveryID,
		Message:  s.taskPrompt(role, continuation),
		Recovery: true,
	}); err != nil {
		return err
	}
	return writeJSONAtomic(marker, map[string]string{"session_id": sessionID, "recovery_id": recoveryID})
}

// reconcile settles unfinished host calls against controller state. A call the
// controller recorded is never replayed; one it never saw is named in the
// continuation prompt so the agent can decide.
func (s *Supervisor) reconcile(ctx context.Context) string {
	pending, err := s.journal.pending()
	if err != nil {
		return "Your host tool journal could not be read; inspect controller state before acting."
	}
	if len(pending) == 0 {
		return "You were restarted. Inspect the workspace and controller state, then continue the objective."
	}
	ids := make([]string, 0, len(pending))
	for _, p := range pending {
		ids = append(ids, p.ToolCallID)
	}
	states, err := s.control.LookupActions(ctx, s.run.AgentID, ids)
	if err != nil {
		return "You were restarted with host tool calls in flight. Re-read controller state (list_children, read_artifact) before repeating anything."
	}
	var open []string
	for _, p := range pending {
		st, ok := states[p.ToolCallID]
		if ok && st.Done {
			_ = s.journal.write(actionRecord{
				ToolCallID: p.ToolCallID,
				Name:       p.Name,
				ArgsSHA:    p.ArgsSHA,
				DoneAt:     s.cfg.Clock(),
				Result:     "reconciled: " + truncateText(st.Result, 512),
			})
			continue
		}
		open = append(open, fmt.Sprintf("%s (tool call %s)", p.Name, p.ToolCallID))
	}
	if len(open) == 0 {
		return "You were restarted. Every in-flight host call was already recorded by the controller; do not repeat them."
	}
	return "You were restarted. These host calls have no recorded outcome: " + strings.Join(open, ", ") +
		". Check controller state (list_children, read_artifact) before repeating anything."
}

func (s *Supervisor) handlePrompt(w http.ResponseWriter, r *http.Request) {
	var p struct {
		RequestID string `json:"request_id"`
		Message   string `json:"message"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&p); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	s.mu.Lock()
	ready := s.run != nil
	s.mu.Unlock()
	if !ready {
		writeError(w, http.StatusConflict, errors.New("actor has no run yet"))
		return
	}
	if p.RequestID == "" || strings.TrimSpace(p.Message) == "" {
		writeError(w, http.StatusBadRequest, errors.New("request_id and message are required"))
		return
	}
	if err := s.enqueuePrompt(promptRequest{ID: p.RequestID, Message: p.Message}); err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"accepted": true})
}

func (s *Supervisor) handleAbort(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	client := s.omp
	s.mu.Unlock()
	if client == nil {
		writeError(w, http.StatusConflict, errors.New("no live omp process"))
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := client.Abort(ctx); err != nil {
		writeError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"aborted": true})
}

// WorkspaceState is the agent's Git position and top-level files. It answers
// the operator question "what is this actor actually sitting on?" without
// shell access into the sandbox.
type WorkspaceState struct {
	Head   string   `json:"head"`
	Branch string   `json:"branch"`
	Dirty  bool     `json:"dirty"`
	Status []string `json:"status"`
	Files  []string `json:"files"`
}

func (s *Supervisor) handleWorkspace(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	ready := s.run != nil
	s.mu.Unlock()
	if !ready {
		writeError(w, http.StatusConflict, errNoRun)
		return
	}
	state := WorkspaceState{}
	if head, err := s.headSHA(); err == nil {
		state.Head = head
	}
	if out, err := s.git(s.cfg.WorkspaceDir, "rev-parse", "--abbrev-ref", "HEAD"); err == nil {
		state.Branch = strings.TrimSpace(out)
	}
	if out, err := s.git(s.cfg.WorkspaceDir, "status", "--porcelain"); err == nil {
		for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
			if line = strings.TrimSpace(line); line != "" {
				state.Status = append(state.Status, line)
			}
			if len(state.Status) >= 200 {
				break
			}
		}
		state.Dirty = len(state.Status) > 0
	}
	entries, err := os.ReadDir(s.cfg.WorkspaceDir)
	if err == nil {
		for _, e := range entries {
			if e.Name() == ".git" {
				continue
			}
			state.Files = append(state.Files, e.Name())
			if len(state.Files) >= 200 {
				break
			}
		}
	}
	writeJSON(w, http.StatusOK, state)
}

func (s *Supervisor) handleState(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.snapshot(r.Context()))
}

// Snapshot is the settlement report the controller reads before suspending.
type Snapshot struct {
	AgentID       string  `json:"agent_id"`
	SessionID     string  `json:"session_id"`
	CostUSD       float64 `json:"cost_usd"`
	Activity      string  `json:"activity"`
	Settled       bool    `json:"settled"`
	InboxPending  int     `json:"inbox_pending"`
	ActiveTools   int     `json:"active_tools"`
	OutboxPending int     `json:"outbox_pending"`
	WithTools     bool    `json:"with_tools"`
	Recovered     bool    `json:"recovered"`
	Suspendable   bool    `json:"suspendable"`
	// EvictionRequested says ATE is evicting this actor. The controller
	// checkpoints it itself, because the platform only signals the actor's
	// main process and that process has to stay alive for the capture.
	EvictionRequested bool `json:"eviction_requested"`
}

// RequestEviction records that ATE is evicting this actor. It closes nothing:
// the supervisor keeps serving until the platform's snapshot is taken, and the
// controller then writes the suspended phase.
func (s *Supervisor) RequestEviction() {
	s.mu.Lock()
	s.evicting = true
	s.mu.Unlock()
	s.heartbeatNow()
}

// ClearEviction drops a request the controller already acted on. A snapshot
// captured during eviction restores the bit, so a resume clears it before the
// agent is marked running again.
func (s *Supervisor) ClearEviction() {
	s.mu.Lock()
	s.evicting = false
	s.mu.Unlock()
}

func (s *Supervisor) handleClearEviction(w http.ResponseWriter, _ *http.Request) {
	s.ClearEviction()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Supervisor) snapshot(ctx context.Context) Snapshot {
	s.mu.Lock()
	snap := Snapshot{
		AgentID:           s.identity.Name,
		SessionID:         s.sessionID,
		CostUSD:           s.cost,
		Activity:          s.activity,
		ActiveTools:       s.activeTools,
		WithTools:         s.withTools,
		Recovered:         s.recovered,
		OutboxPending:     s.outbox.Count(),
		InboxPending:      s.inboxPending(),
		EvictionRequested: s.evicting,
	}
	client := s.omp
	s.mu.Unlock()
	// Settlement is read from OMP, never assumed. A process that cannot be
	// asked is not settled: the controller must not mistake an unreadable
	// actor for an idle one and checkpoint it mid-turn.
	settled := false
	if client != nil {
		if ctx == nil {
			ctx = context.Background()
		}
		callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		state, err := client.GetState(callCtx)
		cancel()
		if err == nil {
			settled = state.IsSettled
		}
	}
	s.mu.Lock()
	s.settled = settled
	s.mu.Unlock()
	snap.Settled = settled
	snap.Suspendable = settled &&
		snap.InboxPending == 0 && snap.ActiveTools == 0 && snap.OutboxPending == 0 &&
		snap.Activity != domain.ActivityThinking && snap.Activity != domain.ActivityExecuting
	return snap
}

// refreshIdentity re-reads the projected actor files. A process resumed from a
// golden snapshot cached the golden actor's identity; the files are per actor.
func (s *Supervisor) refreshIdentity() {
	id, err := readIdentity(s.cfg.IdentityDir)
	if err != nil {
		return
	}
	s.mu.Lock()
	s.identity = id
	s.mu.Unlock()
}

// heartbeatNow reports immediately instead of waiting for the next tick.
func (s *Supervisor) heartbeatNow() {
	select {
	case s.heartbeatWake <- struct{}{}:
	default:
	}
}

func (s *Supervisor) heartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.heartbeatWake:
		case <-ticker.C:
			s.refreshCost(ctx)
			s.refreshIdentity()
			snap := s.snapshot(ctx)
			hb := Heartbeat{
				SessionID:     snap.SessionID,
				CostUSD:       snap.CostUSD,
				Activity:      snap.Activity,
				Settled:       snap.Settled,
				InboxPending:  snap.InboxPending,
				ActiveTools:   snap.ActiveTools,
				OutboxPending: snap.OutboxPending,
			}
			callCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
			if err := s.control.Heartbeat(callCtx, s.identity.Name, hb); err != nil {
				s.logf("heartbeat: %v", err)
			}
			cancel()
		}
	}
}

// startPromptLoop starts the single delivery loop. It runs on the process
// context, never on the /runs request that triggered it.
func (s *Supervisor) startPromptLoop() {
	s.promptLoopOnce.Do(func() {
		s.mu.Lock()
		ctx := s.lifecycleCtx
		s.mu.Unlock()
		if ctx == nil {
			ctx = context.Background()
		}
		go s.promptLoop(ctx)
	})
}

// promptLoop drains the durable inbox. It reads state instead of trusting a
// channel, so a restart or a failed delivery picks up where it stopped.
func (s *Supervisor) promptLoop(ctx context.Context) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		if ctx.Err() != nil {
			return
		}
		req, ok, err := s.nextPrompt()
		if err != nil {
			s.logf("inbox scan: %v", err)
		}
		if ok {
			if err := s.deliver(ctx, req); err != nil {
				s.logf("prompt %s: %v", req.ID, err)
				// The request stays unfinished; a failed turn is retried, never
				// dropped. The pause keeps a broken transport from hot-looping.
				if !sleepCtx(ctx, 2*time.Second) {
					return
				}
			}
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-s.promptWake:
		case <-ticker.C:
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// nextPrompt returns the oldest queue entry without a completion marker.
func (s *Supervisor) nextPrompt() (promptRequest, bool, error) {
	entries, err := os.ReadDir(filepath.Join(s.cfg.Root, "inbox"))
	if err != nil {
		return promptRequest{}, false, err
	}
	pending := make([]promptRequest, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		id := strings.TrimSuffix(e.Name(), ".json")
		if _, err := os.Stat(filepath.Join(s.cfg.Root, "sent", id+".done")); err == nil {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(s.cfg.Root, "inbox", e.Name()))
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return promptRequest{}, false, err
		}
		var req promptRequest
		if err := json.Unmarshal(raw, &req); err != nil || req.ID == "" || req.Message == "" {
			s.logf("inbox entry %s is unreadable: %v", e.Name(), err)
			continue
		}
		pending = append(pending, req)
	}
	if len(pending) == 0 {
		return promptRequest{}, false, nil
	}
	sort.Slice(pending, func(i, j int) bool {
		if !pending[i].CreatedAt.Equal(pending[j].CreatedAt) {
			return pending[i].CreatedAt.Before(pending[j].CreatedAt)
		}
		return pending[i].ID < pending[j].ID
	})
	return pending[0], true, nil
}

func (s *Supervisor) wakePromptLoop() {
	select {
	case s.promptWake <- struct{}{}:
	default:
	}
}

// deliver sends one prompt and records its completion. The request id is the
// dedupe key: a controller retry of the same id never reaches the model twice,
// and a turn that finished without its marker is replayed rather than dropped.
// A transport failure leaves the request unfinished for the next scan.
func (s *Supervisor) deliver(ctx context.Context, req promptRequest) error {
	started := filepath.Join(s.cfg.Root, "sent", req.ID)
	if err := writeJSONAtomic(started, map[string]string{"request_id": req.ID}); err != nil {
		s.logf("prompt marker: %v", err)
	}
	s.mu.Lock()
	client := s.omp
	session := s.sessionID
	s.mu.Unlock()
	if client == nil {
		return errors.New("no live omp process")
	}
	s.mu.Lock()
	if isSticky(s.activity) {
		s.activity = domain.ActivityThinking
	}
	s.mu.Unlock()
	turnCtx, cancel := context.WithTimeout(ctx, s.promptTimeout(req))
	defer cancel()
	turn, err := client.PromptAndWait(turnCtx, omprpc.PromptCommand{Message: req.Message}, s.promptTimeout(req))
	if err != nil {
		s.logf("prompt %s failed: %v", req.ID, err)
		s.emit("minion.prompt_failed", json.RawMessage(fmt.Sprintf(`{"request_id":%q,"error":%q}`, req.ID, err.Error())))
		return err
	}
	// Any terminal turn result completes the request, including an aborted or
	// errored one: the model saw the message, so replaying it would duplicate
	// work rather than recover it.
	if err := writeJSONAtomic(filepath.Join(s.cfg.Root, "sent", req.ID+".done"), map[string]string{"request_id": req.ID, "session_id": session}); err != nil {
		s.logf("prompt completion marker: %v", err)
	}
	status := ""
	if turn.Result != nil {
		status = string(turn.Result.Status)
	}
	s.emit("minion.prompt_result", json.RawMessage(fmt.Sprintf(`{"request_id":%q,"status":%q}`, req.ID, status)))
	switch status {
	case "aborted":
		s.refreshActivity()
	case "error":
		if turn.Result != nil && turn.Result.Error != nil && turn.Result.Error.Code != nil && *turn.Result.Error.Code == "cost_cap" {
			s.setActivity(domain.ActivityLimitsExceeded)
		} else {
			s.setActivity(domain.ActivityBlocked)
		}
	default:
		s.setActivity(domain.ActivityCompleted)
	}
	s.refreshCost(context.Background())
	return nil
}

func (s *Supervisor) promptTimeout(req promptRequest) time.Duration {
	s.mu.Lock()
	limit := s.run.MaxTimeSeconds
	s.mu.Unlock()
	if limit <= 0 || s.cfg.PromptTimeout > 0 {
		return s.cfg.PromptTimeout
	}
	return time.Duration(limit)*time.Second + 2*time.Minute
}

// enqueuePrompt persists the request in the durable inbox and wakes the loop.
// The inbox is the queue: no in-memory limit can reject a message the
// controller already recorded, and a retry of the same id is a no-op.
func (s *Supervisor) enqueuePrompt(req promptRequest) error {
	if req.CreatedAt.IsZero() {
		req.CreatedAt = s.cfg.Clock()
	}
	path := filepath.Join(s.cfg.Root, "inbox", req.ID+".json")
	if _, err := os.Stat(path); err != nil {
		if !os.IsNotExist(err) {
			return err
		}
		if err := writeJSONAtomic(path, req); err != nil {
			return err
		}
	}
	s.wakePromptLoop()
	return nil
}

// inboxPending counts queued requests that have no completion marker.
func (s *Supervisor) inboxPending() int {
	entries, err := os.ReadDir(filepath.Join(s.cfg.Root, "inbox"))
	if err != nil {
		return 0
	}
	n := 0
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		id := strings.TrimSuffix(e.Name(), ".json")
		if _, err := os.Stat(filepath.Join(s.cfg.Root, "sent", id+".done")); err != nil {
			n++
		}
	}
	return n
}

func (s *Supervisor) base() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.baseSHA
}

func (s *Supervisor) setActivity(a string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if isSticky(s.activity) && !isSticky(a) && a != domain.ActivityIdle {
		return
	}
	s.activity = a
}

// setSettled records the last settlement OMP reported. The snapshot asks OMP
// again, so this is the fallback for a client that has stopped answering.
func (s *Supervisor) setSettled(settled bool) {
	s.mu.Lock()
	s.settled = settled
	s.mu.Unlock()
}

func (s *Supervisor) refreshActivity() {
	s.mu.Lock()
	sticky := isSticky(s.activity)
	s.mu.Unlock()
	if !sticky {
		s.setActivity(domain.ActivityIdle)
	}
}

func isSticky(a string) bool {
	return a == domain.ActivityBlocked || a == domain.ActivityCompleted || a == domain.ActivityLimitsExceeded
}

func (s *Supervisor) refreshCost(ctx context.Context) {
	s.mu.Lock()
	client := s.omp
	s.mu.Unlock()
	if client == nil {
		return
	}
	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	stats, err := client.GetSessionStats(callCtx)
	if err != nil {
		return
	}
	s.mu.Lock()
	s.cost = stats.Cost
	s.mu.Unlock()
}

func (s *Supervisor) closeOMP() {
	s.mu.Lock()
	client := s.omp
	s.omp = nil
	s.mu.Unlock()
	if client != nil {
		_ = client.Close()
	}
}

func (s *Supervisor) logf(format string, args ...any) {
	log.Printf("minion actor %s: "+format, append([]any{s.identity.Name}, args...)...)
}

var errNoRun = errors.New("actor has no run yet")

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

func truncateText(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

func frameContext() context.Context { return context.Background() }

// outbox is a directory of durable event files. A file exists until the
// controller acknowledges its event, so a crash replays rather than loses.
type outbox struct {
	dir  string
	mu   sync.Mutex
	wake chan struct{}
}

func newOutbox(dir string) (*outbox, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &outbox{dir: dir, wake: make(chan struct{}, 1)}, nil
}

func (o *outbox) Put(ev domain.Event) error {
	b, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	name := ev.EventUID + ".json"
	tmp := filepath.Join(o.dir, name+".tmp")
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(o.dir, name)); err != nil {
		return err
	}
	select {
	case o.wake <- struct{}{}:
	default:
	}
	return nil
}

func (o *outbox) names() ([]string, error) {
	entries, err := os.ReadDir(o.dir)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		names = append(names, e.Name())
	}
	sort.Strings(names)
	return names, nil
}

func (o *outbox) Count() int {
	names, err := o.names()
	if err != nil {
		return 0
	}
	return len(names)
}

func (o *outbox) batch(maxCount, maxBytes int) ([]domain.Event, []string, error) {
	names, err := o.names()
	if err != nil {
		return nil, nil, err
	}
	var (
		events []domain.Event
		files  []string
		bytes  int
	)
	for _, name := range names {
		if len(events) >= maxCount {
			break
		}
		raw, err := os.ReadFile(filepath.Join(o.dir, name))
		if err != nil {
			return nil, nil, err
		}
		if bytes+len(raw) > maxBytes && len(events) > 0 {
			break
		}
		var ev domain.Event
		if err := json.Unmarshal(raw, &ev); err != nil {
			// A corrupt file must not block the queue; drop it.
			_ = os.Remove(filepath.Join(o.dir, name))
			continue
		}
		events = append(events, ev)
		files = append(files, name)
		bytes += len(raw)
	}
	return events, files, nil
}

func (o *outbox) remove(names []string) {
	for _, name := range names {
		_ = os.Remove(filepath.Join(o.dir, name))
	}
}

func (o *outbox) pump(ctx context.Context, s *Supervisor) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-o.wake:
		case <-ticker.C:
		}
		o.flush(ctx, s)
	}
}

func (o *outbox) flush(ctx context.Context, s *Supervisor) {
	for {
		events, files, err := o.batch(100, 256<<10)
		if err != nil {
			s.logf("outbox: %v", err)
			return
		}
		if len(events) == 0 {
			return
		}
		pushCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err = s.control.PushEvents(pushCtx, s.identity.Name, events)
		cancel()
		if err != nil {
			s.logf("outbox push: %v", err)
			return
		}
		o.remove(files)
	}
}

// FlushOutbox pushes everything now; the controller uses it before suspending.
func (s *Supervisor) FlushOutbox(ctx context.Context) error {
	for {
		events, files, err := s.outbox.batch(100, 256<<10)
		if err != nil {
			return err
		}
		if len(events) == 0 {
			return nil
		}
		if err := s.control.PushEvents(ctx, s.identity.Name, events); err != nil {
			return err
		}
		s.outbox.remove(files)
	}
}

// unused guards keep the compiler honest when the launch path changes.
