package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/oklog/ulid/v2"

	"github.com/west-david/minion/internal/ate"
	"github.com/west-david/minion/internal/domain"
	"github.com/west-david/minion/internal/forge"
	"github.com/west-david/minion/internal/registry"
	"github.com/west-david/minion/internal/store"
)

// Config wires the controller's dependencies.
type Config struct {
	Store          *store.Store
	Forge          forge.Forge
	Registry       *registry.Manager
	Runtime        ate.Runtime
	Verifier       ate.Verifier
	ArtifactDir    string
	RegistryRepo   string
	RegistryBranch string
	// UserConfigPath is the operator's file on the state volume. The API reads
	// and writes it, so a setting survives every redeploy.
	UserConfigPath string
	Model          string
	Now            func() time.Time
	NewID          func(prefix string) string
	Log            *log.Logger
	// ModelForRole returns the model a role runs, falling back to the default.
	ModelForRole func(role string) string
}

// Service is the controller's business logic: every state change and every
// actor prompt goes through it.
type Service struct {
	cfg Config

	notifyMu sync.Mutex
	notify   map[string]*time.Timer

	// retryAfter holds the earliest time an agent may be re-provisioned after
	// the scheduler reported no worker capacity.
	retryMu    sync.Mutex
	retryAfter map[string]time.Time

	// gateWake rate-limits the "gates hold" nudge to a root coordinator.
	gateMu   sync.Mutex
	gateWake map[string]time.Time
}

// NewService validates the wiring and returns the service.
func NewService(cfg Config) (*Service, error) {
	if cfg.Store == nil || cfg.Forge == nil || cfg.Runtime == nil || cfg.Verifier == nil {
		return nil, errors.New("controller: store, forge, runtime and verifier are required")
	}
	if cfg.ArtifactDir == "" {
		return nil, errors.New("controller: artifact dir is required")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.NewID == nil {
		cfg.NewID = func(prefix string) string {
			return prefix + "-" + strings.ToLower(ulid.Make().String())
		}
	}
	if cfg.Log == nil {
		cfg.Log = log.Default()
	}
	if cfg.RegistryBranch == "" {
		cfg.RegistryBranch = "main"
	}
	if err := os.MkdirAll(cfg.ArtifactDir, 0o755); err != nil {
		return nil, err
	}
	return &Service{
		cfg: cfg, notify: map[string]*time.Timer{},
		retryAfter: map[string]time.Time{}, gateWake: map[string]time.Time{},
	}, nil
}

// wakeGate allows one "gates hold" nudge per intent per interval.
func (s *Service) wakeGate(intentID string, every time.Duration) bool {
	s.gateMu.Lock()
	defer s.gateMu.Unlock()
	if at, ok := s.gateWake[intentID]; ok && time.Since(at) < every {
		return false
	}
	s.gateWake[intentID] = time.Now()
	return true
}

// allow reports whether a rate-limited signal for key may fire now.
func (s *Service) allow(key string, every time.Duration) bool {
	s.gateMu.Lock()
	defer s.gateMu.Unlock()
	if at, ok := s.gateWake[key]; ok && time.Since(at) < every {
		return false
	}
	s.gateWake[key] = time.Now()
	return true
}

// capacityBackoff is how long to wait after a scheduler refusal.
const capacityBackoff = 5 * time.Second

func (s *Service) blockedByCapacity(agentID string) bool {
	s.retryMu.Lock()
	defer s.retryMu.Unlock()
	at, ok := s.retryAfter[agentID]
	return ok && time.Now().Before(at)
}

func (s *Service) noteCapacity(agentID string) {
	s.retryMu.Lock()
	defer s.retryMu.Unlock()
	s.retryAfter[agentID] = time.Now().Add(capacityBackoff)
}

func (s *Service) clearCapacity(agentID string) {
	s.retryMu.Lock()
	defer s.retryMu.Unlock()
	delete(s.retryAfter, agentID)
}

// Store exposes the store for read-only HTTP handlers.
func (s *Service) Store() *store.Store { return s.cfg.Store }

// Registry exposes the registry for the UI.
func (s *Service) Registry() *registry.Manager { return s.cfg.Registry }

func (s *Service) now() time.Time { return s.cfg.Now().UTC() }

func (s *Service) logf(format string, args ...any) {
	s.cfg.Log.Printf("minion controller: "+format, args...)
}

// event builds and stores one event in its own transaction.
func (s *Service) event(ctx context.Context, intentID, agentID, typ, quality string, payload any) error {
	raw := json.RawMessage(`{}`)
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		raw = json.RawMessage(b)
	}
	_, err := s.cfg.Store.AppendEvents(ctx, []domain.Event{{
		EventUID:      ulid.Make().String(),
		IntentID:      intentID,
		AgentID:       agentID,
		Type:          typ,
		SourceQuality: quality,
		Payload:       raw,
		CreatedAt:     s.now(),
	}})
	return err
}

// Submit creates an intent and its root coordinator.
func (s *Service) Submit(ctx context.Context, spec domain.IntentSpec) (domain.Intent, error) {
	if err := spec.Validate(); err != nil {
		return domain.Intent{}, err
	}
	if err := spec.Limits.Validate(s.now()); err != nil {
		return domain.Intent{}, err
	}
	if spec.Distill && s.cfg.RegistryRepo == "" {
		return domain.Intent{}, errors.New("distill requires a configured registry repository")
	}
	slug := store.NormalizeName(spec.Objective)
	if len(slug) > 32 {
		slug = strings.Trim(slug[:32], "-")
	}
	if slug == "" {
		slug = "intent"
	}
	intentID := s.cfg.NewID("in")
	rootID := s.cfg.NewID("ag")
	spec.ID = intentID
	root := domain.Agent{
		ID:        rootID,
		IntentID:  intentID,
		Depth:     0,
		Role:      domain.RoleCoordinator,
		Template:  domain.RoleCoordinator,
		Phase:     domain.AgentPending,
		Activity:  domain.ActivityOffline,
		Branch:    "minion/" + slug + "/" + rootID,
		Objective: spec.Objective,
	}
	ev := domain.Event{
		EventUID:      ulid.Make().String(),
		IntentID:      intentID,
		AgentID:       rootID,
		Type:          "intent_created",
		SourceQuality: domain.SourceSystem,
		Payload: mustJSON(map[string]any{
			"objective":   spec.Objective,
			"repo":        spec.Repo,
			"base_branch": spec.BaseBranch,
			"acceptance":  spec.Acceptance,
			"limits":      spec.Limits,
			"distill":     spec.Distill,
		}),
		CreatedAt: s.now(),
	}
	if err := s.cfg.Store.CreateIntent(ctx, spec, root, []domain.Event{ev}); err != nil {
		return domain.Intent{}, err
	}
	return s.cfg.Store.GetIntent(ctx, intentID)
}

func mustJSON(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		return json.RawMessage(`{}`)
	}
	return b
}

// ---------------------------------------------------------------- steering

// Steer queues a message for an agent. The request id makes a controller retry
// a no-op.
func (s *Service) Steer(ctx context.Context, agentID, message string) (string, error) {
	agent, err := s.cfg.Store.GetAgent(ctx, agentID)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(message) == "" {
		return "", errors.New("message is required")
	}
	requestID := s.cfg.NewID("msg")
	created, err := s.cfg.Store.EnqueuePrompt(ctx, agentID, requestID, message)
	if err != nil {
		return "", err
	}
	if created {
		if err := s.event(ctx, agent.IntentID, agentID, "agent_steered", domain.SourceSystem, map[string]any{"request_id": requestID, "message": message}); err != nil {
			return "", err // the prompt is queued; surface the log failure
		}
	}
	s.onActivityChange(ctx, agentID, domain.ActivityThinking)
	return requestID, nil
}

// ---------------------------------------------------------------- lifecycle

// SuspendAgent checkpoints an idle actor. It refuses while work is live so a
// suspend never races a running turn.
func (s *Service) SuspendAgent(ctx context.Context, agentID string) error {
	agent, err := s.cfg.Store.GetAgent(ctx, agentID)
	if err != nil {
		return err
	}
	switch agent.Phase {
	case domain.AgentDeleted:
		return errors.New("agent is deleted")
	case domain.AgentSuspended:
		return nil
	}
	snap, err := s.actorState(ctx, agentID)
	if err != nil {
		return err
	}
	if !snap.Suspendable {
		return fmt.Errorf("actor is not idle: settled=%v inbox=%d tools=%d outbox=%d", snap.Settled, snap.InboxPending, snap.ActiveTools, snap.OutboxPending)
	}
	if err := s.suspendRuntime(ctx, agentID); err != nil {
		return err
	}
	if err := s.cfg.Store.SetAgentPhase(ctx, agentID, domain.AgentSuspended); err != nil {
		return err
	}
	if err := s.cfg.Store.SetAgentActivity(ctx, agentID, domain.ActivityOffline); err != nil {
		return err
	}
	return s.event(ctx, agent.IntentID, agentID, "agent_suspended", domain.SourceSystem, map[string]any{"session_id": snap.SessionID})
}

// ResumeAgent wakes an actor. ATE owns the actor's state, so the platform call
// comes before any stored phase: a resume that fails leaves the controller's
// view of the actor exactly as it was.
func (s *Service) ResumeAgent(ctx context.Context, agentID string) error {
	agent, err := s.cfg.Store.GetAgent(ctx, agentID)
	if err != nil {
		return err
	}
	if agent.Phase == domain.AgentCrashed {
		// A crashed actor's snapshot is not the one the controller believes it
		// has. The reconciler reverts it; waking it here would resume from the
		// wrong state.
		return fmt.Errorf("%w: agent %s crashed; the reconciler reverts it before resuming", store.ErrConflict, agentID)
	}
	resumeCtx, cancel := context.WithTimeout(ctx, resumeBudget)
	err = s.cfg.Runtime.Resume(resumeCtx, agentID)
	cancel()
	if err != nil {
		return err
	}
	// A snapshot captured during an eviction restores the actor's eviction bit,
	// so it is cleared before the actor is running again: otherwise the next
	// reconcile would suspend the actor it just woke.
	if err := s.clearEviction(ctx, agentID); err != nil {
		return err
	}
	if err := s.cfg.Store.SetAgentPhase(ctx, agentID, domain.AgentRunning); err != nil {
		return err
	}
	return s.event(ctx, agent.IntentID, agentID, "agent_resumed", domain.SourceSystem, nil)
}

// suspendRuntime checkpoints an actor synchronously, with the budget a durable
// snapshot needs rather than the reconcile tick's.
func (s *Service) suspendRuntime(ctx context.Context, agentID string) error {
	callCtx, cancel := context.WithTimeout(ctx, suspendBudget)
	defer cancel()
	return s.cfg.Runtime.Suspend(callCtx, agentID)
}

// clearEviction drops the actor's eviction request. The actor keeps serving
// through an eviction, so the request outlives the suspend that consumed it.
func (s *Service) clearEviction(ctx context.Context, agentID string) error {
	callCtx, cancel := context.WithTimeout(ctx, stateBudget)
	defer cancel()
	code, body, err := s.actorPost(callCtx, agentID, "/actor/v1/eviction/clear", map[string]any{})
	if err != nil {
		return err
	}
	if code/100 != 2 {
		return fmt.Errorf("clear eviction %s: %s: %s", agentID, http.StatusText(code), truncate(string(body), 256))
	}
	return nil
}

// Cancel stops every actor and marks the intent cancelled.
func (s *Service) Cancel(ctx context.Context, intentID string) error {
	in, err := s.cfg.Store.GetIntent(ctx, intentID)
	if err != nil {
		return err
	}
	agents, err := s.cfg.Store.AgentsByIntent(ctx, intentID)
	if err != nil {
		return err
	}
	var errs []error
	for _, a := range agents {
		if a.Phase == domain.AgentDeleted {
			continue
		}
		if err := s.stopActor(ctx, a); err != nil {
			errs = append(errs, err)
		}
	}
	if err := s.cfg.Store.SetIntentPhase(ctx, intentID, domain.IntentCancelled, "cancelled by a human"); err != nil {
		return err
	}
	if err := s.event(ctx, intentID, "", "intent_cancelled", domain.SourceSystem, map[string]any{"previous_phase": in.Phase}); err != nil {
		return err
	}
	return errors.Join(errs...)
}

// stopActor brings one actor to rest for a terminal intent. ATE owns the
// lifecycle, so the state it reports decides what to do: an abort only on a
// running actor, a suspend only where the platform can take a snapshot, and no
// stored suspension for an actor the platform has already lost.
func (s *Service) stopActor(ctx context.Context, a domain.Agent) error {
	if a.ActorUID == "" {
		// No actor was ever created, so there is nothing to stop.
		return s.cfg.Store.SetAgentPhase(ctx, a.ID, domain.AgentSuspended)
	}
	stateCtx, cancel := context.WithTimeout(ctx, stateBudget)
	state, err := s.cfg.Runtime.State(stateCtx, a.ID)
	cancel()
	if err != nil {
		return fmt.Errorf("state %s: %w", a.ID, err)
	}
	var errs []error
	if state == ate.StateRunning {
		if err := s.abortActor(ctx, a.ID); err != nil {
			errs = append(errs, err)
		}
	}
	switch state {
	case ate.StateRunning, ate.StateSuspending, ate.StateSuspended:
		if err := s.suspendRuntime(ctx, a.ID); err != nil {
			return errors.Join(append(errs, fmt.Errorf("suspend %s: %w", a.ID, err))...)
		}
		if err := s.cfg.Store.SetAgentPhase(ctx, a.ID, domain.AgentSuspended); err != nil {
			errs = append(errs, err)
		}
	case ate.StateCrashed:
		// A crashed actor has nothing to abort or suspend; the reconciler
		// reverts it. Recording a suspension here would claim a checkpoint the
		// platform never took.
		if a.Phase != domain.AgentCrashed {
			if err := s.cfg.Store.SetAgentPhase(ctx, a.ID, domain.AgentCrashed); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// Fail ends an intent on a hard limit.
func (s *Service) Fail(ctx context.Context, in domain.Intent, reason string) error {
	agents, err := s.cfg.Store.AgentsByIntent(ctx, in.ID)
	if err != nil {
		return err
	}
	for _, a := range agents {
		if a.Phase == domain.AgentDeleted {
			continue
		}
		if err := s.stopActor(ctx, a); err != nil {
			s.logf("stop %s: %v", a.ID, err)
		}
	}
	if err := s.cfg.Store.SetIntentPhase(ctx, in.ID, domain.IntentFailed, reason); err != nil {
		return err
	}
	return s.event(ctx, in.ID, "", "intent_failed", domain.SourceSystem, map[string]any{"reason": reason})
}

// Resolve answers an intervention and passes the answer to the asking agent.
func (s *Service) Resolve(ctx context.Context, intentID, interventionID, answer string) error {
	iv, err := s.cfg.Store.GetIntervention(ctx, interventionID)
	if err != nil {
		return err
	}
	if iv.IntentID != intentID {
		return errors.New("intervention belongs to another intent")
	}
	if strings.TrimSpace(answer) == "" {
		return errors.New("answer is required")
	}
	if err := s.cfg.Store.ResolveIntervention(ctx, interventionID, answer); err != nil {
		return err
	}
	if err := s.event(ctx, intentID, iv.AgentID, "intervention_resolved", domain.SourceSystem, map[string]any{
		"intervention_id": interventionID,
		"answer":          answer,
	}); err != nil {
		return err
	}
	if iv.AgentID != "" {
		if _, err := s.Steer(ctx, iv.AgentID, "Human answer to your question \""+iv.Question+"\":\n\n"+answer); err != nil {
			return err
		}
	}
	return nil
}

// ---------------------------------------------------------------- host tools

// ToolError is a structured refusal returned to a host tool.
type ToolError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e ToolError) Error() string { return e.Message }

// Spawn creates a child coder. The store's single transaction enforces depth,
// count, cost and lineage; a retried tool call returns the existing child.
func (s *Service) Spawn(ctx context.Context, callerID string, p SpawnPayload) (json.RawMessage, error) {
	parent, err := s.cfg.Store.GetAgent(ctx, callerID)
	if err != nil {
		return nil, err
	}
	in, err := s.cfg.Store.GetIntent(ctx, parent.IntentID)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(p.Objective) == "" || len(p.Acceptance) == 0 {
		return nil, ToolError{Code: "invalid_request", Message: "objective and at least one acceptance criterion are required"}
	}
	childID := s.cfg.NewID("ag")
	slug := store.NormalizeName(in.Objective)
	if len(slug) > 32 {
		slug = strings.Trim(slug[:32], "-")
	}
	branch := "minion/" + slug + "/" + childID
	toolCallID := p.ToolCallID
	if toolCallID == "" {
		toolCallID = s.cfg.NewID("call")
	}
	out, err := s.cfg.Store.AdmitSpawn(ctx, store.SpawnInput{
		IntentID:      in.ID,
		ParentAgentID: callerID,
		ToolCallID:    toolCallID,
		ChildID:       childID,
		Role:          domain.RoleCoder,
		Template:      domain.RoleCoder,
		Branch:        branch,
		Objective:     p.Objective,
		Limits:        in.Limits,
		Now:           s.now(),
		Events: []domain.Event{{
			EventUID:      ulid.Make().String(),
			IntentID:      in.ID,
			AgentID:       childID,
			Type:          "agent_spawned",
			SourceQuality: domain.SourceSystem,
			Payload: mustJSON(map[string]any{
				"parent_agent_id": callerID,
				"role":            domain.RoleCoder,
				"objective":       p.Objective,
				"acceptance":      p.Acceptance,
			}),
			CreatedAt: s.now(),
		}},
	})
	if err != nil {
		var perr *store.PolicyError
		var berr *store.BudgetError
		switch {
		case errors.As(err, &perr):
			_ = s.event(ctx, in.ID, callerID, "policy_decided", domain.SourceSystem, map[string]any{
				"tool": "spawn_agent", "decision": "denied", "code": perr.Code, "reason": perr.Reason,
			})
			return nil, ToolError{Code: perr.Code, Message: perr.Reason}
		case errors.As(err, &berr):
			_ = s.event(ctx, in.ID, callerID, "policy_decided", domain.SourceSystem, map[string]any{
				"tool": "spawn_agent", "decision": "denied", "code": berr.Code, "reason": berr.Reason,
			})
			return nil, ToolError{Code: berr.Code, Message: berr.Reason}
		default:
			return nil, err
		}
	}
	cost, _ := s.cfg.Store.TreeCost(ctx, in.ID)
	return json.RawMessage(mustJSON(map[string]any{
		"agent_id":             out.Child.ID,
		"role":                 out.Child.Role,
		"depth":                out.Child.Depth,
		"branch":               out.Child.Branch,
		"created":              out.Created,
		"remaining_budget_usd": in.Limits.MaxCostUSD - cost,
	})), nil
}

// SpawnPayload is the spawn_agent arguments plus the tool call id the
// controller uses for idempotency.
type SpawnPayload struct {
	Objective  string   `json:"objective"`
	Acceptance []string `json:"acceptance"`
	ToolCallID string   `json:"tool_call_id"`
}

// PublishResultPayload is publish_result's arguments.
type PublishResultPayload struct {
	Summary        string          `json:"summary"`
	Title          string          `json:"title"`
	HeadSHA        string          `json:"head_sha"`
	Evidence       json.RawMessage `json:"evidence"`
	BundleArtifact string          `json:"bundle_artifact"`
}

// PublishResult turns a verified coder head into a draft pull request and
// asks for an independent review at that exact SHA.
func (s *Service) PublishResult(ctx context.Context, callerID string, p PublishResultPayload) (json.RawMessage, error) {
	coder, err := s.cfg.Store.GetAgent(ctx, callerID)
	if err != nil {
		return nil, err
	}
	if coder.Role != domain.RoleCoder {
		return nil, ToolError{Code: "role_not_allowed", Message: "only a coder may publish a result"}
	}
	if p.HeadSHA == "" {
		return nil, ToolError{Code: "invalid_request", Message: "head_sha is required"}
	}
	in, err := s.cfg.Store.GetIntent(ctx, coder.IntentID)
	if err != nil {
		return nil, err
	}
	if coder.HeadSHA == p.HeadSHA && coder.PRURL != "" {
		return json.RawMessage(mustJSON(map[string]any{"pr_url": coder.PRURL, "head_sha": p.HeadSHA, "duplicate": true})), nil
	}
	bundle, err := s.artifactContent(ctx, callerID, p.BundleArtifact)
	if err != nil {
		return nil, err
	}
	title := prTitle(p.Title)
	if title == "" {
		title = intentTitle(coder.Objective)
	}
	body := buildPRBody(p.Summary, p.Evidence, coder)
	pr, err := s.cfg.Forge.PublishDraft(ctx, forge.PublishInput{
		Repo:            in.Repo,
		BaseBranch:      in.BaseBranch,
		Branch:          coder.Branch,
		Bundle:          bundle,
		ExpectedBaseSHA: coder.BaseSHA,
		ExpectedHeadSHA: p.HeadSHA,
		Title:           title,
		Body:            body,
	})
	if err != nil {
		_ = s.event(ctx, in.ID, coder.ID, "publish_rejected", domain.SourceSystem, map[string]any{"head_sha": p.HeadSHA, "error": err.Error()})
		return nil, err
	}
	if err := s.cfg.Store.SetAgentHead(ctx, coder.ID, pr.HeadSHA, pr.URL); err != nil {
		return nil, err
	}
	if err := s.cfg.Store.PutResult(ctx, store.Result{
		ID:       "res-" + coder.ID,
		IntentID: in.ID,
		AgentID:  coder.ID,
		Summary:  p.Summary,
		Title:    title,
		HeadSHA:  pr.HeadSHA,
		Evidence: string(orEmptyJSON(p.Evidence)),
	}); err != nil {
		return nil, err
	}
	if err := s.event(ctx, in.ID, coder.ID, "result_published", domain.SourceAttested, map[string]any{
		"pr_url": pr.URL, "pr_number": pr.Number, "draft": pr.Draft, "head_sha": pr.HeadSHA, "title": title,
	}); err != nil {
		return nil, err
	}
	round, err := s.cfg.Store.BumpReviewRound(ctx, coder.ID)
	if err != nil {
		return nil, err
	}
	reviewerID, err := s.ensureReviewer(ctx, in, coder, pr.HeadSHA)
	if err != nil {
		// The draft PR exists; a review that cannot be admitted is a human
		// decision, not a failed publish.
		s.logf("reviewer for %s@%s: %v", coder.ID, shortSHA(pr.HeadSHA), err)
		if id := s.openReviewBlockedIntervention(ctx, in, coder, err); id != "" {
			reviewerID = ""
		}
	} else {
		s.scheduleParentUpdate(coder.IntentID, deref(coder.ParentAgentID), "result_published")
	}
	return json.RawMessage(mustJSON(map[string]any{
		"pr_url": pr.URL, "pr_number": pr.Number, "draft": pr.Draft,
		"head_sha": pr.HeadSHA, "review_round": round, "reviewer_agent_id": reviewerID,
	})), nil
}

// Republish retries a coder's publish with its retained result bundle. It
// exists for failures outside the agent's control: a forge rule, a credential
// rotation, or a controller-side publish fault, where re-running the agent
// would only burn budget to reach the same wall.
func (s *Service) Republish(ctx context.Context, agentID, headSHA, bundleArtifact string) (json.RawMessage, error) {
	coder, err := s.cfg.Store.GetAgent(ctx, agentID)
	if err != nil {
		return nil, err
	}
	if coder.Role != domain.RoleCoder {
		return nil, ToolError{Code: "role_not_allowed", Message: "only a coder has a result to republish"}
	}
	in, err := s.cfg.Store.GetIntent(ctx, coder.IntentID)
	if err != nil {
		return nil, err
	}
	if bundleArtifact == "" {
		arts, err := s.cfg.Store.ArtifactsByIntent(ctx, in.ID)
		if err != nil {
			return nil, err
		}
		for _, a := range arts {
			if a.AgentID == coder.ID && a.Kind == "result" {
				bundleArtifact = a.ID
			}
		}
		if bundleArtifact == "" {
			return nil, ToolError{Code: "invalid_request", Message: "no retained result bundle for this coder"}
		}
	}
	summary := "Republished: the earlier publish attempt failed on the controller's side, not in the change."
	if results, err := s.cfg.Store.Results(ctx, in.ID); err == nil {
		for _, r := range results {
			if r.AgentID == coder.ID && r.Summary != "" {
				summary = r.Summary
			}
		}
	}
	if headSHA == "" {
		headSHA = coder.HeadSHA
	}
	return s.PublishResult(ctx, coder.ID, PublishResultPayload{
		Summary:        summary,
		HeadSHA:        headSHA,
		BundleArtifact: bundleArtifact,
	})
}

// intentTitle turns an objective into a pull-request title: its first line,
// stripped of markdown heading marks. The objective body is context, not a name.
func intentTitle(objective string) string {
	for _, line := range strings.Split(objective, "\n") {
		line = strings.TrimSpace(strings.TrimLeft(strings.TrimSpace(line), "#"))
		if line != "" {
			return prTitle(line)
		}
	}
	return ""
}

// prTitle keeps a pull-request title within GitHub's 256-character limit. A
// long objective is a fine summary but never a valid title.
func prTitle(s string) string {
	s = strings.TrimSpace(s)
	const limit = 250
	if len([]rune(s)) <= limit {
		return s
	}
	r := []rune(s)[:limit-1]
	return strings.TrimSpace(string(r)) + "…"
}

func orEmptyJSON(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return json.RawMessage(`{}`)
	}
	return raw
}

func buildPRBody(summary string, evidence json.RawMessage, coder domain.Agent) string {
	var sb strings.Builder
	sb.WriteString(summary)
	sb.WriteString("\n\nAgent: `" + coder.ID + "`\n")
	sb.WriteString("Branch: `" + coder.Branch + "`\n")
	if len(evidence) > 0 && string(evidence) != "{}" {
		sb.WriteString("\nEvidence (self-reported by the agent):\n\n```json\n")
		sb.WriteString(string(evidence))
		sb.WriteString("\n```\n")
	}
	sb.WriteString("\nDraft; a human reviews and merges.\n")
	return sb.String()
}

func (s *Service) ensureReviewer(ctx context.Context, in domain.Intent, coder domain.Agent, head string) (string, error) {
	parentID := coder.ID
	if coder.ParentAgentID != nil {
		parentID = *coder.ParentAgentID
	}
	reviewerID := s.cfg.NewID("ag")
	slug := store.NormalizeName(in.Objective)
	if len(slug) > 32 {
		slug = strings.Trim(slug[:32], "-")
	}
	out, err := s.cfg.Store.AdmitSpawn(ctx, store.SpawnInput{
		IntentID:      in.ID,
		ParentAgentID: parentID,
		ToolCallID:    "review:" + coder.ID + "@" + head,
		ChildID:       reviewerID,
		ReviewOf:      &coder.ID,
		Role:          domain.RoleReviewer,
		Template:      domain.RoleReviewer,
		Branch:        "minion/" + slug + "/" + reviewerID,
		Objective:     "Review " + coder.ID + " at head " + head + " against the intent's acceptance criteria.",
		Limits:        in.Limits,
		Now:           s.now(),
		Events: []domain.Event{{
			EventUID:      ulid.Make().String(),
			IntentID:      in.ID,
			AgentID:       reviewerID,
			Type:          "review_requested",
			SourceQuality: domain.SourceSystem,
			Payload:       mustJSON(map[string]any{"coder_agent_id": coder.ID, "head_sha": head, "review_round": coder.ReviewRound}),
			CreatedAt:     s.now(),
		}},
	})
	if err != nil {
		var perr *store.PolicyError
		var berr *store.BudgetError
		if errors.As(err, &perr) || errors.As(err, &berr) {
			_ = s.event(ctx, in.ID, reviewerID, "policy_decided", domain.SourceSystem, map[string]any{
				"tool": "review", "decision": "denied", "code": "review_budget", "reason": err.Error(),
			})
			return "", err
		}
		return "", err
	}
	if !out.Created {
		return out.Child.ID, nil
	}
	if err := s.cfg.Store.SetAgentHead(ctx, out.Child.ID, head, ""); err != nil {
		return "", err
	}
	return out.Child.ID, nil
}

// SubmitReviewPayload is submit_review's arguments.
type SubmitReviewPayload struct {
	Verdict  string          `json:"verdict"`
	Summary  string          `json:"summary"`
	Findings json.RawMessage `json:"findings"`
	Evidence json.RawMessage `json:"evidence"`
	HeadSHA  string          `json:"head_sha"`
}

// SubmitReview records a verdict for one head. The head must match both the
// coder's current head and the reviewer's assignment.
func (s *Service) SubmitReview(ctx context.Context, callerID string, p SubmitReviewPayload) (json.RawMessage, error) {
	reviewer, err := s.cfg.Store.GetAgent(ctx, callerID)
	if err != nil {
		return nil, err
	}
	if reviewer.Role != domain.RoleReviewer || reviewer.ReviewOf == nil {
		return nil, ToolError{Code: "role_not_allowed", Message: "only an assigned reviewer may submit a review"}
	}
	if p.Verdict != VerdictApprove && p.Verdict != VerdictRequestChanges {
		return nil, ToolError{Code: "invalid_request", Message: "verdict must be approve or request_changes"}
	}
	coder, err := s.cfg.Store.GetAgent(ctx, *reviewer.ReviewOf)
	if err != nil {
		return nil, err
	}
	head := p.HeadSHA
	if head == "" {
		head = reviewer.HeadSHA
	}
	if head != reviewer.HeadSHA {
		return nil, ToolError{Code: "head_mismatch", Message: fmt.Sprintf("review was assigned for %s", shortSHA(reviewer.HeadSHA))}
	}
	if coder.HeadSHA != head {
		return nil, ToolError{Code: "head_mismatch", Message: fmt.Sprintf("coder head is %s", shortSHA(coder.HeadSHA))}
	}
	in, err := s.cfg.Store.GetIntent(ctx, coder.IntentID)
	if err != nil {
		return nil, err
	}
	if err := s.cfg.Store.PutReview(ctx, store.Review{
		CoderAgentID:  coder.ID,
		HeadSHA:       head,
		ReviewAgentID: reviewer.ID,
		Verdict:       p.Verdict,
		Summary:       p.Summary,
		Findings:      string(orEmptyJSON(p.Findings)),
		Evidence:      string(orEmptyJSON(p.Evidence)),
		CreatedAt:     s.now(),
	}); err != nil {
		return nil, err
	}
	if err := s.event(ctx, in.ID, reviewer.ID, "review_submitted", domain.SourceAttested, map[string]any{
		"coder_agent_id": coder.ID, "head_sha": head, "verdict": p.Verdict, "summary": p.Summary,
	}); err != nil {
		return nil, err
	}
	if p.Verdict == VerdictApprove {
		if gate, ok := s.cfg.Forge.(forge.ReviewGate); ok {
			if err := gate.MarkReviewed(ctx, in.Repo, head); err != nil {
				s.logf("mark reviewed %s@%s: %v", in.Repo, shortSHA(head), err)
			}
		}
		if err := s.RefreshChecks(ctx, in, coder); err != nil {
			s.logf("refresh checks after review: %v", err)
		}
	} else {
		msg := "Review requested changes at " + shortSHA(head) + ".\n\n" + p.Summary
		if len(p.Findings) > 0 {
			msg += "\n\nFindings:\n" + string(p.Findings)
		}
		if _, err := s.Steer(ctx, coder.ID, msg); err != nil {
			s.logf("steer coder after review: %v", err)
		}
	}
	if reviewer.ParentAgentID != nil {
		s.scheduleParentUpdate(in.ID, *reviewer.ParentAgentID, "review_submitted")
	}
	return json.RawMessage(mustJSON(map[string]any{
		"recorded": true, "verdict": p.Verdict, "head_sha": head,
	})), nil
}

// AskHuman opens an intervention and returns its id.
func (s *Service) AskHuman(ctx context.Context, callerID, question, contextText string) (json.RawMessage, error) {
	agent, err := s.cfg.Store.GetAgent(ctx, callerID)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(question) == "" {
		return nil, ToolError{Code: "invalid_request", Message: "question is required"}
	}
	id := s.cfg.NewID("iv")
	if err := s.cfg.Store.OpenIntervention(ctx, domain.Intervention{
		ID:        id,
		IntentID:  agent.IntentID,
		AgentID:   callerID,
		Question:  question,
		Context:   contextText,
		Status:    domain.InterventionOpen,
		CreatedAt: s.now(),
	}); err != nil {
		return nil, err
	}
	if err := s.event(ctx, agent.IntentID, callerID, "intervention_opened", domain.SourceSystem, map[string]any{
		"intervention_id": id, "question": question,
	}); err != nil {
		return nil, err
	}
	if err := s.cfg.Store.SetAgentActivity(ctx, callerID, domain.ActivityWaitingForInp); err != nil {
		return nil, err
	}
	return json.RawMessage(mustJSON(map[string]any{
		"intervention_id": id,
		"status":          "open",
		"note":            "a human resolves this; the answer arrives as a new message",
	})), nil
}

// CompleteIntent evaluates the gates and, on success, marks the intent ready.
func (s *Service) CompleteIntent(ctx context.Context, callerID, summary string) (json.RawMessage, error) {
	agent, err := s.cfg.Store.GetAgent(ctx, callerID)
	if err != nil {
		return nil, err
	}
	if agent.Role != domain.RoleCoordinator || agent.ParentAgentID != nil {
		return nil, ToolError{Code: "role_not_allowed", Message: "only the root coordinator may complete an intent"}
	}
	in, err := s.cfg.Store.GetIntent(ctx, agent.IntentID)
	if err != nil {
		return nil, err
	}
	gate, err := s.EvaluateCompletion(ctx, in)
	if err != nil {
		return nil, err
	}
	if !gate.Ready {
		if gate.NeedsChecksHelp {
			s.openChecksIntervention(ctx, in, agent.ID)
		}
		_ = s.event(ctx, in.ID, agent.ID, "policy_decided", domain.SourceSystem, map[string]any{
			"tool": "complete_intent", "decision": "denied", "missing": gate.Missing,
		})
		return nil, ToolError{Code: "gates_unmet", Message: "intent is not ready: " + strings.Join(gate.Missing, "; ")}
	}
	if err := s.cfg.Store.SetIntentPhase(ctx, in.ID, domain.IntentReady, summary); err != nil {
		return nil, err
	}
	if err := s.event(ctx, in.ID, agent.ID, "intent_ready", domain.SourceAttested, map[string]any{"summary": summary}); err != nil {
		return nil, err
	}
	if in.Distill && s.cfg.RegistryRepo != "" {
		if _, err := s.ensureDistiller(ctx, in); err != nil {
			s.logf("distiller: %v", err)
		}
	}
	return json.RawMessage(mustJSON(map[string]any{"ready": true, "intent_id": in.ID})), nil
}

func (s *Service) openReviewBlockedIntervention(ctx context.Context, in domain.Intent, coder domain.Agent, cause error) string {
	ivs, err := s.cfg.Store.Interventions(ctx, in.ID)
	if err == nil {
		for _, iv := range ivs {
			if iv.Status == domain.InterventionOpen && strings.HasPrefix(iv.Question, "review_blocked") {
				return ""
			}
		}
	}
	id := s.cfg.NewID("iv")
	if err := s.cfg.Store.OpenIntervention(ctx, domain.Intervention{
		ID:       id,
		IntentID: in.ID,
		AgentID:  coder.ID,
		Question: "review_blocked: " + coder.ID + " published " + shortSHA(coder.HeadSHA) + " but no reviewer could be admitted",
		Context:  "The controller keeps this head unpublished to review until a human resolves the budget or policy refusal: " + cause.Error(),
		Status:   domain.InterventionOpen,
	}); err != nil {
		s.logf("open review intervention: %v", err)
		return ""
	}
	_ = s.event(ctx, in.ID, coder.ID, "intervention_opened", domain.SourceSystem, map[string]any{
		"intervention_id": id, "question": "review_blocked",
	})
	return id
}

func (s *Service) openChecksIntervention(ctx context.Context, in domain.Intent, agentID string) {
	ivs, err := s.cfg.Store.Interventions(ctx, in.ID)
	if err == nil {
		for _, iv := range ivs {
			if iv.Status == domain.InterventionOpen && strings.HasPrefix(iv.Question, "checks_not_configured") {
				return
			}
		}
	}
	id := s.cfg.NewID("iv")
	if err := s.cfg.Store.OpenIntervention(ctx, domain.Intervention{
		ID:       id,
		IntentID: in.ID,
		AgentID:  agentID,
		Question: "checks_not_configured: " + in.Repo + " reported no checks for a published head",
		Context:  "Minion will not mark an intent ready without at least one green check. Configure CI for the repository, or resolve this to record that the repository intentionally has none.",
		Status:   domain.InterventionOpen,
	}); err != nil {
		s.logf("open checks intervention: %v", err)
		return
	}
	_ = s.event(ctx, in.ID, agentID, "intervention_opened", domain.SourceSystem, map[string]any{
		"intervention_id": id, "question": "checks_not_configured",
	})
}

// EvolutionPayload is publish_evolution's arguments.
type EvolutionPayload struct {
	Summary  string `json:"summary"`
	Title    string `json:"title"`
	HeadSHA  string `json:"head_sha"`
	Kind     string `json:"kind"`
	Name     string `json:"name"`
	Artifact string `json:"bundle_artifact"`
	BaseSHA  string `json:"base_sha"`
}

// PublishEvolution validates a distiller's change shape and opens a draft pull
// request against the registry repository.
func (s *Service) PublishEvolution(ctx context.Context, callerID string, p EvolutionPayload) (json.RawMessage, error) {
	agent, err := s.cfg.Store.GetAgent(ctx, callerID)
	if err != nil {
		return nil, err
	}
	if agent.Role != domain.RoleDistiller {
		return nil, ToolError{Code: "role_not_allowed", Message: "only a distiller may publish an evolution"}
	}
	if s.cfg.Registry == nil || s.cfg.RegistryRepo == "" {
		return nil, ToolError{Code: "registry_disabled", Message: "no registry repository is configured"}
	}
	in, err := s.cfg.Store.GetIntent(ctx, agent.IntentID)
	if err != nil {
		return nil, err
	}
	if p.Kind != "skill" && p.Kind != "template" {
		return nil, ToolError{Code: "invalid_request", Message: "kind must be skill or template"}
	}
	bundle, err := s.artifactContent(ctx, callerID, p.Artifact)
	if err != nil {
		return nil, err
	}
	// The proposal's paths are validated against the mirror, so the bundle
	// lands there first; nothing is published by ingesting it.
	head, err := s.cfg.Forge.Ingest(ctx, s.cfg.RegistryRepo, bundle, agent.BaseSHA)
	if err != nil {
		return nil, err
	}
	if head != p.HeadSHA {
		return nil, ToolError{Code: "head_mismatch", Message: fmt.Sprintf("bundle head is %s, not the published %s", shortSHA(head), shortSHA(p.HeadSHA))}
	}
	kind, err := s.cfg.Registry.ValidateProposal(ctx, agent.BaseSHA, head)
	if err != nil {
		_ = s.event(ctx, in.ID, callerID, "policy_decided", domain.SourceSystem, map[string]any{
			"tool": "publish_evolution", "decision": "denied", "reason": err.Error(),
		})
		return nil, ToolError{Code: "proposal_shape", Message: err.Error()}
	}
	if kind.Kind != p.Kind || kind.Name != p.Name {
		return nil, ToolError{Code: "proposal_shape", Message: fmt.Sprintf("the diff adds %s %q, not %s %q", kind.Kind, kind.Name, p.Kind, p.Name)}
	}
	title := strings.TrimSpace(p.Title)
	if title == "" {
		title = p.Kind + ": " + p.Name
	}
	body := p.Summary + "\n\nProposed by `" + agent.ID + "` from intent `" + in.ID + "`.\n\nA human merges this; nothing takes effect before then.\n"
	pr, err := s.cfg.Forge.PublishDraft(ctx, forge.PublishInput{
		Repo:            s.cfg.RegistryRepo,
		BaseBranch:      s.cfg.RegistryBranch,
		Branch:          agent.Branch,
		Bundle:          bundle,
		ExpectedBaseSHA: agent.BaseSHA,
		ExpectedHeadSHA: p.HeadSHA,
		Title:           title,
		Body:            body,
	})
	if err != nil {
		return nil, err
	}
	proposalID := s.cfg.NewID("prop")
	if err := s.cfg.Store.PutProposal(ctx, store.Proposal{
		ID:        proposalID,
		IntentID:  in.ID,
		AgentID:   callerID,
		Kind:      kind.Kind,
		Name:      kind.Name,
		Branch:    agent.Branch,
		PRURL:     pr.URL,
		HeadSHA:   pr.HeadSHA,
		Status:    "proposed",
		CreatedAt: s.now(),
	}); err != nil {
		return nil, err
	}
	if err := s.event(ctx, in.ID, callerID, "proposal_created", domain.SourceAttested, map[string]any{
		"proposal_id": proposalID, "kind": kind.Kind, "name": kind.Name, "pr_url": pr.URL, "head_sha": pr.HeadSHA,
	}); err != nil {
		return nil, err
	}
	return json.RawMessage(mustJSON(map[string]any{
		"proposal_id": proposalID, "pr_url": pr.URL, "kind": kind.Kind, "name": kind.Name,
	})), nil
}

// PromoteProposal is the only merge minion performs, and only on request: the
// fixture registry has no human merge surface.
func (s *Service) PromoteProposal(ctx context.Context, proposalID string) (json.RawMessage, error) {
	p, err := s.cfg.Store.GetProposal(ctx, proposalID)
	if err != nil {
		return nil, err
	}
	if p.Status == "promoted" {
		return json.RawMessage(mustJSON(map[string]any{"proposal_id": p.ID, "status": "promoted", "pr_url": p.PRURL})), nil
	}
	if s.cfg.Registry == nil {
		return nil, errors.New("no registry configured")
	}
	commit, err := s.cfg.Registry.Promote(ctx, p.Branch)
	if errors.Is(err, forge.ErrManualMerge) {
		return json.RawMessage(mustJSON(map[string]any{
			"proposal_id": p.ID, "status": "manual", "pr_url": p.PRURL,
			"note": "this forge merges by a human; the pull request is the promotion",
		})), nil
	}
	if err != nil {
		return nil, err
	}
	if err := s.cfg.Store.MarkProposalPromoted(ctx, p.ID); err != nil {
		return nil, err
	}
	if err := s.event(ctx, p.IntentID, p.AgentID, "proposal_promoted", domain.SourceAttested, map[string]any{
		"proposal_id": p.ID, "commit": commit, "kind": p.Kind, "name": p.Name,
	}); err != nil {
		return nil, err
	}
	return json.RawMessage(mustJSON(map[string]any{
		"proposal_id": p.ID, "status": "promoted", "registry_commit": commit,
	})), nil
}

// RegistryInfo reports the registry commit served to new agents and its files.
func (s *Service) RegistryInfo() (string, []string) {
	if s.cfg.Registry == nil {
		return "", nil
	}
	return s.cfg.Registry.Commit(), s.cfg.Registry.Files()
}

// WorkspaceState proxies the actor's own Git position and file listing. The
// read goes through the router, which resumes a suspended actor, so it is
// allowed only while the agent is running.
func (s *Service) WorkspaceState(ctx context.Context, agentID string) (json.RawMessage, error) {
	agent, err := s.cfg.Store.GetAgent(ctx, agentID)
	if err != nil {
		return nil, err
	}
	if agent.Phase != domain.AgentRunning {
		return nil, fmt.Errorf("%w: agent %s is %s; reading its workspace would wake it", store.ErrConflict, agentID, agent.Phase)
	}
	resp, err := s.cfg.Runtime.Invoke(ctx, agentID, ate.InvokeRequest{Method: http.MethodGet, Path: "/actor/v1/workspace"})
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("workspace %s: %s: %s", agentID, http.StatusText(resp.StatusCode), truncate(string(body), 256))
	}
	return json.RawMessage(body), nil
}

// ---------------------------------------------------------------- actors

func (s *Service) actorState(ctx context.Context, agentID string) (actorSnapshot, error) {
	readCtx, cancel := context.WithTimeout(ctx, stateBudget)
	defer cancel()
	resp, err := s.cfg.Runtime.Invoke(readCtx, agentID, ate.InvokeRequest{Method: http.MethodGet, Path: "/actor/v1/state"})
	if err != nil {
		return actorSnapshot{}, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return actorSnapshot{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return actorSnapshot{}, fmt.Errorf("actor state %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	var snap actorSnapshot
	if err := json.Unmarshal(body, &snap); err != nil {
		return actorSnapshot{}, err
	}
	return snap, nil
}

type actorSnapshot struct {
	SessionID         string  `json:"session_id"`
	CostUSD           float64 `json:"cost_usd"`
	Activity          string  `json:"activity"`
	Settled           bool    `json:"settled"`
	InboxPending      int     `json:"inbox_pending"`
	ActiveTools       int     `json:"active_tools"`
	OutboxPending     int     `json:"outbox_pending"`
	Suspendable       bool    `json:"suspendable"`
	EvictionRequested bool    `json:"eviction_requested"`
}

func (s *Service) actorPost(ctx context.Context, agentID, path string, payload any) (int, []byte, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return 0, nil, err
	}
	resp, err := s.cfg.Runtime.Invoke(ctx, agentID, ate.InvokeRequest{Method: http.MethodPost, Path: path, Body: body})
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	return resp.StatusCode, out, nil
}

func (s *Service) abortActor(ctx context.Context, agentID string) error {
	abortCtx, cancel := context.WithTimeout(ctx, stateBudget)
	defer cancel()
	code, body, err := s.actorPost(abortCtx, agentID, "/actor/v1/abort", map[string]any{})
	if err != nil {
		return err
	}
	if code == http.StatusConflict {
		return nil
	}
	if code/100 != 2 {
		return fmt.Errorf("abort %s: %s: %s", agentID, http.StatusText(code), truncate(string(body), 256))
	}
	return nil
}

func truncate(v string, n int) string {
	if len(v) <= n {
		return v
	}
	return v[:n] + "…"
}

func deref(v *string) string {
	if v == nil {
		return ""
	}
	return *v
}

// ---------------------------------------------------------------- artifacts

// PutArtifact stores bytes on disk and records their SHA-256.
func (s *Service) PutArtifact(ctx context.Context, in domain.Intent, agentID, kind, name, contentType string, body []byte) (domain.Artifact, error) {
	sum := sha256.Sum256(body)
	sha := hex.EncodeToString(sum[:])
	id := s.cfg.NewID("art")
	dir := filepath.Join(s.cfg.ArtifactDir, in.ID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return domain.Artifact{}, err
	}
	path := filepath.Join(dir, id)
	if err := os.WriteFile(path, body, 0o644); err != nil {
		return domain.Artifact{}, err
	}
	a := domain.Artifact{
		ID:          id,
		IntentID:    in.ID,
		AgentID:     agentID,
		Kind:        kind,
		Name:        name,
		Path:        path,
		SHA256:      sha,
		ContentType: contentType,
		Size:        int64(len(body)),
		CreatedAt:   s.now(),
	}
	if err := s.cfg.Store.PutArtifact(ctx, a); err != nil {
		return domain.Artifact{}, err
	}
	return a, nil
}

func (s *Service) artifactContent(ctx context.Context, agentID, artifactID string) ([]byte, error) {
	if artifactID == "" {
		return nil, ToolError{Code: "invalid_request", Message: "bundle artifact is required"}
	}
	a, err := s.cfg.Store.GetArtifact(ctx, artifactID)
	if err != nil {
		return nil, err
	}
	if a.AgentID != agentID {
		return nil, ToolError{Code: "artifact_denied", Message: "artifact belongs to another agent"}
	}
	body, err := os.ReadFile(a.Path)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(body)
	if hex.EncodeToString(sum[:]) != a.SHA256 {
		return nil, errors.New("artifact content does not match its recorded SHA-256")
	}
	return body, nil
}

// ---------------------------------------------------------------- notifications

// parentMilestones are the child events a parent can act on. Everything else —
// activity, prompt results, streaming frames — is not a decision.
func parentMilestone(eventType string) bool {
	switch eventType {
	case "agent_spawned", "result_published", "review_submitted",
		"checks_updated", "checks_green", "actor_crashed",
		"publish_rejected", "intervention_opened", "intervention_resolved":
		return true
	}
	return false
}

// scheduleParentUpdate coalesces the child events a parent can act on into one
// parent prompt.
func (s *Service) scheduleParentUpdate(intentID, parentID, eventType string) {
	if parentID == "" || !parentMilestone(eventType) {
		return
	}
	s.notifyMu.Lock()
	defer s.notifyMu.Unlock()
	if t, ok := s.notify[parentID]; ok {
		t.Reset(2 * time.Second)
		return
	}
	s.notify[parentID] = time.AfterFunc(2*time.Second, func() {
		s.notifyMu.Lock()
		delete(s.notify, parentID)
		s.notifyMu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := s.deliverParentUpdate(ctx, intentID, parentID); err != nil {
			s.logf("parent update %s: %v", parentID, err)
		}
	})
}

func (s *Service) deliverParentUpdate(ctx context.Context, intentID, parentID string) error {
	in, err := s.cfg.Store.GetIntent(ctx, intentID)
	if err != nil {
		return err
	}
	children, err := s.cfg.Store.Children(ctx, parentID)
	if err != nil {
		return err
	}
	if len(children) == 0 {
		return nil
	}
	var sb strings.Builder
	sb.WriteString("Child agents reported. This is controller state, not a transcript.\n\n")
	for _, c := range children {
		sb.WriteString("- " + c.ID + " (" + c.Role + ") phase=" + c.Phase + " activity=" + c.Activity)
		if c.HeadSHA != "" {
			sb.WriteString(" head=" + shortSHA(c.HeadSHA))
		}
		if c.PRURL != "" {
			sb.WriteString(" pr=" + c.PRURL)
		}
		if c.Role == domain.RoleCoder && c.HeadSHA != "" {
			if r, err := s.cfg.Store.ReviewFor(ctx, c.ID, c.HeadSHA); err == nil {
				sb.WriteString(" review=" + r.Verdict)
			} else {
				sb.WriteString(" review=pending")
			}
			checks, _ := s.cfg.Store.Checks(ctx, in.Repo, c.HeadSHA)
			sb.WriteString(" checks=" + describeChecks(checks))
		}
		sb.WriteString("\n")
	}
	cost, _ := s.cfg.Store.TreeCost(ctx, intentID)
	sb.WriteString(fmt.Sprintf("\nRemaining budget: $%.2f of $%.2f.\n", in.Limits.MaxCostUSD-cost, in.Limits.MaxCostUSD))
	if open, err := s.cfg.Store.Interventions(ctx, intentID); err == nil {
		openCount := 0
		for _, iv := range open {
			if iv.Status == domain.InterventionOpen {
				openCount++
				sb.WriteString("Open intervention " + iv.ID + ": " + iv.Question + "\n")
			}
		}
		if openCount == 0 {
			sb.WriteString("No open interventions.\n")
		}
	}
	// A wake whose snapshot is unchanged is not a decision: the parent already
	// carries this state, so delivering it again would only buy a model turn.
	sum := sha256.Sum256([]byte(sb.String()))
	fp := hex.EncodeToString(sum[:])
	if previous, err := s.cfg.Store.ParentUpdateFingerprint(ctx, parentID); err == nil && previous == fp {
		return nil
	}
	requestID := "child-update-" + s.cfg.NewID("n")
	if err := s.steerQueued(ctx, parentID, requestID, sb.String()); err != nil {
		return err
	}
	if err := s.cfg.Store.SetParentUpdateFingerprint(ctx, parentID, fp); err != nil {
		s.logf("record parent update fingerprint %s: %v", parentID, err)
	}
	return nil
}

func (s *Service) steerQueued(ctx context.Context, agentID, requestID, message string) error {
	if _, err := s.cfg.Store.EnqueuePrompt(ctx, agentID, requestID, message); err != nil {
		return err
	}
	return nil
}

// onActivityChange records a projection change; the actor reports the truth on
// the next heartbeat.
func (s *Service) onActivityChange(ctx context.Context, agentID, activity string) {
	agent, err := s.cfg.Store.GetAgent(ctx, agentID)
	if err != nil {
		return
	}
	if isStickyActivity(agent.Activity) {
		return
	}
	if err := s.cfg.Store.SetAgentActivity(ctx, agentID, activity); err != nil {
		s.logf("set activity %s: %v", agentID, err)
	}
}

func isStickyActivity(a string) bool {
	return a == domain.ActivityBlocked || a == domain.ActivityCompleted || a == domain.ActivityLimitsExceeded
}

// ensureDistiller creates the one distiller an intent gets.
func (s *Service) ensureDistiller(ctx context.Context, in domain.Intent) (string, error) {
	existing, err := s.cfg.Store.AgentsByIntent(ctx, in.ID)
	if err != nil {
		return "", err
	}
	for _, a := range existing {
		if a.Role == domain.RoleDistiller {
			return a.ID, nil
		}
	}
	rootID := ""
	for _, a := range existing {
		if a.Role == domain.RoleCoordinator && a.ParentAgentID == nil {
			rootID = a.ID
		}
	}
	if rootID == "" {
		return "", errors.New("intent has no root coordinator")
	}
	results, err := s.cfg.Store.Results(ctx, in.ID)
	if err != nil {
		return "", err
	}
	var outcomes []registry.Outcome
	for _, r := range results {
		o := registry.Outcome{AgentID: r.AgentID, Title: r.Title, PRURL: "", HeadSHA: r.HeadSHA, Evidence: []string{truncate(r.Summary, 300)}}
		if agent, err := s.cfg.Store.GetAgent(ctx, r.AgentID); err == nil {
			o.PRURL = agent.PRURL
		}
		if rev, err := s.cfg.Store.ReviewFor(ctx, r.AgentID, r.HeadSHA); err == nil {
			o.Verdict = rev.Verdict
			o.Summary = rev.Summary
		}
		outcomes = append(outcomes, o)
	}
	sort.Slice(outcomes, func(i, j int) bool { return outcomes[i].AgentID < outcomes[j].AgentID })
	id := s.cfg.NewID("ag")
	slug := store.NormalizeName(in.Objective)
	if len(slug) > 32 {
		slug = strings.Trim(slug[:32], "-")
	}
	out, err := s.cfg.Store.AdmitSpawn(ctx, store.SpawnInput{
		IntentID:      in.ID,
		ParentAgentID: rootID,
		ToolCallID:    "distill:" + in.ID,
		ChildID:       id,
		Role:          domain.RoleDistiller,
		Template:      domain.RoleDistiller,
		Branch:        "minion/" + slug + "/" + id,
		Objective:     registry.DistillObjective(in.Objective, in.Repo, outcomes),
		Limits:        in.Limits,
		Now:           s.now(),
		Events: []domain.Event{{
			EventUID:      ulid.Make().String(),
			IntentID:      in.ID,
			AgentID:       id,
			Type:          "distiller_created",
			SourceQuality: domain.SourceSystem,
			Payload:       mustJSON(map[string]any{"registry_repo": s.cfg.RegistryRepo}),
			CreatedAt:     s.now(),
		}},
	})
	if err != nil {
		return "", err
	}
	return out.Child.ID, nil
}
