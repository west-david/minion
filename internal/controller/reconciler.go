package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/west-david/minion/internal/ate"
	"github.com/west-david/minion/internal/domain"
	"github.com/west-david/minion/internal/forge"
	"github.com/west-david/minion/internal/store"
)

// Default intervals. Tests shorten them.
const (
	DefaultTick         = 2 * time.Second
	DefaultCheckPoll    = 30 * time.Second
	DefaultRegistryPoll = 60 * time.Second
)

// Operation budgets. Each ATE call gets the deadline its own contract implies:
// a wakeup probe alone may run for 120 seconds before the actor answers, run
// initialization allows 15 minutes after that, and a synchronous snapshot is
// allowed 30 minutes because it has to land on durable storage.
const (
	startBudget   = 20 * time.Minute
	resumeBudget  = 150 * time.Second
	stateBudget   = 15 * time.Second
	suspendBudget = 35 * time.Minute
)

// Run is the reconciler: the only writer of ATE lifecycle and prompt
// scheduling.
func (s *Service) Run(ctx context.Context) error {
	if s.cfg.Registry != nil {
		if commit, _, err := s.cfg.Registry.Sync(ctx); err != nil {
			s.logf("registry sync at start: %v", err)
		} else {
			s.logf("registry at %s", commit)
		}
	}
	tick := time.NewTicker(DefaultTick)
	defer tick.Stop()
	checks := time.NewTicker(DefaultCheckPoll)
	defer checks.Stop()
	registryPoll := time.NewTicker(DefaultRegistryPoll)
	defer registryPoll.Stop()
	s.reconcileAll(ctx)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
			s.reconcileAll(ctx)
		case <-checks.C:
			s.pollAllChecks(ctx)
		case <-registryPoll.C:
			if s.cfg.Registry != nil {
				if commit, changed, err := s.cfg.Registry.Sync(ctx); err != nil {
					s.logf("registry sync: %v", err)
				} else if changed {
					s.logf("registry advanced to %s", commit)
				}
			}
		}
	}
}

func (s *Service) reconcileAll(ctx context.Context) {
	intents, err := s.cfg.Store.ListIntents(ctx)
	if err != nil {
		s.logf("list intents: %v", err)
		return
	}
	for _, in := range intents {
		switch in.Phase {
		case domain.IntentQueued, domain.IntentRunning:
		case domain.IntentReady:
			if in.Distill && s.cfg.RegistryRepo != "" {
				if _, err := s.ensureDistiller(ctx, in); err != nil && !errors.Is(err, store.ErrPolicyDenied) {
					s.logf("ensure distiller %s: %v", in.ID, err)
				}
			}
			// A ready intent keeps exactly one live role: the distiller. Its
			// actor needs the same lifecycle as any other; every other actor is
			// released.
			agents, err := s.cfg.Store.AgentsByIntent(ctx, in.ID)
			if err != nil {
				continue
			}
			for _, a := range agents {
				if a.Role == domain.RoleDistiller {
					s.reconcileAgent(ctx, in, a)
					continue
				}
				if a.Phase == domain.AgentRunning {
					if evicted, err := s.suspendForEviction(ctx, in, a); err != nil {
						s.logf("eviction %s: %v", a.ID, err)
					} else if evicted {
						continue
					}
					s.maybeSuspend(ctx, in, a)
				}
			}
			continue
		default:
			continue
		}
		if reason := s.limitBreach(in); reason != "" {
			if err := s.Fail(ctx, in, reason); err != nil {
				s.logf("fail %s: %v", in.ID, err)
			}
			continue
		}
		if in.Phase == domain.IntentQueued {
			if err := s.cfg.Store.SetIntentPhase(ctx, in.ID, domain.IntentRunning, ""); err != nil {
				s.logf("intent running %s: %v", in.ID, err)
			}
			_ = s.event(ctx, in.ID, "", "intent_started", domain.SourceSystem, nil)
			in.Phase = domain.IntentRunning
		}
		agents, err := s.cfg.Store.AgentsByIntent(ctx, in.ID)
		if err != nil {
			s.logf("agents of %s: %v", in.ID, err)
			continue
		}
		for _, a := range agents {
			s.reconcileAgent(ctx, in, a)
		}
		s.nudgeRootWhenReady(ctx, in, agents)
		s.deliverStaleParentUpdates(ctx, in)
	}
}

// deliverStaleParentUpdates rebuilds the wakeups a restart dropped. A child
// that reported after the parent's last prompt leaves the parent owing a turn;
// the notify timer only shortens the wait for the live controller, so state
// alone has to be enough.
func (s *Service) deliverStaleParentUpdates(ctx context.Context, in domain.Intent) {
	stale, err := s.cfg.Store.StaleParents(ctx, in.ID)
	if err != nil {
		s.logf("stale parents %s: %v", in.ID, err)
		return
	}
	for _, parentID := range stale {
		pending, err := s.cfg.Store.PendingPrompts(ctx, parentID)
		if err != nil {
			s.logf("pending prompts %s: %v", parentID, err)
			continue
		}
		if len(pending) > 0 {
			// A queued prompt already carries the update; queueing a second
			// one every tick would only spend the parent's budget.
			continue
		}
		if err := s.deliverParentUpdate(ctx, in.ID, parentID); err != nil {
			s.logf("durable parent update %s: %v", parentID, err)
		}
	}
}

// nudgeRootWhenReady wakes an idle root coordinator once the gates hold, so a
// run does not stall because the coordinator's turn ended before the last
// reviewer settled.
func (s *Service) nudgeRootWhenReady(ctx context.Context, in domain.Intent, agents []domain.Agent) {
	var root *domain.Agent
	for i := range agents {
		if agents[i].Role == domain.RoleCoordinator && agents[i].ParentAgentID == nil {
			root = &agents[i]
		}
	}
	if root == nil || root.Phase == domain.AgentDeleted {
		return
	}
	switch root.Activity {
	case domain.ActivityThinking, domain.ActivityExecuting:
		return
	}
	gate, err := s.EvaluateCompletion(ctx, in)
	if err != nil || !gate.Ready {
		return
	}
	if !s.wakeGate(in.ID, 30*time.Second) {
		return
	}
	if _, err := s.Steer(ctx, root.ID, "Every completion gate now holds: a stored result for each coder, an approving review at the current head, green checks at that head, and no active coder, reviewer or intervention. Call complete_intent with a summary of the accepted changes."); err != nil {
		s.logf("nudge root %s: %v", root.ID, err)
	}
}

// limitBreach reports the hard limit an intent has crossed, if any.
func (s *Service) limitBreach(in domain.Intent) string {
	now := s.now()
	if !in.Limits.Deadline.IsZero() && now.After(in.Limits.Deadline) {
		return "deadline reached at " + in.Limits.Deadline.Format(time.RFC3339)
	}
	if in.CostUSD >= in.Limits.MaxCostUSD {
		return fmt.Sprintf("cost $%.2f reached the $%.2f ceiling", in.CostUSD, in.Limits.MaxCostUSD)
	}
	return ""
}

// reconcileAgent drives one agent's lifecycle. Each ATE call carries its own
// budget, because a wakeup probe, a run initialization and a synchronous
// snapshot have different contracts; a single tick-sized deadline would cancel
// the ones that are legitimately slow.
func (s *Service) reconcileAgent(ctx context.Context, in domain.Intent, a domain.Agent) {
	switch a.Phase {
	case domain.AgentPending, domain.AgentResuming:
		startCtx, cancel := context.WithTimeout(ctx, startBudget)
		err := s.startAgent(startCtx, in, a)
		cancel()
		if err != nil {
			s.logf("start %s: %v", a.ID, err)
			return
		}
		a, _ = s.cfg.Store.GetAgent(ctx, a.ID)
	case domain.AgentRunning:
		if evicted, err := s.suspendForEviction(ctx, in, a); err != nil {
			s.logf("eviction %s: %v", a.ID, err)
		} else if evicted {
			return
		}
		if err := s.syncActorState(ctx, in, a); err != nil {
			s.logf("state %s: %v", a.ID, err)
		}
		if pending, err := s.cfg.Store.PendingPrompts(ctx, a.ID); err == nil && len(pending) > 0 {
			if err := s.deliverPrompts(ctx, a.ID, pending); err != nil {
				s.logf("prompts %s: %v", a.ID, err)
				return
			}
		}
		s.maybeSuspend(ctx, in, a)
	case domain.AgentSuspended:
		pending, err := s.cfg.Store.PendingPrompts(ctx, a.ID)
		if err != nil || len(pending) == 0 {
			return
		}
		if err := s.ResumeAgent(ctx, a.ID); err != nil {
			s.logf("resume %s for prompts: %v", a.ID, err)
			return
		}
		if err := s.deliverPrompts(ctx, a.ID, pending); err != nil {
			s.logf("prompts after resume %s: %v", a.ID, err)
		}
	case domain.AgentCrashed:
		// The stored phase says crashed; the platform has the last word on
		// whether a revert already landed.
		if err := s.syncActorState(ctx, in, a); err != nil {
			s.logf("crash %s: %v", a.ID, err)
		}
	}
}

// noteQueued records, once per interval, why an agent is waiting. Without it a
// pending agent is indistinguishable from a broken one in the log and the UI.
func (s *Service) noteQueued(ctx context.Context, in domain.Intent, a domain.Agent, reason, detail string) {
	if a.Phase == domain.AgentPending {
		if err := s.cfg.Store.SetAgentActivity(ctx, a.ID, domain.ActivityOffline); err != nil {
			s.logf("queued projection %s: %v", a.ID, err)
		}
	}
	if !s.allow("queued:"+a.ID+":"+reason, 30*time.Second) {
		return
	}
	s.logf("agent %s queued: %s (%s)", a.ID, reason, detail)
	if err := s.event(ctx, in.ID, a.ID, "agent_queued", domain.SourceSystem, map[string]any{
		"reason": reason, "detail": detail,
	}); err != nil {
		s.logf("queued event %s: %v", a.ID, err)
	}
}

// startAgent provisions the actor, seeds its workspace and starts its run.
func (s *Service) startAgent(ctx context.Context, in domain.Intent, a domain.Agent) error {
	if s.blockedByCapacity(a.ID) {
		return nil
	}
	if _, err := s.cfg.Runtime.EnsureTemplate(ctx); err != nil {
		if errors.Is(err, ate.ErrTemplateNotReady) {
			s.noteQueued(ctx, in, a, "template_not_ready", "the actor template's golden snapshot is still building")
			return nil
		}
		return err
	}
	bundle, base, err := s.seedFor(ctx, in, a)
	if err != nil {
		return err
	}
	if a.BaseSHA == "" {
		artifact, err := s.PutArtifact(ctx, in, a.ID, "workspace", a.ID+".bundle", "application/x-git-bundle", bundle)
		if err != nil {
			return err
		}
		if err := s.cfg.Store.SetAgentBase(ctx, a.ID, base); err != nil {
			return err
		}
		if err := s.event(ctx, in.ID, a.ID, "workspace_seeded", domain.SourceSystem, map[string]any{
			"base_sha": base, "artifact_id": artifact.ID, "bytes": artifact.Size,
		}); err != nil {
			return err
		}
		a.BaseSHA = base
	}
	if a.ActorUID == "" {
		uid, err := s.cfg.Runtime.CreateAgent(ctx, a.ID)
		if err != nil {
			if errors.Is(err, ate.ErrExhausted) {
				s.noteCapacity(a.ID)
				s.noteQueued(ctx, in, a, "no_worker_capacity", "every worker is running another actor; retrying")
				return nil
			}
			return err
		}
		s.clearCapacity(a.ID)
		if err := s.cfg.Store.SetAgentActor(ctx, a.ID, uid, a.OMPSessionID); err != nil {
			return err
		}
		if err := s.event(ctx, in.ID, a.ID, "actor_created", domain.SourceAttested, map[string]any{
			"ate_actor_uid": uid, "role": a.Role, "depth": a.Depth,
		}); err != nil {
			return err
		}
		a.ActorUID = uid
	}
	if a.Phase == domain.AgentPending {
		if err := s.cfg.Store.SetAgentPhase(ctx, a.ID, domain.AgentResuming); err != nil {
			return err
		}
	}
	spec, err := s.buildRunSpec(ctx, in, a)
	if err != nil {
		return err
	}
	code, body, err := s.actorPost(ctx, a.ID, "/actor/v1/runs", spec)
	if err != nil {
		return err
	}
	if code/100 != 2 {
		return fmt.Errorf("actor run init: %s: %s", http.StatusText(code), truncate(string(body), 512))
	}
	if err := s.clearEviction(ctx, a.ID); err != nil {
		return err
	}
	if err := s.cfg.Store.SetAgentPhase(ctx, a.ID, domain.AgentRunning); err != nil {
		return err
	}
	return s.event(ctx, in.ID, a.ID, "agent_started", domain.SourceSystem, map[string]any{
		"role": a.Role, "depth": a.Depth, "branch": a.Branch, "registry_commit": spec.RegistryCommit,
	})
}

// seedFor picks the commit the agent's workspace is cut from.
func (s *Service) seedFor(ctx context.Context, in domain.Intent, a domain.Agent) ([]byte, string, error) {
	switch {
	case a.Role == domain.RoleReviewer:
		head := a.HeadSHA
		if head == "" {
			return nil, "", errors.New("reviewer has no expected head")
		}
		bundle, err := s.cfg.Forge.BundleAt(ctx, in.Repo, head)
		return bundle, head, err
	case a.Role == domain.RoleDistiller:
		if s.cfg.RegistryRepo == "" {
			return nil, "", errors.New("no registry repository configured")
		}
		return s.cfg.Forge.SeedBundle(ctx, s.cfg.RegistryRepo, s.cfg.RegistryBranch)
	default:
		return s.cfg.Forge.SeedBundle(ctx, in.Repo, in.BaseBranch)
	}
}

func (s *Service) buildRunSpec(ctx context.Context, in domain.Intent, a domain.Agent) (domain.RunSpec, error) {
	cost, err := s.cfg.Store.TreeCost(ctx, in.ID)
	if err != nil {
		return domain.RunSpec{}, err
	}
	remaining := in.Limits.MaxCostUSD - cost
	if remaining < 0.25 {
		remaining = 0.25
	}
	seconds := int64(time.Until(in.Limits.Deadline).Seconds())
	if seconds < 60 {
		seconds = 60
	}
	model := s.cfg.Model
	if s.cfg.Registry != nil {
		if tpl, err := s.cfg.Registry.Template(a.Role); err == nil && tpl.Model != "" {
			model = tpl.Model
		}
	}
	// The operator's file outranks the shipped template: which model a role runs
	// is cost policy for this stack, and every template pins one.
	if s.cfg.ModelForRole != nil {
		if override := s.cfg.ModelForRole(a.Role); override != "" {
			model = override
		}
	}
	commit := ""
	if s.cfg.Registry != nil {
		commit = s.cfg.Registry.Commit()
	}
	spec := domain.RunSpec{
		IntentID:       in.ID,
		AgentID:        a.ID,
		ParentAgentID:  a.ParentAgentID,
		ReviewOf:       a.ReviewOf,
		Depth:          a.Depth,
		Role:           a.Role,
		Objective:      a.Objective,
		Acceptance:     in.Acceptance,
		Repo:           in.Repo,
		BaseBranch:     in.BaseBranch,
		Branch:         a.Branch,
		BaseSHA:        a.BaseSHA,
		RegistryCommit: commit,
		Ticket:         in.Ticket,
		Model:          model,
		MaxCostUSD:     remaining,
		MaxTimeSeconds: seconds,
	}
	if a.Role == domain.RoleReviewer {
		head := a.HeadSHA
		spec.ExpectedHeadSHA = &head
		spec.Repo = in.Repo
	}
	if a.Role == domain.RoleDistiller {
		spec.Repo = s.cfg.RegistryRepo
		spec.BaseBranch = s.cfg.RegistryBranch
	}
	// A resume after a crash names the crash, so the actor reconciles and
	// queues one continuation prompt per crash instead of one per retry.
	if a.Phase == domain.AgentResuming && a.ActorUID != "" {
		crashes, err := s.countEvents(ctx, in.ID, a.ID, "actor_crashed")
		if err != nil {
			return domain.RunSpec{}, err
		}
		if crashes > 0 {
			spec.RecoveryID = fmt.Sprintf("crash-%d", crashes)
		}
	}
	return spec, nil
}

// deliverPrompts hands queued prompts to the actor. The request id is the
// dedupe key on both sides, and each prompt is marked sent only once its own
// delivery was accepted.
func (s *Service) deliverPrompts(ctx context.Context, agentID string, pending []store.Prompt) error {
	deliverCtx, cancel := context.WithTimeout(ctx, resumeBudget)
	defer cancel()
	for _, p := range pending {
		code, body, err := s.actorPost(deliverCtx, agentID, "/actor/v1/prompts", map[string]string{
			"request_id": p.RequestID,
			"message":    p.Message,
		})
		if err != nil {
			return err
		}
		if code/100 != 2 {
			return fmt.Errorf("prompt %s: %s: %s", p.RequestID, http.StatusText(code), truncate(string(body), 256))
		}
		if err := s.cfg.Store.MarkPromptSent(ctx, agentID, p.RequestID); err != nil {
			return err
		}
	}
	return nil
}

// syncActorState mirrors heartbeats into the read model and reconciles the
// stored phase against what the platform reports.
func (s *Service) syncActorState(ctx context.Context, in domain.Intent, a domain.Agent) error {
	stateCtx, cancel := context.WithTimeout(ctx, stateBudget)
	state, err := s.cfg.Runtime.State(stateCtx, a.ID)
	cancel()
	if err != nil {
		return err
	}
	switch state {
	case ate.StateCrashed:
		if a.Phase != domain.AgentCrashed {
			if err := s.cfg.Store.SetAgentPhase(ctx, a.ID, domain.AgentCrashed); err != nil {
				return err
			}
			a.Phase = domain.AgentCrashed
		}
		return s.handleCrash(ctx, in, a)
	case ate.StateSuspended:
		if a.Phase == domain.AgentCrashed {
			// The platform accepted the revert but the controller failed before
			// its own writes. Finish them here, or the agent stays stranded in
			// a crash the platform has already resolved.
			return s.completeRevert(ctx, in, a)
		}
		if a.Phase != domain.AgentSuspended {
			return s.cfg.Store.SetAgentPhase(ctx, a.ID, domain.AgentSuspended)
		}
	}
	return nil
}

// handleCrash reverts a crashed actor once per crash. The event log is the
// bookkeeping: a crash recorded without its revert event means the revert was
// attempted and did not land, so it is retried rather than counted as a second
// crash.
func (s *Service) handleCrash(ctx context.Context, in domain.Intent, a domain.Agent) error {
	crashes, err := s.countEvents(ctx, in.ID, a.ID, "actor_crashed")
	if err != nil {
		return err
	}
	reverts, err := s.countEvents(ctx, in.ID, a.ID, "actor_reverted")
	if err != nil {
		return err
	}
	switch {
	case crashes == 0:
		if err := s.event(ctx, in.ID, a.ID, "actor_crashed", domain.SourceAttested, nil); err != nil {
			return err
		}
		s.scheduleParentUpdate(in.ID, deref(a.ParentAgentID), "actor_crashed")
	case crashes == reverts:
		// Every recorded crash was reverted and the actor crashed again: a
		// second revert would repeat a failure the platform already reported.
		return s.openCrashIntervention(ctx, in, a)
	}
	// One revert has not been recorded for the newest crash. A failure here
	// leaves the counts unequal, so the next tick retries this same revert.
	revertCtx, cancel := context.WithTimeout(ctx, stateBudget)
	err = s.cfg.Runtime.Revert(revertCtx, a.ID)
	cancel()
	if err != nil {
		return err
	}
	return s.completeRevert(ctx, in, a)
}

// completeRevert records a revert the platform has performed: the prompts in
// flight are queued again, the revert is logged once, and the agent returns to
// resuming so the next tick rebinds its run.
func (s *Service) completeRevert(ctx context.Context, in domain.Intent, a domain.Agent) error {
	// The revert rolled the actor back past whatever it had in flight, so every
	// prompt the controller counted as delivered is queued again.
	requeued, err := s.cfg.Store.RequeueInFlightPrompts(ctx, a.ID)
	if err != nil {
		return err
	}
	if len(requeued) > 0 {
		if err := s.event(ctx, in.ID, a.ID, "prompts_requeued", domain.SourceSystem, map[string]any{
			"request_ids": requeued,
		}); err != nil {
			return err
		}
	}
	if err := s.event(ctx, in.ID, a.ID, "actor_reverted", domain.SourceAttested, nil); err != nil {
		return err
	}
	return s.cfg.Store.SetAgentPhase(ctx, a.ID, domain.AgentResuming)
}

// openCrashIntervention hands a repeatedly crashing actor to a human.
func (s *Service) openCrashIntervention(ctx context.Context, in domain.Intent, a domain.Agent) error {
	open, err := s.cfg.Store.Interventions(ctx, in.ID)
	if err != nil {
		return err
	}
	for _, iv := range open {
		if iv.Status == domain.InterventionOpen && strings.HasPrefix(iv.Question, "actor_crashed") {
			return nil
		}
	}
	id := s.cfg.NewID("iv")
	if err := s.cfg.Store.OpenIntervention(ctx, domain.Intervention{
		ID:       id,
		IntentID: in.ID,
		AgentID:  a.ID,
		Question: "actor_crashed: " + a.ID + " crashed twice; it will not be reverted again",
		Context:  "One revert was attempted after the first crash and the actor crashed again. Inspect the actor's logs before deciding whether to resume it.",
		Status:   domain.InterventionOpen,
	}); err != nil {
		return err
	}
	s.scheduleParentUpdate(in.ID, deref(a.ParentAgentID), "intervention_opened")
	return s.event(ctx, in.ID, a.ID, "intervention_opened", domain.SourceSystem, map[string]any{
		"intervention_id": id, "question": "actor_crashed",
	})
}

func (s *Service) countEvents(ctx context.Context, intentID, agentID, typ string) (int, error) {
	events, err := s.cfg.Store.EventsForIntent(ctx, intentID)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, e := range events {
		if e.Type == typ && (agentID == "" || e.AgentID == agentID) {
			n++
		}
	}
	return n, nil
}

// suspendForEviction checkpoints an actor ATE is evicting. ATE signals only the
// actor's main process, which keeps serving and reports the request, so the
// controller is the one that suspends: the snapshot is captured while whatever
// turn was in flight is still running. It reports whether it suspended.
func (s *Service) suspendForEviction(ctx context.Context, in domain.Intent, a domain.Agent) (bool, error) {
	snap, err := s.actorState(ctx, a.ID)
	if err != nil {
		return false, err
	}
	if !snap.EvictionRequested {
		return false, nil
	}
	if snap.SessionID != "" && snap.SessionID != a.OMPSessionID {
		_ = s.cfg.Store.SetAgentActor(ctx, a.ID, a.ActorUID, snap.SessionID)
	}
	suspendCtx, cancel := context.WithTimeout(ctx, suspendBudget)
	err = s.cfg.Runtime.Suspend(suspendCtx, a.ID)
	cancel()
	if err != nil {
		return false, err
	}
	if err := s.cfg.Store.SetAgentPhase(ctx, a.ID, domain.AgentSuspended); err != nil {
		return false, err
	}
	_ = s.cfg.Store.SetAgentActivity(ctx, a.ID, domain.ActivityOffline)
	return true, s.event(ctx, in.ID, a.ID, "agent_suspended", domain.SourceSystem, map[string]any{
		"session_id": snap.SessionID, "reason": "eviction",
	})
}

// maybeSuspend checkpoints an idle actor. The actor's own snapshot is the
// authority: anything live keeps it running.
func (s *Service) maybeSuspend(ctx context.Context, in domain.Intent, a domain.Agent) {
	if a.Activity == domain.ActivityWaitingForInp {
		return
	}
	snap, err := s.actorState(ctx, a.ID)
	if err != nil || !snap.Suspendable {
		return
	}
	if snap.CostUSD > 0 {
		_ = s.cfg.Store.SetAgentCost(ctx, a.ID, snap.CostUSD)
	}
	if snap.SessionID != "" && snap.SessionID != a.OMPSessionID {
		_ = s.cfg.Store.SetAgentActor(ctx, a.ID, a.ActorUID, snap.SessionID)
	}
	if err := s.suspendRuntime(ctx, a.ID); err != nil {
		s.logf("suspend %s: %v", a.ID, err)
		return
	}
	if err := s.cfg.Store.SetAgentPhase(ctx, a.ID, domain.AgentSuspended); err != nil {
		s.logf("mark suspended %s: %v", a.ID, err)
		return
	}
	_ = s.cfg.Store.SetAgentActivity(ctx, a.ID, domain.ActivityOffline)
	_ = s.event(ctx, in.ID, a.ID, "agent_suspended", domain.SourceSystem, map[string]any{"session_id": snap.SessionID, "reason": "idle"})
}

// ---------------------------------------------------------------- checks

func (s *Service) pollAllChecks(ctx context.Context) {
	intents, err := s.cfg.Store.ListIntents(ctx)
	if err != nil {
		return
	}
	for _, in := range intents {
		// Ready is terminal: its gates held at the head they were read at, and
		// nothing later un-readies them. Polling past that point only buys forge
		// calls and a log line per head per tick.
		if in.Phase != domain.IntentQueued && in.Phase != domain.IntentRunning {
			continue
		}
		agents, err := s.cfg.Store.AgentsByIntent(ctx, in.ID)
		if err != nil {
			continue
		}
		for _, a := range agents {
			if a.Role != domain.RoleCoder || a.HeadSHA == "" {
				continue
			}
			if err := s.RefreshChecks(ctx, in, a); err != nil {
				s.logf("checks %s@%s: %v", a.ID, shortSHA(a.HeadSHA), err)
			}
		}
	}
}

// RefreshChecks records the check set at a head, emits a change event, and
// steers a bounded repair when checks fail.
func (s *Service) RefreshChecks(ctx context.Context, in domain.Intent, coder domain.Agent) error {
	checks, err := s.cfg.Forge.Checks(ctx, in.Repo, coder.HeadSHA)
	if errors.Is(err, forge.ErrNoChecks) {
		return nil
	}
	if err != nil {
		return err
	}
	previous, err := s.cfg.Store.Checks(ctx, in.Repo, coder.HeadSHA)
	if err != nil {
		return err
	}
	storeChecks := make([]store.Check, 0, len(checks))
	for _, c := range checks {
		storeChecks = append(storeChecks, store.Check{
			Repo: in.Repo, HeadSHA: coder.HeadSHA, Name: c.Name,
			Status: c.Status, Conclusion: c.Conclusion, Details: c.Details,
		})
	}
	if describeChecks(previous) == describeChecks(storeChecks) {
		return nil
	}
	if err := s.cfg.Store.PutChecks(ctx, in.Repo, coder.HeadSHA, storeChecks); err != nil {
		return err
	}
	if err := s.event(ctx, in.ID, coder.ID, "checks_updated", domain.SourceAttested, map[string]any{
		"head_sha": coder.HeadSHA, "checks": storeChecks,
	}); err != nil {
		return err
	}
	if CheckGreen(storeChecks) {
		s.scheduleParentUpdate(in.ID, deref(coder.ParentAgentID), "checks_updated")
		return s.event(ctx, in.ID, coder.ID, "checks_green", domain.SourceAttested, map[string]any{
			"head_sha": coder.HeadSHA, "checks": describeChecks(storeChecks),
		})
	}
	if hasPendingCheck(storeChecks) {
		return nil
	}
	// A concluded set is a decision the parent can act on; an in-progress one is
	// not, which is why the wake sits past the pending guard.
	s.scheduleParentUpdate(in.ID, deref(coder.ParentAgentID), "checks_updated")
	// A completed, non-green set is a failure to repair.
	var failed []store.Check
	for _, c := range storeChecks {
		if !strings.EqualFold(c.Conclusion, "success") && !strings.EqualFold(c.Conclusion, "neutral") && !strings.EqualFold(c.Conclusion, "skipped") {
			failed = append(failed, c)
		}
	}
	if len(failed) == 0 {
		return nil
	}
	if coder.CIRepairs >= in.Limits.MaxCIRepair {
		return s.openCIRepairIntervention(ctx, in, coder, failed)
	}
	artifact, err := s.checkLogArtifact(ctx, in, coder, failed)
	if err != nil {
		s.logf("check log artifact: %v", err)
	}
	rounds, err := s.cfg.Store.IncrementCIRepairs(ctx, coder.ID)
	if err != nil {
		return err
	}
	msg := fmt.Sprintf("CI failed at %s (repair round %d of %d).\n\n", shortSHA(coder.HeadSHA), rounds, in.Limits.MaxCIRepair)
	for _, c := range failed {
		msg += "- " + c.Name + ": " + c.Status + "/" + c.Conclusion + "\n"
	}
	if artifact.ID != "" {
		msg += "\nBounded log artifact: " + artifact.ID + " (read it with read_artifact).\n"
	}
	msg += "\nFix the cause on your branch, commit, and publish the new head."
	if err := s.event(ctx, in.ID, coder.ID, "ci_repair_requested", domain.SourceSystem, map[string]any{
		"head_sha": coder.HeadSHA, "round": rounds, "failed": failed, "artifact_id": artifact.ID,
	}); err != nil {
		return err
	}
	_, err = s.Steer(ctx, coder.ID, msg)
	return err
}

func hasPendingCheck(checks []store.Check) bool {
	for _, c := range checks {
		switch strings.ToLower(c.Status) {
		case "completed":
		default:
			return true
		}
	}
	return false
}

func (s *Service) checkLogArtifact(ctx context.Context, in domain.Intent, coder domain.Agent, failed []store.Check) (domain.Artifact, error) {
	var sb strings.Builder
	for _, c := range failed {
		sb.WriteString(c.Name + " " + c.Status + "/" + c.Conclusion + "\n")
		if c.Details != "" {
			sb.WriteString(truncate(c.Details, 4096))
			sb.WriteString("\n")
		}
	}
	body := []byte(sb.String())
	if len(body) > 16<<10 {
		body = body[:16<<10]
	}
	return s.PutArtifact(ctx, in, coder.ID, "check-log", "checks-"+shortSHA(coder.HeadSHA)+".log", "text/plain", body)
}

func (s *Service) openCIRepairIntervention(ctx context.Context, in domain.Intent, coder domain.Agent, failed []store.Check) error {
	ivs, err := s.cfg.Store.Interventions(ctx, in.ID)
	if err != nil {
		return err
	}
	for _, iv := range ivs {
		if iv.Status == domain.InterventionOpen && strings.HasPrefix(iv.Question, "ci_repair_exhausted") {
			return nil
		}
	}
	id := s.cfg.NewID("iv")
	if err := s.cfg.Store.OpenIntervention(ctx, domain.Intervention{
		ID:       id,
		IntentID: in.ID,
		AgentID:  coder.ID,
		Question: "ci_repair_exhausted: " + coder.ID + " used " + fmt.Sprint(coder.CIRepairs) + " automatic repairs",
		Context:  "Failing checks at " + coder.HeadSHA + ": " + describeChecks(failed) + ". Decide whether to continue, change the branch, or cancel the intent.",
		Status:   domain.InterventionOpen,
	}); err != nil {
		return err
	}
	return s.event(ctx, in.ID, coder.ID, "intervention_opened", domain.SourceSystem, map[string]any{
		"intervention_id": id, "question": "ci_repair_exhausted",
	})
}

// CurrentRegistryCommit is what a new agent would be pinned to.
func (s *Service) CurrentRegistryCommit() string {
	if s.cfg.Registry == nil {
		return ""
	}
	return s.cfg.Registry.Commit()
}
