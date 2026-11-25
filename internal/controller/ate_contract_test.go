package controller

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/west-david/minion/internal/ate"
	"github.com/west-david/minion/internal/domain"
	"github.com/west-david/minion/internal/store"
)

// The actor contract: what the controller does with the platform's lifecycle
// events, prompts that never finished, and the two listeners it serves.

// ATE signals only the actor's main process during an eviction, so the
// controller performs the suspend. Active work is not a reason to skip it: the
// platform is taking the actor either way, and a snapshot of a live turn is
// what preserves it.
func TestEvictionSuspendsAnActorWithWorkInFlight(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	root := h.startRoot(t, in)
	h.runtime.evictions[root.ID] = true
	h.runtime.suspendable[root.ID] = false

	h.svc.reconcileAll(ctx)

	agent, err := h.store.GetAgent(ctx, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	if agent.Phase != domain.AgentSuspended {
		t.Fatalf("phase = %q, want suspended", agent.Phase)
	}
	if !h.runtime.suspended[root.ID] {
		t.Fatal("the runtime was never asked to suspend")
	}
	if reason := eventPayload(t, h, in.ID, "agent_suspended", "reason"); reason != "eviction" {
		t.Fatalf("suspend reason = %q, want eviction", reason)
	}
}

// The ordinary idle path keeps its gate: an unsettled actor is not suspended,
// and only an eviction overrides it.
func TestIdleSuspendRefusesAnUnsettledActor(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	root := h.startRoot(t, in)
	h.runtime.suspendable[root.ID] = false

	h.svc.reconcileAll(ctx)

	agent, err := h.store.GetAgent(ctx, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	if agent.Phase != domain.AgentRunning {
		t.Fatalf("phase = %q, want running", agent.Phase)
	}
	if h.runtime.suspended[root.ID] {
		t.Fatal("an unsettled actor was suspended")
	}
	h.runtime.suspendable[root.ID] = true
	h.svc.reconcileAll(ctx)
	if agent, _ := h.store.GetAgent(ctx, root.ID); agent.Phase != domain.AgentSuspended {
		t.Fatalf("phase = %q, want the settled actor suspended", agent.Phase)
	}
	if reason := eventPayload(t, h, in.ID, "agent_suspended", "reason"); reason != "idle" {
		t.Fatalf("suspend reason = %q, want idle", reason)
	}
}

// A snapshot taken during eviction restores the actor's eviction bit. Resume
// clears it before the agent is running again, so the agent is not suspended in
// a loop by its own restored state.
func TestResumeClearsTheEvictionBitTheSnapshotRestored(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	root := h.startRoot(t, in)
	h.runtime.states[root.ID] = ate.StateSuspended
	if err := h.store.SetAgentPhase(ctx, root.ID, domain.AgentSuspended); err != nil {
		t.Fatal(err)
	}
	h.runtime.evictions[root.ID] = true

	if err := h.svc.ResumeAgent(ctx, root.ID); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if got := h.runtime.cleared[root.ID]; got != 1 {
		t.Fatalf("eviction clears = %d, want 1 before the agent is running", got)
	}
	if agent, _ := h.store.GetAgent(ctx, root.ID); agent.Phase != domain.AgentRunning {
		t.Fatalf("phase = %q, want running", agent.Phase)
	}
	h.svc.reconcileAll(ctx)
	agent, err := h.store.GetAgent(ctx, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	if agent.Phase != domain.AgentRunning {
		t.Fatalf("phase after the next reconcile = %q, want running", agent.Phase)
	}
	if h.runtime.suspended[root.ID] {
		t.Fatal("the resumed actor was suspended by the eviction bit its snapshot restored")
	}
}

// A prompt the controller handed over and the actor started but never finished
// is not lost when the actor is reverted: the row returns to pending and the
// resume delivers it again.
func TestStartedPromptIsRequeuedAfterARevert(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	root := h.startRoot(t, in)
	requestID, err := h.svc.Steer(ctx, root.ID, "keep going")
	if err != nil {
		t.Fatal(err)
	}
	pending, err := h.store.PendingPrompts(ctx, root.ID)
	if err != nil || len(pending) != 1 {
		t.Fatalf("pending = %d (err %v), want one", len(pending), err)
	}
	if err := h.svc.deliverPrompts(ctx, root.ID, pending); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	if left, _ := h.store.PendingPrompts(ctx, root.ID); len(left) != 0 {
		t.Fatalf("pending after delivery = %d, want the row marked sent", len(left))
	}

	// The actor crashed mid-turn and the platform rolled it back.
	h.runtime.states[root.ID] = ate.StateCrashed
	if err := h.store.SetAgentPhase(ctx, root.ID, domain.AgentCrashed); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.handleCrash(ctx, in, root); err != nil {
		t.Fatalf("crash handling: %v", err)
	}
	agent, err := h.store.GetAgent(ctx, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	if agent.Phase != domain.AgentResuming {
		t.Fatalf("phase = %q, want resuming", agent.Phase)
	}
	pending, err = h.store.PendingPrompts(ctx, root.ID)
	if err != nil || len(pending) != 1 || pending[0].RequestID != requestID {
		t.Fatalf("pending = %v (err %v), want the in-flight prompt requeued", pending, err)
	}
	if err := h.svc.deliverPrompts(ctx, root.ID, pending); err != nil {
		t.Fatalf("redeliver: %v", err)
	}
	if got := h.runtime.promptIDs[root.ID]; len(got) != 2 || got[1] != requestID {
		t.Fatalf("the actor received %v, want the same request twice", got)
	}
}

// A crashed actor is not resumable by hand: its snapshot is not the one the
// controller believes it has, so the reconciler reverts it first.
func TestResumeOfACrashedAgentIsRefusedAndTheReconcilerReverts(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	root := h.startRoot(t, in)
	h.runtime.states[root.ID] = ate.StateCrashed
	if err := h.store.SetAgentPhase(ctx, root.ID, domain.AgentCrashed); err != nil {
		t.Fatal(err)
	}
	err := h.svc.ResumeAgent(ctx, root.ID)
	if !errors.Is(err, store.ErrConflict) {
		t.Fatalf("resume of a crashed agent = %v, want a conflict", err)
	}
	if statusFor(err) != http.StatusConflict {
		t.Fatalf("status = %d, want 409", statusFor(err))
	}
	if agent, _ := h.store.GetAgent(ctx, root.ID); agent.Phase != domain.AgentCrashed {
		t.Fatalf("phase = %q, want the stored phase untouched", agent.Phase)
	}
	if h.runtime.suspended[root.ID] {
		t.Fatal("the refused resume reached the platform")
	}

	crashed, err := h.store.GetAgent(ctx, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	h.svc.reconcileAgent(ctx, in, crashed)
	agent, err := h.store.GetAgent(ctx, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	if agent.Phase != domain.AgentResuming {
		t.Fatalf("phase = %q, want resuming after the revert", agent.Phase)
	}
	if h.runtime.reverts[root.ID] != 1 {
		t.Fatalf("reverts = %d, want the one revert", h.runtime.reverts[root.ID])
	}
}

// A revert that the platform refused is retried. Counting it as a second crash
// would hand a transient failure to a human.
func TestOneFailedRevertIsRetriedWithoutASecondCrash(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	root := h.startRoot(t, in)
	h.runtime.states[root.ID] = ate.StateCrashed
	if err := h.store.SetAgentPhase(ctx, root.ID, domain.AgentCrashed); err != nil {
		t.Fatal(err)
	}
	h.runtime.revertErr = errors.New("Unavailable: ate-api is rolling")
	crashed, err := h.store.GetAgent(ctx, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	h.svc.reconcileAgent(ctx, in, crashed)

	if h.runtime.reverts[root.ID] != 0 {
		t.Fatalf("reverts = %d, want the failed attempt not counted", h.runtime.reverts[root.ID])
	}
	if phase, _ := h.store.GetAgent(ctx, root.ID); phase.Phase != domain.AgentCrashed {
		t.Fatalf("phase = %q, want crashed while the revert is outstanding", phase.Phase)
	}
	if n := countEventType(t, h, in.ID, root.ID, "actor_crashed"); n != 1 {
		t.Fatalf("actor_crashed events = %d, want the single crash", n)
	}

	crashed, err = h.store.GetAgent(ctx, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	h.svc.reconcileAgent(ctx, in, crashed)
	agent, err := h.store.GetAgent(ctx, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	if agent.Phase != domain.AgentResuming {
		t.Fatalf("phase = %q, want resuming after the retried revert", agent.Phase)
	}
	if h.runtime.reverts[root.ID] != 1 {
		t.Fatalf("reverts = %d, want one successful revert", h.runtime.reverts[root.ID])
	}
	if n := countEventType(t, h, in.ID, root.ID, "actor_crashed"); n != 1 {
		t.Fatalf("actor_crashed events = %d, want the retry not to count as a second crash", n)
	}
	if open := openInterventions(t, h, in.ID); len(open) != 0 {
		t.Fatalf("interventions = %v, want none for a retried revert", open)
	}
}

// A revert the platform completed but the controller failed to record is
// finished from the platform's state, so an agent is not stranded in a crash
// the platform already resolved.
func TestSuspendedAfterRevertCompletesTheRecovery(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	root := h.startRoot(t, in)
	if err := h.svc.event(ctx, in.ID, root.ID, "actor_crashed", domain.SourceAttested, nil); err != nil {
		t.Fatal(err)
	}
	if err := h.store.SetAgentPhase(ctx, root.ID, domain.AgentCrashed); err != nil {
		t.Fatal(err)
	}
	h.runtime.states[root.ID] = ate.StateSuspended // the platform already reverted

	crashed, err := h.store.GetAgent(ctx, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	h.svc.reconcileAgent(ctx, in, crashed)

	agent, err := h.store.GetAgent(ctx, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	if agent.Phase != domain.AgentResuming {
		t.Fatalf("phase = %q, want resuming", agent.Phase)
	}
	if h.runtime.reverts[root.ID] != 0 {
		t.Fatalf("reverts = %d, want no second revert", h.runtime.reverts[root.ID])
	}
	if n := countEventType(t, h, in.ID, root.ID, "actor_reverted"); n != 1 {
		t.Fatalf("actor_reverted events = %d, want the missing event recorded", n)
	}
}

// Reading a workspace goes through the router, which resumes a suspended actor.
// The read must be refused instead of waking it.
func TestWorkspaceReadOnASuspendedAgentDoesNotWakeIt(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	root := h.startRoot(t, in)
	if err := h.store.SetAgentPhase(ctx, root.ID, domain.AgentSuspended); err != nil {
		t.Fatal(err)
	}
	_, err := h.svc.WorkspaceState(ctx, root.ID)
	if !errors.Is(err, store.ErrConflict) {
		t.Fatalf("workspace read of a suspended agent = %v, want a conflict", err)
	}
	if statusFor(err) != http.StatusConflict {
		t.Fatalf("status = %d, want 409", statusFor(err))
	}
	if len(h.runtime.invokes) != 0 {
		t.Fatalf("the router was called: %v", h.runtime.invokes)
	}
}

// Cancelling an intent must not claim a checkpoint the platform never took.
func TestCancelOfACrashedActorDoesNotRecordSuspension(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	root := h.startRoot(t, in)
	if err := h.store.SetAgentActor(ctx, root.ID, "uid-"+root.ID, ""); err != nil {
		t.Fatal(err)
	}
	h.runtime.states[root.ID] = ate.StateCrashed

	if err := h.svc.Cancel(ctx, in.ID); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	agent, err := h.store.GetAgent(ctx, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	if agent.Phase == domain.AgentSuspended {
		t.Fatal("a crashed actor was recorded as suspended")
	}
	if agent.Phase != domain.AgentCrashed {
		t.Fatalf("phase = %q, want crashed", agent.Phase)
	}
	if h.runtime.suspended[root.ID] {
		t.Fatal("the runtime was asked to suspend a crashed actor")
	}
}

// The reconciler no longer caps every ATE call at one tick-sized deadline: a
// resume carries its own, longer budget.
func TestReconcilerDoesNotCutAResumeShort(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	root := h.startRoot(t, in)
	if err := h.store.SetAgentPhase(ctx, root.ID, domain.AgentSuspended); err != nil {
		t.Fatal(err)
	}
	h.runtime.states[root.ID] = ate.StateSuspended
	if _, err := h.store.EnqueuePrompt(ctx, root.ID, "req-1", "keep going"); err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.PendingPrompts(ctx, root.ID); err != nil {
		t.Fatal(err)
	}
	suspended, err := h.store.GetAgent(ctx, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	h.svc.reconcileAgent(ctx, in, suspended)
	if h.runtime.resumeAt < 90*time.Second {
		t.Fatalf("resume deadline was %s away, want the operation's own budget rather than a 45s cap", h.runtime.resumeAt)
	}
}

// countEventType counts one agent's events of a type.
func countEventType(t *testing.T, h *harness, intentID, agentID, typ string) int {
	t.Helper()
	events, err := h.store.EventsForIntent(context.Background(), intentID)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, e := range events {
		if e.Type == typ && e.AgentID == agentID {
			n++
		}
	}
	return n
}

// openInterventions lists the intent's open questions.
func openInterventions(t *testing.T, h *harness, intentID string) []domain.Intervention {
	t.Helper()
	all, err := h.store.Interventions(context.Background(), intentID)
	if err != nil {
		t.Fatal(err)
	}
	var open []domain.Intervention
	for _, iv := range all {
		if iv.Status == domain.InterventionOpen {
			open = append(open, iv)
		}
	}
	return open
}

// eventPayload reads one field of the last event of a type.
func eventPayload(t *testing.T, h *harness, intentID, typ, field string) string {
	t.Helper()
	events, err := h.store.EventsForIntent(context.Background(), intentID)
	if err != nil {
		t.Fatal(err)
	}
	var value string
	for _, e := range events {
		if e.Type != typ {
			continue
		}
		var payload map[string]any
		if err := json.Unmarshal(e.Payload, &payload); err != nil {
			t.Fatalf("payload of %s: %v", typ, err)
		}
		if v, ok := payload[field].(string); ok {
			value = v
		}
	}
	return value
}

// probeVerifier records whether the actor verifier was consulted.
type probeVerifier struct {
	mu    sync.Mutex
	calls int
	uids  map[string]string
}

func (v *probeVerifier) Verify(_ context.Context, bearer string) (ate.Identity, error) {
	v.mu.Lock()
	v.calls++
	v.mu.Unlock()
	id := strings.TrimSpace(strings.TrimPrefix(bearer, "Bearer "))
	if id == "" {
		return ate.Identity{}, errors.New("no token")
	}
	return ate.Identity{
		Subject: "actor/minion/" + id, Atespace: "minion", ActorName: id, ActorUID: v.uids[id],
	}, nil
}

func (v *probeVerifier) consulted() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.calls
}

// An ATE egress rule matches host and port, not path: the listener an actor
// can reach must therefore carry no operator route at all, even for a caller
// holding a valid actor token.
func TestActorListenerExposesNoOperatorRoute(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	root := h.rootOf(t, in.ID)
	uid := "uid-" + root.ID
	if err := h.store.SetAgentActor(ctx, root.ID, uid, ""); err != nil {
		t.Fatal(err)
	}
	v := &probeVerifier{uids: map[string]string{root.ID: uid}}
	h.svc.cfg.Verifier = v
	server := httptest.NewServer(h.svc.ActorHandler())
	defer server.Close()

	operator := []struct{ method, path string }{
		{http.MethodPost, "/api/v1/intents"},
		{http.MethodPut, "/api/v1/config"},
		{http.MethodGet, "/api/v1/intents"},
		{http.MethodGet, "/api/v1/intents/" + in.ID},
		{http.MethodPost, "/api/v1/intents/" + in.ID + "/resolve"},
		{http.MethodPost, "/api/v1/intents/" + in.ID + "/cancel"},
		{http.MethodGet, "/api/v1/agents/" + root.ID + "/workspace"},
		{http.MethodPost, "/api/v1/agents/" + root.ID + "/messages"},
		{http.MethodPost, "/api/v1/agents/" + root.ID + "/suspend"},
		{http.MethodPost, "/api/v1/agents/" + root.ID + "/resume"},
		{http.MethodPost, "/api/v1/agents/" + root.ID + "/republish"},
		{http.MethodGet, "/api/v1/artifacts/art-1"},
		{http.MethodGet, "/api/v1/proposals"},
		{http.MethodGet, "/api/v1/registry"},
		{http.MethodPost, "/api/v1/registry/proposals/pro-1/promote"},
	}
	do := func(method, path string) *http.Response {
		t.Helper()
		req, err := http.NewRequest(method, server.URL+path, strings.NewReader(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+root.ID)
		req.Header.Set("Content-Type", "application/json")
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp
	}
	for _, r := range operator {
		if got := do(r.method, r.path).StatusCode; got != http.StatusNotFound {
			t.Fatalf("%s %s on the actor listener = %d, want 404", r.method, r.path, got)
		}
	}
	if got := v.consulted(); got != 0 {
		t.Fatalf("the verifier ran %d times for operator routes, want none", got)
	}
	// The 404s come from routes that are absent, not from a dead listener.
	if got := do(http.MethodGet, "/internal/v1/agents/"+root.ID+"/children").StatusCode; got != http.StatusOK {
		t.Fatalf("actor route on the actor listener = %d, want 200", got)
	}
}

// The operator listener carries the unauthenticated CLI and UI API, so it must
// answer no actor route: a GET must not wake an actor through the router.
func TestOperatorListenerExposesNoActorRoute(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	in := h.submit(t)
	root := h.rootOf(t, in.ID)
	uid := "uid-" + root.ID
	if err := h.store.SetAgentActor(ctx, root.ID, uid, ""); err != nil {
		t.Fatal(err)
	}
	v := &probeVerifier{uids: map[string]string{root.ID: uid}}
	h.svc.cfg.Verifier = v
	operatorMux := h.svc.PublicHandler(nil)
	server := httptest.NewServer(operatorMux)
	defer server.Close()

	for _, r := range []struct{ method, path string }{
		{http.MethodGet, "/internal/v1/agents/" + root.ID + "/workspace"},
		{http.MethodGet, "/internal/v1/agents/" + root.ID + "/role-bundle"},
		{http.MethodPost, "/internal/v1/agents/" + root.ID + "/events"},
		{http.MethodPost, "/internal/v1/agents/" + root.ID + "/heartbeat"},
		{http.MethodGet, "/internal/v1/artifacts/art-1"},
	} {
		req, err := http.NewRequest(r.method, server.URL+r.path, strings.NewReader(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+root.ID)
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("%s %s on the operator listener = %d, want 404", r.method, r.path, resp.StatusCode)
		}
	}
	if got := v.consulted(); got != 0 {
		t.Fatalf("the verifier ran %d times for a route the operator listener does not carry", got)
	}
	resp, err := server.Client().Get(server.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("healthz = %d, want 200", resp.StatusCode)
	}
}
