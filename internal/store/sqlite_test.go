package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"

	"github.com/west-david/minion/internal/domain"
)

func newStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "minion.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func testIntent(t *testing.T, s *Store, maxAgents, maxDepth int) domain.IntentSpec {
	t.Helper()
	now := time.Now().UTC()
	spec := domain.IntentSpec{
		ID:         "in-1",
		Objective:  "add greet",
		Repo:       "fixture/repo",
		BaseBranch: "main",
		Acceptance: []string{"go test ./... passes"},
		Limits: domain.Limits{
			MaxAgents: maxAgents, MaxDepth: maxDepth, MaxCostUSD: 25,
			Deadline: now.Add(time.Hour), MaxCIRepair: 3,
		},
	}
	root := domain.Agent{
		ID: "ag-root", IntentID: spec.ID, Depth: 0, Role: domain.RoleCoordinator,
		Template: domain.RoleCoordinator, Phase: domain.AgentRunning, Activity: domain.ActivityThinking,
		Branch: "minion/add-greet/ag-root",
	}
	if err := s.CreateIntent(context.Background(), spec, root, nil); err != nil {
		t.Fatalf("create intent: %v", err)
	}
	return spec
}

func TestSpawnIsIdempotentPerToolCall(t *testing.T) {
	s := newStore(t)
	spec := testIntent(t, s, 8, 2)
	in := SpawnInput{
		IntentID: spec.ID, ParentAgentID: "ag-root", ToolCallID: "call-1",
		ChildID: "ag-child-1", Role: domain.RoleCoder, Template: domain.RoleCoder,
		Branch: "minion/add-greet/ag-child-1", Objective: "implement greet",
		Limits: spec.Limits,
	}
	first, err := s.AdmitSpawn(context.Background(), in)
	if err != nil {
		t.Fatalf("first spawn: %v", err)
	}
	if !first.Created {
		t.Fatal("first spawn should create")
	}
	// A different id but the same tool call id is a retry: same child.
	in.ChildID = "ag-child-2"
	second, err := s.AdmitSpawn(context.Background(), in)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if second.Created || second.Child.ID != "ag-child-1" {
		t.Fatalf("retry returned %+v, want the existing child", second)
	}
	agents, err := s.AgentsByIntent(context.Background(), spec.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(agents) != 2 {
		t.Fatalf("agents = %d, want root + one child", len(agents))
	}
}

func TestRepeatedObjectiveReturnsTheExistingChild(t *testing.T) {
	s := newStore(t)
	spec := testIntent(t, s, 8, 2)
	ctx := context.Background()
	first, err := s.AdmitSpawn(ctx, SpawnInput{
		IntentID: spec.ID, ParentAgentID: "ag-root", ToolCallID: "call-1",
		ChildID: "ag-coder-1", Role: domain.RoleCoder, Template: domain.RoleCoder,
		Branch: "b/1", Objective: "implement greet", Limits: spec.Limits,
	})
	if err != nil || !first.Created {
		t.Fatalf("first spawn: %+v %v", first, err)
	}
	// A different tool call id, the same objective: the existing child.
	second, err := s.AdmitSpawn(ctx, SpawnInput{
		IntentID: spec.ID, ParentAgentID: "ag-root", ToolCallID: "call-2",
		ChildID: "ag-coder-2", Role: domain.RoleCoder, Template: domain.RoleCoder,
		Branch: "b/2", Objective: "implement greet", Limits: spec.Limits,
	})
	if err != nil {
		t.Fatal(err)
	}
	if second.Created || second.Child.ID != "ag-coder-1" {
		t.Fatalf("second spawn = %+v, want the existing coder", second)
	}
	agents, _ := s.AgentsByIntent(ctx, spec.ID)
	if len(agents) != 2 {
		t.Fatalf("agents = %d, want root + one coder", len(agents))
	}
	// A different objective still creates a child.
	third, err := s.AdmitSpawn(ctx, SpawnInput{
		IntentID: spec.ID, ParentAgentID: "ag-root", ToolCallID: "call-3",
		ChildID: "ag-coder-3", Role: domain.RoleCoder, Template: domain.RoleCoder,
		Branch: "b/3", Objective: "add a readme", Limits: spec.Limits,
	})
	if err != nil || !third.Created || third.Child.ID != "ag-coder-3" {
		t.Fatalf("distinct objective = %+v %v", third, err)
	}
}

func TestSpawnBudgetCannotBeRaced(t *testing.T) {
	s := newStore(t)
	spec := testIntent(t, s, 2, 2)
	var wg sync.WaitGroup
	results := make(chan error, 8)
	for i := range 8 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := s.AdmitSpawn(context.Background(), SpawnInput{
				IntentID: spec.ID, ParentAgentID: "ag-root",
				ToolCallID: "call-" + ulid.Make().String(),
				ChildID:    "ag-child-" + ulid.Make().String(),
				Role:       domain.RoleCoder, Template: domain.RoleCoder,
				Branch: "minion/add-greet/x", Objective: "implement",
				Limits: spec.Limits,
			})
			results <- err
		}(i)
	}
	wg.Wait()
	close(results)
	created, denied := 0, 0
	for err := range results {
		switch {
		case err == nil:
			created++
		case errors.Is(err, ErrBudgetExhausted):
			denied++
		default:
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if created != 1 || denied != 7 {
		t.Fatalf("created=%d denied=%d, want 1 and 7", created, denied)
	}
	agents, _ := s.AgentsByIntent(context.Background(), spec.ID)
	if len(agents) != 2 {
		t.Fatalf("agents = %d, want 2", len(agents))
	}
}

func TestSpawnDepthDenied(t *testing.T) {
	s := newStore(t)
	spec := testIntent(t, s, 8, 1)
	if _, err := s.AdmitSpawn(context.Background(), SpawnInput{
		IntentID: spec.ID, ParentAgentID: "ag-root", ToolCallID: "c1",
		ChildID: "ag-1", Role: domain.RoleCoder, Template: domain.RoleCoder,
		Branch: "b1", Objective: "o", Limits: spec.Limits,
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetAgentPhase(context.Background(), "ag-1", domain.AgentRunning); err != nil {
		t.Fatal(err)
	}
	_, err := s.AdmitSpawn(context.Background(), SpawnInput{
		IntentID: spec.ID, ParentAgentID: "ag-1", ToolCallID: "c2",
		ChildID: "ag-2", Role: domain.RoleCoder, Template: domain.RoleCoder,
		Branch: "b2", Objective: "o", Limits: spec.Limits,
	})
	var perr *PolicyError
	if !errors.As(err, &perr) || perr.Code != "depth_exceeded" {
		t.Fatalf("err = %v, want depth_exceeded", err)
	}
}

func TestNinthAgentDeniedAtTheDefaultLimit(t *testing.T) {
	s := newStore(t)
	spec := testIntent(t, s, 8, 2)
	ctx := context.Background()
	for i := range 7 {
		id := "ag-child-" + string(rune('a'+i))
		if _, err := s.AdmitSpawn(ctx, SpawnInput{
			IntentID: spec.ID, ParentAgentID: "ag-root", ToolCallID: "call-" + id,
			ChildID: id, Role: domain.RoleCoder, Template: domain.RoleCoder,
			Branch: "b/" + id, Objective: "task " + id, Limits: spec.Limits,
		}); err != nil {
			t.Fatalf("spawn %d: %v", i+1, err)
		}
	}
	_, err := s.AdmitSpawn(ctx, SpawnInput{
		IntentID: spec.ID, ParentAgentID: "ag-root", ToolCallID: "call-ninth",
		ChildID: "ag-ninth", Role: domain.RoleCoder, Template: domain.RoleCoder,
		Branch: "b/ninth", Objective: "task ninth", Limits: spec.Limits,
	})
	var berr *BudgetError
	if !errors.As(err, &berr) || berr.Code != "agent_limit" {
		t.Fatalf("err = %v, want agent_limit", err)
	}
	agents, _ := s.AgentsByIntent(ctx, spec.ID)
	if len(agents) != 8 {
		t.Fatalf("agents = %d, want root + 7", len(agents))
	}
}

func TestDepthThreeDeniedAtDepthTwo(t *testing.T) {
	s := newStore(t)
	spec := testIntent(t, s, 16, 2)
	ctx := context.Background()
	parent := "ag-root"
	for depth, id := range []string{"ag-d1", "ag-d2"} {
		if _, err := s.AdmitSpawn(ctx, SpawnInput{
			IntentID: spec.ID, ParentAgentID: parent, ToolCallID: "call-" + id,
			ChildID: id, Role: domain.RoleCoder, Template: domain.RoleCoder,
			Branch: "b/" + id, Objective: "o", Limits: spec.Limits,
		}); err != nil {
			t.Fatalf("depth %d: %v", depth+1, err)
		}
		if err := s.SetAgentPhase(ctx, id, domain.AgentRunning); err != nil {
			t.Fatal(err)
		}
		parent = id
	}
	_, err := s.AdmitSpawn(ctx, SpawnInput{
		IntentID: spec.ID, ParentAgentID: parent, ToolCallID: "call-d3",
		ChildID: "ag-d3", Role: domain.RoleCoder, Template: domain.RoleCoder,
		Branch: "b/ag-d3", Objective: "o", Limits: spec.Limits,
	})
	var perr *PolicyError
	if !errors.As(err, &perr) || perr.Code != "depth_exceeded" {
		t.Fatalf("err = %v, want depth_exceeded", err)
	}
	if _, err := s.GetAgent(ctx, "ag-d3"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a denied spawn wrote an agent: %v", err)
	}
}

func TestEventsAndPromptsAreDeduped(t *testing.T) {
	s := newStore(t)
	spec := testIntent(t, s, 8, 2)
	ctx := context.Background()
	ev := domain.Event{
		EventUID: "ev-1", IntentID: spec.ID, AgentID: "ag-root",
		Type: "agent_activity", SourceQuality: domain.SourceSystem,
		Payload: []byte(`{"activity":"idle"}`), CreatedAt: time.Now().UTC(),
	}
	for range 3 {
		if _, err := s.AppendEvents(ctx, []domain.Event{ev}); err != nil {
			t.Fatal(err)
		}
	}
	events, err := s.EventsForIntent(ctx, spec.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 {
		t.Fatalf("events = %d, want 1", len(events))
	}
	created, err := s.EnqueuePrompt(ctx, "ag-root", "req-1", "hello")
	if err != nil || !created {
		t.Fatalf("first prompt: created=%v err=%v", created, err)
	}
	created, err = s.EnqueuePrompt(ctx, "ag-root", "req-1", "hello again")
	if err != nil || created {
		t.Fatalf("duplicate prompt: created=%v err=%v", created, err)
	}
}

// A prompt is done only when the actor reported a result for that request, and
// a crash between delivery and completion puts it back in the queue.
func TestPromptCompletionIsPerRequestAndRequeueable(t *testing.T) {
	s := newStore(t)
	spec := testIntent(t, s, 8, 2)
	ctx := context.Background()
	for _, id := range []string{"req-1", "req-2"} {
		if _, err := s.EnqueuePrompt(ctx, "ag-root", id, "message "+id); err != nil {
			t.Fatal(err)
		}
		if err := s.MarkPromptSent(ctx, "ag-root", id); err != nil {
			t.Fatal(err)
		}
	}
	// One request completing never marks its neighbour done.
	result := domain.Event{
		EventUID: "ev-result-1", IntentID: spec.ID, AgentID: "ag-root",
		Type: "minion.prompt_result", SourceQuality: domain.SourceSystem,
		Payload: []byte(`{"request_id":"req-1","status":"completed"}`), CreatedAt: time.Now().UTC(),
	}
	for range 2 { // a replayed frame must not change the outcome
		if _, err := s.AppendEvents(ctx, []domain.Event{result}); err != nil {
			t.Fatal(err)
		}
	}
	events, err := s.EventsForIntent(ctx, spec.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 {
		t.Fatalf("events = %d, want the replayed result stored once", len(events))
	}
	if status := promptStatus(t, s, "req-1"); status != "done" {
		t.Fatalf("req-1 status = %q, want done", status)
	}
	if status := promptStatus(t, s, "req-2"); status != "sent" {
		t.Fatalf("req-2 status = %q, want the untouched sent row", status)
	}
	// The actor crashed mid-turn: only the request without a result is requeued.
	requeued, err := s.RequeueInFlightPrompts(ctx, "ag-root")
	if err != nil {
		t.Fatal(err)
	}
	if len(requeued) != 1 || requeued[0] != "req-2" {
		t.Fatalf("requeued %v, want only req-2", requeued)
	}
	if status := promptStatus(t, s, "req-2"); status != "pending" {
		t.Fatalf("req-2 status = %q, want pending", status)
	}
	if status := promptStatus(t, s, "req-1"); status != "done" {
		t.Fatalf("req-1 status = %q, want done to survive the requeue", status)
	}
	if again, err := s.RequeueInFlightPrompts(ctx, "ag-root"); err != nil || len(again) != 0 {
		t.Fatalf("second requeue = %v (err %v), want nothing left in flight", again, err)
	}
}

// promptStatus reads one stored prompt's status.
func promptStatus(t *testing.T, s *Store, requestID string) string {
	t.Helper()
	var status string
	if err := s.db.QueryRow(`SELECT status FROM prompts WHERE request_id=?`, requestID).Scan(&status); err != nil {
		t.Fatalf("status of %s: %v", requestID, err)
	}
	return status
}

func TestReviewCannotBeOverwrittenByAnotherReviewer(t *testing.T) {
	s := newStore(t)
	spec := testIntent(t, s, 8, 2)
	ctx := context.Background()
	if _, err := s.AdmitSpawn(ctx, SpawnInput{
		IntentID: spec.ID, ParentAgentID: "ag-root", ToolCallID: "c1",
		ChildID: "ag-coder", Role: domain.RoleCoder, Template: domain.RoleCoder,
		Branch: "b1", Objective: "o", Limits: spec.Limits,
	}); err != nil {
		t.Fatal(err)
	}
	for i, reviewer := range []string{"ag-rev-1", "ag-rev-2"} {
		if _, err := s.AdmitSpawn(ctx, SpawnInput{
			IntentID: spec.ID, ParentAgentID: "ag-root", ToolCallID: "rev-" + string(rune('a'+i)),
			ChildID: reviewer, Role: domain.RoleReviewer, Template: domain.RoleReviewer,
			Branch: "b-rev-" + reviewer, Objective: "review", Limits: spec.Limits,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.PutReview(ctx, Review{
		CoderAgentID: "ag-coder", HeadSHA: "sha1", ReviewAgentID: "ag-rev-1",
		Verdict: "approve", Summary: "ok",
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.PutReview(ctx, Review{
		CoderAgentID: "ag-coder", HeadSHA: "sha1", ReviewAgentID: "ag-rev-2",
		Verdict: "request_changes", Summary: "no",
	}); err != nil {
		// The statement is a no-op for a different reviewer, not an error.
		t.Logf("second reviewer write: %v", err)
	}
	got, err := s.ReviewFor(ctx, "ag-coder", "sha1")
	if err != nil {
		t.Fatal(err)
	}
	if got.ReviewAgentID != "ag-rev-1" || got.Verdict != "approve" {
		t.Fatalf("review = %+v, want the first reviewer's verdict", got)
	}
}

func TestTicketRoundTripsThroughTheStore(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	testIntent(t, s, 8, 2)
	spec := domain.IntentSpec{
		ID: "in-ticket", Objective: "add greet", Repo: "fixture/repo", BaseBranch: "main",
		Acceptance: []string{"go test ./... passes"}, Ticket: "BULL-71000",
		Limits: domain.Limits{
			MaxAgents: 8, MaxDepth: 2, MaxCostUSD: 25,
			Deadline: time.Now().UTC().Add(time.Hour), MaxCIRepair: 3,
		},
	}
	root := domain.Agent{
		ID: "ag-root-ticket", IntentID: spec.ID, Role: domain.RoleCoordinator,
		Template: domain.RoleCoordinator, Phase: domain.AgentRunning, Activity: domain.ActivityThinking,
		Branch: "minion/add-greet/ag-root-ticket",
	}
	if err := s.CreateIntent(ctx, spec, root, nil); err != nil {
		t.Fatalf("create intent: %v", err)
	}
	got, err := s.GetIntent(ctx, spec.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Ticket != "BULL-71000" {
		t.Fatalf("ticket = %q, want BULL-71000", got.Ticket)
	}
	plain, err := s.GetIntent(ctx, "in-1")
	if err != nil {
		t.Fatal(err)
	}
	if plain.Ticket != "" {
		t.Fatalf("an intent submitted without a key reads back %q", plain.Ticket)
	}
	list, err := s.ListIntents(ctx)
	if err != nil {
		t.Fatal(err)
	}
	listed := false
	for _, in := range list {
		if in.ID == spec.ID {
			listed = true
			if in.Ticket != "BULL-71000" {
				t.Fatalf("listed ticket = %q", in.Ticket)
			}
		}
	}
	if !listed {
		t.Fatal("the ticketed intent is missing from the list")
	}
}

// A database written before the ticket column existed gains it on open: the
// CREATE TABLE statements are no-ops against an existing table, so the column
// migration is the only path.
func TestOpenAddsTheTicketColumnToAnExistingDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.db")
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE intents (
		id TEXT PRIMARY KEY,
		objective TEXT NOT NULL,
		repo TEXT NOT NULL,
		base_branch TEXT NOT NULL,
		acceptance BLOB NOT NULL,
		distill INTEGER NOT NULL DEFAULT 0,
		limits BLOB NOT NULL,
		phase TEXT NOT NULL,
		cost_usd REAL NOT NULL DEFAULT 0,
		reason TEXT NOT NULL DEFAULT '',
		created_at TEXT NOT NULL,
		updated_at TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO intents
		(id, objective, repo, base_branch, acceptance, distill, limits, phase, created_at, updated_at)
		VALUES ('in-legacy','add greet','fixture/repo','main','[]',0,'{}','running','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := Open(path)
	if err != nil {
		t.Fatalf("open legacy database: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	got, err := s.GetIntent(context.Background(), "in-legacy")
	if err != nil {
		t.Fatal(err)
	}
	if got.Objective != "add greet" || got.Ticket != "" {
		t.Fatalf("legacy intent = %+v, want its objective and an empty ticket", got)
	}
}

func TestStaleParentsFollowsChildEventsAndParentPrompts(t *testing.T) {
	s := newStore(t)
	spec := testIntent(t, s, 8, 2)
	ctx := context.Background()
	base := time.Now().UTC().Add(-10 * time.Minute)
	if _, err := s.AdmitSpawn(ctx, SpawnInput{
		IntentID: spec.ID, ParentAgentID: "ag-root", ToolCallID: "c1",
		ChildID: "ag-coder", Role: domain.RoleCoder, Template: domain.RoleCoder,
		Branch: "b/coder", Objective: "implement greet", Limits: spec.Limits,
	}); err != nil {
		t.Fatal(err)
	}
	event := func(uid, kind string, at time.Time) {
		t.Helper()
		if _, err := s.AppendEvents(ctx, []domain.Event{{
			EventUID: uid, IntentID: spec.ID, AgentID: "ag-coder", Type: kind,
			SourceQuality: domain.SourceAttested, Payload: []byte(`{}`), CreatedAt: at,
		}}); err != nil {
			t.Fatal(err)
		}
	}
	stale := func() []string {
		t.Helper()
		got, err := s.StaleParents(ctx, spec.ID)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := stale(); len(got) != 0 {
		t.Fatalf("stale before any child event = %v", got)
	}
	// A heartbeat is not news: only a result, a review or a check moves a parent.
	event("ev-activity", "agent_activity", base)
	if got := stale(); len(got) != 0 {
		t.Fatalf("agent_activity made the parent stale: %v", got)
	}
	event("ev-result", "result_published", base.Add(time.Second))
	if got := stale(); len(got) != 1 || got[0] != "ag-root" {
		t.Fatalf("stale = %v, want the root", got)
	}
	// Queueing the child-update prompt settles the parent, before delivery.
	if _, err := s.EnqueuePrompt(ctx, "ag-root", "req-1", "child update"); err != nil {
		t.Fatal(err)
	}
	if got := stale(); len(got) != 0 {
		t.Fatalf("a queued prompt did not settle the parent: %v", got)
	}
	event("ev-review", "review_submitted", time.Now().UTC().Add(time.Second))
	if got := stale(); len(got) != 1 || got[0] != "ag-root" {
		t.Fatalf("a review after the prompt left the parent stale = %v", got)
	}
}
