package controller

import (
	"testing"
	"time"

	"github.com/west-david/minion/internal/domain"
)

func TestAnnotateAgentsReportsLiveness(t *testing.T) {
	now := time.Date(2026, 11, 24, 6, 0, 0, 0, time.UTC)
	agents := []domain.Agent{
		{ID: "a1", Phase: domain.AgentPending},
		{ID: "a2", Phase: domain.AgentRunning},
		{ID: "a3", Phase: domain.AgentPending},
	}
	last := map[string]time.Time{"a1": now, "a2": now.Add(time.Second)}
	reasons := map[string]string{"a1": "no_worker_capacity", "a2": "template_not_ready"}
	annotateAgents(agents, last, reasons)
	if agents[0].WaitingFor != "no_worker_capacity" {
		t.Fatalf("queued agent should carry its reason, got %q", agents[0].WaitingFor)
	}
	if agents[1].WaitingFor != "" {
		t.Fatalf("a running agent must not look queued, got %q", agents[1].WaitingFor)
	}
	if agents[2].WaitingFor != "awaiting dispatch" {
		t.Fatalf("a pending agent with no record must say so, got %q", agents[2].WaitingFor)
	}
	if agents[0].LastEventAt == nil || !agents[0].LastEventAt.Equal(now) {
		t.Fatalf("last event time not carried: %v", agents[0].LastEventAt)
	}
	if agents[2].LastEventAt != nil {
		t.Fatalf("an agent with no events must have no event time")
	}
}
