// Package domain holds the contract shared by the controller, the actor
// supervisor, the CLI and the web UI. Nothing in this package imports another
// minion package.
package domain

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
)

// Intent phases. An intent is the unit a human submits; it owns a tree of
// agents and becomes ready only when every gate in this package is met.
const (
	IntentQueued    = "queued"
	IntentRunning   = "running"
	IntentBlocked   = "blocked"
	IntentReady     = "ready"
	IntentFailed    = "failed"
	IntentCancelled = "cancelled"
)

// Agent infrastructure phases, owned by the ATE lifecycle.
const (
	AgentPending    = "pending"
	AgentResuming   = "resuming"
	AgentRunning    = "running"
	AgentSuspending = "suspending"
	AgentSuspended  = "suspended"
	AgentDeleting   = "deleting"
	AgentDeleted    = "deleted"
	AgentCrashed    = "crashed"
)

// Agent activities, reported by the supervisor. blocked, completed and
// limits_exceeded are sticky until a new prompt arrives.
const (
	ActivityIdle           = "idle"
	ActivityThinking       = "thinking"
	ActivityExecuting      = "executing"
	ActivityWaitingForInp  = "waiting_for_input"
	ActivityBlocked        = "blocked"
	ActivityCompleted      = "completed"
	ActivityLimitsExceeded = "limits_exceeded"
	ActivityOffline        = "offline"
)

// Roles.
const (
	RoleCoordinator = "coordinator"
	RoleCoder       = "coder"
	RoleReviewer    = "reviewer"
	RoleDistiller   = "distiller"
)

// Event source quality. Attested records carry evidence the controller
// verified itself; self_reported is the agent's own claim.
const (
	SourceSystem       = "system"
	SourceAttested     = "attested"
	SourceSelfReported = "self_reported"
)

// RoleModel is the model every role runs unless a template overrides it.
const RoleModel = "litellm/fireworks/kimi-k3p1-pro"

// Intervention status.
const (
	InterventionOpen     = "open"
	InterventionResolved = "resolved"
)

// Limits bounds one intent's agent tree. Zero values are rejected by
// Validate, never silently defaulted, so a caller cannot widen a budget by
// omitting a field.
type Limits struct {
	MaxAgents   int       `json:"max_agents"`
	MaxDepth    int       `json:"max_depth"`
	MaxCostUSD  float64   `json:"max_cost_usd"`
	Deadline    time.Time `json:"deadline"`
	MaxCIRepair int       `json:"max_ci_repairs"`
}

// DefaultLimits is the documented default budget for a submission that does
// not override it.
func DefaultLimits(now time.Time) Limits {
	return Limits{
		MaxAgents:   8,
		MaxDepth:    2,
		MaxCostUSD:  25,
		Deadline:    now.Add(2 * time.Hour),
		MaxCIRepair: 3,
	}
}

// Hard ceilings. A submission above any of these is rejected.
const (
	HardMaxAgents   = 16
	HardMaxDepth    = 3
	HardMaxCostUSD  = 100
	HardMaxDeadline = 8 * time.Hour
)

// ErrLimits is returned for a budget outside the accepted range.
var ErrLimits = errors.New("limits")

// Validate rejects zero, negative and over-ceiling budgets.
func (l Limits) Validate(now time.Time) error {
	switch {
	case l.MaxAgents <= 0 || l.MaxAgents > HardMaxAgents:
		return fmt.Errorf("%w: max_agents must be 1..%d, got %d", ErrLimits, HardMaxAgents, l.MaxAgents)
	case l.MaxDepth < 0 || l.MaxDepth > HardMaxDepth:
		return fmt.Errorf("%w: max_depth must be 0..%d, got %d", ErrLimits, HardMaxDepth, l.MaxDepth)
	case l.MaxCostUSD <= 0 || l.MaxCostUSD > HardMaxCostUSD:
		return fmt.Errorf("%w: max_cost_usd must be >0 and <=%d, got %g", ErrLimits, HardMaxCostUSD, l.MaxCostUSD)
	case l.MaxCIRepair <= 0 || l.MaxCIRepair > 8:
		return fmt.Errorf("%w: max_ci_repairs must be 1..8, got %d", ErrLimits, l.MaxCIRepair)
	case l.Deadline.IsZero():
		return fmt.Errorf("%w: deadline is required", ErrLimits)
	case !l.Deadline.After(now):
		return fmt.Errorf("%w: deadline %s is not in the future", ErrLimits, l.Deadline.UTC().Format(time.RFC3339))
	case l.Deadline.After(now.Add(HardMaxDeadline)):
		return fmt.Errorf("%w: deadline exceeds %s from now", ErrLimits, HardMaxDeadline)
	}
	return nil
}

// IntentSpec is what a human submits.
type IntentSpec struct {
	ID         string   `json:"id"`
	Objective  string   `json:"objective"`
	Repo       string   `json:"repo"`
	BaseBranch string   `json:"base_branch"`
	Acceptance []string `json:"acceptance"`
	Distill    bool     `json:"distill"`
	Ticket     string   `json:"ticket"`
	Limits     Limits   `json:"limits"`
}

// ticketPattern is a Jira issue key: an uppercase project key and a number.
var ticketPattern = regexp.MustCompile(`^[A-Z][A-Z0-9]+-[0-9]+$`)

// Validate checks the submission's own shape. Limits are validated
// separately so a caller can distinguish a bad budget from a bad objective.
func (s IntentSpec) Validate() error {
	switch {
	case strings.TrimSpace(s.Objective) == "":
		return errors.New("objective is required")
	case strings.TrimSpace(s.Repo) == "":
		return errors.New("repo is required")
	case strings.TrimSpace(s.BaseBranch) == "":
		return errors.New("base_branch is required")
	case len(s.Acceptance) == 0:
		return errors.New("acceptance needs at least one criterion")
	case s.Ticket != "" && !ticketPattern.MatchString(s.Ticket):
		return fmt.Errorf("ticket %q is not a Jira key such as BULL-71000", s.Ticket)
	}
	for _, a := range s.Acceptance {
		if strings.TrimSpace(a) == "" {
			return errors.New("acceptance contains an empty criterion")
		}
	}
	return nil
}

// Agent is one actor in the intent's tree. The controller is the sole writer.
type Agent struct {
	ID            string    `json:"id"`
	IntentID      string    `json:"intent_id"`
	ParentAgentID *string   `json:"parent_agent_id"`
	ReviewOf      *string   `json:"review_of"`
	Depth         int       `json:"depth"`
	Role          string    `json:"role"`
	Template      string    `json:"template"`
	Phase         string    `json:"phase"`
	Activity      string    `json:"activity"`
	ActorUID      string    `json:"actor_uid"`
	OMPSessionID  string    `json:"omp_session_id"`
	Branch        string    `json:"branch"`
	PRURL         string    `json:"pr_url"`
	HeadSHA       string    `json:"head_sha"`
	BaseSHA       string    `json:"base_sha"`
	CostUSD       float64   `json:"cost_usd"`
	CIRepairs     int       `json:"ci_repairs"`
	ReviewRound   int       `json:"review_round"`
	Objective     string    `json:"objective"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`

	// Filled by the API from the event log and the heartbeat column, never
	// written back. They answer whether an agent is working right now.
	LastHeartbeatAt *time.Time `json:"last_heartbeat_at,omitempty"`
	LastEventAt     *time.Time `json:"last_event_at,omitempty"`
	WaitingFor      string     `json:"waiting_for,omitempty"`
}

// RunSpec is the controller's initialization payload for an actor.
type RunSpec struct {
	IntentID        string   `json:"intent_id"`
	AgentID         string   `json:"agent_id"`
	ParentAgentID   *string  `json:"parent_agent_id"`
	ReviewOf        *string  `json:"review_of"`
	Depth           int      `json:"depth"`
	Role            string   `json:"role"`
	Objective       string   `json:"objective"`
	Acceptance      []string `json:"acceptance"`
	Repo            string   `json:"repo"`
	BaseBranch      string   `json:"base_branch"`
	Branch          string   `json:"branch"`
	BaseSHA         string   `json:"base_sha"`
	RegistryCommit  string   `json:"registry_commit"`
	Ticket          string   `json:"ticket"`
	Model           string   `json:"model"`
	ExpectedHeadSHA *string  `json:"expected_head_sha"`
	MaxCostUSD      float64  `json:"max_cost_usd"`
	MaxTimeSeconds  int64    `json:"max_time_seconds"`
	// RecoveryID names the crash this run resumes from. The actor reconciles
	// host calls and queues one continuation prompt per crash id, so a retried
	// initialization cannot queue a second one. Empty for a first start.
	RecoveryID string `json:"recovery_id,omitempty"`
}

// Event is one durable record in the intent log.
type Event struct {
	ID            int64           `json:"id"`
	EventUID      string          `json:"event_uid"`
	IntentID      string          `json:"intent_id"`
	AgentID       string          `json:"agent_id"`
	Type          string          `json:"type"`
	SourceQuality string          `json:"source_quality"`
	Payload       json.RawMessage `json:"payload"`
	CreatedAt     time.Time       `json:"created_at"`
}

// MaxEventPayload is the largest event payload stored inline. Larger content
// is written to an artifact and referenced by SHA-256.
const MaxEventPayload = 64 << 10

// Artifact is a byte blob kept outside the event log.
type Artifact struct {
	ID          string    `json:"id"`
	IntentID    string    `json:"intent_id"`
	AgentID     string    `json:"agent_id"`
	Kind        string    `json:"kind"`
	Name        string    `json:"name"`
	Path        string    `json:"path"`
	SHA256      string    `json:"sha256"`
	ContentType string    `json:"content_type"`
	Size        int64     `json:"size"`
	CreatedAt   time.Time `json:"created_at"`
}

// Intervention is a human decision the controller cannot make.
type Intervention struct {
	ID         string     `json:"id"`
	IntentID   string     `json:"intent_id"`
	AgentID    string     `json:"agent_id"`
	Question   string     `json:"question"`
	Context    string     `json:"context"`
	Status     string     `json:"status"`
	Answer     string     `json:"answer"`
	CreatedAt  time.Time  `json:"created_at"`
	ResolvedAt *time.Time `json:"resolved_at"`
}

// Intent is the read-model projection the API serves.
type Intent struct {
	ID         string    `json:"id"`
	Objective  string    `json:"objective"`
	Repo       string    `json:"repo"`
	BaseBranch string    `json:"base_branch"`
	Acceptance []string  `json:"acceptance"`
	Distill    bool      `json:"distill"`
	Ticket     string    `json:"ticket"`
	Limits     Limits    `json:"limits"`
	Phase      string    `json:"phase"`
	CostUSD    float64   `json:"cost_usd"`
	Reason     string    `json:"reason"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

// IsRoot reports whether the agent is the intent's coordinator.
func (a Agent) IsRoot() bool { return a.ParentAgentID == nil }

// Terminal reports whether no further actor work is expected for the phase.
func (a Agent) Terminal() bool {
	return a.Phase == AgentDeleted || a.Phase == AgentCrashed
}
