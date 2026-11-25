// Package store is minion's durable state: SQLite in WAL mode, one writer
// transaction per state change, events as the append-only record.
package store

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/west-david/minion/internal/domain"

	_ "modernc.org/sqlite"
)

//go:embed migrations.sql
var migrations string

// Sentinel errors. Callers switch on these; no method returns a partial write.
var (
	ErrNotFound        = errors.New("not found")
	ErrConflict        = errors.New("conflict")
	ErrPolicyDenied    = errors.New("policy denied")
	ErrBudgetExhausted = errors.New("budget exhausted")
)

// PolicyError names the rule that refused an action.
type PolicyError struct {
	Code   string
	Reason string
}

func (e *PolicyError) Error() string { return e.Reason }
func (e *PolicyError) Unwrap() error { return ErrPolicyDenied }

// BudgetError is a policy denial caused by an exhausted ceiling.
type BudgetError struct {
	Code   string
	Reason string
}

func (e *BudgetError) Error() string { return e.Reason }
func (e *BudgetError) Unwrap() error { return ErrBudgetExhausted }

// Store is a handle on the SQLite database.
type Store struct {
	db   *sql.DB
	path string
}

// Open creates or opens the database at path and applies migrations.
func Open(path string) (*Store, error) {
	q := url.Values{}
	q.Add("_pragma", "busy_timeout(5000)")
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "foreign_keys(1)")
	q.Add("_pragma", "synchronous(NORMAL)")
	q.Set("_txlock", "immediate")
	dsn := "file:" + path + "?" + q.Encode()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(4)
	if _, err := db.Exec(migrations); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrate %s: %w", path, err)
	}
	if err := addMissingColumns(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrate columns %s: %w", path, err)
	}
	return &Store{db: db, path: path}, nil
}

// columnMigration adds one column a database created by an earlier schema
// lacks. SQLite has no ADD COLUMN IF NOT EXISTS, so the ALTER runs only when
// table_info does not already list the column.
type columnMigration struct {
	table  string
	column string
	alter  string
}

var columnMigrations = []columnMigration{
	{"intents", "ticket", `ALTER TABLE intents ADD COLUMN ticket TEXT NOT NULL DEFAULT ''`},
	{"prompts", "done_at", `ALTER TABLE prompts ADD COLUMN done_at TEXT`},
}

func addMissingColumns(db *sql.DB) error {
	for _, m := range columnMigrations {
		present, err := hasColumn(db, m.table, m.column)
		if err != nil {
			return err
		}
		if present {
			continue
		}
		if _, err := db.Exec(m.alter); err != nil {
			return fmt.Errorf("%s.%s: %w", m.table, m.column, err)
		}
	}
	return nil
}

func hasColumn(db *sql.DB, table, column string) (bool, error) {
	rows, err := db.Query(`SELECT name FROM pragma_table_info(?)`, table)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return false, err
		}
		if name == column {
			return true, nil
		}
	}
	return false, rows.Err()
}

// Close releases the database.
func (s *Store) Close() error { return s.db.Close() }

// Path is the database file path, for diagnostics.
func (s *Store) Path() string { return s.path }

func now() time.Time        { return time.Now().UTC() }
func ts(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

func parseTime(v string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, v)
	if err != nil {
		return time.Time{}
	}
	return t
}

func nullString(v string) any {
	if v == "" {
		return nil
	}
	return v
}

func strOrNull(v sql.NullString) string {
	if v.Valid {
		return v.String
	}
	return ""
}

func ptrOrNil(v sql.NullString) *string {
	if v.Valid {
		out := v.String
		return &out
	}
	return nil
}

// ---------------------------------------------------------------- intents

// CreateIntent writes the intent, its root agent and the given events in one
// transaction.
func (s *Store) CreateIntent(ctx context.Context, spec domain.IntentSpec, root domain.Agent, events []domain.Event) error {
	acceptance, err := json.Marshal(spec.Acceptance)
	if err != nil {
		return fmt.Errorf("encode acceptance: %w", err)
	}
	limits, err := json.Marshal(spec.Limits)
	if err != nil {
		return fmt.Errorf("encode limits: %w", err)
	}
	t := ts(now())
	return s.withTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx,
			`INSERT INTO intents (id, objective, repo, base_branch, acceptance, distill, ticket, limits, phase, cost_usd, reason, created_at, updated_at)
			 VALUES (?,?,?,?,?,?,?,?,?,0,'',?,?)`,
			spec.ID, spec.Objective, spec.Repo, spec.BaseBranch, acceptance, boolInt(spec.Distill), spec.Ticket, limits,
			domain.IntentQueued, t, t)
		if err != nil {
			return fmt.Errorf("insert intent: %w", err)
		}
		if err := insertAgent(ctx, tx, root); err != nil {
			return err
		}
		if _, err := appendEvents(ctx, tx, events); err != nil {
			return err
		}
		return nil
	})
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// GetIntent loads one intent.
func (s *Store) GetIntent(ctx context.Context, id string) (domain.Intent, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT id, objective, repo, base_branch, acceptance, distill, ticket, limits, phase, cost_usd, reason, created_at, updated_at
		 FROM intents WHERE id = ?`, id)
	return scanIntent(row)
}

type scanner interface{ Scan(dest ...any) error }

func scanIntent(row scanner) (domain.Intent, error) {
	var (
		in         domain.Intent
		acceptance []byte
		limits     []byte
		distill    int
		created    string
		updated    string
	)
	if err := row.Scan(&in.ID, &in.Objective, &in.Repo, &in.BaseBranch, &acceptance, &distill, &in.Ticket, &limits,
		&in.Phase, &in.CostUSD, &in.Reason, &created, &updated); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return domain.Intent{}, fmt.Errorf("%w: intent", ErrNotFound)
		}
		return domain.Intent{}, err
	}
	if err := json.Unmarshal(acceptance, &in.Acceptance); err != nil {
		return domain.Intent{}, fmt.Errorf("decode acceptance: %w", err)
	}
	if err := json.Unmarshal(limits, &in.Limits); err != nil {
		return domain.Intent{}, fmt.Errorf("decode limits: %w", err)
	}
	in.Distill = distill != 0
	in.CreatedAt = parseTime(created)
	in.UpdatedAt = parseTime(updated)
	return in, nil
}

// ListIntents returns newest first.
func (s *Store) ListIntents(ctx context.Context) ([]domain.Intent, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, objective, repo, base_branch, acceptance, distill, ticket, limits, phase, cost_usd, reason, created_at, updated_at
		 FROM intents ORDER BY created_at DESC, id DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Intent
	for rows.Next() {
		in, err := scanIntent(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, in)
	}
	return out, rows.Err()
}

// SetIntentPhase moves an intent's phase and records why.
func (s *Store) SetIntentPhase(ctx context.Context, id, phase, reason string) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `UPDATE intents SET phase=?, reason=?, updated_at=? WHERE id=?`,
			phase, reason, ts(now()), id)
		if err != nil {
			return err
		}
		return expectRow(res, "intent")
	})
}

// SetIntentCost stores the recomputed tree cost.
func (s *Store) SetIntentCost(ctx context.Context, id string, cost float64) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `UPDATE intents SET cost_usd=?, updated_at=? WHERE id=?`,
			cost, ts(now()), id)
		return err
	})
}

// ---------------------------------------------------------------- agents

const agentColumns = `id, intent_id, parent_agent_id, review_of, depth, role, template, phase, activity,
	actor_uid, omp_session_id, branch, pr_url, head_sha, base_sha, cost_usd, ci_repairs, review_round, objective,
	created_at, updated_at, COALESCE(last_heartbeat_at, '')`

func insertAgent(ctx context.Context, tx *sql.Tx, a domain.Agent) error {
	t := ts(now())
	if !a.CreatedAt.IsZero() {
		t = ts(a.CreatedAt)
	}
	if a.Phase == "" {
		a.Phase = domain.AgentPending
	}
	if a.Activity == "" {
		a.Activity = domain.ActivityOffline
	}
	if a.Template == "" {
		a.Template = a.Role
	}
	_, err := tx.ExecContext(ctx,
		`INSERT INTO agents (id, intent_id, parent_agent_id, review_of, depth, role, template, phase, activity,
		   actor_uid, omp_session_id, branch, pr_url, head_sha, base_sha, cost_usd, ci_repairs, review_round, objective, created_at, updated_at)
		 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		a.ID, a.IntentID, a.ParentAgentID, a.ReviewOf, a.Depth, a.Role, a.Template, a.Phase, a.Activity,
		a.ActorUID, a.OMPSessionID, a.Branch, a.PRURL, a.HeadSHA, a.BaseSHA, a.CostUSD, a.CIRepairs, a.ReviewRound, a.Objective, t, t)
	if err != nil {
		return fmt.Errorf("insert agent %s: %w", a.ID, err)
	}
	return nil
}

// GetAgent loads one agent.
func (s *Store) GetAgent(ctx context.Context, id string) (domain.Agent, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+agentColumns+` FROM agents WHERE id=?`, id)
	return scanAgent(row)
}

func scanAgent(row scanner) (domain.Agent, error) {
	var (
		a                           domain.Agent
		parent, reviewOf            sql.NullString
		created, updated, heartbeat string
	)
	if err := row.Scan(&a.ID, &a.IntentID, &parent, &reviewOf, &a.Depth, &a.Role, &a.Template, &a.Phase,
		&a.Activity, &a.ActorUID, &a.OMPSessionID, &a.Branch, &a.PRURL, &a.HeadSHA, &a.BaseSHA, &a.CostUSD,
		&a.CIRepairs, &a.ReviewRound, &a.Objective, &created, &updated, &heartbeat); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return domain.Agent{}, fmt.Errorf("%w: agent", ErrNotFound)
		}
		return domain.Agent{}, err
	}
	a.ParentAgentID = ptrOrNil(parent)
	a.ReviewOf = ptrOrNil(reviewOf)
	a.CreatedAt = parseTime(created)
	a.UpdatedAt = parseTime(updated)
	if heartbeat != "" {
		t := parseTime(heartbeat)
		a.LastHeartbeatAt = &t
	}
	return a, nil
}

// AgentsByIntent lists an intent's tree in creation order.
func (s *Store) AgentsByIntent(ctx context.Context, intentID string) ([]domain.Agent, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+agentColumns+` FROM agents WHERE intent_id=? ORDER BY created_at, rowid`, intentID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Agent
	for rows.Next() {
		a, err := scanAgent(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// Children lists the direct children of an agent.
func (s *Store) Children(ctx context.Context, agentID string) ([]domain.Agent, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+agentColumns+` FROM agents WHERE parent_agent_id=? ORDER BY created_at, rowid`, agentID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Agent
	for rows.Next() {
		a, err := scanAgent(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// SetAgentPhase updates the infrastructure phase.
func (s *Store) SetAgentPhase(ctx context.Context, id, phase string) error {
	return s.execAgent(ctx, `UPDATE agents SET phase=?, updated_at=? WHERE id=?`, phase, ts(now()), id)
}

// SetAgentActivity updates the sticky-aware activity. blocked, completed and
// limits_exceeded stay until a prompt clears them.
func (s *Store) SetAgentActivity(ctx context.Context, id, activity string) error {
	return s.execAgent(ctx, `UPDATE agents SET activity=?, updated_at=? WHERE id=?`, activity, ts(now()), id)
}

// SetAgentActor binds the ATE actor identity and OMP session.
func (s *Store) SetAgentActor(ctx context.Context, id, actorUID, sessionID string) error {
	return s.execAgent(ctx, `UPDATE agents SET actor_uid=?, omp_session_id=?, updated_at=? WHERE id=?`,
		actorUID, sessionID, ts(now()), id)
}

// SetAgentHead records the coder's current head. A changed head invalidates
// prior review and check evidence by construction: both are keyed by SHA.
func (s *Store) SetAgentHead(ctx context.Context, id, headSHA, prURL string) error {
	return s.execAgent(ctx, `UPDATE agents SET head_sha=?, pr_url=?, updated_at=? WHERE id=?`,
		headSHA, prURL, ts(now()), id)
}

// SetAgentBase records the commit the agent's workspace was cut from.
func (s *Store) SetAgentBase(ctx context.Context, id, base string) error {
	return s.execAgent(ctx, `UPDATE agents SET base_sha=?, updated_at=? WHERE id=?`, base, ts(now()), id)
}

// SetAgentBranch records the controller-assigned branch.
func (s *Store) SetAgentBranch(ctx context.Context, id, branch string) error {
	return s.execAgent(ctx, `UPDATE agents SET branch=?, updated_at=? WHERE id=?`, branch, ts(now()), id)
}

// BumpReviewRound increments the review round for a coder head change.
func (s *Store) BumpReviewRound(ctx context.Context, id string) (int, error) {
	var round int
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		if err := tx.QueryRowContext(ctx, `SELECT review_round FROM agents WHERE id=?`, id).Scan(&round); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("%w: agent", ErrNotFound)
			}
			return err
		}
		round++
		_, err := tx.ExecContext(ctx, `UPDATE agents SET review_round=?, updated_at=? WHERE id=?`, round, ts(now()), id)
		return err
	})
	return round, err
}

// IncrementCIRepairs counts an automatic repair round.
func (s *Store) IncrementCIRepairs(ctx context.Context, id string) (int, error) {
	var n int
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		if err := tx.QueryRowContext(ctx, `SELECT ci_repairs FROM agents WHERE id=?`, id).Scan(&n); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("%w: agent", ErrNotFound)
			}
			return err
		}
		n++
		_, err := tx.ExecContext(ctx, `UPDATE agents SET ci_repairs=?, updated_at=? WHERE id=?`, n, ts(now()), id)
		return err
	})
	return n, err
}

// AddAgentCost adds a tree-reported delta and returns the new agent total.
func (s *Store) AddAgentCost(ctx context.Context, id string, delta float64) (float64, error) {
	var total float64
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		if err := tx.QueryRowContext(ctx, `SELECT cost_usd FROM agents WHERE id=?`, id).Scan(&total); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("%w: agent", ErrNotFound)
			}
			return err
		}
		if delta > 0 && delta > total {
			total = delta
		} else if delta > 0 {
			total += delta
		}
		_, err := tx.ExecContext(ctx, `UPDATE agents SET cost_usd=?, updated_at=? WHERE id=?`, total, ts(now()), id)
		return err
	})
	return total, err
}

// SetAgentCost stores the actor-reported session cost.
func (s *Store) SetAgentCost(ctx context.Context, id string, cost float64) error {
	return s.execAgent(ctx, `UPDATE agents SET cost_usd=?, updated_at=? WHERE id=?`, cost, ts(now()), id)
}

// TouchHeartbeat records liveness without changing activity.
func (s *Store) TouchHeartbeat(ctx context.Context, id string, cost float64) error {
	if cost > 0 {
		if _, err := s.AddAgentCost(ctx, id, cost); err != nil {
			return err
		}
	}
	_, err := s.db.ExecContext(ctx, `UPDATE agents SET last_heartbeat_at=? WHERE id=?`, ts(now()), id)
	return err
}

// TreeCost sums an intent's agent cost.
func (s *Store) TreeCost(ctx context.Context, intentID string) (float64, error) {
	var total float64
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(SUM(cost_usd),0) FROM agents WHERE intent_id=?`, intentID).Scan(&total)
	return total, err
}

func (s *Store) execAgent(ctx context.Context, q string, args ...any) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, q, args...)
		if err != nil {
			return err
		}
		return expectRow(res, "agent")
	})
}

func expectRow(res sql.Result, what string) error {
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("%w: %s", ErrNotFound, what)
	}
	return nil
}

// ---------------------------------------------------------------- spawns

// SpawnInput is one admission request. The child's identity is assigned by the
// caller; all ceilings come from the parent intent.
type SpawnInput struct {
	IntentID      string
	ParentAgentID string
	ToolCallID    string
	ChildID       string
	ReviewOf      *string
	Role          string
	Template      string
	Branch        string
	Objective     string
	Limits        domain.Limits
	Now           time.Time
	Events        []domain.Event
}

// SpawnResult reports the admitted (or already existing) child.
type SpawnResult struct {
	Child   domain.Agent
	Created bool
}

// AdmitSpawn is the single writer of child creation. It runs under BEGIN
// IMMEDIATE so two concurrent children cannot both consume the last budget
// slot, and it is idempotent on (intent, parent, tool call id).
func (s *Store) AdmitSpawn(ctx context.Context, in SpawnInput) (SpawnResult, error) {
	at := in.Now
	if at.IsZero() {
		at = now()
	}
	var out SpawnResult
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		var existing string
		err := tx.QueryRowContext(ctx,
			`SELECT child_agent_id FROM spawn_requests WHERE intent_id=? AND parent_agent_id=? AND tool_call_id=?`,
			in.IntentID, in.ParentAgentID, in.ToolCallID).Scan(&existing)
		if err == nil {
			child, err := getAgentTx(ctx, tx, existing)
			if err != nil {
				return err
			}
			out = SpawnResult{Child: child, Created: false}
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		parent, err := getAgentTx(ctx, tx, in.ParentAgentID)
		if err != nil {
			return err
		}
		if parent.IntentID != in.IntentID {
			return &PolicyError{Code: "lineage", Reason: "parent does not belong to this intent"}
		}
		if parent.Role != domain.RoleCoordinator && parent.Role != domain.RoleCoder {
			return &PolicyError{Code: "role_not_allowed", Reason: parent.Role + " may not spawn"}
		}
		switch parent.Phase {
		case domain.AgentRunning, domain.AgentResuming, domain.AgentSuspended:
		default:
			return &PolicyError{Code: "parent_not_active", Reason: "parent phase " + parent.Phase + " may not spawn"}
		}
		depth := parent.Depth + 1
		if depth > in.Limits.MaxDepth {
			return &PolicyError{Code: "depth_exceeded", Reason: fmt.Sprintf("depth %d exceeds max_depth %d", depth, in.Limits.MaxDepth)}
		}
		if !in.Limits.Deadline.IsZero() && at.After(in.Limits.Deadline) {
			return &PolicyError{Code: "deadline_exceeded", Reason: "intent deadline has passed"}
		}
		var count int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM agents WHERE intent_id=?`, in.IntentID).Scan(&count); err != nil {
			return err
		}
		if count >= in.Limits.MaxAgents {
			return &BudgetError{Code: "agent_limit", Reason: fmt.Sprintf("intent already has %d agents (max %d)", count, in.Limits.MaxAgents)}
		}
		var cost float64
		if err := tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(cost_usd),0) FROM agents WHERE intent_id=?`, in.IntentID).Scan(&cost); err != nil {
			return err
		}
		if cost >= in.Limits.MaxCostUSD {
			return &BudgetError{Code: "cost_exhausted", Reason: fmt.Sprintf("tree cost $%.2f reached max $%.2f", cost, in.Limits.MaxCostUSD)}
		}

		// A model that repeats the same objective in a later turn gets the
		// child it already has instead of a duplicate actor and pull request.
		if in.Role == domain.RoleCoder {
			var same string
			err := tx.QueryRowContext(ctx,
				`SELECT id FROM agents WHERE parent_agent_id=? AND role='coder' AND objective=?
				 AND phase NOT IN (?,?) ORDER BY created_at LIMIT 1`,
				parent.ID, in.Objective, domain.AgentCrashed, domain.AgentDeleted).Scan(&same)
			if err == nil {
				child, err := getAgentTx(ctx, tx, same)
				if err != nil {
					return err
				}
				out = SpawnResult{Child: child, Created: false}
				return nil
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			// A paraphrase of the same task is the same task. Branch slugs
			// already collapse wording to a stable name, so two objectives
			// with one slug are one job: refuse the second coder and let the
			// parent steer the live one.
			if err := denyDuplicateCoder(ctx, tx, parent.ID, in.Objective); err != nil {
				return err
			}
		}
		child := domain.Agent{
			ID:            in.ChildID,
			IntentID:      in.IntentID,
			ParentAgentID: &parent.ID,
			ReviewOf:      in.ReviewOf,
			Depth:         depth,
			Role:          in.Role,
			Template:      in.Template,
			Phase:         domain.AgentPending,
			Activity:      domain.ActivityOffline,
			Branch:        in.Branch,
			Objective:     in.Objective,
		}
		if err := insertAgent(ctx, tx, child); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO spawn_requests (intent_id, parent_agent_id, tool_call_id, child_agent_id, created_at)
			 VALUES (?,?,?,?,?)`,
			in.IntentID, parent.ID, in.ToolCallID, child.ID, ts(at)); err != nil {
			return fmt.Errorf("record spawn: %w", err)
		}
		if _, err := appendEvents(ctx, tx, in.Events); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE intents SET updated_at=? WHERE id=?`, ts(at), in.IntentID); err != nil {
			return err
		}
		stored, err := getAgentTx(ctx, tx, child.ID)
		if err != nil {
			return err
		}
		out = SpawnResult{Child: stored, Created: true}
		return nil
	})
	return out, err
}

// denyDuplicateCoder refuses a second live coder whose objective normalises to
// the same slug as one already running under the same parent.
func denyDuplicateCoder(ctx context.Context, tx *sql.Tx, parentID, objective string) error {
	slug := NormalizeName(objective)
	if slug == "" {
		return nil
	}
	rows, err := tx.QueryContext(ctx,
		`SELECT id, objective FROM agents WHERE parent_agent_id=? AND role='coder'
		 AND phase NOT IN (?,?) ORDER BY created_at`,
		parentID, domain.AgentCrashed, domain.AgentDeleted)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, existing string
		if err := rows.Scan(&id, &existing); err != nil {
			return err
		}
		if NormalizeName(existing) == slug {
			return &PolicyError{
				Code:   "duplicate_spawn",
				Reason: "a coder for this objective is already active: " + id + " (list_children, then message_agent it)",
			}
		}
	}
	return rows.Err()
}

// SpawnRecorded reports whether a tool call already created a child.
func (s *Store) SpawnRecorded(ctx context.Context, parentID, toolCallID string) (bool, error) {
	var one int
	err := s.db.QueryRowContext(ctx,
		`SELECT 1 FROM spawn_requests WHERE parent_agent_id=? AND tool_call_id=?`, parentID, toolCallID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func getAgentTx(ctx context.Context, tx *sql.Tx, id string) (domain.Agent, error) {
	row := tx.QueryRowContext(ctx, `SELECT `+agentColumns+` FROM agents WHERE id=?`, id)
	return scanAgent(row)
}

// ---------------------------------------------------------------- events

// AppendEvents inserts events idempotently by (intent_id, event_uid) and
// records the per-agent acknowledgement.
func (s *Store) AppendEvents(ctx context.Context, events []domain.Event) ([]string, error) {
	var acked []string
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		var err error
		acked, err = appendEvents(ctx, tx, events)
		return err
	})
	return acked, err
}

func appendEvents(ctx context.Context, tx *sql.Tx, events []domain.Event) ([]string, error) {
	acked := make([]string, 0, len(events))
	for _, e := range events {
		if e.EventUID == "" {
			return nil, fmt.Errorf("%w: event without uid", ErrConflict)
		}
		if len(e.Payload) > domain.MaxEventPayload {
			return nil, fmt.Errorf("%w: event %s payload %d bytes exceeds %d", ErrConflict, e.EventUID, len(e.Payload), domain.MaxEventPayload)
		}
		payload := e.Payload
		if len(payload) == 0 {
			payload = json.RawMessage(`{}`)
		}
		at := e.CreatedAt
		if at.IsZero() {
			at = now()
		}
		_, err := tx.ExecContext(ctx,
			`INSERT INTO events (event_uid, intent_id, agent_id, type, source_quality, payload, created_at)
			 VALUES (?,?,?,?,?,?,?) ON CONFLICT (intent_id, event_uid) DO NOTHING`,
			e.EventUID, e.IntentID, e.AgentID, e.Type, e.SourceQuality, []byte(payload), ts(at))
		if err != nil {
			return nil, fmt.Errorf("insert event %s: %w", e.EventUID, err)
		}
		if e.AgentID != "" {
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO actor_outbox_acks (agent_id, event_uid, acked_at) VALUES (?,?,?)
				 ON CONFLICT (agent_id, event_uid) DO NOTHING`, e.AgentID, e.EventUID, ts(at)); err != nil {
				return nil, err
			}
		}
		// The actor's completion evidence and the event that explains it commit
		// together, so a prompt is never done without its result on record. A
		// replayed event lands on the same row and changes nothing.
		if e.AgentID != "" && e.Type == "minion.prompt_result" {
			var p struct {
				RequestID string `json:"request_id"`
			}
			if err := json.Unmarshal(payload, &p); err == nil && p.RequestID != "" {
				if _, err := tx.ExecContext(ctx,
					`UPDATE prompts SET status='done', done_at=? WHERE agent_id=? AND request_id=?`,
					ts(at), e.AgentID, p.RequestID); err != nil {
					return nil, fmt.Errorf("complete prompt %s: %w", p.RequestID, err)
				}
			}
		}
		acked = append(acked, e.EventUID)
	}
	return acked, nil
}

// EventsAfter returns events ordered by id, starting above afterID.
func (s *Store) EventsAfter(ctx context.Context, intentID string, afterID int64, limit int) ([]domain.Event, error) {
	if limit <= 0 || limit > 1000 {
		limit = 500
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, event_uid, intent_id, agent_id, type, source_quality, payload, created_at
		 FROM events WHERE intent_id=? AND id>? ORDER BY id LIMIT ?`, intentID, afterID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Event
	for rows.Next() {
		var (
			e       domain.Event
			payload []byte
			created string
		)
		if err := rows.Scan(&e.ID, &e.EventUID, &e.IntentID, &e.AgentID, &e.Type, &e.SourceQuality, &payload, &created); err != nil {
			return nil, err
		}
		e.Payload = append(json.RawMessage(nil), payload...)
		e.CreatedAt = parseTime(created)
		out = append(out, e)
	}
	return out, rows.Err()
}

// EventsForIntent returns the whole log, oldest first.
func (s *Store) EventsForIntent(ctx context.Context, intentID string) ([]domain.Event, error) {
	return s.EventsAfter(ctx, intentID, 0, 1000)
}

// EventsTail returns the newest limit events, oldest first. A long run's log
// does not fit a snapshot; the console tails the rest over SSE.
func (s *Store) EventsTail(ctx context.Context, intentID string, limit int) ([]domain.Event, error) {
	if limit <= 0 {
		limit = 500
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, event_uid, intent_id, agent_id, type, source_quality, payload, created_at
		 FROM events WHERE intent_id=? ORDER BY id DESC LIMIT ?`, intentID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Event
	for rows.Next() {
		var (
			e       domain.Event
			payload []byte
			created string
		)
		if err := rows.Scan(&e.ID, &e.EventUID, &e.IntentID, &e.AgentID, &e.Type, &e.SourceQuality, &payload, &created); err != nil {
			return nil, err
		}
		e.Payload = append(json.RawMessage(nil), payload...)
		e.CreatedAt = parseTime(created)
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out, nil
}

// AckedEvents lists the event UIDs an agent has had acknowledged, for
// supervisor recovery.
func (s *Store) AckedEvents(ctx context.Context, agentID string) (map[string]bool, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT event_uid FROM actor_outbox_acks WHERE agent_id=?`, agentID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var uid string
		if err := rows.Scan(&uid); err != nil {
			return nil, err
		}
		out[uid] = true
	}
	return out, rows.Err()
}

// ---------------------------------------------------------------- artifacts

// PutArtifact records a stored artifact by ID.
func (s *Store) PutArtifact(ctx context.Context, a domain.Artifact) error {
	if a.CreatedAt.IsZero() {
		a.CreatedAt = now()
	}
	return s.withTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx,
			`INSERT INTO artifacts (id, intent_id, agent_id, kind, name, path, sha256, content_type, size, created_at)
			 VALUES (?,?,?,?,?,?,?,?,?,?)`,
			a.ID, a.IntentID, a.AgentID, a.Kind, a.Name, a.Path, a.SHA256, a.ContentType, a.Size, ts(a.CreatedAt))
		return err
	})
}

// GetArtifact loads one artifact record.
func (s *Store) GetArtifact(ctx context.Context, id string) (domain.Artifact, error) {
	var (
		a       domain.Artifact
		created string
	)
	err := s.db.QueryRowContext(ctx,
		`SELECT id, intent_id, agent_id, kind, name, path, sha256, content_type, size, created_at
		 FROM artifacts WHERE id=?`, id).
		Scan(&a.ID, &a.IntentID, &a.AgentID, &a.Kind, &a.Name, &a.Path, &a.SHA256, &a.ContentType, &a.Size, &created)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Artifact{}, fmt.Errorf("%w: artifact", ErrNotFound)
	}
	if err != nil {
		return domain.Artifact{}, err
	}
	a.CreatedAt = parseTime(created)
	return a, nil
}

// ArtifactsByIntent lists an intent's artifacts newest first.
func (s *Store) ArtifactsByIntent(ctx context.Context, intentID string) ([]domain.Artifact, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, intent_id, agent_id, kind, name, path, sha256, content_type, size, created_at
		 FROM artifacts WHERE intent_id=? ORDER BY created_at DESC, id DESC`, intentID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Artifact
	for rows.Next() {
		var (
			a       domain.Artifact
			created string
		)
		if err := rows.Scan(&a.ID, &a.IntentID, &a.AgentID, &a.Kind, &a.Name, &a.Path, &a.SHA256, &a.ContentType, &a.Size, &created); err != nil {
			return nil, err
		}
		a.CreatedAt = parseTime(created)
		out = append(out, a)
	}
	return out, rows.Err()
}

// ---------------------------------------------------------------- prompts

// EnqueuePrompt records a prompt exactly once per (agent, request id).
func (s *Store) EnqueuePrompt(ctx context.Context, agentID, requestID, message string) (bool, error) {
	created := false
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx,
			`INSERT INTO prompts (agent_id, request_id, message, status, created_at) VALUES (?,?,?,?,?)
			 ON CONFLICT (agent_id, request_id) DO NOTHING`,
			agentID, requestID, message, "pending", ts(now()))
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		created = n > 0
		return nil
	})
	return created, err
}

// Prompt is one queued message for an actor.
type Prompt struct {
	RequestID string
	Message   string
}

// PendingPrompts returns unsent prompts for an agent in insertion order.
func (s *Store) PendingPrompts(ctx context.Context, agentID string) ([]Prompt, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT request_id, message FROM prompts WHERE agent_id=? AND status='pending' ORDER BY created_at, rowid`, agentID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Prompt
	for rows.Next() {
		var p Prompt
		if err := rows.Scan(&p.RequestID, &p.Message); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// MarkPromptSent records that the actor accepted one request. The success of a
// different request never marks this one: prompts are queued concurrently, and
// a blanket update would hide a message that was never delivered.
func (s *Store) MarkPromptSent(ctx context.Context, agentID, requestID string) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx,
			`UPDATE prompts SET status='sent', sent_at=? WHERE agent_id=? AND request_id=? AND status='pending'`,
			ts(now()), agentID, requestID)
		return err
	})
}

// RequeueInFlightPrompts returns every prompt the controller believed was
// delivered to pending. A reverted actor lost whatever it had not completed,
// so a sent row is not evidence of a turn that happened; the replayed prompt is
// the cheaper error.
func (s *Store) RequeueInFlightPrompts(ctx context.Context, agentID string) ([]string, error) {
	var ids []string
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx,
			`SELECT request_id FROM prompts WHERE agent_id=? AND status='sent' ORDER BY created_at, rowid`, agentID)
		if err != nil {
			return err
		}
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			ids = append(ids, id)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if len(ids) == 0 {
			return nil
		}
		_, err = tx.ExecContext(ctx,
			`UPDATE prompts SET status='pending', sent_at=NULL WHERE agent_id=? AND status='sent'`, agentID)
		return err
	})
	return ids, err
}

// ParentUpdateFingerprint returns the fingerprint of the snapshot last
// delivered to a parent, or "" when none has been delivered.
func (s *Store) ParentUpdateFingerprint(ctx context.Context, agentID string) (string, error) {
	var fp string
	err := s.db.QueryRowContext(ctx, `SELECT fingerprint FROM parent_updates WHERE agent_id=?`, agentID).Scan(&fp)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("store: parent update fingerprint: %w", err)
	}
	return fp, nil
}

// SetParentUpdateFingerprint records the snapshot that was just delivered.
func (s *Store) SetParentUpdateFingerprint(ctx context.Context, agentID, fingerprint string) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx,
			`INSERT INTO parent_updates (agent_id, fingerprint, updated_at) VALUES (?,?,?)
			 ON CONFLICT (agent_id) DO UPDATE SET fingerprint=excluded.fingerprint, updated_at=excluded.updated_at`,
			agentID, fingerprint, ts(now()))
		return err
	})
}

// ---------------------------------------------------------------- interventions

// OpenIntervention records a question for a human.
func (s *Store) OpenIntervention(ctx context.Context, in domain.Intervention) error {
	if in.CreatedAt.IsZero() {
		in.CreatedAt = now()
	}
	return s.withTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx,
			`INSERT INTO interventions (id, intent_id, agent_id, question, context, status, answer, created_at)
			 VALUES (?,?,?,?,?,?,?,?)`,
			in.ID, in.IntentID, in.AgentID, in.Question, in.Context, domain.InterventionOpen, "", ts(in.CreatedAt))
		return err
	})
}

// ResolveIntervention answers an open intervention.
func (s *Store) ResolveIntervention(ctx context.Context, id, answer string) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx,
			`UPDATE interventions SET status=?, answer=?, resolved_at=? WHERE id=? AND status='open'`,
			domain.InterventionResolved, answer, ts(now()), id)
		if err != nil {
			return err
		}
		return expectRow(res, "open intervention")
	})
}

// Interventions lists an intent's interventions, open first.
func (s *Store) Interventions(ctx context.Context, intentID string) ([]domain.Intervention, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, intent_id, agent_id, question, context, status, answer, created_at, resolved_at
		 FROM interventions WHERE intent_id=? ORDER BY CASE status WHEN 'open' THEN 0 ELSE 1 END, created_at DESC`, intentID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Intervention
	for rows.Next() {
		var (
			i        domain.Intervention
			created  string
			resolved sql.NullString
		)
		if err := rows.Scan(&i.ID, &i.IntentID, &i.AgentID, &i.Question, &i.Context, &i.Status, &i.Answer, &created, &resolved); err != nil {
			return nil, err
		}
		i.CreatedAt = parseTime(created)
		if resolved.Valid {
			t := parseTime(resolved.String)
			i.ResolvedAt = &t
		}
		out = append(out, i)
	}
	return out, rows.Err()
}

// GetIntervention loads one intervention.
func (s *Store) GetIntervention(ctx context.Context, id string) (domain.Intervention, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, intent_id, agent_id, question, context, status, answer, created_at, resolved_at
		 FROM interventions WHERE id=?`, id)
	if err != nil {
		return domain.Intervention{}, err
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return domain.Intervention{}, err
		}
		return domain.Intervention{}, fmt.Errorf("%w: intervention", ErrNotFound)
	}
	var (
		i        domain.Intervention
		created  string
		resolved sql.NullString
	)
	if err := rows.Scan(&i.ID, &i.IntentID, &i.AgentID, &i.Question, &i.Context, &i.Status, &i.Answer, &created, &resolved); err != nil {
		return domain.Intervention{}, err
	}
	i.CreatedAt = parseTime(created)
	if resolved.Valid {
		t := parseTime(resolved.String)
		i.ResolvedAt = &t
	}
	return i, nil
}

// OpenInterventionCount counts an intent's unresolved questions.
func (s *Store) OpenInterventionCount(ctx context.Context, intentID string) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM interventions WHERE intent_id=? AND status='open'`, intentID).Scan(&n)
	return n, err
}

// ---------------------------------------------------------------- results

// Result is a coder's published outcome.
type Result struct {
	ID        string    `json:"id"`
	IntentID  string    `json:"intent_id"`
	AgentID   string    `json:"agent_id"`
	Summary   string    `json:"summary"`
	Title     string    `json:"title"`
	HeadSHA   string    `json:"head_sha"`
	Evidence  string    `json:"evidence"`
	CreatedAt time.Time `json:"created_at"`
}

// PutResult stores a coder result, replacing the same agent's previous one.
func (s *Store) PutResult(ctx context.Context, r Result) error {
	if r.CreatedAt.IsZero() {
		r.CreatedAt = now()
	}
	return s.withTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx,
			`INSERT INTO results (id, intent_id, agent_id, summary, title, head_sha, evidence, created_at)
			 VALUES (?,?,?,?,?,?,?,?)
			 ON CONFLICT (id) DO UPDATE SET summary=excluded.summary, title=excluded.title,
			   head_sha=excluded.head_sha, evidence=excluded.evidence, created_at=excluded.created_at`,
			r.ID, r.IntentID, r.AgentID, r.Summary, r.Title, r.HeadSHA, r.Evidence, ts(r.CreatedAt))
		return err
	})
}

// Results lists an intent's results.
func (s *Store) Results(ctx context.Context, intentID string) ([]Result, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, intent_id, agent_id, summary, title, head_sha, evidence, created_at
		 FROM results WHERE intent_id=? ORDER BY created_at`, intentID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Result
	for rows.Next() {
		var (
			r       Result
			created string
		)
		if err := rows.Scan(&r.ID, &r.IntentID, &r.AgentID, &r.Summary, &r.Title, &r.HeadSHA, &r.Evidence, &created); err != nil {
			return nil, err
		}
		r.CreatedAt = parseTime(created)
		out = append(out, r)
	}
	return out, rows.Err()
}

// ---------------------------------------------------------------- reviews

// Review is one reviewer's verdict on one coder head.
type Review struct {
	CoderAgentID  string    `json:"coder_agent_id"`
	HeadSHA       string    `json:"head_sha"`
	ReviewAgentID string    `json:"review_agent_id"`
	Verdict       string    `json:"verdict"`
	Summary       string    `json:"summary"`
	Findings      string    `json:"findings"`
	Evidence      string    `json:"evidence"`
	CreatedAt     time.Time `json:"created_at"`
}

// PutReview records the verdict for a head. A second verdict for the same head
// from the same reviewer overwrites; a different reviewer cannot.
func (s *Store) PutReview(ctx context.Context, r Review) error {
	if r.CreatedAt.IsZero() {
		r.CreatedAt = now()
	}
	return s.withTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx,
			`INSERT INTO reviews (coder_agent_id, head_sha, review_agent_id, verdict, summary, findings, evidence, created_at)
			 VALUES (?,?,?,?,?,?,?,?)
			 ON CONFLICT (coder_agent_id, head_sha) DO UPDATE SET
			   verdict=excluded.verdict, summary=excluded.summary, findings=excluded.findings,
			   evidence=excluded.evidence, created_at=excluded.created_at
			 WHERE reviews.review_agent_id = excluded.review_agent_id`,
			r.CoderAgentID, r.HeadSHA, r.ReviewAgentID, r.Verdict, r.Summary, r.Findings, r.Evidence, ts(r.CreatedAt))
		return err
	})
}

// ReviewFor returns the verdict recorded for a coder head.
func (s *Store) ReviewFor(ctx context.Context, coderAgentID, headSHA string) (Review, error) {
	var (
		r       Review
		created string
	)
	err := s.db.QueryRowContext(ctx,
		`SELECT coder_agent_id, head_sha, review_agent_id, verdict, summary, findings, evidence, created_at
		 FROM reviews WHERE coder_agent_id=? AND head_sha=?`, coderAgentID, headSHA).
		Scan(&r.CoderAgentID, &r.HeadSHA, &r.ReviewAgentID, &r.Verdict, &r.Summary, &r.Findings, &r.Evidence, &created)
	if errors.Is(err, sql.ErrNoRows) {
		return Review{}, fmt.Errorf("%w: review", ErrNotFound)
	}
	if err != nil {
		return Review{}, err
	}
	r.CreatedAt = parseTime(created)
	return r, nil
}

// ---------------------------------------------------------------- checks

// Check is one CI check run at a head.
type Check struct {
	Repo       string    `json:"repo"`
	HeadSHA    string    `json:"head_sha"`
	Name       string    `json:"name"`
	Status     string    `json:"status"`
	Conclusion string    `json:"conclusion"`
	Details    string    `json:"details"`
	UpdatedAt  time.Time `json:"updated_at"`
}

// PutChecks replaces the check set for (repo, head).
func (s *Store) PutChecks(ctx context.Context, repo, head string, checks []Check) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `DELETE FROM checks WHERE repo=? AND head_sha=?`, repo, head); err != nil {
			return err
		}
		for _, c := range checks {
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO checks (repo, head_sha, name, status, conclusion, details, updated_at)
				 VALUES (?,?,?,?,?,?,?)`,
				repo, head, c.Name, c.Status, c.Conclusion, c.Details, ts(now())); err != nil {
				return err
			}
		}
		return nil
	})
}

// Checks lists the recorded check set for a head.
func (s *Store) Checks(ctx context.Context, repo, head string) ([]Check, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT repo, head_sha, name, status, conclusion, details, updated_at
		 FROM checks WHERE repo=? AND head_sha=? ORDER BY name`, repo, head)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Check
	for rows.Next() {
		var (
			c       Check
			updated string
		)
		if err := rows.Scan(&c.Repo, &c.HeadSHA, &c.Name, &c.Status, &c.Conclusion, &c.Details, &updated); err != nil {
			return nil, err
		}
		c.UpdatedAt = parseTime(updated)
		out = append(out, c)
	}
	return out, rows.Err()
}

// ---------------------------------------------------------------- proposals

// Proposal is a distiller's registry change.
type Proposal struct {
	ID         string     `json:"id"`
	IntentID   string     `json:"intent_id"`
	AgentID    string     `json:"agent_id"`
	Kind       string     `json:"kind"`
	Name       string     `json:"name"`
	Branch     string     `json:"branch"`
	PRURL      string     `json:"pr_url"`
	HeadSHA    string     `json:"head_sha"`
	Status     string     `json:"status"`
	CreatedAt  time.Time  `json:"created_at"`
	PromotedAt *time.Time `json:"promoted_at"`
}

// PutProposal records a registry proposal.
func (s *Store) PutProposal(ctx context.Context, p Proposal) error {
	if p.CreatedAt.IsZero() {
		p.CreatedAt = now()
	}
	return s.withTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx,
			`INSERT INTO proposals (id, intent_id, agent_id, kind, name, branch, pr_url, head_sha, status, created_at)
			 VALUES (?,?,?,?,?,?,?,?,?,?)`,
			p.ID, p.IntentID, p.AgentID, p.Kind, p.Name, p.Branch, p.PRURL, p.HeadSHA, p.Status, ts(p.CreatedAt))
		return err
	})
}

// Proposals lists proposals newest first.
func (s *Store) Proposals(ctx context.Context) ([]Proposal, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, intent_id, agent_id, kind, name, branch, pr_url, head_sha, status, created_at, promoted_at
		 FROM proposals ORDER BY created_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Proposal
	for rows.Next() {
		p, err := scanProposal(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// GetProposal loads one proposal.
func (s *Store) GetProposal(ctx context.Context, id string) (Proposal, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, intent_id, agent_id, kind, name, branch, pr_url, head_sha, status, created_at, promoted_at
		 FROM proposals WHERE id=?`, id)
	if err != nil {
		return Proposal{}, err
	}
	defer rows.Close()
	if !rows.Next() {
		return Proposal{}, fmt.Errorf("%w: proposal", ErrNotFound)
	}
	return scanProposal(rows)
}

func scanProposal(row scanner) (Proposal, error) {
	var (
		p        Proposal
		created  string
		promoted sql.NullString
	)
	if err := row.Scan(&p.ID, &p.IntentID, &p.AgentID, &p.Kind, &p.Name, &p.Branch, &p.PRURL, &p.HeadSHA,
		&p.Status, &created, &promoted); err != nil {
		return Proposal{}, err
	}
	p.CreatedAt = parseTime(created)
	if promoted.Valid {
		t := parseTime(promoted.String)
		p.PromotedAt = &t
	}
	return p, nil
}

// MarkProposalPromoted flips a proposal to promoted exactly once.
func (s *Store) MarkProposalPromoted(ctx context.Context, id string) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx,
			`UPDATE proposals SET status='promoted', promoted_at=? WHERE id=? AND status='proposed'`,
			ts(now()), id)
		if err != nil {
			return err
		}
		return expectRow(res, "proposed proposal")
	})
}

// ---------------------------------------------------------------- helpers

func (s *Store) withTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

// NormalizeName lowercases and kebab-cases a display name for branch slugs.
func NormalizeName(s string) string {
	var b strings.Builder
	dash := false
	for _, r := range strings.ToLower(s) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
			dash = false
		default:
			if !dash && b.Len() > 0 {
				b.WriteByte('-')
				dash = true
			}
		}
	}
	return strings.Trim(b.String(), "-")
}

// LastEventByAgent returns the newest event time per agent for an intent. The
// event tail cannot answer this: high-frequency stream frames push a quiet
// agent's last event out of any fixed window.
func (s *Store) LastEventByAgent(ctx context.Context, intentID string) (map[string]time.Time, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT agent_id, MAX(created_at) FROM events
		WHERE intent_id = ? AND agent_id <> ''
		GROUP BY agent_id`, intentID)
	if err != nil {
		return nil, fmt.Errorf("store: last event by agent: %w", err)
	}
	defer rows.Close()
	out := map[string]time.Time{}
	for rows.Next() {
		var (
			agentID string
			created string
		)
		if err := rows.Scan(&agentID, &created); err != nil {
			return nil, fmt.Errorf("store: last event by agent: %w", err)
		}
		out[agentID] = parseTime(created)
	}
	return out, rows.Err()
}

// StaleParents returns the agents whose children reported after the parent's
// last prompt. It is the durable form of a pending wakeup: the notify timer
// lives in memory, so a controller restart would otherwise swallow the update.
// Timestamps are compared here rather than in SQL because RFC3339Nano trims
// trailing zeros and does not order lexicographically.
func (s *Store) StaleParents(ctx context.Context, intentID string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT p.id,
		       (SELECT MAX(e.created_at) FROM events e
		          JOIN agents c ON c.id = e.agent_id
		         WHERE c.parent_agent_id = p.id
		           AND e.type IN ('result_published','review_submitted','checks_updated')),
		       (SELECT MAX(pr.created_at) FROM prompts pr WHERE pr.agent_id = p.id)
		FROM agents p
		WHERE p.intent_id = ?
		  AND p.phase IN (?,?,?,?,?)
		  AND EXISTS (SELECT 1 FROM agents c WHERE c.parent_agent_id = p.id)`,
		intentID, domain.AgentPending, domain.AgentResuming, domain.AgentRunning, domain.AgentSuspending, domain.AgentSuspended)
	if err != nil {
		return nil, fmt.Errorf("store: stale parents: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var (
			parentID string
			childAt  sql.NullString
			promptAt sql.NullString
		)
		if err := rows.Scan(&parentID, &childAt, &promptAt); err != nil {
			return nil, fmt.Errorf("store: stale parents: %w", err)
		}
		if !childAt.Valid {
			continue
		}
		newest := parseTime(childAt.String)
		if promptAt.Valid && !newest.After(parseTime(promptAt.String)) {
			continue
		}
		out = append(out, parentID)
	}
	return out, rows.Err()
}

// QueuedReasons returns the newest agent_queued reason per agent.
func (s *Store) QueuedReasons(ctx context.Context, intentID string) (map[string]string, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT e.agent_id, e.payload FROM events e
		WHERE e.intent_id = ? AND e.type = 'agent_queued'
		  AND e.id = (SELECT MAX(x.id) FROM events x
		              WHERE x.intent_id = e.intent_id AND x.agent_id = e.agent_id AND x.type = 'agent_queued')`,
		intentID)
	if err != nil {
		return nil, fmt.Errorf("store: queued reasons: %w", err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var (
			agentID string
			payload string
		)
		if err := rows.Scan(&agentID, &payload); err != nil {
			return nil, fmt.Errorf("store: queued reasons: %w", err)
		}
		var p struct {
			Reason string `json:"reason"`
		}
		if json.Unmarshal([]byte(payload), &p) == nil && p.Reason != "" {
			out[agentID] = p.Reason
		}
	}
	return out, rows.Err()
}
