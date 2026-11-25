package actor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	omprpc "github.com/can1357/oh-my-pi/sdk/go/omp-rpc"

	"github.com/west-david/minion/internal/domain"
)

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// hostTools builds the role's tool set. A tool a role may not use is not
// registered at all: the agent cannot call what the actor does not expose.
func (s *Supervisor) hostTools(role *roleBundle) []omprpc.HostTool {
	allowed := allowedHostTools(s.run.Role)
	var out []omprpc.HostTool
	add := func(name, description string, params map[string]json.RawMessage, handler omprpc.HostToolHandler) {
		if !allowed[name] {
			return
		}
		out = append(out, omprpc.HostTool{
			Definition: omprpc.HostToolDefinition{
				Name:        name,
				Description: description,
				Parameters:  params,
				// Essential keeps the tool at the top level instead of being
				// mounted as an xd:// device, which is what dumpTools reports.
				LoadMode: omprpc.Ptr(omprpc.ToolLoadModeEssential),
			},
			Handler: s.journaled(name, handler),
		})
	}
	add("spawn_agent", "Create a child agent actor for a separable task. Returns its id, level and remaining budget. Idempotent per tool call.",
		object(map[string]json.RawMessage{
			"objective":  json.RawMessage(`{"type":"string","description":"What the child must achieve, naming files and the verification command."}`),
			"acceptance": json.RawMessage(`{"type":"array","items":{"type":"string"},"minItems":1}`),
		}, "objective", "acceptance"),
		s.handleSpawn)

	add("list_children", "List your direct children from controller state, with outcome and evidence.",
		object(nil), s.handleChildren)

	add("message_agent", "Send a message to a direct child or your direct parent.",
		object(map[string]json.RawMessage{
			"agent_id": json.RawMessage(`{"type":"string"}`),
			"message":  json.RawMessage(`{"type":"string"}`),
		}, "agent_id", "message"),
		s.handleMessage)

	add("publish_result", "Publish your committed head. The controller verifies HEAD, stores a Git bundle, and opens a draft pull request.",
		object(map[string]json.RawMessage{
			"summary":  json.RawMessage(`{"type":"string"}`),
			"title":    json.RawMessage(`{"type":"string"}`),
			"head_sha": json.RawMessage(`{"type":"string"}`),
			"evidence": json.RawMessage(`{"type":"object","description":"Commands you ran and their outcome."}`),
		}, "summary", "title", "head_sha"),
		s.handlePublishResult)

	add("submit_review", "Submit your verdict for the assigned coder head.",
		object(map[string]json.RawMessage{
			"verdict":  json.RawMessage(`{"type":"string","enum":["approve","request_changes"]}`),
			"summary":  json.RawMessage(`{"type":"string"}`),
			"findings": json.RawMessage(`{"type":"array","items":{"type":"string"}}`),
			"evidence": json.RawMessage(`{"type":"object","description":"Commands you ran and what they returned."}`),
		}, "verdict", "summary", "evidence"),
		s.handleSubmitReview)

	add("ask_human", "Stop and ask a human for a decision you cannot make.",
		object(map[string]json.RawMessage{
			"question": json.RawMessage(`{"type":"string"}`),
			"context":  json.RawMessage(`{"type":"string"}`),
		}, "question"),
		s.handleAskHuman)

	add("complete_intent", "Declare the intent complete. Fails unless every coder head is approved at the same SHA and its checks are green.",
		object(map[string]json.RawMessage{
			"summary": json.RawMessage(`{"type":"string"}`),
		}, "summary"),
		s.handleCompleteIntent)

	add("publish_evolution", "Publish one new registry skill or template on your branch for a human to merge.",
		object(map[string]json.RawMessage{
			"summary":  json.RawMessage(`{"type":"string"}`),
			"title":    json.RawMessage(`{"type":"string"}`),
			"head_sha": json.RawMessage(`{"type":"string"}`),
			"kind":     json.RawMessage(`{"type":"string","enum":["skill","template"]}`),
			"name":     json.RawMessage(`{"type":"string"}`),
		}, "summary", "title", "head_sha", "kind", "name"),
		s.handlePublishEvolution)

	add("read_artifact", "Read a same-intent artifact, up to 64 KiB.",
		object(map[string]json.RawMessage{
			"artifact_id": json.RawMessage(`{"type":"string"}`),
		}, "artifact_id"),
		s.handleReadArtifact)

	return out
}

func object(props map[string]json.RawMessage, required ...string) map[string]json.RawMessage {
	if props == nil {
		props = map[string]json.RawMessage{}
	}
	if required == nil {
		// A variadic slice is nil when no argument was passed, and
		// json.Marshal(nil) is null; the provider validates "required" as an
		// array and rejects null.
		required = []string{}
	}
	schema := map[string]json.RawMessage{"type": json.RawMessage(`"object"`)}
	encoded, _ := json.Marshal(props)
	schema["properties"] = encoded
	req, _ := json.Marshal(required)
	schema["required"] = req
	schema["additionalProperties"] = json.RawMessage(`false`)
	return schema
}

// journaled records each call's start and completion so a cold recovery can
// reconcile the ones the controller never saw finish.
func (s *Supervisor) journaled(name string, next omprpc.HostToolHandler) omprpc.HostToolHandler {
	return func(ctx context.Context, call *omprpc.HostToolCall, args json.RawMessage) (omprpc.HostToolResultPayload, error) {
		digest := sha256Hex(args)
		s.mu.Lock()
		s.activeTools++
		s.mu.Unlock()
		defer func() {
			s.mu.Lock()
			if s.activeTools > 0 {
				s.activeTools--
			}
			s.mu.Unlock()
			s.refreshActivity()
		}()
		if err := s.journal.write(actionRecord{
			ToolCallID: call.ToolCallID,
			Name:       name,
			ArgsSHA:    digest,
			StartedAt:  s.cfg.Clock(),
		}); err != nil {
			s.logf("journal start: %v", err)
		}
		result, err := next(ctx, call, args)
		rec := actionRecord{
			ToolCallID: call.ToolCallID,
			Name:       name,
			ArgsSHA:    digest,
			DoneAt:     s.cfg.Clock(),
		}
		if err != nil {
			rec.Result = "error: " + err.Error()
		}
		if err := s.journal.write(rec); err != nil {
			s.logf("journal done: %v", err)
		}
		return result, err
	}
}

type spawnArgs struct {
	Objective  string   `json:"objective"`
	Acceptance []string `json:"acceptance"`
}

func (s *Supervisor) handleSpawn(ctx context.Context, call *omprpc.HostToolCall, args json.RawMessage) (omprpc.HostToolResultPayload, error) {
	var p spawnArgs
	if err := json.Unmarshal(args, &p); err != nil {
		return omprpc.HostToolResultPayload{}, err
	}
	if strings.TrimSpace(p.Objective) == "" {
		return omprpc.HostToolResultPayload{}, errors.New("objective is required")
	}
	if len(p.Acceptance) == 0 {
		return omprpc.HostToolResultPayload{}, errors.New("acceptance is required")
	}
	out, err := s.control.Tool(ctx, s.run.AgentID, "spawn", map[string]any{
		"objective":    p.Objective,
		"acceptance":   p.Acceptance,
		"tool_call_id": call.ToolCallID,
	})
	if err != nil {
		return omprpc.HostToolResultPayload{}, err
	}
	return omprpc.TextResult(string(out)), nil
}

func (s *Supervisor) handleChildren(ctx context.Context, _ *omprpc.HostToolCall, _ json.RawMessage) (omprpc.HostToolResultPayload, error) {
	out, err := s.control.Children(ctx, s.run.AgentID)
	if err != nil {
		return omprpc.HostToolResultPayload{}, err
	}
	return omprpc.TextResult(string(out)), nil
}

func (s *Supervisor) handleMessage(ctx context.Context, _ *omprpc.HostToolCall, args json.RawMessage) (omprpc.HostToolResultPayload, error) {
	var p struct {
		AgentID string `json:"agent_id"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(args, &p); err != nil {
		return omprpc.HostToolResultPayload{}, err
	}
	if p.AgentID == "" || p.Message == "" {
		return omprpc.HostToolResultPayload{}, errors.New("agent_id and message are required")
	}
	out, err := s.control.Tool(ctx, s.run.AgentID, "messages", map[string]any{"agent_id": p.AgentID, "message": p.Message})
	if err != nil {
		return omprpc.HostToolResultPayload{}, err
	}
	return omprpc.TextResult(string(out)), nil
}

func (s *Supervisor) handlePublishResult(ctx context.Context, _ *omprpc.HostToolCall, args json.RawMessage) (omprpc.HostToolResultPayload, error) {
	var p struct {
		Summary  string          `json:"summary"`
		Title    string          `json:"title"`
		HeadSHA  string          `json:"head_sha"`
		Evidence json.RawMessage `json:"evidence"`
	}
	if err := json.Unmarshal(args, &p); err != nil {
		return omprpc.HostToolResultPayload{}, err
	}
	if s.run.Role != domain.RoleCoder {
		return omprpc.HostToolResultPayload{}, errors.New("only a coder may publish a result")
	}
	head, err := s.headSHA()
	if err != nil {
		return omprpc.HostToolResultPayload{}, err
	}
	if head != p.HeadSHA {
		return omprpc.HostToolResultPayload{}, fmt.Errorf("HEAD is %s, not the published %s", head, p.HeadSHA)
	}
	artifact, err := s.publishBundle(ctx, s.baseSHA, "result")
	if err != nil {
		return omprpc.HostToolResultPayload{}, err
	}
	if len(p.Evidence) == 0 {
		p.Evidence = json.RawMessage(`{}`)
	}
	out, err := s.control.Tool(ctx, s.run.AgentID, "result", map[string]any{
		"summary":         p.Summary,
		"title":           p.Title,
		"head_sha":        head,
		"evidence":        p.Evidence,
		"bundle_artifact": artifact,
	})
	if err != nil {
		return omprpc.HostToolResultPayload{}, err
	}
	return omprpc.TextResult(string(out)), nil
}

func (s *Supervisor) handleSubmitReview(ctx context.Context, _ *omprpc.HostToolCall, args json.RawMessage) (omprpc.HostToolResultPayload, error) {
	if s.run.Role != domain.RoleReviewer || s.run.ReviewOf == nil {
		return omprpc.HostToolResultPayload{}, errors.New("only an assigned reviewer may submit a review")
	}
	var p struct {
		Verdict  string          `json:"verdict"`
		Summary  string          `json:"summary"`
		Findings json.RawMessage `json:"findings"`
		Evidence json.RawMessage `json:"evidence"`
	}
	if err := json.Unmarshal(args, &p); err != nil {
		return omprpc.HostToolResultPayload{}, err
	}
	if p.Verdict != "approve" && p.Verdict != "request_changes" {
		return omprpc.HostToolResultPayload{}, fmt.Errorf("verdict %q is not approve or request_changes", p.Verdict)
	}
	head, err := s.headSHA()
	if err != nil {
		return omprpc.HostToolResultPayload{}, err
	}
	if s.run.ExpectedHeadSHA != nil && head != *s.run.ExpectedHeadSHA {
		return omprpc.HostToolResultPayload{}, fmt.Errorf("workspace is at %s, review was assigned for %s", head, *s.run.ExpectedHeadSHA)
	}
	if len(p.Findings) == 0 {
		p.Findings = json.RawMessage(`[]`)
	}
	if len(p.Evidence) == 0 {
		p.Evidence = json.RawMessage(`{}`)
	}
	out, err := s.control.Tool(ctx, s.run.AgentID, "review", map[string]any{
		"verdict":  p.Verdict,
		"summary":  p.Summary,
		"findings": p.Findings,
		"evidence": p.Evidence,
		"head_sha": head,
	})
	if err != nil {
		return omprpc.HostToolResultPayload{}, err
	}
	return omprpc.TextResult(string(out)), nil
}

func (s *Supervisor) handleAskHuman(ctx context.Context, _ *omprpc.HostToolCall, args json.RawMessage) (omprpc.HostToolResultPayload, error) {
	var p struct {
		Question string `json:"question"`
		Context  string `json:"context"`
	}
	if err := json.Unmarshal(args, &p); err != nil {
		return omprpc.HostToolResultPayload{}, err
	}
	if strings.TrimSpace(p.Question) == "" {
		return omprpc.HostToolResultPayload{}, errors.New("question is required")
	}
	out, err := s.control.Tool(ctx, s.run.AgentID, "interventions", map[string]any{
		"question": p.Question,
		"context":  p.Context,
	})
	if err != nil {
		return omprpc.HostToolResultPayload{}, err
	}
	s.setActivity(domain.ActivityWaitingForInp)
	return omprpc.TextResult(string(out)), nil
}

func (s *Supervisor) handleCompleteIntent(ctx context.Context, _ *omprpc.HostToolCall, args json.RawMessage) (omprpc.HostToolResultPayload, error) {
	if s.run.Role != domain.RoleCoordinator || s.run.ParentAgentID != nil {
		return omprpc.HostToolResultPayload{}, errors.New("only the root coordinator may complete an intent")
	}
	var p struct {
		Summary string `json:"summary"`
	}
	if err := json.Unmarshal(args, &p); err != nil {
		return omprpc.HostToolResultPayload{}, err
	}
	out, err := s.control.Tool(ctx, s.run.AgentID, "complete", map[string]any{"summary": p.Summary})
	if err != nil {
		return omprpc.HostToolResultPayload{}, err
	}
	return omprpc.TextResult(string(out)), nil
}

func (s *Supervisor) handlePublishEvolution(ctx context.Context, _ *omprpc.HostToolCall, args json.RawMessage) (omprpc.HostToolResultPayload, error) {
	if s.run.Role != domain.RoleDistiller {
		return omprpc.HostToolResultPayload{}, errors.New("only a distiller may publish an evolution")
	}
	var p struct {
		Summary string `json:"summary"`
		Title   string `json:"title"`
		HeadSHA string `json:"head_sha"`
		Kind    string `json:"kind"`
		Name    string `json:"name"`
	}
	if err := json.Unmarshal(args, &p); err != nil {
		return omprpc.HostToolResultPayload{}, err
	}
	if p.Kind != "skill" && p.Kind != "template" {
		return omprpc.HostToolResultPayload{}, fmt.Errorf("kind %q is not skill or template", p.Kind)
	}
	head, err := s.headSHA()
	if err != nil {
		return omprpc.HostToolResultPayload{}, err
	}
	if head != p.HeadSHA {
		return omprpc.HostToolResultPayload{}, fmt.Errorf("HEAD is %s, not the published %s", head, p.HeadSHA)
	}
	artifact, err := s.publishBundle(ctx, s.baseSHA, "evolution")
	if err != nil {
		return omprpc.HostToolResultPayload{}, err
	}
	out, err := s.control.Tool(ctx, s.run.AgentID, "evolution", map[string]any{
		"summary":         p.Summary,
		"title":           p.Title,
		"head_sha":        head,
		"kind":            p.Kind,
		"name":            p.Name,
		"bundle_artifact": artifact,
	})
	if err != nil {
		return omprpc.HostToolResultPayload{}, err
	}
	return omprpc.TextResult(string(out)), nil
}

func (s *Supervisor) handleReadArtifact(ctx context.Context, _ *omprpc.HostToolCall, args json.RawMessage) (omprpc.HostToolResultPayload, error) {
	var p struct {
		ArtifactID string `json:"artifact_id"`
	}
	if err := json.Unmarshal(args, &p); err != nil {
		return omprpc.HostToolResultPayload{}, err
	}
	if p.ArtifactID == "" {
		return omprpc.HostToolResultPayload{}, errors.New("artifact_id is required")
	}
	body, err := s.control.Artifact(ctx, p.ArtifactID, 64<<10)
	if err != nil {
		return omprpc.HostToolResultPayload{}, err
	}
	return omprpc.TextResult(string(body)), nil
}

// publishBundle uploads base..HEAD as an artifact and returns its id.
func (s *Supervisor) publishBundle(ctx context.Context, base, kind string) (string, error) {
	bundle, err := s.writeIncrementalBundle(base)
	if err != nil {
		return "", err
	}
	if len(bundle) == 0 {
		return "", errors.New("no commits to publish")
	}
	if len(bundle) > 256<<20 {
		return "", fmt.Errorf("bundle is %d bytes, over the 256 MiB limit", len(bundle))
	}
	sum := sha256Hex(bundle)
	return s.control.UploadArtifact(ctx, s.run.AgentID, kind, kind+"-"+sum[:12]+".bundle", sum, bundle)
}

// actionRecord is one journaled host tool call.
type actionRecord struct {
	ToolCallID string    `json:"tool_call_id"`
	Name       string    `json:"name"`
	ArgsSHA    string    `json:"args_sha256"`
	StartedAt  time.Time `json:"started_at,omitempty"`
	DoneAt     time.Time `json:"done_at,omitempty"`
	Result     string    `json:"result,omitempty"`
}

// actionJournal is an append-only JSONL file; the last record for a tool call
// id decides whether it finished.
type actionJournal struct {
	path string
	mu   sync.Mutex
}

func (j *actionJournal) write(rec actionRecord) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := os.MkdirAll(filepath.Dir(j.path), 0o755); err != nil {
		return err
	}
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(j.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Write(append(b, '\n')); err != nil {
		return err
	}
	return f.Sync()
}

// pending returns the host calls that started and never finished.
func (j *actionJournal) pending() ([]actionRecord, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	raw, err := os.ReadFile(j.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	state := map[string]actionRecord{}
	var order []string
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var rec actionRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			continue
		}
		if rec.ToolCallID == "" {
			continue
		}
		if _, seen := state[rec.ToolCallID]; !seen {
			order = append(order, rec.ToolCallID)
		}
		prev := state[rec.ToolCallID]
		if prev.ToolCallID == "" {
			state[rec.ToolCallID] = rec
			continue
		}
		merged := prev
		if rec.Name != "" {
			merged.Name = rec.Name
		}
		if rec.ArgsSHA != "" {
			merged.ArgsSHA = rec.ArgsSHA
		}
		if !rec.StartedAt.IsZero() {
			merged.StartedAt = rec.StartedAt
		}
		if !rec.DoneAt.IsZero() {
			merged.DoneAt = rec.DoneAt
			merged.Result = rec.Result
		}
		state[rec.ToolCallID] = merged
	}
	var out []actionRecord
	for _, id := range order {
		rec := state[id]
		if rec.DoneAt.IsZero() {
			out = append(out, rec)
		}
	}
	return out, nil
}
