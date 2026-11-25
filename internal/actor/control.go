package actor

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/west-david/minion/internal/domain"
)

// Heartbeat is the liveness and settlement report the controller uses to
// decide whether an actor may be suspended.
type Heartbeat struct {
	SessionID     string  `json:"session_id"`
	CostUSD       float64 `json:"cost_usd"`
	Activity      string  `json:"activity"`
	Settled       bool    `json:"settled"`
	InboxPending  int     `json:"inbox_pending"`
	ActiveTools   int     `json:"active_tools"`
	OutboxPending int     `json:"outbox_pending"`
}

// ActionState is the controller's answer for one unfinished host tool call.
type ActionState struct {
	Done   bool   `json:"done"`
	Result string `json:"result"`
}

// Control is the actor's view of the controller. The production implementation
// talks HTTP through the egress gateway, which injects the actor's JWT into the
// Authorization header.
type Control interface {
	Workspace(ctx context.Context, agentID string) (bundle []byte, sha256 string, err error)
	RoleBundle(ctx context.Context, agentID string) (bundle []byte, sha256 string, err error)
	PushEvents(ctx context.Context, agentID string, events []domain.Event) error
	Heartbeat(ctx context.Context, agentID string, hb Heartbeat) error
	UploadArtifact(ctx context.Context, agentID, kind, name, sha256 string, body []byte) (string, error)
	Tool(ctx context.Context, agentID, tool string, payload any) (json.RawMessage, error)
	Children(ctx context.Context, agentID string) (json.RawMessage, error)
	LookupActions(ctx context.Context, agentID string, ids []string) (map[string]ActionState, error)
	Artifact(ctx context.Context, id string, limit int64) ([]byte, error)
	// Recover asks the controller to requeue every prompt it marked sent to
	// this actor. A cold boot lost whatever the actor had not finished, so its
	// own inbox is not the only evidence of what still owes a turn.
	Recover(ctx context.Context, agentID string) error
}

// HTTPControl calls the controller's internal API.
type HTTPControl struct {
	BaseURL string
	Client  *http.Client
}

// NewHTTPControl builds a control client. The actor never holds the controller
// credential: the gateway replaces this placeholder with its JWT.
func NewHTTPControl(base string) *HTTPControl {
	return &HTTPControl{
		BaseURL: strings.TrimRight(base, "/"),
		Client: &http.Client{
			Timeout: 120 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:       8,
				IdleConnTimeout:    90 * time.Second,
				DisableCompression: true,
			},
		},
	}
}

func (c *HTTPControl) do(ctx context.Context, method, path string, body io.Reader, header map[string]string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "placeholder")
	req.Header.Set("Accept", "application/json")
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := c.Client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("control %s %s: %w", method, path, err)
	}
	return resp, nil
}

func (c *HTTPControl) get(ctx context.Context, path string) ([]byte, string, error) {
	resp, err := c.do(ctx, http.MethodGet, path, nil, nil)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 257<<20))
	if err != nil {
		return nil, "", err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, "", fmt.Errorf("control GET %s: %s: %s", path, resp.Status, truncate(body, 512))
	}
	return body, resp.Header.Get("X-Minion-SHA256"), nil
}

func (c *HTTPControl) post(ctx context.Context, path string, payload any) (json.RawMessage, error) {
	var body io.Reader
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		body = bytes.NewReader(b)
	}
	resp, err := c.do(ctx, http.MethodPost, path, body, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode/100 != 2 {
		return nil, &ControlError{Path: path, Status: resp.StatusCode, Message: strings.TrimSpace(string(out))}
	}
	if len(bytes.TrimSpace(out)) == 0 {
		return json.RawMessage(`{}`), nil
	}
	return json.RawMessage(out), nil
}

// ControlError is a structured refusal from the controller; the agent sees its
// message as the host tool's error text.
type ControlError struct {
	Path    string
	Status  int
	Message string
}

func (e *ControlError) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("controller refused %s with %d", e.Path, e.Status)
	}
	return e.Message
}

// Workspace downloads the repository bundle.
func (c *HTTPControl) Workspace(ctx context.Context, agentID string) ([]byte, string, error) {
	return c.get(ctx, "/internal/v1/agents/"+url.PathEscape(agentID)+"/workspace")
}

// RoleBundle downloads the role registry bundle.
func (c *HTTPControl) RoleBundle(ctx context.Context, agentID string) ([]byte, string, error) {
	return c.get(ctx, "/internal/v1/agents/"+url.PathEscape(agentID)+"/role-bundle")
}

// PushEvents sends a batch of events and returns only on acknowledgement.
func (c *HTTPControl) PushEvents(ctx context.Context, agentID string, events []domain.Event) error {
	_, err := c.post(ctx, "/internal/v1/agents/"+url.PathEscape(agentID)+"/events", map[string]any{"events": events})
	return err
}

// Heartbeat reports activity and settlement.
func (c *HTTPControl) Heartbeat(ctx context.Context, agentID string, hb Heartbeat) error {
	_, err := c.post(ctx, "/internal/v1/agents/"+url.PathEscape(agentID)+"/heartbeat", hb)
	return err
}

// UploadArtifact streams one artifact body.
func (c *HTTPControl) UploadArtifact(ctx context.Context, agentID, kind, name, sha256 string, body []byte) (string, error) {
	q := url.Values{}
	q.Set("kind", kind)
	q.Set("name", name)
	q.Set("sha256", sha256)
	path := "/internal/v1/agents/" + url.PathEscape(agentID) + "/artifacts?" + q.Encode()
	resp, err := c.do(ctx, http.MethodPost, path, bytes.NewReader(body), map[string]string{"Content-Type": "application/octet-stream"})
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode/100 != 2 {
		return "", &ControlError{Path: path, Status: resp.StatusCode, Message: strings.TrimSpace(string(out))}
	}
	var got struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(out, &got); err != nil {
		return "", fmt.Errorf("artifact response: %w", err)
	}
	return got.ID, nil
}

// Tool invokes one controller-side host tool.
func (c *HTTPControl) Tool(ctx context.Context, agentID, tool string, payload any) (json.RawMessage, error) {
	return c.post(ctx, "/internal/v1/agents/"+url.PathEscape(agentID)+"/"+tool, payload)
}

// LookupActions reconciles unfinished host calls after a cold recovery.
func (c *HTTPControl) LookupActions(ctx context.Context, agentID string, ids []string) (map[string]ActionState, error) {
	if len(ids) == 0 {
		return map[string]ActionState{}, nil
	}
	q := url.Values{}
	q.Set("ids", strings.Join(ids, ","))
	body, _, err := c.get(ctx, "/internal/v1/agents/"+url.PathEscape(agentID)+"/actions?"+q.Encode())
	if err != nil {
		return nil, err
	}
	out := map[string]ActionState{}
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("actions response: %w", err)
	}
	return out, nil
}

// Recover asks the controller to requeue the prompts it marked sent.
func (c *HTTPControl) Recover(ctx context.Context, agentID string) error {
	_, err := c.post(ctx, "/internal/v1/agents/"+url.PathEscape(agentID)+"/recovery", map[string]any{})
	return err
}

// Children lists the caller's direct children from controller state.
func (c *HTTPControl) Children(ctx context.Context, agentID string) (json.RawMessage, error) {
	body, _, err := c.get(ctx, "/internal/v1/agents/"+url.PathEscape(agentID)+"/children")
	if err != nil {
		return nil, err
	}
	return json.RawMessage(body), nil
}

// Artifact reads a same-intent artifact, bounded by limit.
func (c *HTTPControl) Artifact(ctx context.Context, id string, limit int64) ([]byte, error) {
	resp, err := c.do(ctx, http.MethodGet, "/internal/v1/artifacts/"+url.PathEscape(id), nil, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if limit <= 0 || limit > 64<<10 {
		limit = 64 << 10
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, &ControlError{Path: "/internal/v1/artifacts/" + id, Status: resp.StatusCode, Message: strings.TrimSpace(string(body))}
	}
	return body, nil
}

func truncate(b []byte, n int) string {
	if len(b) <= n {
		return string(b)
	}
	return string(b[:n]) + "…"
}
