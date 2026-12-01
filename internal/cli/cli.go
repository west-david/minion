// Package cli is the daily driver: every command is a thin client of the same
// public API the browser uses.
package cli

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/west-david/minion/internal/domain"
	"github.com/west-david/minion/internal/store"
	"github.com/west-david/minion/internal/userconfig"
)

// Client talks to a controller.
type Client struct {
	Base string
	HTTP *http.Client
}

// NewClient defaults to MINION_URL or loopback.
func NewClient() *Client {
	base := os.Getenv("MINION_URL")
	if base == "" {
		base = "http://localhost:8080"
	}
	return &Client{Base: strings.TrimRight(base, "/"), HTTP: &http.Client{Timeout: 60 * time.Second}}
}

func (c *Client) do(method, path string, body any) ([]byte, int, error) {
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, 0, err
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, c.Base+path, rdr)
	if err != nil {
		return nil, 0, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("%s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return nil, resp.StatusCode, err
	}
	return out, resp.StatusCode, nil
}

func (c *Client) call(method, path string, body any) ([]byte, error) {
	out, code, err := c.do(method, path, body)
	if err != nil {
		return nil, err
	}
	if code/100 != 2 {
		return nil, fmt.Errorf("%s %s: %s", method, path, apiError(out, code))
	}
	return out, nil
}

func apiError(body []byte, code int) string {
	var e struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(body, &e); err == nil && e.Error != "" {
		return e.Error
	}
	return fmt.Sprintf("status %d: %s", code, strings.TrimSpace(string(body)))
}

// Submit creates an intent.
func (c *Client) Submit(spec domain.IntentSpec) (domain.Intent, error) {
	out, err := c.call(http.MethodPost, "/api/v1/intents", spec)
	if err != nil {
		return domain.Intent{}, err
	}
	var got struct {
		Intent domain.Intent `json:"intent"`
	}
	if err := json.Unmarshal(out, &got); err != nil {
		return domain.Intent{}, err
	}
	return got.Intent, nil
}

// List returns every intent.
func (c *Client) List() ([]domain.Intent, error) {
	out, err := c.call(http.MethodGet, "/api/v1/intents", nil)
	if err != nil {
		return nil, err
	}
	var got struct {
		Intents []domain.Intent `json:"intents"`
	}
	if err := json.Unmarshal(out, &got); err != nil {
		return nil, err
	}
	return got.Intents, nil
}

// Snapshot is the intent read model.
type Snapshot struct {
	Intent        domain.Intent         `json:"intent"`
	Agents        []domain.Agent        `json:"agents"`
	Events        []domain.Event        `json:"events"`
	Artifacts     []domain.Artifact     `json:"artifacts"`
	Interventions []domain.Intervention `json:"interventions"`
	Results       []store.Result        `json:"results"`
	Proposals     []store.Proposal      `json:"proposals"`
	Reviews       []store.Review        `json:"reviews"`
	Checks        []store.Check         `json:"checks"`
}

// Get returns one intent's snapshot.
func (c *Client) Get(id string) (Snapshot, error) {
	out, err := c.call(http.MethodGet, "/api/v1/intents/"+id, nil)
	if err != nil {
		return Snapshot{}, err
	}
	var snap Snapshot
	if err := json.Unmarshal(out, &snap); err != nil {
		return Snapshot{}, err
	}
	return snap, nil
}

// Steer messages an agent.
func (c *Client) Steer(agentID, message string) error {
	_, err := c.call(http.MethodPost, "/api/v1/agents/"+agentID+"/messages", map[string]string{"message": message})
	return err
}

// Suspend checkpoints an idle actor.
func (c *Client) Suspend(agentID string) error {
	_, err := c.call(http.MethodPost, "/api/v1/agents/"+agentID+"/suspend", map[string]any{})
	return err
}

// Resume wakes an actor.
func (c *Client) Resume(agentID string) error {
	_, err := c.call(http.MethodPost, "/api/v1/agents/"+agentID+"/resume", map[string]any{})
	return err
}

// Republish retries a coder's publish with its retained bundle.
func (c *Client) Republish(agentID, headSHA string) (json.RawMessage, error) {
	out, err := c.call(http.MethodPost, "/api/v1/agents/"+agentID+"/republish", map[string]string{"head_sha": headSHA})
	return json.RawMessage(out), err
}

// Config returns the operator's file: settings that outlive a deployment.
func (c *Client) Config() (userconfig.Config, error) {
	var cfg userconfig.Config
	out, err := c.call(http.MethodGet, "/api/v1/config", nil)
	if err != nil {
		return cfg, err
	}
	if err := json.Unmarshal(out, &cfg); err != nil {
		return cfg, fmt.Errorf("decode config: %w", err)
	}
	return cfg, nil
}

// SetConfig writes the operator's file and returns it as stored.
func (c *Client) SetConfig(cfg userconfig.Config) (userconfig.Config, error) {
	out, err := c.call(http.MethodPut, "/api/v1/config", cfg)
	if err != nil {
		return cfg, err
	}
	if err := json.Unmarshal(out, &cfg); err != nil {
		return cfg, fmt.Errorf("decode config: %w", err)
	}
	return cfg, nil
}

// Resolve answers an intervention.
func (c *Client) Resolve(intentID, interventionID, answer string) error {
	_, err := c.call(http.MethodPost, "/api/v1/intents/"+intentID+"/resolve", map[string]string{
		"intervention_id": interventionID,
		"answer":          answer,
	})
	return err
}

// Cancel stops an intent.
func (c *Client) Cancel(intentID string) error {
	_, err := c.call(http.MethodPost, "/api/v1/intents/"+intentID+"/cancel", map[string]any{})
	return err
}

// Workspace returns the agent's Git position and top-level files.
func (c *Client) Workspace(agentID string) (json.RawMessage, error) {
	out, err := c.call(http.MethodGet, "/api/v1/agents/"+agentID+"/workspace", nil)
	return json.RawMessage(out), err
}

// Registry returns the registry commit and file list the controller serves.
func (c *Client) Registry() (json.RawMessage, error) {
	out, err := c.call(http.MethodGet, "/api/v1/registry", nil)
	return json.RawMessage(out), err
}

// Promote merges a fixture registry proposal.
func (c *Client) Promote(proposalID string) (json.RawMessage, error) {
	out, err := c.call(http.MethodPost, "/api/v1/registry/proposals/"+proposalID+"/promote", map[string]any{})
	return json.RawMessage(out), err
}

// Watch streams an intent's events until the context ends or the intent is
// terminal.
func (c *Client) Watch(intentID string, out io.Writer, stop <-chan struct{}) error {
	req, err := http.NewRequest(http.MethodGet, c.Base+"/api/v1/intents/"+intentID+"/events", nil)
	if err != nil {
		return err
	}
	// The stream lives as long as the run: no client-wide timeout applies.
	streamClient := &http.Client{Transport: c.HTTP.Transport}
	resp, err := streamClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		return fmt.Errorf("watch: %s", apiError(body, resp.StatusCode))
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64<<10), 1<<20)
	var data strings.Builder
	terminal := false
	for scanner.Scan() {
		select {
		case <-stop:
			return nil
		default:
		}
		line := scanner.Text()
		switch {
		case strings.HasPrefix(line, "data: "):
			data.WriteString(strings.TrimPrefix(line, "data: "))
		case line == "":
			if data.Len() == 0 {
				continue
			}
			var ev domain.Event
			if err := json.Unmarshal([]byte(data.String()), &ev); err != nil {
				data.Reset()
				continue
			}
			data.Reset()
			fmt.Fprintf(out, "%s %-26s %-22s %s\n", ev.CreatedAt.Format("15:04:05"), orDash(ev.AgentID), ev.Type, payloadLine(ev.Payload))
			switch ev.Type {
			case "intent_ready", "intent_failed", "intent_cancelled":
				terminal = true
			}
			if terminal {
				return nil
			}
		}
	}
	return scanner.Err()
}

func orDash(v string) string {
	if v == "" {
		return "-"
	}
	return v
}

func payloadLine(raw json.RawMessage) string {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "{}" {
		return ""
	}
	s = strings.ReplaceAll(s, "\n", " ")
	if len(s) > 160 {
		s = s[:160] + "…"
	}
	return s
}

// ---------------------------------------------------------------- commands

// Options is the parsed command line for submit.
type SubmitOptions struct {
	Objective  string
	Repo       string
	Base       string
	Acceptance []string
	Distill    bool
	Ticket     string
	Limits     domain.Limits
}

// RunSubmit submits an intent and prints its id and URL.
func RunSubmit(out io.Writer, c *Client, o SubmitOptions) error {
	spec := domain.IntentSpec{
		Objective:  o.Objective,
		Repo:       o.Repo,
		BaseBranch: o.Base,
		Acceptance: o.Acceptance,
		Distill:    o.Distill,
		Ticket:     o.Ticket,
		Limits:     o.Limits,
	}
	in, err := c.Submit(spec)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "%s\n%s/intents/%s\n", in.ID, c.Base, in.ID)
	return nil
}

// RunConfig prints the operator's file, and with set applies key=value pairs to
// it. Settings written here live on the state volume and survive redeploys.
func RunConfig(out io.Writer, c *Client, set []string) error {
	cfg, err := c.Config()
	if err != nil {
		return err
	}
	for _, pair := range set {
		key, value, ok := strings.Cut(pair, "=")
		if !ok {
			return fmt.Errorf("config: %q is not key=value", pair)
		}
		switch key {
		case "git.author_name":
			cfg.Git.AuthorName = value
		case "git.author_email":
			cfg.Git.AuthorEmail = value
		case "ticket.required":
			cfg.Ticket.Required = value == "true"
		case "ticket.pattern":
			cfg.Ticket.Pattern = value
		default:
			role, isModel := strings.CutPrefix(key, "models.")
			if !isModel || role == "" {
				return fmt.Errorf("config: unknown key %q (git.author_name, git.author_email, ticket.required, ticket.pattern, models.<role>)", key)
			}
			if cfg.Models == nil {
				cfg.Models = map[string]string{}
			}
			cfg.Models[role] = value
		}
	}
	if len(set) > 0 {
		if cfg, err = c.SetConfig(cfg); err != nil {
			return err
		}
	}
	raw, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	fmt.Fprintln(out, string(raw))
	return nil
}

// RunList prints every intent, optionally as the API's JSON array.
func RunList(out io.Writer, c *Client, jsonOutput bool) error {
	intents, err := c.List()
	if err != nil {
		return err
	}
	if jsonOutput {
		if intents == nil {
			intents = []domain.Intent{}
		}
		return json.NewEncoder(out).Encode(intents)
	}
	if len(intents) == 0 {
		fmt.Fprintln(out, "no intents")
		return nil
	}
	fmt.Fprintf(out, "%-28s %-10s %8s  %-28s %s\n", "ID", "PHASE", "COST", "REPO", "OBJECTIVE")
	for _, in := range intents {
		fmt.Fprintf(out, "%-28s %-10s %8.2f  %-28s %s\n", in.ID, in.Phase, in.CostUSD, in.Repo, truncateLine(in.Objective, 60))
	}
	return nil
}

// RunShow prints one intent with its tree and outstanding work.
func RunShow(out io.Writer, c *Client, id string) error {
	snap, err := c.Get(id)
	if err != nil {
		return err
	}
	in := snap.Intent
	fmt.Fprintf(out, "intent %s  phase=%s  cost=$%.2f/%.2f\n", in.ID, in.Phase, in.CostUSD, in.Limits.MaxCostUSD)
	fmt.Fprintf(out, "repo   %s (base %s)\n", in.Repo, in.BaseBranch)
	fmt.Fprintf(out, "objective\n  %s\n", in.Objective)
	if in.Reason != "" {
		fmt.Fprintf(out, "reason  %s\n", in.Reason)
	}
	fmt.Fprintf(out, "acceptance\n")
	for _, a := range in.Acceptance {
		fmt.Fprintf(out, "  - %s\n", a)
	}
	fmt.Fprintf(out, "\nagents\n")
	agents := snap.Agents
	sort.SliceStable(agents, func(i, j int) bool {
		if agents[i].Depth != agents[j].Depth {
			return agents[i].Depth < agents[j].Depth
		}
		return agents[i].CreatedAt.Before(agents[j].CreatedAt)
	})
	for _, a := range agents {
		fmt.Fprintf(out, "  %s%s %-11s %-10s %-16s cost=$%.2f session=%s head=%s\n",
			strings.Repeat("  ", a.Depth), a.ID, a.Role, a.Phase, a.Activity, a.CostUSD, orDash(a.OMPSessionID), orDash(shortSHA(a.HeadSHA)))
		pad := strings.Repeat("  ", a.Depth+1)
		if a.WaitingFor != "" {
			fmt.Fprintf(out, "%squeued  %s\n", pad, a.WaitingFor)
		}
		if a.LastEventAt != nil {
			fmt.Fprintf(out, "%slast event %s ago\n", pad, time.Since(*a.LastEventAt).Round(time.Second))
		}
		if a.PRURL != "" {
			fmt.Fprintf(out, "%spr %s\n", pad, a.PRURL)
		}
	}
	if len(snap.Interventions) > 0 {
		fmt.Fprintf(out, "\ninterventions\n")
		for _, iv := range snap.Interventions {
			fmt.Fprintf(out, "  %s [%s] %s\n", iv.ID, iv.Status, iv.Question)
			if iv.Answer != "" {
				fmt.Fprintf(out, "    answer: %s\n", iv.Answer)
			}
		}
	}
	if len(snap.Reviews) > 0 || len(snap.Checks) > 0 {
		fmt.Fprintf(out, "\nevidence\n")
		for _, r := range snap.Reviews {
			fmt.Fprintf(out, "  review %s @ %s: %s — %s\n", r.CoderAgentID, shortSHA(r.HeadSHA), r.Verdict, r.Summary)
		}
		for _, c := range snap.Checks {
			fmt.Fprintf(out, "  check  %s @ %s: %s/%s\n", c.Name, shortSHA(c.HeadSHA), c.Status, c.Conclusion)
		}
	}
	if len(snap.Proposals) > 0 {
		fmt.Fprintf(out, "\nproposals\n")
		for _, p := range snap.Proposals {
			fmt.Fprintf(out, "  %s [%s] %s %s %s\n", p.ID, p.Status, p.Kind, p.Name, p.PRURL)
		}
	}
	return nil
}

// RunWatch streams events for one intent.
func RunWatch(out io.Writer, c *Client, id string) error {
	stop := make(chan struct{})
	return c.Watch(id, out, stop)
}

// ParseLimits fills a default budget and applies the flags that were set.
func ParseLimits(maxAgents, maxDepth int, maxCost float64, deadline string, ciRepairs int) (domain.Limits, error) {
	now := time.Now().UTC()
	l := domain.DefaultLimits(now)
	if maxAgents > 0 {
		l.MaxAgents = maxAgents
	}
	if maxDepth >= 0 {
		l.MaxDepth = maxDepth
	}
	if maxCost > 0 {
		l.MaxCostUSD = maxCost
	}
	if ciRepairs > 0 {
		l.MaxCIRepair = ciRepairs
	}
	if deadline != "" {
		if d, err := time.Parse(time.RFC3339, deadline); err == nil {
			l.Deadline = d
		} else if d, err := time.ParseDuration(deadline); err == nil {
			l.Deadline = now.Add(d)
		} else {
			return l, fmt.Errorf("deadline %q is neither RFC3339 nor a duration", deadline)
		}
	}
	return l, l.Validate(now)
}

func truncateLine(s string, n int) string {
	s = strings.ReplaceAll(s, "\n", " ")
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

func shortSHA(sha string) string {
	if len(sha) > 12 {
		return sha[:12]
	}
	return sha
}

// ParseAgentID is used by commands that accept either a bare id or an index.
func ParseAgentID(v string) (string, error) {
	if v == "" {
		return "", errors.New("agent id is required")
	}
	if !strings.HasPrefix(v, "ag-") {
		return "", fmt.Errorf("%q is not an agent id (ag-…)", v)
	}
	return v, nil
}
