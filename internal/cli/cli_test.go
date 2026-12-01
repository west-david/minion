package cli

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/west-david/minion/internal/domain"
)

func TestRunListJSONPrintsIntentArray(t *testing.T) {
	want := []domain.Intent{{
		ID:         "in-1",
		Objective:  "Add JSON output",
		Repo:       "west-david/minion",
		BaseBranch: "main",
		Acceptance: []string{"prints JSON"},
		Limits: domain.Limits{
			MaxAgents:   8,
			MaxDepth:    2,
			MaxCostUSD:  25,
			Deadline:    time.Date(2026, time.December, 1, 12, 0, 0, 0, time.UTC),
			MaxCIRepair: 3,
		},
		Phase:     domain.IntentRunning,
		CostUSD:   1.25,
		CreatedAt: time.Date(2026, time.December, 1, 10, 0, 0, 0, time.UTC),
		UpdatedAt: time.Date(2026, time.December, 1, 11, 0, 0, 0, time.UTC),
	}}
	client := newListClient(t, want)

	var out bytes.Buffer
	if err := RunList(&out, client, true); err != nil {
		t.Fatalf("list --json: %v", err)
	}
	var got []domain.Intent
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatalf("output is not a JSON intent array: %v\n%s", err, out.String())
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("intents = %#v, want %#v", got, want)
	}
}

func TestRunListJSONPrintsEmptyArray(t *testing.T) {
	client := newListClient(t, []domain.Intent{})

	var out bytes.Buffer
	if err := RunList(&out, client, true); err != nil {
		t.Fatalf("list --json: %v", err)
	}
	if got, want := out.String(), "[]\n"; got != want {
		t.Fatalf("output = %q, want %q", got, want)
	}
}

func TestRunListTextOutputIsUnchanged(t *testing.T) {
	client := newListClient(t, []domain.Intent{{
		ID:        "in-1",
		Objective: "Add JSON output",
		Repo:      "west-david/minion",
		Phase:     domain.IntentRunning,
		CostUSD:   1.25,
	}})

	var out bytes.Buffer
	if err := RunList(&out, client, false); err != nil {
		t.Fatalf("list: %v", err)
	}
	want := "ID                           PHASE          COST  REPO                         OBJECTIVE\n" +
		"in-1                         running        1.25  west-david/minion            Add JSON output\n"
	if got := out.String(); got != want {
		t.Fatalf("output = %q, want %q", got, want)
	}
}

func newListClient(t *testing.T, intents []domain.Intent) *Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/intents" {
			t.Errorf("request = %s %s, want GET /api/v1/intents", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]any{"intents": intents}); err != nil {
			t.Errorf("encode response: %v", err)
		}
	}))
	t.Cleanup(server.Close)
	return &Client{Base: server.URL, HTTP: server.Client()}
}
