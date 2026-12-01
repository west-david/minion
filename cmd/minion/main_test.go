package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/west-david/minion/internal/domain"
)

// An eviction is a platform capture, not a shutdown: SIGTERM must leave the
// actor process running so ATE can snapshot it, while SIGINT stops it.
func TestSIGTERMRequestsEvictionAndLeavesTheProcessRunning(t *testing.T) {
	sigs := make(chan os.Signal, 2)
	evictions := 0
	ctx, stop := actorSignals(sigs, func() { evictions++ })
	defer stop()

	sigs <- syscall.SIGTERM
	waitUntil(t, "the eviction request", func() bool { return evictions == 1 })
	select {
	case <-ctx.Done():
		t.Fatal("SIGTERM stopped the actor process")
	default:
	}
	if evictions != 1 {
		t.Fatalf("eviction requests = %d, want 1", evictions)
	}

	sigs <- syscall.SIGINT
	waitUntil(t, "the local stop", func() bool {
		select {
		case <-ctx.Done():
			return true
		default:
			return false
		}
	})
	if evictions != 1 {
		t.Fatalf("SIGINT also requested eviction: %d requests", evictions)
	}
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestRunListOutput(t *testing.T) {
	createdAt := time.Date(2026, time.December, 1, 10, 0, 0, 0, time.UTC)
	intents := []domain.Intent{{
		ID:         "in-1",
		Objective:  "fix the lookup",
		Repo:       "west-david/minion",
		BaseBranch: "main",
		Acceptance: []string{"go test ./... passes"},
		Limits: domain.Limits{
			MaxAgents:   8,
			MaxDepth:    2,
			MaxCostUSD:  25,
			Deadline:    createdAt.Add(2 * time.Hour),
			MaxCIRepair: 3,
		},
		Phase:     domain.IntentRunning,
		CostUSD:   1.25,
		CreatedAt: createdAt,
		UpdatedAt: createdAt,
	}}
	jsonIntents, err := json.Marshal(intents)
	if err != nil {
		t.Fatal(err)
	}
	text := "ID                           PHASE          COST  REPO                         OBJECTIVE\n" +
		"in-1                         running        1.25  west-david/minion            fix the lookup\n"

	for _, tt := range []struct {
		name    string
		args    []string
		intents []domain.Intent
		want    string
	}{
		{name: "default text", intents: intents, want: text},
		{name: "default empty text", intents: []domain.Intent{}, want: "no intents\n"},
		{name: "json", args: []string{"--json"}, intents: intents, want: string(jsonIntents) + "\n"},
		{name: "json empty array", args: []string{"--json"}, intents: []domain.Intent{}, want: "[]\n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/api/v1/intents" {
					t.Errorf("request = %s %s, want GET /api/v1/intents", r.Method, r.URL.Path)
				}
				w.Header().Set("Content-Type", "application/json")
				if err := json.NewEncoder(w).Encode(map[string]any{"intents": tt.intents}); err != nil {
					t.Errorf("encode response: %v", err)
				}
			}))
			defer server.Close()
			t.Setenv("MINION_URL", server.URL)

			got, err := captureStdout(t, func() error { return runList(tt.args) })
			if err != nil {
				t.Fatalf("runList: %v", err)
			}
			if got != tt.want {
				t.Fatalf("output = %q, want %q", got, tt.want)
			}
		})
	}
}

func captureStdout(t *testing.T, run func() error) (string, error) {
	t.Helper()
	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	os.Stdout = w
	defer func() { os.Stdout = old }()

	runErr := run()
	os.Stdout = old
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return string(out), runErr
}

// The actor listener is the only one an ATE egress rule may reach, so the
// Service must carry it alone: an actor that could reach the operator port
// could resolve its own intervention or cancel its own intent.
func TestControllerManifestExposesOnlyTheActorPort(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/controller.yaml")
	if err != nil {
		t.Fatal(err)
	}
	docs := strings.Split(string(raw), "\n---\n")

	var service string
	for _, doc := range docs {
		if strings.Contains(doc, "\nkind: Service\n") {
			service = doc
		}
	}
	if service == "" {
		t.Fatal("the manifest declares no Service")
	}
	ports := servicePorts(t, service)
	if _, ok := ports["8080"]; ok {
		t.Fatalf("the Service exposes port 8080, which carries the unauthenticated operator API")
	}
	if _, ok := ports["8081"]; !ok {
		t.Fatalf("the Service exposes %v, want the actor listener on 8081", ports)
	}

	var deployment string
	for _, doc := range docs {
		if strings.Contains(doc, "\nkind: Deployment\n") {
			deployment = doc
		}
	}
	if deployment == "" {
		t.Fatal("the manifest declares no Deployment")
	}
	for name, want := range map[string]string{
		"MINION_CONTROL_URL":  "minion-controller.minion-system.svc.cluster.local:8081",
		"MINION_CONTROL_HOST": "minion-controller.minion-system.svc.cluster.local:8081",
	} {
		if got := envValue(t, deployment, name); !strings.HasSuffix(got, want) {
			t.Fatalf("%s = %q, want it to reach %q", name, got, want)
		}
	}
	// Both listeners exist in the container; the operator one is reached by a
	// port-forward, never by a Service.
	containerPorts := map[string]bool{}
	for _, line := range strings.Split(deployment, "\n") {
		if name := strings.TrimSpace(line); strings.HasPrefix(name, "containerPort:") {
			containerPorts[strings.TrimSpace(strings.TrimPrefix(name, "containerPort:"))] = true
		}
	}
	for _, port := range []string{"8080", "8081"} {
		if !containerPorts[port] {
			t.Fatalf("the container declares ports %v, want %s", containerPorts, port)
		}
	}
	// Health must follow the operator listener: it is the process's liveness,
	// and the actor listener's reachability is not the pod's.
	probes := 0
	lines := strings.Split(deployment, "\n")
	for i, line := range lines {
		if strings.TrimSpace(line) != "path: /healthz" {
			continue
		}
		probes++
		if i+1 >= len(lines) || strings.TrimSpace(lines[i+1]) != "port: 8080" {
			t.Fatalf("a health probe does not target the operator listener: %q", lines[i+1])
		}
	}
	if probes != 2 {
		t.Fatalf("health probes = %d, want readiness and liveness", probes)
	}
}

// servicePorts maps each port the Service publishes to its targetPort.
func servicePorts(t *testing.T, service string) map[string]string {
	t.Helper()
	out := map[string]string{}
	var port, target string
	flush := func() {
		if port != "" {
			if target == "" {
				target = port
			}
			out[port] = target
		}
		port, target = "", ""
	}
	for _, line := range strings.Split(service, "\n") {
		trimmed := strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(trimmed, "port:"):
			flush()
			port = strings.TrimSpace(strings.TrimPrefix(trimmed, "port:"))
		case strings.HasPrefix(trimmed, "targetPort:"):
			target = strings.TrimSpace(strings.TrimPrefix(trimmed, "targetPort:"))
		}
	}
	flush()
	return out
}

// envValue reads one container environment value from the Deployment.
func envValue(t *testing.T, deployment, name string) string {
	t.Helper()
	lines := strings.Split(deployment, "\n")
	for i, line := range lines {
		if strings.TrimSpace(line) != "- name: "+name {
			continue
		}
		for _, next := range lines[i+1:] {
			if value, ok := strings.CutPrefix(strings.TrimSpace(next), "value:"); ok {
				return strings.TrimSpace(value)
			}
			if strings.HasPrefix(strings.TrimSpace(next), "- name:") {
				break
			}
		}
	}
	t.Fatalf("the Deployment sets no %s", name)
	return ""
}
