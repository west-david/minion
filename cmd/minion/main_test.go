package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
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

func TestRunListJSONFlag(t *testing.T) {
	want := []domain.Intent{{
		ID:         "in_1",
		Objective:  "Ship the change",
		Repo:       "acme/repo",
		BaseBranch: "main",
		Acceptance: []string{"tests pass"},
		Limits: domain.Limits{
			MaxAgents:   2,
			MaxDepth:    1,
			MaxCostUSD:  3.5,
			Deadline:    time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC),
			MaxCIRepair: 1,
		},
		Phase:     domain.IntentRunning,
		CostUSD:   1.25,
		CreatedAt: time.Date(2026, time.December, 1, 12, 0, 0, 0, time.UTC),
		UpdatedAt: time.Date(2026, time.December, 1, 12, 30, 0, 0, time.UTC),
	}}
	server := newListServer(t, want)
	t.Setenv("MINION_URL", server.URL)

	output, err := captureListOutput(t, []string{"--json"})
	if err != nil {
		t.Fatal(err)
	}
	var got []domain.Intent
	if err := json.Unmarshal([]byte(output), &got); err != nil {
		t.Fatalf("JSON output is not an intent array: %v\n%s", err, output)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("JSON intents = %#v, want %#v", got, want)
	}
}

func TestRunListJSONEmpty(t *testing.T) {
	server := newListServer(t, []domain.Intent{})
	t.Setenv("MINION_URL", server.URL)

	output, err := captureListOutput(t, []string{"--json"})
	if err != nil {
		t.Fatal(err)
	}
	if output != "[]\n" {
		t.Fatalf("JSON output = %q, want %q", output, "[]\n")
	}
}

func TestRunListDefaultOutput(t *testing.T) {
	server := newListServer(t, []domain.Intent{{
		ID:        "in_1",
		Objective: "Ship the change",
		Repo:      "acme/repo",
		Phase:     domain.IntentRunning,
		CostUSD:   1.25,
	}})
	t.Setenv("MINION_URL", server.URL)

	output, err := captureListOutput(t, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := "ID                           PHASE          COST  REPO                         OBJECTIVE\n" +
		"in_1                         running        1.25  acme/repo                    Ship the change\n"
	if output != want {
		t.Fatalf("text output = %q, want %q", output, want)
	}
}

func newListServer(t *testing.T, intents []domain.Intent) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/intents" {
			http.Error(w, "unexpected request", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]any{"intents": intents}); err != nil {
			t.Errorf("encode response: %v", err)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

func captureListOutput(t *testing.T, args []string) (string, error) {
	t.Helper()
	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	defer func() {
		os.Stdout = old
		_ = r.Close()
		_ = w.Close()
	}()

	runErr := runList(args)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	os.Stdout = old
	output, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return string(output), runErr
}
