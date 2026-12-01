package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
)

func TestRunListJSONFlag(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/intents" {
			t.Errorf("request = %s %s, want GET /api/v1/intents", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"intents":[]}`)
	}))
	defer server.Close()
	t.Setenv("MINION_URL", server.URL)

	originalStdout := os.Stdout
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = writer
	defer func() {
		os.Stdout = originalStdout
		_ = reader.Close()
		_ = writer.Close()
	}()

	runErr := runList([]string{"--json"})
	if err := writer.Close(); err != nil {
		t.Fatalf("close output: %v", err)
	}
	os.Stdout = originalStdout
	output, readErr := io.ReadAll(reader)
	if readErr != nil {
		t.Fatalf("read output: %v", readErr)
	}
	if runErr != nil {
		t.Fatalf("list --json: %v", runErr)
	}
	if got, want := string(output), "[]\n"; got != want {
		t.Fatalf("output = %q, want %q", got, want)
	}
}
