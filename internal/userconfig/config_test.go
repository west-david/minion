package userconfig

import (
	"path/filepath"
	"testing"
)

func TestLoadDefaultsWhenTheFileIsAbsent(t *testing.T) {
	cfg, err := Load(filepath.Join(t.TempDir(), "config.json"))
	if err != nil {
		t.Fatalf("load missing file: %v", err)
	}
	if cfg.Git.AuthorName != "" || cfg.Ticket.Required {
		t.Fatalf("a fresh stack has no identity and no ticket requirement, got %+v", cfg)
	}
	if cfg.Ticket.Pattern == "" {
		t.Fatal("the default ticket pattern must be present")
	}
}

func TestSaveThenLoadRoundTrips(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	want := Default()
	want.Git.AuthorName = "west-david"
	want.Git.AuthorEmail = "david.west@bullish.com"
	want.Ticket.Required = true
	want.Models = map[string]string{"coordinator": "cheap/model"}
	if err := Save(path, want); err != nil {
		t.Fatalf("save: %v", err)
	}
	got, err := Load(path)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if got.Git != want.Git || got.Ticket != want.Ticket {
		t.Fatalf("round trip = %+v, want %+v", got, want)
	}
	if got.Models["coordinator"] != "cheap/model" || len(got.Models) != 1 {
		t.Fatalf("models = %+v, want the coordinator override", got.Models)
	}
}

func TestIdentityPrefersTheFileOverTheEnvironment(t *testing.T) {
	cfg := Default()
	cfg.Git.AuthorName = "west-david"
	cfg.Git.AuthorEmail = "david.west@bullish.com"
	name, email := cfg.Identity("minion", "minion@localhost")
	if name != "west-david" || email != "david.west@bullish.com" {
		t.Fatalf("identity = %q <%q>, want the file's values", name, email)
	}
	// An unset file falls back to the environment, and only there.
	empty := Default()
	name, email = empty.Identity("from-env", "env@example.com")
	if name != "from-env" || email != "env@example.com" {
		t.Fatalf("identity = %q <%q>, want the environment's values", name, email)
	}
}
