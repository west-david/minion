// Package userconfig holds the settings an operator owns: values that belong to
// this minion stack rather than to any one intent, and that a redeploy must not
// overwrite. The file lives on the state volume; environment variables are
// bootstrap defaults only, and the file wins where both are present.
package userconfig

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// Config is the operator's file. A zero value is valid: every field falls back
// to a documented default.
type Config struct {
	// Git names the identity published commits carry. GitHub verifies a
	// signature only against an account that owns the committer email, so this
	// must be a real account, never a placeholder.
	Git Git `json:"git"`
	// Ticket says whether intents must carry a Jira key and what shape it has.
	Ticket Ticket `json:"ticket"`
	// Models overrides the model each role runs, by role name
	// (coordinator, coder, reviewer, distiller). An empty value keeps the
	// default.
	Models map[string]string `json:"models"`
}

// Git is the publishing identity.
type Git struct {
	AuthorName  string `json:"author_name"`
	AuthorEmail string `json:"author_email"`
}

// Ticket is the key policy an intent is validated against.
type Ticket struct {
	Required bool   `json:"required"`
	Pattern  string `json:"pattern"`
}

// Default is the policy in force before anyone writes a file.
func Default() Config {
	return Config{
		Ticket: Ticket{Required: false, Pattern: `^[A-Z][A-Z0-9]+-[0-9]+$`},
		Models: map[string]string{},
	}
}

// Load reads the file at path. A missing file is not an error: it yields the
// defaults, which is how a fresh stack starts.
func Load(path string) (Config, error) {
	cfg := Default()
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return cfg, nil
	}
	if err != nil {
		return Config{}, fmt.Errorf("user config %s: %w", path, err)
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return Config{}, fmt.Errorf("user config %s: %w", path, err)
	}
	if cfg.Ticket.Pattern == "" {
		cfg.Ticket.Pattern = Default().Ticket.Pattern
	}
	return cfg, nil
}

// Identity resolves the publishing identity: the operator's file wins over the
// environment, because a redeploy sets the environment and a redeploy must not
// change who signs commits.
func (c Config) Identity(envName, envEmail string) (name, email string) {
	name, email = c.Git.AuthorName, c.Git.AuthorEmail
	if name == "" {
		name = envName
	}
	if email == "" {
		email = envEmail
	}
	return name, email
}

// Models resolves the model a role runs from the file at path. It reads on
// every call, so a model written through the API is what the next actor runs
// with no redeploy; an unreadable file leaves every role on its default.
func Models(path string) func(role string) string {
	return func(role string) string {
		cfg, err := Load(path)
		if err != nil {
			return ""
		}
		return cfg.Models[role]
	}
}

// Save writes the file atomically, readable only by the controller.
func Save(path string, cfg Config) error {
	raw, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return fmt.Errorf("user config %s: %w", path, err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("user config %s: %w", path, err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(raw, '\n'), 0o600); err != nil {
		return fmt.Errorf("user config %s: %w", path, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("user config %s: %w", path, err)
	}
	return nil
}
