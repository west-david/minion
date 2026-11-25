package registry

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/west-david/minion/internal/forge"
)

// Manager owns the registry the controller serves. Built-in assets are always
// present; the registry repository's default branch overlays them. A proposal
// lives on its own branch and is invisible until a human merges it.
type Manager struct {
	Assets  fs.FS
	Repo    string
	Branch  string
	Dir     string
	Forge   forge.Forge
	Inspect forge.Inspector

	mu      sync.RWMutex
	commit  string
	content map[string][]byte
}

// NewManager seeds the manager from the built-in assets.
func NewManager(assets fs.FS, repo, branch, dir string, f forge.Forge, insp forge.Inspector) (*Manager, error) {
	m := &Manager{
		Assets: assets, Repo: repo, Branch: branch, Dir: dir,
		Forge: f, Inspect: insp, content: map[string][]byte{},
	}
	if err := m.seedAssets(); err != nil {
		return nil, err
	}
	return m, nil
}

func (m *Manager) seedAssets() error {
	return fs.WalkDir(m.Assets, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		b, err := fs.ReadFile(m.Assets, p)
		if err != nil {
			return err
		}
		m.content[p] = b
		return nil
	})
}

// Sync refreshes the working copy to the registry repository's default-branch
// head. An unavailable remote keeps the last good content.
func (m *Manager) Sync(ctx context.Context) (string, bool, error) {
	if m.Forge == nil || m.Inspect == nil || m.Repo == "" {
		return m.Commit(), false, nil
	}
	head, err := m.Forge.Head(ctx, m.Repo, m.Branch)
	if err != nil {
		log.Printf("minion registry: head of %s: %v (keeping %s)", m.Repo, err, m.commit)
		return m.Commit(), false, nil
	}
	if head == m.commit {
		return m.commit, false, nil
	}
	if err := os.MkdirAll(m.Dir, 0o755); err != nil {
		return m.commit, false, err
	}
	if err := m.Inspect.Checkout(ctx, m.Repo, head, m.Dir); err != nil {
		return m.commit, false, fmt.Errorf("registry checkout %s: %w", head, err)
	}
	next := map[string][]byte{}
	if err := m.seedAssetsInto(next); err != nil {
		return m.commit, false, err
	}
	if err := overlayDir(m.Dir, next); err != nil {
		return m.commit, false, err
	}
	m.mu.Lock()
	m.content = next
	m.commit = head
	m.mu.Unlock()
	log.Printf("minion registry: reloaded %s at %s", m.Repo, head)
	return head, true, nil
}

func (m *Manager) seedAssetsInto(dst map[string][]byte) error {
	return fs.WalkDir(m.Assets, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		b, err := fs.ReadFile(m.Assets, p)
		if err != nil {
			return err
		}
		dst[p] = b
		return nil
	})
}

// overlayDir adds the checkout's registry files, overriding built-ins of the
// same path. Files outside registry/ are ignored: only registry content is
// loadable.
func overlayDir(dir string, dst map[string][]byte) error {
	root := filepath.Join(dir, "registry")
	info, err := os.Stat(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return errors.New("registry/ is not a directory in the registry repository")
	}
	return filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		// Content paths are registry-relative: templates/…, prompts/…, skills/….
		dst[strings.TrimPrefix(filepath.ToSlash(rel), "registry/")] = b
		return nil
	})
}

// Commit is the registry commit role bundles are cut from.
func (m *Manager) Commit() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.commit
}

// Files lists the loaded registry paths.
func (m *Manager) Files() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]string, 0, len(m.content))
	for p := range m.content {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

// Template returns one roles' parsed template.
func (m *Manager) Template(role string) (Template, error) {
	m.mu.RLock()
	raw, ok := m.content["templates/"+role+".yaml"]
	m.mu.RUnlock()
	if !ok {
		return Template{}, fmt.Errorf("registry: no template for role %s", role)
	}
	return parseTemplate(raw)
}

// RoleBundle is the gzipped tar an actor unpacks: its template, its prompt and
// every skill in the registry.
func (m *Manager) RoleBundle(role string) ([]byte, string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	add := func(name string, body []byte) error {
		if err := tw.WriteHeader(&tar.Header{
			Name:     name,
			Mode:     0o644,
			Size:     int64(len(body)),
			Typeflag: tar.TypeReg,
		}); err != nil {
			return err
		}
		_, err := tw.Write(body)
		return err
	}
	tplPath := "templates/" + role + ".yaml"
	tplBody, ok := m.content[tplPath]
	if !ok {
		return nil, "", fmt.Errorf("registry: no template for role %s", role)
	}
	if err := add(tplPath, tplBody); err != nil {
		return nil, "", err
	}
	promptPath := "prompts/" + role + ".md"
	promptBody, ok := m.content[promptPath]
	if !ok {
		return nil, "", fmt.Errorf("registry: no prompt for role %s", role)
	}
	if err := add(promptPath, promptBody); err != nil {
		return nil, "", err
	}
	paths := make([]string, 0, len(m.content))
	for p := range m.content {
		if strings.HasPrefix(p, "skills/") {
			paths = append(paths, p)
		}
	}
	sort.Strings(paths)
	for _, p := range paths {
		if err := add(p, m.content[p]); err != nil {
			return nil, "", err
		}
	}
	if err := tw.Close(); err != nil {
		return nil, "", err
	}
	if err := gz.Close(); err != nil {
		return nil, "", err
	}
	sum := sha256.Sum256(buf.Bytes())
	return buf.Bytes(), hex.EncodeToString(sum[:]), nil
}

// ValidateProposal applies the shape rule to a proposal branch.
func (m *Manager) ValidateProposal(ctx context.Context, base, head string) (ProposalKind, error) {
	if m.Inspect == nil {
		return ProposalKind{}, errors.New("registry: no inspector configured")
	}
	raw, err := m.Inspect.DiffNames(ctx, m.Repo, base, head)
	if err != nil {
		return ProposalKind{}, err
	}
	entries := make([]DiffEntry, 0, len(raw))
	for _, e := range raw {
		entries = append(entries, DiffEntry{Status: e.Status, Path: e.Path})
	}
	existing := map[string]bool{}
	m.mu.RLock()
	for p := range m.content {
		existing[p] = true
	}
	m.mu.RUnlock()
	return ValidateDiff(entries, existing)
}

// Promote merges a proposal branch into the registry default branch. The
// fixture forge implements this; GitHub returns forge.ErrManualMerge because a
// human merges there.
func (m *Manager) Promote(ctx context.Context, branch string) (string, error) {
	if m.Forge == nil {
		return "", errors.New("registry: no forge configured")
	}
	commit, err := m.Forge.Promote(ctx, m.Repo, branch, m.Branch)
	if err != nil {
		return "", err
	}
	if _, _, err := m.Sync(ctx); err != nil {
		return commit, err
	}
	return commit, nil
}

// Contents returns a copy of one registry file.
func (m *Manager) Contents(p string) ([]byte, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	b, ok := m.content[path.Clean(p)]
	return b, ok
}

// Export writes the loaded registry under dir, for inspection.
func (m *Manager) Export(dir string) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for p, body := range m.content {
		dst := filepath.Join(dir, "registry", filepath.FromSlash(p))
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(dst, body, 0o644); err != nil {
			return err
		}
	}
	return nil
}
