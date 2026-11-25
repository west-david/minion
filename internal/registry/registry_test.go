package registry_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/west-david/minion/internal/forge"
	"github.com/west-david/minion/internal/registry"
	registryassets "github.com/west-david/minion/registry"
)

func TestValidateDiffAcceptsOneArtifactAndRefusesEverythingElse(t *testing.T) {
	existing := map[string]bool{
		"templates/coder.yaml": true, "prompts/coder.md": true,
		"skills/old/SKILL.md": true,
	}
	cases := []struct {
		name     string
		entries  []registry.DiffEntry
		wantErr  error
		kind     string
		artifact string
	}{
		{
			name:     "one skill",
			entries:  []registry.DiffEntry{{Status: "A", Path: "registry/skills/greet/SKILL.md"}},
			kind:     "skill",
			artifact: "greet",
		},
		{
			name: "skill with a script",
			entries: []registry.DiffEntry{
				{Status: "A", Path: "registry/skills/greet/SKILL.md"},
				{Status: "A", Path: "registry/skills/greet/scripts/run.sh"},
			},
			kind: "skill", artifact: "greet",
		},
		{
			name: "template with prompt",
			entries: []registry.DiffEntry{
				{Status: "A", Path: "registry/templates/auditor.yaml"},
				{Status: "A", Path: "registry/prompts/auditor.md"},
			},
			kind: "template", artifact: "auditor",
		},
		{
			name:    "template without its prompt",
			entries: []registry.DiffEntry{{Status: "A", Path: "registry/templates/auditor.yaml"}},
			wantErr: registry.ErrProposalShape,
		},
		{
			name: "two skills",
			entries: []registry.DiffEntry{
				{Status: "A", Path: "registry/skills/a/SKILL.md"},
				{Status: "A", Path: "registry/skills/b/SKILL.md"},
			},
			wantErr: registry.ErrProposalShape,
		},
		{
			name:    "modification of an existing template",
			entries: []registry.DiffEntry{{Status: "M", Path: "registry/templates/coder.yaml"}},
			wantErr: registry.ErrProposalShape,
		},
		{
			name:    "controller code",
			entries: []registry.DiffEntry{{Status: "A", Path: "internal/controller/service.go"}},
			wantErr: registry.ErrProposalShape,
		},
		{
			name:    "skill without SKILL.md",
			entries: []registry.DiffEntry{{Status: "A", Path: "registry/skills/greet/notes.md"}},
			wantErr: registry.ErrProposalShape,
		},
		{
			name:    "existing template name",
			entries: []registry.DiffEntry{{Status: "A", Path: "registry/templates/coder.yaml"}, {Status: "A", Path: "registry/prompts/coder.md"}},
			wantErr: registry.ErrProposalExists,
		},
		{
			name:    "existing skill name",
			entries: []registry.DiffEntry{{Status: "A", Path: "registry/skills/old/SKILL.md"}},
			wantErr: registry.ErrProposalExists,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			kind, err := registry.ValidateDiff(tc.entries, existing)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("err = %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if kind.Kind != tc.kind || kind.Name != tc.artifact {
				t.Fatalf("kind = %+v, want %s %s", kind, tc.kind, tc.artifact)
			}
		})
	}
}

func git(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-c", "user.email=t@example.com", "-c", "user.name=t"}, args...)...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v (%s)", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func readBundle(t *testing.T, fx *forge.FixtureForge, repo, base string) ([]byte, string) {
	t.Helper()
	bundle, sha, err := fx.SeedBundle(context.Background(), repo, base)
	if err != nil {
		t.Fatal(err)
	}
	return bundle, sha
}

func writeBundle(t *testing.T, path string, body []byte) {
	t.Helper()
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}
}

func bundleContains(t *testing.T, role []byte, want string) bool {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(role))
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return false
		}
		if err != nil {
			t.Fatal(err)
		}
		if hdr.Name == want {
			return true
		}
		if _, err := io.Copy(io.Discard, tr); err != nil {
			t.Fatal(err)
		}
	}
}

func TestUnmergedProposalIsAbsentFromRoleBundles(t *testing.T) {
	dir := t.TempDir()
	fx := &forge.FixtureForge{Root: filepath.Join(dir, "fixture"), Mirror: &forge.Mirror{Dir: filepath.Join(dir, "repos")}}
	mgr, err := registry.NewManager(registryassets.FS(), "fixture/registry", "main", filepath.Join(dir, "work"), fx, fx)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	commit0, changed, err := mgr.Sync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !changed || commit0 == "" {
		t.Fatalf("initial sync: commit=%q changed=%v", commit0, changed)
	}
	base, err := fx.Head(ctx, "fixture/registry", "main")
	if err != nil {
		t.Fatal(err)
	}
	role, _, err := mgr.RoleBundle("coder")
	if err != nil {
		t.Fatal(err)
	}
	if bundleContains(t, role, "skills/demo/SKILL.md") {
		t.Fatal("an unmerged skill was already in the role bundle")
	}

	// A distiller branch adds one skill.
	seed, _ := readBundle(t, fx, "fixture/registry", "main")
	work := filepath.Join(dir, "distill")
	if err := os.MkdirAll(work, 0o755); err != nil {
		t.Fatal(err)
	}
	writeBundle(t, filepath.Join(dir, "seed.bundle"), seed)
	git(t, dir, "clone", filepath.Join(dir, "seed.bundle"), "distill")
	git(t, work, "checkout", "-B", "main", base)
	if err := os.MkdirAll(filepath.Join(work, "registry", "skills", "demo"), 0o755); err != nil {
		t.Fatal(err)
	}
	skill := "# demo\n\nUse when the repository has a single greeting function.\n"
	if err := os.WriteFile(filepath.Join(work, "registry", "skills", "demo", "SKILL.md"), []byte(skill), 0o644); err != nil {
		t.Fatal(err)
	}
	git(t, work, "add", ".")
	git(t, work, "commit", "-m", "add demo skill")
	head := git(t, work, "rev-parse", "HEAD")
	out := filepath.Join(dir, "head.bundle")
	git(t, work, "bundle", "create", out, "HEAD")
	body, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	pr, err := fx.PublishDraft(ctx, forge.PublishInput{
		Repo: "fixture/registry", BaseBranch: "main", Branch: "minion/registry/demo",
		Bundle: body, ExpectedBaseSHA: base, ExpectedHeadSHA: head,
		Title: "skill: demo", Body: "trigger: single greeting function",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !pr.Draft {
		t.Fatal("proposal PR is not a draft")
	}

	kind, err := mgr.ValidateProposal(ctx, base, head)
	if err != nil {
		t.Fatal(err)
	}
	if kind.Kind != "skill" || kind.Name != "demo" {
		t.Fatalf("kind = %+v", kind)
	}
	role, _, err = mgr.RoleBundle("coder")
	if err != nil {
		t.Fatal(err)
	}
	if bundleContains(t, role, "skills/demo/SKILL.md") {
		t.Fatal("the unmerged proposal leaked into the role bundle")
	}

	commit1, err := mgr.Promote(ctx, "minion/registry/demo")
	if err != nil {
		t.Fatal(err)
	}
	if commit1 == commit0 {
		t.Fatalf("registry commit did not advance: %s", commit1)
	}
	role, _, err = mgr.RoleBundle("coder")
	if err != nil {
		t.Fatal(err)
	}
	if !bundleContains(t, role, "skills/demo/SKILL.md") {
		t.Fatal("the promoted skill is missing from the role bundle")
	}
}
