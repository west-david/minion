package forge

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// A repository whose rules require verified signatures rejects unsigned
// commits, so published branches are rewritten to carry a signature. The
// rewrite must keep the change set and sign every commit in base..head.
func TestSignBranchSignsEveryCommit(t *testing.T) {
	if _, err := exec.LookPath("ssh-keygen"); err != nil {
		t.Skip("ssh-keygen is not available")
	}
	f := newGitHubFixture(t)
	key := filepath.Join(t.TempDir(), "signing")
	if out, err := exec.Command("ssh-keygen", "-t", "ed25519", "-N", "", "-C", "minion-test", "-f", key).CombinedOutput(); err != nil {
		t.Fatalf("generate signing key: %v: %s", err, out)
	}
	m, err := f.forge.mirror()
	if err != nil {
		t.Fatal(err)
	}
	// The fixture mirror tracks a local bare remote, so the bundle lands where
	// the controller would keep it after an actor publishes.
	head, err := m.FetchBundle(testCtx, "o/r", f.bundle, f.repo.base)
	if err != nil {
		t.Fatalf("ingest bundle: %v", err)
	}
	signed, err := m.SignBranch(testCtx, "o/r", f.repo.base, head, key, "minion-signer", "signer@example.com")
	if err != nil {
		t.Fatalf("SignBranch: %v", err)
	}
	if signed == head {
		t.Fatalf("signing must rewrite the head, got %s unchanged", shortSHA(signed))
	}
	root, err := m.absDir()
	if err != nil {
		t.Fatal(err)
	}
	gitDir, err := m.ensureLocal(testCtx, root, "o/r")
	if err != nil {
		t.Fatal(err)
	}
	r := m.runner(root)
	out, err := r.run(testCtx, "", "--git-dir="+gitDir, "rev-list", f.repo.base+".."+signed)
	if err != nil {
		t.Fatalf("list signed commits: %v", err)
	}
	commits := strings.Fields(out)
	if len(commits) != 1 {
		t.Fatalf("base..signed has %d commits, want 1", len(commits))
	}
	raw, err := r.run(testCtx, "", "--git-dir="+gitDir, "cat-file", "commit", commits[0])
	if err != nil {
		t.Fatalf("read signed commit: %v", err)
	}
	if !strings.Contains(raw, "gpgsig") || !strings.Contains(raw, "BEGIN SSH SIGNATURE") {
		t.Fatalf("commit %s carries no SSH signature:\n%s", shortSHA(commits[0]), raw)
	}
	if !strings.Contains(raw, "<signer@example.com>") {
		t.Fatalf("commit %s does not carry the signing identity:\n%s", shortSHA(commits[0]), raw)
	}
	tree, err := r.run(testCtx, "", "--git-dir="+gitDir, "rev-parse", signed+"^{tree}")
	if err != nil {
		t.Fatal(err)
	}
	want, err := r.run(testCtx, "", "--git-dir="+gitDir, "rev-parse", head+"^{tree}")
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(tree) != strings.TrimSpace(want) {
		t.Fatalf("signing changed the tree: %s != %s", strings.TrimSpace(tree), strings.TrimSpace(want))
	}
	again, err := m.SignBranch(testCtx, "o/r", f.repo.base, head, key, "minion-signer", "signer@example.com")
	if err != nil {
		t.Fatalf("SignBranch again: %v", err)
	}
	if again != signed {
		t.Fatalf("re-signing the same branch changed the head: %s != %s", shortSHA(again), shortSHA(signed))
	}
	if _, err := os.Stat(key); err != nil {
		t.Fatalf("signing key vanished: %v", err)
	}
}
