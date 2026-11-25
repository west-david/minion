package forge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

const (
	fixtureTestCheck = "fixture/test"
	fixtureCommitAt  = "2024-01-01T00:00:00Z"
)

// FixtureForge stores repositories and pull-request metadata on the local
// filesystem and makes no external writes. It is the default backend for
// verification runs.
type FixtureForge struct {
	Root   string
	Mirror *Mirror

	mu    sync.Mutex
	repos map[string]*fixtureRepo
}

// fixtureRepo is the durable per-repository metadata document.
type fixtureRepo struct {
	NextPR int                `json:"next_pr"`
	PRs    []fixturePR        `json:"prs"`
	Checks map[string][]Check `json:"checks"`
}

type fixturePR struct {
	Number     int    `json:"number"`
	URL        string `json:"url"`
	Branch     string `json:"branch"`
	BaseBranch string `json:"base_branch"`
	HeadSHA    string `json:"head_sha"`
	Title      string `json:"title"`
	Body       string `json:"body"`
	Draft      bool   `json:"draft"`
}

func (f *FixtureForge) rootDir() (string, error) {
	if strings.TrimSpace(f.Root) == "" {
		return "", errors.New("forge: fixture root is not configured")
	}
	return filepath.Abs(f.Root)
}

func (f *FixtureForge) runner() gitRunner {
	return gitRunner{env: gitEnv("", "")}
}

func fixtureSlug(owner, name string) string { return owner + "__" + name }

func fixtureBareDir(root, repo string) (string, error) {
	owner, name, err := splitRepo(repo)
	if err != nil {
		return "", err
	}
	return filepath.Join(root, "repos", fixtureSlug(owner, name)), nil
}

func fixtureMetaPath(root, repo string) (string, error) {
	owner, name, err := splitRepo(repo)
	if err != nil {
		return "", err
	}
	return filepath.Join(root, "forge", fixtureSlug(owner, name)+".json"), nil
}

// ensureRepo returns the bare repository for repo, seeding it with a README on
// main when it does not exist yet.
func (f *FixtureForge) ensureRepo(ctx context.Context, root, repo string) (string, error) {
	dir, err := fixtureBareDir(root, repo)
	if err != nil {
		return "", err
	}
	if _, err := os.Stat(filepath.Join(dir, "HEAD")); err == nil {
		return dir, nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return "", fmt.Errorf("forge: inspect fixture repo %s: %w", repo, err)
	}
	if err := os.MkdirAll(filepath.Dir(dir), 0o700); err != nil {
		return "", fmt.Errorf("forge: create fixture repo directory: %w", err)
	}
	r := f.runner()
	if _, err := r.run(ctx, "", "init", "--bare", "--initial-branch=main", dir); err != nil {
		return "", err
	}
	if err := seedFixtureRepo(ctx, r, dir, filepath.Join(root, "tmp")); err != nil {
		return "", err
	}
	return dir, nil
}

// seedFixtureRepo makes the repository usable with no seeding step: one commit
// on main carrying README.md.
func seedFixtureRepo(ctx context.Context, r gitRunner, gitDir, tmpRoot string) error {
	if err := os.MkdirAll(tmpRoot, 0o700); err != nil {
		return fmt.Errorf("forge: create fixture scratch: %w", err)
	}
	work, err := os.MkdirTemp(tmpRoot, "seed-")
	if err != nil {
		return fmt.Errorf("forge: create fixture scratch: %w", err)
	}
	defer os.RemoveAll(work)
	if _, err := r.run(ctx, work, "init", "--initial-branch=main", "."); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(work, "README.md"), []byte("# fixture repository\n"), 0o644); err != nil {
		return fmt.Errorf("forge: write fixture README: %w", err)
	}
	if _, err := r.run(ctx, work, "add", "README.md"); err != nil {
		return err
	}
	committer := r.with("GIT_AUTHOR_DATE="+fixtureCommitAt, "GIT_COMMITTER_DATE="+fixtureCommitAt)
	if _, err := committer.run(ctx, work,
		"-c", "user.email=minion@localhost",
		"-c", "user.name=minion",
		"-c", "commit.gpgsign=false",
		"commit", "-m", "Initial commit"); err != nil {
		return err
	}
	if _, err := r.run(ctx, work, "push", gitDir, "refs/heads/main:refs/heads/main"); err != nil {
		return err
	}
	return nil
}

// SeedBundle returns a bundle of the requested base branch.
func (f *FixtureForge) SeedBundle(ctx context.Context, repo, baseBranch string) ([]byte, string, error) {
	root, err := f.rootDir()
	if err != nil {
		return nil, "", err
	}
	if !validBranch(baseBranch) {
		return nil, "", fmt.Errorf("forge: invalid base branch %q", baseBranch)
	}
	dir, err := f.ensureRepo(ctx, root, repo)
	if err != nil {
		return nil, "", err
	}
	sha, err := revParse(ctx, f.runner(), dir, "refs/heads/"+baseBranch)
	if err != nil {
		return nil, "", fmt.Errorf("forge: base branch %q is not in fixture %s: %w", baseBranch, repo, ErrBaseMismatch)
	}
	bundle, err := createBundle(ctx, f.runner(), dir, filepath.Join(root, "tmp"), sha)
	if err != nil {
		return nil, "", err
	}
	return bundle, sha, nil
}

// Ingest applies a bundle to the fixture mirror and returns its head.
func (f *FixtureForge) Ingest(ctx context.Context, repo string, bundle []byte, expectBase string) (string, error) {
	if _, _, err := splitRepo(repo); err != nil {
		return "", err
	}
	root, err := f.rootDir()
	if err != nil {
		return "", err
	}
	dir, err := f.ensureRepo(ctx, root, repo)
	if err != nil {
		return "", err
	}
	return receiveBundle(ctx, f.runner(), dir, filepath.Join(root, "tmp"), bundle, expectBase)
}

// BundleAt bundles an explicit commit already in the fixture repository.
func (f *FixtureForge) BundleAt(ctx context.Context, repo, commit string) ([]byte, error) {
	root, err := f.rootDir()
	if err != nil {
		return nil, err
	}
	dir, err := f.ensureRepo(ctx, root, repo)
	if err != nil {
		return nil, err
	}
	return createBundle(ctx, f.runner(), dir, filepath.Join(root, "tmp"), commit)
}

// PublishDraft validates base and head, applies the branch and records a draft
// pull request. The fixture's test check starts in_progress so the controller
// owns the gate.
func (f *FixtureForge) PublishDraft(ctx context.Context, in PublishInput) (PR, error) {
	if _, _, err := splitRepo(in.Repo); err != nil {
		return PR{}, err
	}
	if !validBranch(in.Branch) || !validBranch(in.BaseBranch) {
		return PR{}, fmt.Errorf("forge: publish needs a valid branch %q and base %q", in.Branch, in.BaseBranch)
	}
	if !validRev(in.ExpectedHeadSHA) {
		return PR{}, fmt.Errorf("forge: publish needs an expected head: %w", ErrHeadMismatch)
	}
	root, err := f.rootDir()
	if err != nil {
		return PR{}, err
	}
	dir, err := f.ensureRepo(ctx, root, in.Repo)
	if err != nil {
		return PR{}, err
	}
	r := f.runner()
	head, err := receiveBundle(ctx, r, dir, filepath.Join(root, "tmp"), in.Bundle, in.ExpectedBaseSHA)
	if err != nil {
		return PR{}, err
	}
	if head != in.ExpectedHeadSHA {
		return PR{}, fmt.Errorf("forge: bundle head %s is not the expected %s: %w", shortSHA(head), shortSHA(in.ExpectedHeadSHA), ErrHeadMismatch)
	}
	if _, err := r.run(ctx, "", "--git-dir="+dir, "update-ref", "refs/heads/"+in.Branch, head); err != nil {
		return PR{}, err
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return PR{}, err
	}
	meta, err := f.loadMeta(root, in.Repo)
	if err != nil {
		return PR{}, err
	}
	var published fixturePR
	var found bool
	for i := range meta.PRs {
		if meta.PRs[i].Branch == in.Branch {
			published = meta.PRs[i]
			found = true
			break
		}
	}
	if found {
		published.HeadSHA = head
		published.BaseBranch = in.BaseBranch
		published.Title = in.Title
		published.Body = in.Body
		published.Draft = true
		for i := range meta.PRs {
			if meta.PRs[i].Branch == in.Branch {
				meta.PRs[i] = published
				break
			}
		}
		if !hasCheck(meta.Checks[head], fixtureTestCheck) {
			meta.Checks[head] = upsertCheck(meta.Checks[head], Check{Name: fixtureTestCheck, Status: "in_progress"})
		}
	} else {
		number := meta.NextPR
		if number < 1 {
			number = 1
		}
		meta.NextPR = number + 1
		published = fixturePR{
			Number:     number,
			URL:        fmt.Sprintf("fixture://minion/%s/pull/%d", in.Repo, number),
			Branch:     in.Branch,
			BaseBranch: in.BaseBranch,
			HeadSHA:    head,
			Title:      in.Title,
			Body:       in.Body,
			Draft:      true,
		}
		meta.PRs = append(meta.PRs, published)
		meta.Checks[head] = upsertCheck(meta.Checks[head], Check{Name: fixtureTestCheck, Status: "in_progress"})
	}
	if err := f.saveMeta(root, in.Repo, meta); err != nil {
		return PR{}, err
	}
	return toPR(published), nil
}

// Checks returns the recorded check set for head. An empty set is a nil error:
// the controller decides what an empty set means.
func (f *FixtureForge) Checks(ctx context.Context, repo, head string) ([]Check, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	root, err := f.rootDir()
	if err != nil {
		return nil, err
	}
	if _, _, err := splitRepo(repo); err != nil {
		return nil, err
	}
	meta, err := f.loadMeta(root, repo)
	if err != nil {
		return nil, err
	}
	checks := meta.Checks[head]
	out := make([]Check, len(checks))
	copy(out, checks)
	return out, nil
}

// MarkReviewed turns the fixture's in_progress test check green. A check that a
// test injected in any other state is left untouched.
func (f *FixtureForge) MarkReviewed(ctx context.Context, repo, head string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := f.rootDir()
	if err != nil {
		return err
	}
	if _, _, err := splitRepo(repo); err != nil {
		return err
	}
	meta, err := f.loadMeta(root, repo)
	if err != nil {
		return err
	}
	checks := meta.Checks[head]
	changed := false
	for i := range checks {
		if checks[i].Name == fixtureTestCheck && checks[i].Status == "in_progress" {
			checks[i].Status = "completed"
			checks[i].Conclusion = "success"
			checks[i].Details = "review-approved"
			changed = true
		}
	}
	if !changed {
		return nil
	}
	meta.Checks[head] = checks
	return f.saveMeta(root, repo, meta)
}

// SetCheck records one check at head, replacing a check of the same name. It is
// the test control for pending, failing and passing gates.
func (f *FixtureForge) SetCheck(ctx context.Context, repo, head, name, status, conclusion, details string) error {
	if name == "" {
		return errors.New("forge: check name is empty")
	}
	if status == "" {
		return errors.New("forge: check status is empty")
	}
	if !validRev(head) {
		return fmt.Errorf("forge: invalid head %q", head)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := f.rootDir()
	if err != nil {
		return err
	}
	if _, _, err := splitRepo(repo); err != nil {
		return err
	}
	meta, err := f.loadMeta(root, repo)
	if err != nil {
		return err
	}
	meta.Checks[head] = upsertCheck(meta.Checks[head], Check{Name: name, Status: status, Conclusion: conclusion, Details: details})
	return f.saveMeta(root, repo, meta)
}

// ClearChecks removes every check recorded at head.
func (f *FixtureForge) ClearChecks(ctx context.Context, repo, head string) error {
	if !validRev(head) {
		return fmt.Errorf("forge: invalid head %q", head)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := f.rootDir()
	if err != nil {
		return err
	}
	if _, _, err := splitRepo(repo); err != nil {
		return err
	}
	meta, err := f.loadMeta(root, repo)
	if err != nil {
		return err
	}
	if _, ok := meta.Checks[head]; !ok {
		return nil
	}
	delete(meta.Checks, head)
	return f.saveMeta(root, repo, meta)
}

// Promote fast-forwards base to branch in the local bare repository. It is the
// only merge implementation in the code base.
func (f *FixtureForge) Promote(ctx context.Context, repo, branch, base string) (string, error) {
	if !validBranch(branch) || !validBranch(base) {
		return "", fmt.Errorf("forge: promote needs a valid branch %q and base %q", branch, base)
	}
	root, err := f.rootDir()
	if err != nil {
		return "", err
	}
	dir, err := f.ensureRepo(ctx, root, repo)
	if err != nil {
		return "", err
	}
	r := f.runner()
	baseSHA, err := revParse(ctx, r, dir, "refs/heads/"+base)
	if err != nil {
		return "", fmt.Errorf("forge: base branch %q is not in fixture %s: %w", base, repo, err)
	}
	branchSHA, err := revParse(ctx, r, dir, "refs/heads/"+branch)
	if err != nil {
		return "", fmt.Errorf("forge: branch %q is not in fixture %s: %w", branch, repo, err)
	}
	if baseSHA == branchSHA {
		return branchSHA, nil
	}
	if _, err := r.run(ctx, "", "--git-dir="+dir, "merge-base", "--is-ancestor", baseSHA, branchSHA); err != nil {
		if gitExitCode(err) != 1 {
			return "", err
		}
		return "", fmt.Errorf("forge: branch %s does not fast-forward %s: %w", branch, base, ErrBaseMismatch)
	}
	if _, err := r.run(ctx, "", "--git-dir="+dir, "update-ref", "refs/heads/"+base, branchSHA); err != nil {
		return "", err
	}
	return branchSHA, nil
}

// Head returns the commit branch points at in the fixture repository.
func (f *FixtureForge) Head(ctx context.Context, repo, branch string) (string, error) {
	if !validBranch(branch) {
		return "", fmt.Errorf("forge: invalid branch %q", branch)
	}
	root, err := f.rootDir()
	if err != nil {
		return "", err
	}
	dir, err := f.ensureRepo(ctx, root, repo)
	if err != nil {
		return "", err
	}
	sha, err := revParse(ctx, f.runner(), dir, "refs/heads/"+branch)
	if err != nil {
		return "", fmt.Errorf("forge: branch %q is not in fixture %s: %w", branch, repo, err)
	}
	return sha, nil
}

// Checkout extracts commit from the local bare repository into dir.
func (f *FixtureForge) Checkout(ctx context.Context, repo, commit, dir string) error {
	root, err := f.rootDir()
	if err != nil {
		return err
	}
	gitDir, err := fixtureBareDir(root, repo)
	if err != nil {
		return err
	}
	return checkoutTree(ctx, f.runner(), gitDir, commit, dir)
}

// DiffNames lists the paths changed between two commits in the fixture
// repository.
func (f *FixtureForge) DiffNames(ctx context.Context, repo, base, head string) ([]DiffEntry, error) {
	root, err := f.rootDir()
	if err != nil {
		return nil, err
	}
	gitDir, err := fixtureBareDir(root, repo)
	if err != nil {
		return nil, err
	}
	return diffNames(ctx, f.runner(), gitDir, base, head)
}

// loadMeta returns the cached metadata document, reading it from disk once.
// The caller holds f.mu.
func (f *FixtureForge) loadMeta(root, repo string) (*fixtureRepo, error) {
	if meta, ok := f.repos[repo]; ok {
		return meta, nil
	}
	path, err := fixtureMetaPath(root, repo)
	if err != nil {
		return nil, err
	}
	meta := &fixtureRepo{NextPR: 1}
	raw, err := os.ReadFile(path)
	switch {
	case err == nil:
		if err := json.Unmarshal(raw, meta); err != nil {
			return nil, fmt.Errorf("forge: decode fixture metadata %s: %w", path, err)
		}
	case errors.Is(err, fs.ErrNotExist):
	default:
		return nil, fmt.Errorf("forge: read fixture metadata %s: %w", path, err)
	}
	if meta.NextPR < 1 {
		meta.NextPR = 1
	}
	if meta.Checks == nil {
		meta.Checks = map[string][]Check{}
	}
	if f.repos == nil {
		f.repos = map[string]*fixtureRepo{}
	}
	f.repos[repo] = meta
	return meta, nil
}

// saveMeta writes the metadata document atomically. The caller holds f.mu.
func (f *FixtureForge) saveMeta(root, repo string, meta *fixtureRepo) error {
	path, err := fixtureMetaPath(root, repo)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("forge: create fixture metadata directory: %w", err)
	}
	raw, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return fmt.Errorf("forge: encode fixture metadata: %w", err)
	}
	raw = append(raw, '\n')
	tmp, err := os.CreateTemp(filepath.Dir(path), ".meta-*")
	if err != nil {
		return fmt.Errorf("forge: create fixture metadata file: %w", err)
	}
	name := tmp.Name()
	defer os.Remove(name)
	if _, err := tmp.Write(raw); err != nil {
		tmp.Close()
		return fmt.Errorf("forge: write fixture metadata: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("forge: close fixture metadata: %w", err)
	}
	if err := os.Chmod(name, 0o600); err != nil {
		return fmt.Errorf("forge: chmod fixture metadata: %w", err)
	}
	if err := os.Rename(name, path); err != nil {
		return fmt.Errorf("forge: install fixture metadata: %w", err)
	}
	return nil
}

func upsertCheck(checks []Check, check Check) []Check {
	for i := range checks {
		if checks[i].Name == check.Name {
			checks[i] = check
			return checks
		}
	}
	return append(checks, check)
}

func hasCheck(checks []Check, name string) bool {
	for _, check := range checks {
		if check.Name == name {
			return true
		}
	}
	return false
}

func toPR(pr fixturePR) PR {
	return PR{
		Number:     pr.Number,
		URL:        pr.URL,
		Draft:      pr.Draft,
		HeadSHA:    pr.HeadSHA,
		BaseBranch: pr.BaseBranch,
		Branch:     pr.Branch,
	}
}

var (
	_ Forge      = (*GitHubForge)(nil)
	_ Forge      = (*FixtureForge)(nil)
	_ ReviewGate = (*FixtureForge)(nil)
	_ Inspector  = (*GitHubForge)(nil)
	_ Inspector  = (*FixtureForge)(nil)
)
