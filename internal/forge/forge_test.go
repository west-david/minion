package forge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
)

var testCtx = context.Background()

// gitTest runs git with a hermetic configuration so the host's gitconfig cannot
// change what these tests observe.
func gitTest(t *testing.T, dir string, args ...string) string {
	t.Helper()
	full := append([]string{
		"-c", "core.hooksPath=/dev/null",
		"-c", "user.email=minion@localhost",
		"-c", "user.name=minion",
		"-c", "commit.gpgsign=false",
	}, args...)
	cmd := exec.Command("git", full...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_TERMINAL_PROMPT=0",
		"GIT_CONFIG_GLOBAL="+os.DevNull,
		"GIT_CONFIG_SYSTEM="+os.DevNull,
		"GIT_AUTHOR_DATE=2024-01-01T00:00:00Z",
		"GIT_COMMITTER_DATE=2024-01-01T00:00:00Z",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

type testRepo struct {
	dir  string
	base string
	head string
}

// newTestRepo builds a repository with one base commit and one commit on top.
func newTestRepo(t *testing.T) testRepo {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "work")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	gitTest(t, dir, "init", "--initial-branch=main", ".")
	writeFile(t, filepath.Join(dir, "README.md"), "fixture\n")
	gitTest(t, dir, "add", "README.md")
	gitTest(t, dir, "commit", "-m", "base")
	base := gitTest(t, dir, "rev-parse", "HEAD")
	writeFile(t, filepath.Join(dir, "greet.go"), "package greet\n")
	gitTest(t, dir, "add", "greet.go")
	gitTest(t, dir, "commit", "-m", "head")
	head := gitTest(t, dir, "rev-parse", "HEAD")
	return testRepo{dir: dir, base: base, head: head}
}

// bundleAt bundles ref from the repository at dir.
func bundleAt(t *testing.T, dir, ref string) []byte {
	t.Helper()
	path := filepath.Join(t.TempDir(), "out.bundle")
	gitTest(t, dir, "bundle", "create", path, ref)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read bundle: %v", err)
	}
	return raw
}

type recordedRequest struct {
	Method string
	Path   string
	Query  string
}

// fakeGitHub implements exactly the endpoints the controller is allowed to
// call and records every request, including the ones it rejects.
type fakeGitHub struct {
	mu         sync.Mutex
	requests   []recordedRequest
	pulls      []ghPull
	nextNumber int
	headSHA    string
	refSHA     string
	draft      bool
	checks     []ghCheckRun
}

func newFakeGitHub() *fakeGitHub {
	return &fakeGitHub{nextNumber: 1, draft: true}
}

func (g *fakeGitHub) setDraft(draft bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.draft = draft
}

func (g *fakeGitHub) setChecks(checks []ghCheckRun) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.checks = checks
}

func (g *fakeGitHub) recorded() []recordedRequest {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make([]recordedRequest, len(g.requests))
	copy(out, g.requests)
	return out
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

var pullPathPattern = regexp.MustCompile(`^/repos/o/r/pulls/[0-9]+$`)

func (g *fakeGitHub) handler(t *testing.T) http.HandlerFunc {
	t.Helper()
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		g.mu.Lock()
		defer g.mu.Unlock()
		g.requests = append(g.requests, recordedRequest{Method: r.Method, Path: r.URL.Path, Query: r.URL.RawQuery})
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/repos/o/r/pulls":
			var in ghPullCreate
			if err := json.Unmarshal(body, &in); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"message": "bad request"})
				return
			}
			for _, pull := range g.pulls {
				if pull.Head.Ref == in.Head {
					writeJSON(w, http.StatusUnprocessableEntity,
						map[string]string{"message": "A pull request already exists for o:" + in.Head + "."})
					return
				}
			}
			pull := ghPull{Number: g.nextNumber, Draft: g.draft}
			pull.HTMLURL = fmt.Sprintf("https://github.com/o/r/pull/%d", g.nextNumber)
			pull.Head.SHA = g.headSHA
			pull.Head.Ref = in.Head
			pull.Base.Ref = in.Base
			g.nextNumber++
			g.pulls = append(g.pulls, pull)
			writeJSON(w, http.StatusCreated, pull)
		case r.Method == http.MethodGet && r.URL.Path == "/repos/o/r/pulls":
			wanted := r.URL.Query().Get("head")
			out := make([]ghPull, 0, len(g.pulls))
			for _, pull := range g.pulls {
				if wanted != "" && wanted != "o:"+pull.Head.Ref {
					continue
				}
				out = append(out, pull)
			}
			writeJSON(w, http.StatusOK, out)
		case r.Method == http.MethodPatch && pullPathPattern.MatchString(r.URL.Path):
			number, err := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/repos/o/r/pulls/"))
			if err != nil {
				writeJSON(w, http.StatusNotFound, map[string]string{"message": "not found"})
				return
			}
			for _, pull := range g.pulls {
				if pull.Number == number {
					writeJSON(w, http.StatusOK, pull)
					return
				}
			}
			writeJSON(w, http.StatusNotFound, map[string]string{"message": "not found"})
		case r.Method == http.MethodGet && r.URL.Path == "/repos/o/r/commits/"+g.headSHA+"/check-runs":
			writeJSON(w, http.StatusOK, ghCheckRuns{TotalCount: len(g.checks), CheckRuns: g.checks})
		case r.Method == http.MethodGet && r.URL.Path == "/repos/o/r/git/ref/heads/main":
			writeJSON(w, http.StatusOK, map[string]any{
				"ref":    "refs/heads/main",
				"object": map[string]string{"sha": g.refSHA},
			})
		default:
			writeJSON(w, http.StatusNotFound, map[string]string{"message": "unexpected endpoint " + r.Method + " " + r.URL.Path})
		}
	}
}

type githubFixture struct {
	forge  *GitHubForge
	server *fakeGitHub
	repo   testRepo
	bundle []byte
	branch string
}

func newGitHubFixture(t *testing.T) *githubFixture {
	t.Helper()
	repo := newTestRepo(t)
	tmp := t.TempDir()
	remote := filepath.Join(tmp, "remote.git")
	gitTest(t, tmp, "init", "--bare", remote)
	gitTest(t, repo.dir, "push", remote, "refs/heads/main:refs/heads/main")

	mirrorRoot := filepath.Join(tmp, "mirror")
	m := &Mirror{Dir: mirrorRoot, Token: "test-token"}
	gitDir, err := m.ensureLocal(testCtx, mirrorRoot, "o/r")
	if err != nil {
		t.Fatalf("prepare mirror: %v", err)
	}
	// Push to a local bare repository: the controller never needs a remote in
	// a unit test, and this keeps the suite off the network.
	gitTest(t, tmp, "--git-dir="+gitDir, "remote", "set-url", "origin", remote)

	gh := newFakeGitHub()
	gh.headSHA = repo.head
	gh.refSHA = repo.base
	srv := httptest.NewServer(gh.handler(t))
	t.Cleanup(srv.Close)

	return &githubFixture{
		forge:  &GitHubForge{API: srv.URL, Token: "test-token", Mirror: m},
		server: gh,
		repo:   repo,
		bundle: bundleAt(t, repo.dir, "HEAD"),
		branch: "minion/issue-1/ag-1",
	}
}

func (f *githubFixture) input() PublishInput {
	return PublishInput{
		Repo:            "o/r",
		BaseBranch:      "main",
		Branch:          f.branch,
		Bundle:          f.bundle,
		ExpectedBaseSHA: f.repo.base,
		ExpectedHeadSHA: f.repo.head,
		Title:           "Minion: greet",
		Body:            "Draft from the Minion controller.",
	}
}

// allowedRequest is the complete set of controller calls. Review, merge,
// ready-for-review and branch endpoints are absent by construction.
func allowedRequest(req recordedRequest) bool {
	switch req.Method {
	case http.MethodPost:
		return req.Path == "/repos/o/r/pulls"
	case http.MethodPatch:
		return pullPathPattern.MatchString(req.Path)
	case http.MethodGet:
		if req.Path == "/repos/o/r/pulls" || req.Path == "/repos/o/r/git/ref/heads/main" {
			return true
		}
		return strings.HasPrefix(req.Path, "/repos/o/r/commits/") && strings.HasSuffix(req.Path, "/check-runs")
	}
	return false
}

func assertAllowedRequests(t *testing.T, requests []recordedRequest) {
	t.Helper()
	for _, req := range requests {
		if !allowedRequest(req) {
			t.Errorf("request outside the allowed set: %s %s?%s", req.Method, req.Path, req.Query)
		}
	}
}

func TestGitHubPublishCreatesDraft(t *testing.T) {
	f := newGitHubFixture(t)
	pr, err := f.forge.PublishDraft(testCtx, f.input())
	if err != nil {
		t.Fatalf("PublishDraft: %v", err)
	}
	if !pr.Draft {
		t.Errorf("pull request is not a draft: %+v", pr)
	}
	if pr.Number != 1 {
		t.Errorf("pull request number = %d, want 1", pr.Number)
	}
	if pr.HeadSHA != f.repo.head {
		t.Errorf("pull request head = %q, want %q", pr.HeadSHA, f.repo.head)
	}
	if pr.URL != "https://github.com/o/r/pull/1" {
		t.Errorf("pull request URL = %q", pr.URL)
	}
	if pr.Branch != f.branch || pr.BaseBranch != "main" {
		t.Errorf("pull request branches = %q -> %q", pr.Branch, pr.BaseBranch)
	}
	requests := f.server.recorded()
	if len(requests) != 1 || requests[0].Method != http.MethodPost || requests[0].Path != "/repos/o/r/pulls" {
		t.Fatalf("requests = %+v, want one POST to create the pull request", requests)
	}
	assertAllowedRequests(t, requests)
}

func TestGitHubPublishUpdatesExistingDraft(t *testing.T) {
	f := newGitHubFixture(t)
	first, err := f.forge.PublishDraft(testCtx, f.input())
	if err != nil {
		t.Fatalf("first PublishDraft: %v", err)
	}
	before := len(f.server.recorded())
	second, err := f.forge.PublishDraft(testCtx, f.input())
	if err != nil {
		t.Fatalf("second PublishDraft: %v", err)
	}
	if second.Number != first.Number {
		t.Errorf("second publish created pull request %d, want the existing %d", second.Number, first.Number)
	}
	if !second.Draft {
		t.Errorf("updated pull request is not a draft: %+v", second)
	}
	tail := f.server.recorded()[before:]
	if len(tail) != 3 {
		t.Fatalf("second publish made %d requests, want create(422)→lookup→update: %+v", len(tail), tail)
	}
	if tail[0].Method != http.MethodPost {
		t.Errorf("first follow-up request = %s %s, want a create attempt", tail[0].Method, tail[0].Path)
	}
	if tail[1].Method != http.MethodGet || tail[1].Path != "/repos/o/r/pulls" {
		t.Errorf("second follow-up request = %s %s, want the open-pull lookup", tail[1].Method, tail[1].Path)
	}
	if tail[2].Method != http.MethodPatch || tail[2].Path != "/repos/o/r/pulls/1" {
		t.Errorf("third follow-up request = %s %s, want a PATCH of pull request 1", tail[2].Method, tail[2].Path)
	}
	assertAllowedRequests(t, f.server.recorded())
}

func TestGitHubPublishRejectsNonDraft(t *testing.T) {
	f := newGitHubFixture(t)
	f.server.setDraft(false)
	pr, err := f.forge.PublishDraft(testCtx, f.input())
	if err == nil {
		t.Fatalf("PublishDraft accepted a non-draft pull request: %+v", pr)
	}
	if !strings.Contains(err.Error(), "not a draft") {
		t.Fatalf("error = %v, want a non-draft rejection", err)
	}
	assertAllowedRequests(t, f.server.recorded())
}

func TestGitHubPublishRejectsHeadMismatch(t *testing.T) {
	f := newGitHubFixture(t)
	in := f.input()
	in.ExpectedHeadSHA = f.repo.base
	if _, err := f.forge.PublishDraft(testCtx, in); !errors.Is(err, ErrHeadMismatch) {
		t.Fatalf("error = %v, want ErrHeadMismatch", err)
	}
	if requests := f.server.recorded(); len(requests) != 0 {
		t.Fatalf("mismatched head still reached the API: %+v", requests)
	}
}

func TestGitHubChecksHeadAndPromote(t *testing.T) {
	f := newGitHubFixture(t)
	f.server.setChecks([]ghCheckRun{
		{Name: "build", Status: "completed", Conclusion: "success", DetailsURL: "https://ci.example/build"},
		{Name: "lint", Status: "in_progress", DetailsURL: "https://ci.example/lint"},
	})
	checks, err := f.forge.Checks(testCtx, "o/r", f.repo.head)
	if err != nil {
		t.Fatalf("Checks: %v", err)
	}
	if len(checks) != 2 {
		t.Fatalf("checks = %+v, want 2", checks)
	}
	build := checks[0]
	if build.Name != "build" || build.Status != "completed" || build.Conclusion != "success" || build.Details != "https://ci.example/build" {
		t.Errorf("build check = %+v", build)
	}
	if checks[1].Name != "lint" || checks[1].Status != "in_progress" || checks[1].Conclusion != "" {
		t.Errorf("lint check = %+v", checks[1])
	}

	f.server.setChecks(nil)
	if _, err := f.forge.Checks(testCtx, "o/r", f.repo.head); !errors.Is(err, ErrNoChecks) {
		t.Fatalf("empty check set error = %v, want ErrNoChecks", err)
	}

	head, err := f.forge.Head(testCtx, "o/r", "main")
	if err != nil {
		t.Fatalf("Head: %v", err)
	}
	if head != f.repo.base {
		t.Errorf("Head = %q, want %q", head, f.repo.base)
	}

	if _, err := f.forge.Promote(testCtx, "o/r", f.branch, "main"); !errors.Is(err, ErrManualMerge) {
		t.Fatalf("Promote error = %v, want ErrManualMerge", err)
	}
	assertAllowedRequests(t, f.server.recorded())
}

func TestFixtureForgeLifecycle(t *testing.T) {
	ctx := testCtx
	f := &FixtureForge{Root: t.TempDir()}
	repo := "fixture/registry"
	root, err := f.rootDir()
	if err != nil {
		t.Fatal(err)
	}
	bareDir, err := fixtureBareDir(root, repo)
	if err != nil {
		t.Fatal(err)
	}

	seed, baseSHA, err := f.SeedBundle(ctx, repo, "main")
	if err != nil {
		t.Fatalf("SeedBundle: %v", err)
	}
	if len(seed) == 0 || baseSHA == "" {
		t.Fatalf("SeedBundle returned bundle=%d base=%q", len(seed), baseSHA)
	}

	work := filepath.Join(t.TempDir(), "work")
	gitTest(t, filepath.Dir(work), "clone", bareDir, work)
	if _, err := os.Stat(filepath.Join(work, "README.md")); err != nil {
		t.Fatalf("seeded repository has no README.md: %v", err)
	}
	writeFile(t, filepath.Join(work, "greet.go"), "package greet\n\nfunc Greet(name string) string { return \"Hello, \" + name + \"!\" }\n")
	gitTest(t, work, "add", "greet.go")
	gitTest(t, work, "commit", "-m", "greet")
	headSHA := gitTest(t, work, "rev-parse", "HEAD")
	headBundle := bundleAt(t, work, "HEAD")

	branch := "minion/fixture-issue/ag-1"
	in := PublishInput{
		Repo:            repo,
		BaseBranch:      "main",
		Branch:          branch,
		Bundle:          headBundle,
		ExpectedBaseSHA: baseSHA,
		ExpectedHeadSHA: headSHA,
		Title:           "Add greet",
		Body:            "Draft from the coder.",
	}
	pr, err := f.PublishDraft(ctx, in)
	if err != nil {
		t.Fatalf("PublishDraft: %v", err)
	}
	if !pr.Draft {
		t.Errorf("fixture pull request is not a draft: %+v", pr)
	}
	if pr.Number != 1 {
		t.Errorf("fixture pull request number = %d, want 1", pr.Number)
	}
	if pr.URL != "fixture://minion/fixture/registry/pull/1" {
		t.Errorf("fixture pull request URL = %q", pr.URL)
	}
	if pr.HeadSHA != headSHA || pr.Branch != branch || pr.BaseBranch != "main" {
		t.Errorf("fixture pull request = %+v", pr)
	}

	again, err := f.PublishDraft(ctx, in)
	if err != nil {
		t.Fatalf("re-PublishDraft: %v", err)
	}
	if again.Number != pr.Number {
		t.Errorf("re-publish created pull request %d, want %d", again.Number, pr.Number)
	}

	checks, err := f.Checks(ctx, repo, headSHA)
	if err != nil {
		t.Fatalf("Checks: %v", err)
	}
	if len(checks) != 1 || checks[0].Name != fixtureTestCheck || checks[0].Status != "in_progress" || checks[0].Conclusion != "" {
		t.Fatalf("initial checks = %+v, want one in_progress %s", checks, fixtureTestCheck)
	}

	if err := f.MarkReviewed(ctx, repo, headSHA); err != nil {
		t.Fatalf("MarkReviewed: %v", err)
	}
	checks, err = f.Checks(ctx, repo, headSHA)
	if err != nil {
		t.Fatalf("Checks after review: %v", err)
	}
	if len(checks) != 1 || checks[0].Status != "completed" || checks[0].Conclusion != "success" || checks[0].Details != "review-approved" {
		t.Fatalf("reviewed checks = %+v, want completed/success", checks)
	}

	if err := f.SetCheck(ctx, repo, headSHA, fixtureTestCheck, "completed", "failure", "unit test failed"); err != nil {
		t.Fatalf("SetCheck: %v", err)
	}
	checks, err = f.Checks(ctx, repo, headSHA)
	if err != nil {
		t.Fatalf("Checks after injected failure: %v", err)
	}
	if len(checks) != 1 || checks[0].Conclusion != "failure" || checks[0].Details != "unit test failed" {
		t.Fatalf("injected checks = %+v, want the failure visible", checks)
	}
	if err := f.MarkReviewed(ctx, repo, headSHA); err != nil {
		t.Fatalf("MarkReviewed after failure: %v", err)
	}
	checks, err = f.Checks(ctx, repo, headSHA)
	if err != nil {
		t.Fatalf("Checks after second review: %v", err)
	}
	if len(checks) != 1 || checks[0].Conclusion != "failure" {
		t.Fatalf("MarkReviewed resurrected a failed check: %+v", checks)
	}

	if err := f.ClearChecks(ctx, repo, headSHA); err != nil {
		t.Fatalf("ClearChecks: %v", err)
	}
	checks, err = f.Checks(ctx, repo, headSHA)
	if err != nil {
		t.Fatalf("Checks after clear: %v", err)
	}
	if len(checks) != 0 {
		t.Fatalf("checks after clear = %+v, want none", checks)
	}

	if err := f.SetCheck(ctx, repo, headSHA, "fixture/other", "queued", "", "queued by a test"); err != nil {
		t.Fatalf("SetCheck queued: %v", err)
	}

	merged, err := f.Promote(ctx, repo, branch, "main")
	if err != nil {
		t.Fatalf("Promote: %v", err)
	}
	if merged != headSHA {
		t.Errorf("Promote returned %q, want %q", merged, headSHA)
	}
	tip, err := f.Head(ctx, repo, "main")
	if err != nil {
		t.Fatalf("Head main: %v", err)
	}
	if tip != headSHA {
		t.Errorf("main = %q after promotion, want %q", tip, headSHA)
	}

	// Promoting a branch that does not descend from main is a base mismatch.
	oldBundle, err := f.BundleAt(ctx, repo, baseSHA)
	if err != nil {
		t.Fatalf("BundleAt base: %v", err)
	}
	oldBranch := "minion/fixture-issue/old"
	if _, err := f.PublishDraft(ctx, PublishInput{
		Repo:            repo,
		BaseBranch:      "main",
		Branch:          oldBranch,
		Bundle:          oldBundle,
		ExpectedBaseSHA: baseSHA,
		ExpectedHeadSHA: baseSHA,
		Title:           "Stale branch",
		Body:            "Older head.",
	}); err != nil {
		t.Fatalf("PublishDraft stale branch: %v", err)
	}
	if _, err := f.Promote(ctx, repo, oldBranch, "main"); !errors.Is(err, ErrBaseMismatch) {
		t.Fatalf("backwards Promote error = %v, want ErrBaseMismatch", err)
	}
	if tip, err := f.Head(ctx, repo, "main"); err != nil || tip != headSHA {
		t.Errorf("failed promote changed main: tip=%q err=%v", tip, err)
	}
}

func TestMirrorFetchBundleRejectsForeignBase(t *testing.T) {
	repo := newTestRepo(t)
	// An orphan root shares no history with base.
	gitTest(t, repo.dir, "checkout", "--orphan", "other")
	gitTest(t, repo.dir, "add", "-A")
	gitTest(t, repo.dir, "commit", "-m", "unrelated root")
	foreignHead := gitTest(t, repo.dir, "rev-parse", "HEAD")
	bundle := bundleAt(t, repo.dir, "HEAD")

	m := &Mirror{Dir: filepath.Join(t.TempDir(), "mirror"), Token: "super-secret-token"}
	if _, err := m.FetchBundle(testCtx, "o/r", bundle, repo.base); !errors.Is(err, ErrBaseMismatch) {
		t.Fatalf("FetchBundle error = %v, want ErrBaseMismatch", err)
	}

	head, err := m.FetchBundle(testCtx, "o/r", bundle, "")
	if err != nil {
		t.Fatalf("FetchBundle without a base: %v", err)
	}
	if head != foreignHead {
		t.Errorf("FetchBundle head = %q, want %q", head, foreignHead)
	}
}

func TestFixtureInspectorCheckoutAndDiff(t *testing.T) {
	ctx := testCtx
	f := &FixtureForge{Root: t.TempDir()}
	repo := "fixture/registry"
	root, err := f.rootDir()
	if err != nil {
		t.Fatal(err)
	}
	bareDir, err := fixtureBareDir(root, repo)
	if err != nil {
		t.Fatal(err)
	}
	_, baseSHA, err := f.SeedBundle(ctx, repo, "main")
	if err != nil {
		t.Fatalf("SeedBundle: %v", err)
	}

	work := filepath.Join(t.TempDir(), "work")
	gitTest(t, filepath.Dir(work), "clone", bareDir, work)
	writeFile(t, filepath.Join(work, "README.md"), "# fixture repository\n\nupdated by the coder\n")
	writeFile(t, filepath.Join(work, "skills", "demo", "SKILL.md"), "---\nname: demo\n---\n")
	script := filepath.Join(work, "scripts", "run.sh")
	writeFile(t, script, "#!/bin/sh\necho hi\n")
	if err := os.Chmod(script, 0o755); err != nil {
		t.Fatal(err)
	}
	gitTest(t, work, "add", "-A")
	gitTest(t, work, "commit", "-m", "add skill and script")
	gitTest(t, work, "push", bareDir, "refs/heads/main:refs/heads/main")
	headSHA := gitTest(t, work, "rev-parse", "HEAD")

	dir := filepath.Join(t.TempDir(), "checkout")
	if err := f.Checkout(ctx, repo, headSHA, dir); err != nil {
		t.Fatalf("Checkout head: %v", err)
	}
	readme, err := os.ReadFile(filepath.Join(dir, "README.md"))
	if err != nil {
		t.Fatalf("read checked-out README: %v", err)
	}
	if !strings.Contains(string(readme), "updated by the coder") {
		t.Errorf("README content = %q", readme)
	}
	skill, err := os.ReadFile(filepath.Join(dir, "skills", "demo", "SKILL.md"))
	if err != nil {
		t.Fatalf("read checked-out nested file: %v", err)
	}
	if string(skill) != "---\nname: demo\n---\n" {
		t.Errorf("nested file content = %q", skill)
	}
	info, err := os.Stat(filepath.Join(dir, "scripts", "run.sh"))
	if err != nil {
		t.Fatalf("stat checked-out script: %v", err)
	}
	if info.Mode().Perm() != 0o755 {
		t.Errorf("script mode = %v, want 0755", info.Mode().Perm())
	}
	info, err = os.Stat(filepath.Join(dir, "skills", "demo", "SKILL.md"))
	if err != nil {
		t.Fatalf("stat checked-out file: %v", err)
	}
	if info.Mode().Perm() != 0o644 {
		t.Errorf("file mode = %v, want 0644", info.Mode().Perm())
	}

	// A checkout at an earlier commit leaves nothing from the later one.
	writeFile(t, filepath.Join(dir, "stale.txt"), "left behind\n")
	if err := f.Checkout(ctx, repo, baseSHA, dir); err != nil {
		t.Fatalf("Checkout base: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "skills")); !os.IsNotExist(err) {
		t.Errorf("stale directory survived the second checkout: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "stale.txt")); !os.IsNotExist(err) {
		t.Errorf("stale file survived the second checkout: %v", err)
	}
	readme, err = os.ReadFile(filepath.Join(dir, "README.md"))
	if err != nil {
		t.Fatalf("read base README: %v", err)
	}
	if string(readme) != "# fixture repository\n" {
		t.Errorf("base README content = %q", readme)
	}

	entries, err := f.DiffNames(ctx, repo, baseSHA, headSHA)
	if err != nil {
		t.Fatalf("DiffNames: %v", err)
	}
	want := []DiffEntry{
		{Status: "M", Path: "README.md"},
		{Status: "A", Path: "scripts/run.sh"},
		{Status: "A", Path: "skills/demo/SKILL.md"},
	}
	if len(entries) != len(want) {
		t.Fatalf("DiffNames = %+v, want %+v", entries, want)
	}
	for i := range want {
		if entries[i] != want[i] {
			t.Errorf("diff entry %d = %+v, want %+v", i, entries[i], want[i])
		}
	}

	// An unknown commit is a base mismatch and leaves the checkout untouched.
	unknown := strings.Repeat("0", 40)
	if err := f.Checkout(ctx, repo, unknown, dir); !errors.Is(err, ErrBaseMismatch) {
		t.Fatalf("Checkout unknown commit error = %v, want ErrBaseMismatch", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "README.md")); err != nil {
		t.Errorf("failed checkout cleared the directory: %v", err)
	}
	if _, err := f.DiffNames(ctx, repo, baseSHA, unknown); !errors.Is(err, ErrBaseMismatch) {
		t.Fatalf("DiffNames unknown commit error = %v, want ErrBaseMismatch", err)
	}
	if _, err := f.DiffNames(ctx, repo, unknown, baseSHA); !errors.Is(err, ErrBaseMismatch) {
		t.Fatalf("DiffNames unknown base error = %v, want ErrBaseMismatch", err)
	}
}

func TestFixtureCheckoutRefusesSymlink(t *testing.T) {
	ctx := testCtx
	f := &FixtureForge{Root: t.TempDir()}
	repo := "fixture/symlink"
	root, err := f.rootDir()
	if err != nil {
		t.Fatal(err)
	}
	bareDir, err := fixtureBareDir(root, repo)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.SeedBundle(ctx, repo, "main"); err != nil {
		t.Fatalf("SeedBundle: %v", err)
	}
	work := filepath.Join(t.TempDir(), "work")
	gitTest(t, filepath.Dir(work), "clone", bareDir, work)
	link := filepath.Join(work, "link.md")
	if err := os.Symlink("README.md", link); err != nil {
		t.Fatalf("create symlink: %v", err)
	}
	gitTest(t, work, "add", "link.md")
	gitTest(t, work, "commit", "-m", "symlink")
	gitTest(t, work, "push", bareDir, "refs/heads/main:refs/heads/main")
	linkSHA := gitTest(t, work, "rev-parse", "HEAD")

	dir := filepath.Join(t.TempDir(), "checkout")
	err = f.Checkout(ctx, repo, linkSHA, dir)
	if err == nil {
		t.Fatalf("Checkout of a tree containing a symlink succeeded")
	}
	if !strings.Contains(err.Error(), "symlink") {
		t.Errorf("error = %v, want a symlink refusal", err)
	}
	if _, statErr := os.Lstat(filepath.Join(dir, "link.md")); !os.IsNotExist(statErr) {
		t.Errorf("symlink was materialised: %v", statErr)
	}
}

func TestGitHubCheckoutFetchesPushedCommit(t *testing.T) {
	f := newGitHubFixture(t)
	dir := filepath.Join(t.TempDir(), "checkout")
	if err := f.forge.Checkout(testCtx, "o/r", f.repo.head, dir); err != nil {
		t.Fatalf("Checkout: %v", err)
	}
	body, err := os.ReadFile(filepath.Join(dir, "greet.go"))
	if err != nil {
		t.Fatalf("read checked-out file: %v", err)
	}
	if string(body) != "package greet\n" {
		t.Errorf("greet.go = %q", body)
	}
	if err := f.forge.Checkout(testCtx, "o/r", strings.Repeat("f", 40), dir); !errors.Is(err, ErrBaseMismatch) {
		t.Fatalf("Checkout of an unknown commit error = %v, want ErrBaseMismatch", err)
	}
	if requests := f.server.recorded(); len(requests) != 0 {
		t.Errorf("checkout touched the API: %+v", requests)
	}
}

func TestArchiveTargetRejectsEscape(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"", "..", "../etc/passwd", "a/../../b", "/etc/passwd"} {
		target, err := archiveTarget(dir, name)
		if err == nil {
			t.Errorf("archiveTarget(%q) = %q, want a refusal", name, target)
		}
	}
	target, err := archiveTarget(dir, "skills/demo/SKILL.md")
	if err != nil {
		t.Fatalf("archiveTarget nested path: %v", err)
	}
	if want := filepath.Join(dir, "skills", "demo", "SKILL.md"); target != want {
		t.Errorf("archiveTarget = %q, want %q", target, want)
	}
}

func TestRedactTextHidesCredentials(t *testing.T) {
	const secret = "ghs_super_secret"
	msg := "fatal: could not read from remote\n" +
		"remote: Authorization: Basic " + secret + "\n" +
		"http.extraHeader=PRIVATE-TOKEN: abc\n" +
		"everything else"
	got := redactText(msg, secret)
	if strings.Contains(got, secret) {
		t.Errorf("redacted text still contains the secret: %q", got)
	}
	if !strings.Contains(got, "everything else") {
		t.Errorf("redaction dropped the diagnostic line: %q", got)
	}
	for _, line := range strings.Split(got, "\n") {
		if sensitivePattern.MatchString(line) && line != "[redacted]" {
			t.Errorf("credential-looking line survived: %q", line)
		}
	}
}
