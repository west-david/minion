package forge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

const githubDefaultAPI = "https://api.github.com"

var githubClient = &http.Client{}

// GitHubForge publishes draft pull requests through the GitHub REST API. Every
// pull request it creates or updates stays a draft; review, merge and
// ready-for-review endpoints are never called.
type GitHubForge struct {
	API    string
	Token  string
	Mirror *Mirror

	// SigningKeyFile re-signs published commits with this SSH key. Repositories
	// whose rules require verified signatures need it; empty publishes as-is.
	// SignName and SignEmail become the commits' author and committer, so the
	// signature verifies against the account that owns the key.
	SigningKeyFile string
	SignName       string
	SignEmail      string
}

// statusError reports a non-2xx GitHub response without its credential.
type statusError struct {
	method string
	path   string
	code   int
	body   string
}

func (e *statusError) Error() string {
	return fmt.Sprintf("forge: github %s %s: status %d: %s", e.method, e.path, e.code, e.body)
}

func (f *GitHubForge) baseURL() string {
	api := strings.TrimSpace(f.API)
	if api == "" {
		return githubDefaultAPI
	}
	return strings.TrimRight(api, "/")
}

func (f *GitHubForge) mirror() (*Mirror, error) {
	if f.Mirror == nil {
		return nil, errors.New("forge: github forge has no mirror configured")
	}
	m := *f.Mirror
	if m.Token == "" {
		m.Token = f.Token
	}
	return &m, nil
}

// ghPull is the subset of the pull-request resource this controller reads.
type ghPull struct {
	Number  int    `json:"number"`
	HTMLURL string `json:"html_url"`
	Draft   bool   `json:"draft"`
	Head    struct {
		SHA string `json:"sha"`
		Ref string `json:"ref"`
	} `json:"head"`
	Base struct {
		Ref string `json:"ref"`
	} `json:"base"`
}

type ghPullCreate struct {
	Title string `json:"title"`
	Body  string `json:"body"`
	Head  string `json:"head"`
	Base  string `json:"base"`
	Draft bool   `json:"draft"`
}

// ghPullUpdate never carries draft, head or base: a PATCH that mentions draft
// could move the pull request out of the draft state.
type ghPullUpdate struct {
	Title string `json:"title"`
	Body  string `json:"body"`
}

type ghCheckRun struct {
	Name       string `json:"name"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
	DetailsURL string `json:"details_url"`
}

type ghCheckRuns struct {
	TotalCount int          `json:"total_count"`
	CheckRuns  []ghCheckRun `json:"check_runs"`
}

func (f *GitHubForge) call(ctx context.Context, method, path string, body, out any) error {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("forge: encode github request: %w", err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, f.baseURL()+path, reader)
	if err != nil {
		return fmt.Errorf("forge: build github request: %w", err)
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if f.Token != "" {
		req.Header.Set("Authorization", "Bearer "+f.Token)
	}
	resp, err := githubClient.Do(req)
	if err != nil {
		return fmt.Errorf("forge: github %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return &statusError{method: method, path: path, code: resp.StatusCode, body: redactText(string(raw), f.Token)}
	}
	if out == nil {
		return nil
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(out); err != nil {
		return fmt.Errorf("forge: decode github %s %s: %w", method, path, err)
	}
	return nil
}

// SeedBundle fetches the mirror and bundles the requested base branch.
func (f *GitHubForge) SeedBundle(ctx context.Context, repo, baseBranch string) ([]byte, string, error) {
	if _, _, err := splitRepo(repo); err != nil {
		return nil, "", err
	}
	if !validBranch(baseBranch) {
		return nil, "", fmt.Errorf("forge: invalid base branch %q", baseBranch)
	}
	m, err := f.mirror()
	if err != nil {
		return nil, "", err
	}
	root, err := m.absDir()
	if err != nil {
		return nil, "", err
	}
	gitDir, err := m.ensure(ctx, root, repo)
	if err != nil {
		return nil, "", err
	}
	r := m.runner(root)
	base, err := revParse(ctx, r, gitDir, "refs/remotes/origin/"+baseBranch)
	if err != nil {
		return nil, "", fmt.Errorf("forge: base branch %q is not on the remote: %w", baseBranch, err)
	}
	bundle, err := createBundle(ctx, r, gitDir, mirrorTmpRoot(root), base)
	if err != nil {
		return nil, "", err
	}
	return bundle, base, nil
}

// BundleAt bundles an explicit commit already in the mirror.
func (f *GitHubForge) BundleAt(ctx context.Context, repo, commit string) ([]byte, error) {
	m, err := f.mirror()
	if err != nil {
		return nil, err
	}
	return m.CreateBundle(ctx, repo, commit)
}

// Ingest applies a bundle to the mirror and returns its head.
func (f *GitHubForge) Ingest(ctx context.Context, repo string, bundle []byte, expectBase string) (string, error) {
	m, err := f.mirror()
	if err != nil {
		return "", err
	}
	return m.FetchBundle(ctx, repo, bundle, expectBase)
}

// PublishDraft validates the bundle's base and head, pushes the branch and
// creates or updates the draft pull request for it.
func (f *GitHubForge) PublishDraft(ctx context.Context, in PublishInput) (PR, error) {
	owner, _, err := splitRepo(in.Repo)
	if err != nil {
		return PR{}, err
	}
	if !validBranch(in.Branch) || !validBranch(in.BaseBranch) {
		return PR{}, fmt.Errorf("forge: publish needs a valid branch %q and base %q", in.Branch, in.BaseBranch)
	}
	if !validRev(in.ExpectedHeadSHA) {
		return PR{}, fmt.Errorf("forge: publish needs an expected head: %w", ErrHeadMismatch)
	}
	m, err := f.mirror()
	if err != nil {
		return PR{}, err
	}
	head, err := m.FetchBundle(ctx, in.Repo, in.Bundle, in.ExpectedBaseSHA)
	if err != nil {
		return PR{}, err
	}
	if head != in.ExpectedHeadSHA {
		return PR{}, fmt.Errorf("forge: bundle head %s is not the expected %s: %w", shortSHA(head), shortSHA(in.ExpectedHeadSHA), ErrHeadMismatch)
	}
	pushHead := head
	if f.SigningKeyFile != "" {
		pushHead, err = m.SignBranch(ctx, in.Repo, in.ExpectedBaseSHA, head, f.SigningKeyFile, f.SignName, f.SignEmail)
		if err != nil {
			return PR{}, err
		}
	}
	// A branch already pushed with the same content is published: the remote
	// tip may differ only by signature, and the mirror must not force-push.
	publishHead := pushHead
	if remote, err := m.RemoteHead(ctx, in.Repo, in.Branch); err == nil && remote != "" && remote != pushHead {
		if rt, terr := m.Tree(ctx, in.Repo, remote); terr == nil {
			if st, serr := m.Tree(ctx, in.Repo, pushHead); serr == nil && rt == st {
				publishHead = remote
			}
		}
	}
	if publishHead == pushHead {
		if err := m.Push(ctx, in.Repo, pushHead, in.Branch); err != nil {
			return PR{}, err
		}
	}
	pull, err := f.upsertPull(ctx, in.Repo, owner, in)
	if err != nil {
		return PR{}, err
	}
	if !pull.Draft {
		return PR{}, fmt.Errorf("forge: pull request %d for %s is not a draft", pull.Number, in.Branch)
	}
	if pull.Head.SHA != publishHead {
		return PR{}, fmt.Errorf("forge: pull request %d head %s is not the published %s: %w",
			pull.Number, shortSHA(pull.Head.SHA), shortSHA(publishHead), ErrHeadMismatch)
	}
	return PR{
		Number:     pull.Number,
		URL:        pull.HTMLURL,
		Draft:      pull.Draft,
		HeadSHA:    pull.Head.SHA,
		BaseBranch: in.BaseBranch,
		Branch:     in.Branch,
	}, nil
}

func (f *GitHubForge) upsertPull(ctx context.Context, repo, owner string, in PublishInput) (ghPull, error) {
	apiRepo, err := apiRepoPath(repo)
	if err != nil {
		return ghPull{}, err
	}
	create := ghPullCreate{
		Title: in.Title,
		Body:  in.Body,
		Head:  in.Branch,
		Base:  in.BaseBranch,
		Draft: true,
	}
	var pull ghPull
	err = f.call(ctx, http.MethodPost, "/repos/"+apiRepo+"/pulls", create, &pull)
	if err == nil {
		return pull, nil
	}
	var se *statusError
	if !errors.As(err, &se) || se.code != http.StatusUnprocessableEntity {
		return ghPull{}, err
	}
	query := url.Values{}
	query.Set("head", owner+":"+in.Branch)
	query.Set("state", "open")
	var open []ghPull
	if err := f.call(ctx, http.MethodGet, "/repos/"+apiRepo+"/pulls?"+query.Encode(), nil, &open); err != nil {
		return ghPull{}, fmt.Errorf("forge: github pull request for %s exists but could not be looked up: %w", in.Branch, err)
	}
	if len(open) == 0 || open[0].Number == 0 {
		return ghPull{}, fmt.Errorf("forge: %s: no open pull request for branch %s", se, in.Branch)
	}
	number := open[0].Number
	var updated ghPull
	if err := f.call(ctx, http.MethodPatch, fmt.Sprintf("/repos/%s/pulls/%d", apiRepo, number), ghPullUpdate{Title: in.Title, Body: in.Body}, &updated); err != nil {
		return ghPull{}, err
	}
	return updated, nil
}

// Checks maps the check runs recorded at head. An empty set is ErrNoChecks so
// the controller can tell "not configured" from "not green yet".
func (f *GitHubForge) Checks(ctx context.Context, repo, head string) ([]Check, error) {
	apiRepo, err := apiRepoPath(repo)
	if err != nil {
		return nil, err
	}
	if !validRev(head) {
		return nil, fmt.Errorf("forge: invalid head %q", head)
	}
	var payload ghCheckRuns
	if err := f.call(ctx, http.MethodGet, "/repos/"+apiRepo+"/commits/"+url.PathEscape(head)+"/check-runs", nil, &payload); err != nil {
		return nil, err
	}
	if len(payload.CheckRuns) == 0 {
		return nil, ErrNoChecks
	}
	checks := make([]Check, 0, len(payload.CheckRuns))
	for _, run := range payload.CheckRuns {
		checks = append(checks, Check{
			Name:       run.Name,
			Status:     run.Status,
			Conclusion: run.Conclusion,
			Details:    run.DetailsURL,
		})
	}
	return checks, nil
}

// Head returns the commit a branch points at on the remote.
func (f *GitHubForge) Head(ctx context.Context, repo, branch string) (string, error) {
	apiRepo, err := apiRepoPath(repo)
	if err != nil {
		return "", err
	}
	if !validBranch(branch) {
		return "", fmt.Errorf("forge: invalid branch %q", branch)
	}
	var payload struct {
		Object struct {
			SHA string `json:"sha"`
		} `json:"object"`
	}
	if err := f.call(ctx, http.MethodGet, "/repos/"+apiRepo+"/git/ref/heads/"+escapeRef(branch), nil, &payload); err != nil {
		return "", err
	}
	if payload.Object.SHA == "" {
		return "", fmt.Errorf("forge: branch %q has no commit", branch)
	}
	return payload.Object.SHA, nil
}

// Promote is a human action on GitHub.
func (f *GitHubForge) Promote(ctx context.Context, repo, branch, base string) (string, error) {
	return "", ErrManualMerge
}

// Checkout refreshes the mirror before extracting commit, so a commit pushed by
// CI is present even when this mirror has not seen it yet.
func (f *GitHubForge) Checkout(ctx context.Context, repo, commit, dir string) error {
	m, err := f.mirror()
	if err != nil {
		return err
	}
	root, err := m.absDir()
	if err != nil {
		return err
	}
	if _, err := m.ensure(ctx, root, repo); err != nil {
		return err
	}
	return m.Checkout(ctx, repo, commit, dir)
}

// DiffNames lists the paths changed between two commits in the local mirror.
func (f *GitHubForge) DiffNames(ctx context.Context, repo, base, head string) ([]DiffEntry, error) {
	m, err := f.mirror()
	if err != nil {
		return nil, err
	}
	return m.DiffNames(ctx, repo, base, head)
}

func apiRepoPath(repo string) (string, error) {
	owner, name, err := splitRepo(repo)
	if err != nil {
		return "", err
	}
	return url.PathEscape(owner) + "/" + url.PathEscape(name), nil
}

// escapeRef escapes each segment of a ref, leaving its slashes literal because
// the endpoint expects the ref path.
func escapeRef(ref string) string {
	parts := strings.Split(ref, "/")
	for i, part := range parts {
		parts[i] = url.PathEscape(part)
	}
	return strings.Join(parts, "/")
}
