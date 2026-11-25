// Package forge is the controller's only path to a Git remote and a pull
// request. Actors never receive forge credentials: the controller assembles a
// bundle, validates its base and head, and publishes.
package forge

import (
	"context"
	"errors"
)

// Errors a Forge implementation reports.
var (
	// ErrManualMerge means the forge has no programmatic merge; a human merges.
	ErrManualMerge  = errors.New("merge is a human action on this forge")
	ErrHeadMismatch = errors.New("published head does not match the expected head")
	ErrBaseMismatch = errors.New("bundle is not rooted at the expected base")
	ErrNoChecks     = errors.New("no checks configured")
)

// PR is a draft pull request.
type PR struct {
	Number     int    `json:"number"`
	URL        string `json:"url"`
	Draft      bool   `json:"draft"`
	HeadSHA    string `json:"head_sha"`
	BaseBranch string `json:"base_branch"`
	Branch     string `json:"branch"`
}

// Check is one CI check at a head. Status is queued, in_progress or completed;
// Conclusion is success, failure, neutral, skipped, cancelled or timed_out.
type Check struct {
	Name       string `json:"name"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
	Details    string `json:"details"`
}

// PublishInput asks the forge to push a bundle to a branch and open or update
// a draft pull request for it.
type PublishInput struct {
	Repo            string
	BaseBranch      string
	Branch          string
	Bundle          []byte
	ExpectedBaseSHA string
	ExpectedHeadSHA string
	Title           string
	Body            string
}

// Forge is the controller-mediated Git and pull-request surface. Every
// implementation must leave a published change as a draft pull request.
type Forge interface {
	// SeedBundle returns a Git bundle containing the requested base ref,
	// plus the commit that ref resolves to.
	SeedBundle(ctx context.Context, repo, baseBranch string) (bundle []byte, baseSHA string, err error)
	// BundleAt returns a Git bundle whose head is exactly commit.
	BundleAt(ctx context.Context, repo, commit string) (bundle []byte, err error)
	// Ingest applies a bundle to the local mirror so its commits and paths can
	// be inspected before anything is published.
	Ingest(ctx context.Context, repo string, bundle []byte, expectBase string) (head string, err error)
	// PublishDraft verifies the bundle's head and base, pushes Branch and
	// opens or updates a draft pull request.
	PublishDraft(ctx context.Context, in PublishInput) (PR, error)
	// Checks returns the check set recorded for head.
	Checks(ctx context.Context, repo, head string) ([]Check, error)
	// Head returns the default-branch commit of repo.
	Head(ctx context.Context, repo, branch string) (string, error)
	// Promote applies branch onto base. A forge that requires a human merge
	// returns ErrManualMerge.
	Promote(ctx context.Context, repo, branch, base string) (string, error)
}

// ReviewGate is implemented by a forge whose checks depend on a review
// outcome. The controller calls it when it accepts an approving review so the
// fixture's test check can turn green deterministically; a real forge ignores
// it and reports the checks CI actually ran.
type ReviewGate interface {
	MarkReviewed(ctx context.Context, repo, head string) error
}

// DiffEntry is one path changed between two commits.
type DiffEntry struct {
	Status string `json:"status"` // A, M, D, R
	Path   string `json:"path"`
}

// Inspector exposes repository content the controller needs outside a publish:
// the registry working copy and a proposal's changed paths.
type Inspector interface {
	Checkout(ctx context.Context, repo, commit, dir string) error
	DiffNames(ctx context.Context, repo, base, head string) ([]DiffEntry, error)
}
