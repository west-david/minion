package controller

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/west-david/minion/internal/domain"
	"github.com/west-david/minion/internal/store"
)

// Gate is the result of evaluating an intent's completion rules.
type Gate struct {
	Ready           bool
	Missing         []string
	NeedsChecksHelp bool
}

// ActiveAgent reports whether an agent can still be doing work.
func ActiveAgent(a domain.Agent) bool {
	switch a.Phase {
	case domain.AgentRunning, domain.AgentResuming, domain.AgentSuspending, domain.AgentPending:
		return true
	}
	switch a.Activity {
	case domain.ActivityThinking, domain.ActivityExecuting, domain.ActivityWaitingForInp:
		return true
	}
	return false
}

// CheckGreen reports whether a check set is green: at least one success and no
// pending or failing check. neutral and skipped are not success.
func CheckGreen(checks []store.Check) bool {
	success := false
	for _, c := range checks {
		switch strings.ToLower(c.Status) {
		case "queued", "in_progress", "pending", "requested", "waiting":
			return false
		case "completed":
		default:
			return false
		}
		switch strings.ToLower(c.Conclusion) {
		case "success":
			success = true
		case "neutral", "skipped", "":
		default:
			return false
		}
	}
	return success
}

// EvaluateCompletion is the only path to intent ready. Every condition is
// checked against stored evidence or a verified head; a self-reported claim is
// never enough.
func (s *Service) EvaluateCompletion(ctx context.Context, in domain.Intent) (Gate, error) {
	var gate Gate
	agents, err := s.cfg.Store.AgentsByIntent(ctx, in.ID)
	if err != nil {
		return gate, err
	}
	results, err := s.cfg.Store.Results(ctx, in.ID)
	if err != nil {
		return gate, err
	}
	published := map[string]bool{}
	for _, r := range results {
		published[r.AgentID] = true
	}
	var coders int
	for _, a := range agents {
		if a.Role != domain.RoleCoder {
			continue
		}
		coders++
		if a.HeadSHA == "" {
			gate.Missing = append(gate.Missing, a.ID+" published no head")
			continue
		}
		if !published[a.ID] {
			gate.Missing = append(gate.Missing, a.ID+" has a head but no stored result")
		}
		review, err := s.cfg.Store.ReviewFor(ctx, a.ID, a.HeadSHA)
		if errors.Is(err, store.ErrNotFound) {
			gate.Missing = append(gate.Missing, fmt.Sprintf("%s head %s has no review", a.ID, shortSHA(a.HeadSHA)))
		} else if err != nil {
			return gate, err
		} else if review.Verdict != VerdictApprove {
			gate.Missing = append(gate.Missing, fmt.Sprintf("%s head %s is not approved (%s)", a.ID, shortSHA(a.HeadSHA), review.Verdict))
		} else if review.HeadSHA != a.HeadSHA {
			gate.Missing = append(gate.Missing, fmt.Sprintf("%s review is for %s, head is %s", a.ID, shortSHA(review.HeadSHA), shortSHA(a.HeadSHA)))
		}
		checks, err := s.cfg.Store.Checks(ctx, in.Repo, a.HeadSHA)
		if err != nil {
			return gate, err
		}
		switch {
		case len(checks) == 0:
			gate.NeedsChecksHelp = true
			gate.Missing = append(gate.Missing, fmt.Sprintf("%s head %s has no reported checks", a.ID, shortSHA(a.HeadSHA)))
		case !CheckGreen(checks):
			gate.Missing = append(gate.Missing, fmt.Sprintf("%s head %s checks are not green: %s", a.ID, shortSHA(a.HeadSHA), describeChecks(checks)))
		}
	}
	if coders == 0 {
		gate.Missing = append(gate.Missing, "no coder has published a change")
	}
	for _, a := range agents {
		if a.Role != domain.RoleCoder && a.Role != domain.RoleReviewer {
			continue
		}
		if ActiveAgent(a) {
			gate.Missing = append(gate.Missing, fmt.Sprintf("%s (%s) is still %s/%s", a.ID, a.Role, a.Phase, a.Activity))
		}
	}
	open, err := s.cfg.Store.OpenInterventionCount(ctx, in.ID)
	if err != nil {
		return gate, err
	}
	if open > 0 {
		gate.Missing = append(gate.Missing, fmt.Sprintf("%d open intervention(s)", open))
	}
	gate.Ready = len(gate.Missing) == 0
	return gate, nil
}

func describeChecks(checks []store.Check) string {
	parts := make([]string, 0, len(checks))
	for _, c := range checks {
		name := c.Name
		if name == "" {
			name = "check"
		}
		parts = append(parts, name+"="+c.Status+"/"+c.Conclusion)
	}
	sort.Strings(parts)
	return strings.Join(parts, ", ")
}

func shortSHA(sha string) string {
	if len(sha) > 12 {
		return sha[:12]
	}
	return sha
}

// Verdicts a reviewer may submit.
const (
	VerdictApprove        = "approve"
	VerdictRequestChanges = "request_changes"
)
