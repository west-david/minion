package domain

import (
	"strings"
	"testing"
	"time"
)

func validSpec() IntentSpec {
	return IntentSpec{
		Objective:  "fix the lookup",
		Repo:       "bullish-core/cidr",
		BaseBranch: "main",
		Acceptance: []string{"go test ./... passes"},
		Limits:     DefaultLimits(time.Now().UTC()),
	}
}

func TestTicketAcceptsAJiraKeyOrNothing(t *testing.T) {
	for _, ticket := range []string{"", "BULL-71000", "PFM-1", "ABC123-42"} {
		spec := validSpec()
		spec.Ticket = ticket
		if err := spec.Validate(); err != nil {
			t.Fatalf("ticket %q rejected: %v", ticket, err)
		}
	}
	for _, ticket := range []string{"bull-1", "BULL", "BULL-", "-1", "BULL-1x", "B ULL-1"} {
		spec := validSpec()
		spec.Ticket = ticket
		err := spec.Validate()
		if err == nil || !strings.Contains(err.Error(), "Jira key") {
			t.Fatalf("ticket %q = %v, want a Jira key rejection", ticket, err)
		}
	}
}
