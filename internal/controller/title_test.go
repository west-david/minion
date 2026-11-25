package controller

import (
	"strings"
	"testing"
)

// The objective is an issue body, not a name: a PR title must be its first
// heading, stripped of markdown, and stay within GitHub's limit.
func TestIntentTitleUsesTheFirstHeading(t *testing.T) {
	objective := "# Fix: cidr-ipam lookup path hides Shared Services (ss) production subnets\n\nRepo: bullish-core/cidr (branch main). Go backend under internal/.\n"
	if got := intentTitle(objective); got != "Fix: cidr-ipam lookup path hides Shared Services (ss) production subnets" {
		t.Fatalf("title = %q", got)
	}
	if got := intentTitle("\n\n   \nplain first line\nmore"); got != "plain first line" {
		t.Fatalf("title = %q", got)
	}
	long := strings.Repeat("x", 400)
	got := intentTitle(long)
	if len([]rune(got)) > 250 {
		t.Fatalf("title length = %d, want <= 250", len([]rune(got)))
	}
}
