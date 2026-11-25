// Package registry loads the role registry an actor runs from and validates
// the one change a distiller may propose. A proposal is data until a human
// merges it; nothing here executes unmerged content.
package registry

import (
	"errors"
	"fmt"
	"strings"
)

// Template is one role definition.
type Template struct {
	Name             string   `json:"name"`
	Role             string   `json:"role"`
	Model            string   `json:"model"`
	Thinking         string   `json:"thinking"`
	Tools            []string `json:"tools"`
	MaySpawn         bool     `json:"may_spawn"`
	SpawnableByAgent bool     `json:"spawnable_by_agent"`
	Prompt           string   `json:"prompt"`
}

// Errors a proposal can fail with.
var (
	ErrProposalShape  = errors.New("proposal changes more than one artifact")
	ErrProposalExists = errors.New("proposal reuses an existing name")
)

// ProposalKind is the shape a validated proposal has.
type ProposalKind struct {
	Kind string // skill or template
	Name string
}

// SkillPath returns the SKILL.md path for a kebab-case name.
func SkillPath(name string) string { return "registry/skills/" + name + "/SKILL.md" }

// TemplatePaths returns the two files a template proposal adds.
func TemplatePaths(name string) (string, string) {
	return "registry/templates/" + name + ".yaml", "registry/prompts/" + name + ".md"
}

// ValidateDiff is the shape rule: a proposal adds exactly one skill directory
// with a SKILL.md, or exactly one template plus its prompt. Modifications,
// deletions and renames are refused, as are names that already exist.
func ValidateDiff(entries []DiffEntry, existing map[string]bool) (ProposalKind, error) {
	if len(entries) == 0 {
		return ProposalKind{}, errors.New("proposal changes no files")
	}
	for _, e := range entries {
		if e.Status != "A" {
			return ProposalKind{}, fmt.Errorf("%w: %s is %s", ErrProposalShape, e.Path, e.Status)
		}
		if !strings.HasPrefix(e.Path, "registry/") {
			return ProposalKind{}, fmt.Errorf("%w: %s is outside the registry", ErrProposalShape, e.Path)
		}
	}
	if len(entries) == 1 && strings.HasPrefix(entries[0].Path, "registry/templates/") {
		return ProposalKind{}, fmt.Errorf("%w: template proposal needs its prompt", ErrProposalShape)
	}
	// Template: exactly the template and its prompt.
	var templates, prompts, skills []string
	for _, e := range entries {
		switch {
		case strings.HasPrefix(e.Path, "registry/templates/"):
			templates = append(templates, e.Path)
		case strings.HasPrefix(e.Path, "registry/prompts/"):
			prompts = append(prompts, e.Path)
		case strings.HasPrefix(e.Path, "registry/skills/"):
			skills = append(skills, e.Path)
		default:
			return ProposalKind{}, fmt.Errorf("%w: %s is not a template, prompt or skill path", ErrProposalShape, e.Path)
		}
	}
	if len(templates) > 0 || len(prompts) > 0 {
		if len(templates) != 1 || len(prompts) != 1 || len(skills) != 0 {
			return ProposalKind{}, fmt.Errorf("%w: a template proposal adds one template and one prompt", ErrProposalShape)
		}
		name, err := kebabName(strings.TrimSuffix(strings.TrimPrefix(templates[0], "registry/templates/"), ".yaml"))
		if err != nil {
			return ProposalKind{}, err
		}
		wantPrompt := "registry/prompts/" + name + ".md"
		if prompts[0] != wantPrompt {
			return ProposalKind{}, fmt.Errorf("%w: prompt %s does not match template %s", ErrProposalShape, prompts[0], name)
		}
		if existing[strings.TrimPrefix(templates[0], "registry/")] || existing[strings.TrimPrefix(prompts[0], "registry/")] {
			return ProposalKind{}, fmt.Errorf("%w: %s", ErrProposalExists, name)
		}
		return ProposalKind{Kind: "template", Name: name}, nil
	}
	// Skill: one directory, a SKILL.md, and nothing outside it.
	if len(skills) == 0 {
		return ProposalKind{}, fmt.Errorf("%w: no skill or template files", ErrProposalShape)
	}
	var dir string
	hasSkill := false
	for _, p := range skills {
		rest := strings.TrimPrefix(p, "registry/skills/")
		name, _, ok := strings.Cut(rest, "/")
		if !ok || name == "" {
			return ProposalKind{}, fmt.Errorf("%w: %s is not inside a skill directory", ErrProposalShape, p)
		}
		if dir == "" {
			dir = name
		} else if dir != name {
			return ProposalKind{}, fmt.Errorf("%w: proposal touches skills %s and %s", ErrProposalShape, dir, name)
		}
		if rest == name+"/SKILL.md" {
			hasSkill = true
		}
	}
	if !hasSkill {
		return ProposalKind{}, fmt.Errorf("%w: skill %s has no SKILL.md", ErrProposalShape, dir)
	}
	if _, err := kebabName(dir); err != nil {
		return ProposalKind{}, err
	}
	if existing["skills/"+dir+"/SKILL.md"] {
		return ProposalKind{}, fmt.Errorf("%w: %s", ErrProposalExists, dir)
	}
	return ProposalKind{Kind: "skill", Name: dir}, nil
}

// DiffEntry is one changed path, mirrored from the forge contract so the
// registry package does not depend on a forge implementation.
type DiffEntry struct {
	Status string `json:"status"`
	Path   string `json:"path"`
}

func kebabName(name string) (string, error) {
	if name == "" {
		return "", errors.New("proposal name is empty")
	}
	for _, r := range name {
		if (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '-' {
			return "", fmt.Errorf("%w: %q is not kebab-case", ErrProposalShape, name)
		}
	}
	if strings.HasPrefix(name, "-") || strings.HasSuffix(name, "-") || strings.Contains(name, "--") {
		return "", fmt.Errorf("%w: %q is not kebab-case", ErrProposalShape, name)
	}
	return name, nil
}
