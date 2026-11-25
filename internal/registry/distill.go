package registry

import (
	"errors"
	"fmt"
	"strings"
)

// parseTemplate reads the flat YAML a role template uses.
func parseTemplate(raw []byte) (Template, error) {
	var t Template
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		switch key {
		case "name":
			t.Name = value
		case "role":
			t.Role = value
		case "model":
			t.Model = value
		case "thinking":
			t.Thinking = value
		case "prompt":
			t.Prompt = value
		case "may_spawn":
			t.MaySpawn = value == "true"
		case "spawnable_by_agent":
			t.SpawnableByAgent = value == "true"
		case "tools":
			value = strings.TrimSuffix(strings.TrimPrefix(value, "["), "]")
			for _, tool := range strings.Split(value, ",") {
				if tool = strings.TrimSpace(tool); tool != "" {
					t.Tools = append(t.Tools, tool)
				}
			}
		}
	}
	if t.Name == "" {
		return Template{}, errors.New("template has no name")
	}
	if len(t.Tools) == 0 {
		return Template{}, fmt.Errorf("template %s allows no tools", t.Name)
	}
	for _, forbidden := range []string{"task", "eval"} {
		for _, tool := range t.Tools {
			if tool == forbidden {
				return Template{}, fmt.Errorf("template %s allows %s, which would replace an ATE child actor", t.Name, forbidden)
			}
		}
	}
	return t, nil
}

// Outcome is one accepted change the distiller learns from.
type Outcome struct {
	AgentID  string
	Title    string
	PRURL    string
	HeadSHA  string
	Verdict  string
	Summary  string
	Evidence []string
}

// DistillObjective is the distiller's objective: the run's accepted changes
// and the evidence a reusable skill or template must be justified by.
func DistillObjective(objective, repo string, outcomes []Outcome) string {
	var sb strings.Builder
	sb.WriteString("Turn this successful intent into one reusable registry artifact.\n\n")
	sb.WriteString("Original objective:\n")
	sb.WriteString(objective)
	sb.WriteString("\n\nRepository: " + repo + "\n\nAccepted changes:\n")
	if len(outcomes) == 0 {
		sb.WriteString("- none recorded\n")
	}
	for _, o := range outcomes {
		sb.WriteString("- " + o.Title + " (" + o.PRURL + " at " + short(o.HeadSHA) + ")\n")
		if o.Verdict != "" {
			sb.WriteString("  review: " + o.Verdict + " — " + o.Summary + "\n")
		}
		for _, ev := range o.Evidence {
			sb.WriteString("  evidence: " + ev + "\n")
		}
	}
	sb.WriteString("\nPublish exactly one skill (registry/skills/<name>/SKILL.md) or one template ")
	sb.WriteString("(registry/templates/<name>.yaml plus registry/prompts/<name>.md). ")
	sb.WriteString("The pull-request body must state the trigger that should load it and the evidence above that justifies it.\n")
	return sb.String()
}

func short(sha string) string {
	if len(sha) > 12 {
		return sha[:12]
	}
	return sha
}
