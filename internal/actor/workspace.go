package actor

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// workspace materializes the two bundles the controller hands an actor: the
// repository at a base or head commit, and the role registry the agent runs
// from. Both are SHA-256 checked before use.
func (s *Supervisor) materializeWorkspace(bundle []byte, wantSHA string) error {
	if err := checkSHA(bundle, wantSHA); err != nil {
		return fmt.Errorf("workspace bundle: %w", err)
	}
	dir := s.cfg.WorkspaceDir
	if entries, err := os.ReadDir(dir); err == nil && len(entries) > 0 {
		return s.ensureGitIdentity(dir)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(s.cfg.Root, "workspace-*.bundle")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(bundle); err != nil {
		tmp.Close()
		return err
	}
	tmp.Close()
	if out, err := s.git(dir, "clone", tmp.Name(), "."); err != nil {
		return fmt.Errorf("clone workspace: %w (%s)", err, out)
	}
	// The bundle advertises HEAD so the clone is not empty, but the intended
	// commit may be neither HEAD nor a branch: check it out explicitly.
	target := ""
	if s.run.ExpectedHeadSHA != nil {
		target = *s.run.ExpectedHeadSHA
	} else if s.run.BaseSHA != "" {
		target = s.run.BaseSHA
	}
	if target == "" {
		head, err := s.headSHA()
		if err != nil {
			return err
		}
		target = head
	}
	if _, err := s.git(dir, "cat-file", "-e", target+"^{commit}"); err != nil {
		return fmt.Errorf("workspace bundle has no commit %s", target)
	}
	if s.run.ExpectedHeadSHA != nil {
		if out, err := s.git(dir, "checkout", "--detach", target); err != nil {
			return fmt.Errorf("detach at %s: %w (%s)", target, err, out)
		}
	} else {
		branch := s.run.Branch
		if branch == "" {
			branch = "minion-work"
		}
		if out, err := s.git(dir, "checkout", "-B", branch, target); err != nil {
			return fmt.Errorf("checkout %s at %s: %w (%s)", branch, target, err, out)
		}
	}
	return s.ensureGitIdentity(dir)
}

// ensureGitIdentity gives the agent a committer, so `git commit` works in a
// fresh sandbox with no global configuration.
func (s *Supervisor) ensureGitIdentity(dir string) error {
	name := os.Getenv("MINION_GIT_AUTHOR_NAME")
	email := os.Getenv("MINION_GIT_AUTHOR_EMAIL")
	if name == "" {
		name = "minion"
	}
	if email == "" {
		email = "minion@localhost"
	}
	if err := s.gitQuiet(dir, "config", "user.email", email); err != nil {
		return err
	}
	return s.gitQuiet(dir, "config", "user.name", name)
}

// materializeRole unpacks the role bundle under Root/role. It is replaced
// atomically so a registry change never leaves a half-written prompt.
func (s *Supervisor) materializeRole(bundle []byte, wantSHA string) (roleBundle, error) {
	if err := checkSHA(bundle, wantSHA); err != nil {
		return roleBundle{}, fmt.Errorf("role bundle: %w", err)
	}
	tmp := s.cfg.RoleDir + ".next"
	if err := os.RemoveAll(tmp); err != nil {
		return roleBundle{}, err
	}
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		return roleBundle{}, err
	}
	gz, err := gzip.NewReader(bytes.NewReader(bundle))
	if err != nil {
		return roleBundle{}, fmt.Errorf("role bundle gzip: %w", err)
	}
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return roleBundle{}, fmt.Errorf("role bundle tar: %w", err)
		}
		name := filepath.Clean(hdr.Name)
		if strings.HasPrefix(name, "..") || filepath.IsAbs(name) {
			return roleBundle{}, fmt.Errorf("role bundle escapes root: %s", hdr.Name)
		}
		dst := filepath.Join(tmp, name)
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(dst, 0o755); err != nil {
				return roleBundle{}, err
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
				return roleBundle{}, err
			}
			f, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, os.FileMode(hdr.Mode)&0o777)
			if err != nil {
				return roleBundle{}, err
			}
			if _, err := io.Copy(f, tr); err != nil {
				f.Close()
				return roleBundle{}, err
			}
			f.Close()
		}
	}
	if err := os.RemoveAll(s.cfg.RoleDir); err != nil {
		return roleBundle{}, err
	}
	if err := os.Rename(tmp, s.cfg.RoleDir); err != nil {
		return roleBundle{}, err
	}
	return loadRoleBundle(s.cfg.RoleDir, s.run.Role)
}

// roleBundle is the resolved role the agent runs.
type roleBundle struct {
	Template roleTemplate `json:"template"`
	Prompt   string       `json:"prompt"`
}

type roleTemplate struct {
	Name             string   `json:"name"`
	Role             string   `json:"role"`
	Model            string   `json:"model"`
	Thinking         string   `json:"thinking"`
	Tools            []string `json:"tools"`
	MaySpawn         bool     `json:"may_spawn"`
	SpawnableByAgent bool     `json:"spawnable_by_agent"`
	Prompt           string   `json:"prompt"`
}

func loadRoleBundle(dir, role string) (roleBundle, error) {
	raw, err := os.ReadFile(filepath.Join(dir, "templates", role+".yaml"))
	if err != nil {
		return roleBundle{}, fmt.Errorf("role template: %w", err)
	}
	var tpl roleTemplate
	if err := unmarshalYAML(raw, &tpl); err != nil {
		return roleBundle{}, fmt.Errorf("role template %s: %w", role, err)
	}
	if tpl.Name == "" {
		tpl.Name = role
	}
	promptPath := tpl.Prompt
	if promptPath == "" {
		promptPath = "prompts/" + role + ".md"
	}
	promptBytes, err := os.ReadFile(filepath.Join(dir, filepath.Clean(promptPath)))
	if err != nil {
		return roleBundle{}, fmt.Errorf("role prompt: %w", err)
	}
	return roleBundle{Template: tpl, Prompt: string(promptBytes)}, nil
}

// writeOverlay writes the OMP config overlay. Requests for recursion, task
// subagents and either eval backend are refused at three levels: the tool
// allowlist, this config, and the process environment.
func (s *Supervisor) writeOverlay(b *roleBundle, withTools bool) (string, error) {
	var sb strings.Builder
	sb.WriteString("# generated by minion: no recursion, no in-process subagents, no eval backends\n")
	sb.WriteString("task:\n  maxRecursionDepth: 0\n")
	sb.WriteString("tools:\n  xdev: false\n  approval:\n    task: deny\n    eval: deny\n")
	// The overlay keeps cache warming and model fallback off, so one turn
	// issues exactly one model request.
	sb.WriteString("providers:\n  cacheWarming: off\nretry:\n  modelFallback: false\n")
	sb.WriteString("eval:\n  py: false\n  js: false\n")
	if !withTools || !hasTool(b.Template.Tools, "bash") {
		sb.WriteString("bash:\n  enabled: false\n")
	}
	if !withTools || (!hasTool(b.Template.Tools, "write") && !hasTool(b.Template.Tools, "edit")) {
		sb.WriteString("write:\n  enabled: false\nedit:\n  enabled: false\n")
	}
	path := filepath.Join(s.cfg.Root, "omp", "config.yml")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return "", err
	}
	if err := os.WriteFile(path, []byte(sb.String()), 0o644); err != nil {
		return "", err
	}
	return path, nil
}

// taskPrompt is the single prompt that starts or resumes a role.
func (s *Supervisor) taskPrompt(b *roleBundle, continuation string) string {
	var sb strings.Builder
	sb.WriteString(b.Prompt)
	sb.WriteString("\n\n---\n\n## Run\n\n")
	sb.WriteString("- intent: " + s.run.IntentID + "\n")
	sb.WriteString("- agent: " + s.run.AgentID + "\n")
	sb.WriteString("- role: " + s.run.Role + "\n")
	sb.WriteString("- repository: " + s.run.Repo + " (base " + s.run.BaseBranch + ")\n")
	sb.WriteString("- branch: " + s.run.Branch + "\n")
	if s.run.Ticket != "" {
		sb.WriteString("- jira key: " + s.run.Ticket + "\n")
	}
	if s.run.ExpectedHeadSHA != nil {
		sb.WriteString("- expected head: " + *s.run.ExpectedHeadSHA + "\n")
	}
	sb.WriteString("- remaining budget: $" + fmt.Sprintf("%.2f", s.remainingBudget()) + "\n\n")
	sb.WriteString("## Objective\n\n")
	sb.WriteString(s.run.Objective)
	sb.WriteString("\n\n## Acceptance\n\n")
	for _, a := range s.run.Acceptance {
		sb.WriteString("- " + a + "\n")
	}
	if continuation != "" {
		sb.WriteString("\n## Recovery\n\n")
		sb.WriteString(continuation)
		sb.WriteString("\n")
	}
	return sb.String()
}

func (s *Supervisor) remainingBudget() float64 {
	s.mu.Lock()
	cost := s.cost
	s.mu.Unlock()
	left := s.run.MaxCostUSD - cost
	if left < 0 {
		return 0
	}
	return left
}

func checkSHA(body []byte, want string) error {
	if want == "" {
		return errors.New("controller sent no SHA-256 header")
	}
	sum := sha256.Sum256(body)
	got := hex.EncodeToString(sum[:])
	if !strings.EqualFold(got, want) {
		return fmt.Errorf("sha256 %s does not match %s", got, want)
	}
	return nil
}

// git runs a git command in dir, with the actor's CA trusted through
// GIT_SSL_CAINFO and no interactive prompt.
func (s *Supervisor) git(dir string, args ...string) (string, error) {
	cmd := exec.Command("git", append([]string{"-c", "core.hooksPath=/dev/null"}, args...)...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func (s *Supervisor) gitQuiet(dir string, args ...string) error {
	_, err := s.git(dir, args...)
	return err
}

// headSHA is the workspace's current commit.
func (s *Supervisor) headSHA() (string, error) {
	out, err := s.git(s.cfg.WorkspaceDir, "rev-parse", "HEAD")
	if err != nil {
		return "", fmt.Errorf("rev-parse HEAD: %w (%s)", err, strings.TrimSpace(out))
	}
	return strings.TrimSpace(out), nil
}

// writeIncrementalBundle writes base..HEAD as a bundle for the controller.
func (s *Supervisor) writeIncrementalBundle(base string) ([]byte, error) {
	dir, err := os.MkdirTemp(s.cfg.Root, "bundle-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "out.bundle")
	rangeSpec := "HEAD"
	if base != "" {
		rangeSpec = base + "..HEAD"
	}
	if out, err := s.git(s.cfg.WorkspaceDir, "bundle", "create", path, rangeSpec); err != nil {
		return nil, fmt.Errorf("bundle %s: %w (%s)", rangeSpec, err, out)
	}
	return os.ReadFile(path)
}

// unmarshalYAML is a deliberately small YAML reader for role templates: flat
// scalars and inline lists, which is all a template file contains.
func unmarshalYAML(raw []byte, dst *roleTemplate) error {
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
			dst.Name = value
		case "role":
			dst.Role = value
		case "model":
			dst.Model = value
		case "thinking":
			dst.Thinking = value
		case "prompt":
			dst.Prompt = value
		case "may_spawn":
			dst.MaySpawn = value == "true"
		case "spawnable_by_agent":
			dst.SpawnableByAgent = value == "true"
		case "tools":
			value = strings.TrimSuffix(strings.TrimPrefix(value, "["), "]")
			for _, t := range strings.Split(value, ",") {
				if t = strings.TrimSpace(t); t != "" {
					dst.Tools = append(dst.Tools, t)
				}
			}
		}
	}
	return nil
}

func hasTool(tools []string, name string) bool {
	for _, t := range tools {
		if t == name {
			return true
		}
	}
	return false
}

func writeJSONAtomic(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
