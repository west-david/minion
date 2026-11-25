package forge

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// Mirror keeps one bare repository per repo slug under Dir and is the only
// component that invokes git. Repository credentials reach git through
// GIT_ASKPASS plus an environment variable: the token never appears in argv, a
// URL, config, or an error message.
type Mirror struct {
	Dir   string
	Token string
}

const (
	askpassFile    = "askpass.sh"
	incomingRef    = "refs/minion/incoming"
	maxGitErrBytes = 2048
	askpassScript  = `#!/bin/sh
case "$1" in
Username*) printf '%s' 'x-access-token' ;;
*) printf '%s' "$MINION_FORGE_TOKEN" ;;
esac
`
)

// sensitivePattern matches a line that may embed a credential. Redacting the
// whole line is deliberate: a partially quoted secret is still a leak.
var sensitivePattern = regexp.MustCompile(`(?i)(token|authorization)`)

// gitError carries the failing command and a redacted tail of its stderr.
type gitError struct {
	command string
	code    int
	cause   error
	stderr  string
}

func (e *gitError) Error() string {
	msg := "forge: git " + e.command
	if e.code >= 0 {
		msg += fmt.Sprintf(" (exit %d)", e.code)
	}
	msg += ": " + e.cause.Error()
	if e.stderr != "" {
		msg += ": " + e.stderr
	}
	return msg
}

func (e *gitError) Unwrap() error { return e.cause }

func gitExitCode(err error) int {
	var ge *gitError
	if errors.As(err, &ge) {
		return ge.code
	}
	return -1
}

// gitRunner fixes the environment every git invocation shares: no terminal
// prompt, no user/system config, and hooks disabled.
type gitRunner struct {
	env    []string
	secret string
}

func gitEnv(askpassDir, token string) []string {
	env := append(os.Environ(),
		"GIT_TERMINAL_PROMPT=0",
		"GIT_CONFIG_GLOBAL="+os.DevNull,
		"GIT_CONFIG_SYSTEM="+os.DevNull,
	)
	if askpassDir != "" {
		env = append(env, "GIT_ASKPASS="+filepath.Join(askpassDir, askpassFile))
	} else {
		env = append(env, "GIT_ASKPASS=")
	}
	if token != "" {
		env = append(env, "MINION_FORGE_TOKEN="+token)
	}
	return env
}

func (r gitRunner) with(extra ...string) gitRunner {
	merged := append(append([]string{}, r.env...), extra...)
	return gitRunner{env: merged, secret: r.secret}
}

func (r gitRunner) run(ctx context.Context, dir string, args ...string) (string, error) {
	full := make([]string, 0, len(args)+2)
	full = append(full, "-c", "core.hooksPath="+os.DevNull)
	full = append(full, args...)
	cmd := exec.CommandContext(ctx, "git", full...)
	if dir != "" {
		cmd.Dir = dir
	}
	cmd.Env = r.env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		code := -1
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			code = exitErr.ExitCode()
		}
		return stdout.String(), &gitError{
			command: strings.Join(full, " "),
			code:    code,
			cause:   err,
			stderr:  redactText(stderr.String(), r.secret),
		}
	}
	return stdout.String(), nil
}

// start runs git and streams its stdout to the caller. The returned wait
// function reaps the process and reports its failure; callers must read the
// stream to EOF (or close it) before waiting.
func (r gitRunner) start(ctx context.Context, dir string, args ...string) (io.ReadCloser, func() error, error) {
	full := make([]string, 0, len(args)+2)
	full = append(full, "-c", "core.hooksPath="+os.DevNull)
	full = append(full, args...)
	cmd := exec.CommandContext(ctx, "git", full...)
	if dir != "" {
		cmd.Dir = dir
	}
	cmd.Env = r.env
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, nil, fmt.Errorf("forge: connect git stdout: %w", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return nil, nil, &gitError{
			command: strings.Join(full, " "),
			code:    -1,
			cause:   err,
			stderr:  redactText(stderr.String(), r.secret),
		}
	}
	wait := func() error {
		if err := cmd.Wait(); err != nil {
			code := -1
			var exitErr *exec.ExitError
			if errors.As(err, &exitErr) {
				code = exitErr.ExitCode()
			}
			return &gitError{
				command: strings.Join(full, " "),
				code:    code,
				cause:   err,
				stderr:  redactText(stderr.String(), r.secret),
			}
		}
		return nil
	}
	return stdout, wait, nil
}

// redactText removes the literal secret and every credential-looking line, then
// keeps the tail of the message.
func redactText(s, secret string) string {
	if s == "" {
		return ""
	}
	if secret != "" {
		s = strings.ReplaceAll(s, secret, "[redacted]")
	}
	if len(s) > maxGitErrBytes {
		s = s[len(s)-maxGitErrBytes:]
	}
	s = strings.TrimRight(s, "\n")
	if s == "" {
		return ""
	}
	lines := strings.Split(s, "\n")
	for i, line := range lines {
		if sensitivePattern.MatchString(line) {
			lines[i] = "[redacted]"
		}
	}
	return strings.Join(lines, "\n")
}

func (m *Mirror) absDir() (string, error) {
	if strings.TrimSpace(m.Dir) == "" {
		return "", errors.New("forge: mirror directory is not configured")
	}
	return filepath.Abs(m.Dir)
}

func (m *Mirror) runner(root string) gitRunner {
	return gitRunner{env: gitEnv(root, m.Token), secret: m.Token}
}

func mirrorGitDir(root, repo string) string {
	return filepath.Join(root, filepath.FromSlash(repo), ".git")
}

func mirrorTmpRoot(root string) string { return filepath.Join(root, "tmp") }

// ensureLocal prepares the bare mirror, its remote and its credential helper
// without contacting the remote.
func (m *Mirror) ensureLocal(ctx context.Context, root, repo string) (string, error) {
	if err := splitRepoValid(repo); err != nil {
		return "", err
	}
	gitDir := mirrorGitDir(root, repo)
	if err := os.MkdirAll(filepath.Dir(gitDir), 0o700); err != nil {
		return "", fmt.Errorf("forge: create mirror directory: %w", err)
	}
	r := m.runner(root)
	_, statErr := os.Stat(filepath.Join(gitDir, "HEAD"))
	if errors.Is(statErr, fs.ErrNotExist) {
		if _, err := r.run(ctx, "", "init", "--bare", "--initial-branch=main", gitDir); err != nil {
			return "", err
		}
	} else if statErr != nil {
		return "", fmt.Errorf("forge: inspect mirror %s: %w", repo, statErr)
	}
	if err := writeAskpass(root, askpassScript); err != nil {
		return "", err
	}
	if _, err := r.run(ctx, "", "--git-dir="+gitDir, "config", "--local", "credential.helper", ""); err != nil {
		return "", err
	}
	if _, err := r.run(ctx, "", "--git-dir="+gitDir, "config", "--local", "--get", "remote.origin.url"); err != nil {
		if _, err := r.run(ctx, "", "--git-dir="+gitDir, "remote", "add", "origin", "https://github.com/"+repo+".git"); err != nil {
			return "", err
		}
	}
	return gitDir, nil
}

// ensure prepares the mirror and refreshes its remote-tracking refs and tags.
func (m *Mirror) ensure(ctx context.Context, root, repo string) (string, error) {
	gitDir, err := m.ensureLocal(ctx, root, repo)
	if err != nil {
		return "", err
	}
	if _, err := m.runner(root).run(ctx, "", "--git-dir="+gitDir,
		"fetch", "--prune", "--tags", "origin", "+refs/heads/*:refs/remotes/origin/*"); err != nil {
		return "", err
	}
	return gitDir, nil
}

// writeAskpass installs the credential helper atomically at 0700 so concurrent
// first uses cannot observe a partial script.
func writeAskpass(root, script string) error {
	askpassPath := filepath.Join(root, askpassFile)
	tmp, err := os.CreateTemp(root, ".askpass-*")
	if err != nil {
		return fmt.Errorf("forge: create askpass helper: %w", err)
	}
	name := tmp.Name()
	defer os.Remove(name)
	if _, err := tmp.WriteString(script); err != nil {
		tmp.Close()
		return fmt.Errorf("forge: write askpass helper: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("forge: close askpass helper: %w", err)
	}
	if err := os.Chmod(name, 0o700); err != nil {
		return fmt.Errorf("forge: chmod askpass helper: %w", err)
	}
	if err := os.Rename(name, askpassPath); err != nil {
		return fmt.Errorf("forge: install askpass helper: %w", err)
	}
	return nil
}

// FetchBundle applies a bundle to the mirror, then proves its head descends
// from expectBase.
func (m *Mirror) FetchBundle(ctx context.Context, repo string, bundle []byte, expectBase string) (string, error) {
	root, err := m.absDir()
	if err != nil {
		return "", err
	}
	gitDir, err := m.ensureLocal(ctx, root, repo)
	if err != nil {
		return "", err
	}
	return receiveBundle(ctx, m.runner(root), gitDir, mirrorTmpRoot(root), bundle, expectBase)
}

// CreateBundle returns a bundle whose head is exactly commit.
func (m *Mirror) CreateBundle(ctx context.Context, repo, commit string) ([]byte, error) {
	root, err := m.absDir()
	if err != nil {
		return nil, err
	}
	gitDir, err := m.ensureLocal(ctx, root, repo)
	if err != nil {
		return nil, err
	}
	return createBundle(ctx, m.runner(root), gitDir, mirrorTmpRoot(root), commit)
}

// Push publishes localRef to branch. A controller-assigned branch has a single
// writer, so the push is never forced.
func (m *Mirror) Push(ctx context.Context, repo, localRef, branch string) error {
	if !validBranch(branch) {
		return fmt.Errorf("forge: invalid branch %q", branch)
	}
	if !validRev(localRef) {
		return fmt.Errorf("forge: invalid push source %q", localRef)
	}
	root, err := m.absDir()
	if err != nil {
		return err
	}
	gitDir, err := m.ensureLocal(ctx, root, repo)
	if err != nil {
		return err
	}
	r := m.runner(root)
	if _, err := revParse(ctx, r, gitDir, localRef); err != nil {
		return fmt.Errorf("forge: push source %q is not in the mirror: %w", localRef, ErrHeadMismatch)
	}
	if _, err := r.run(ctx, "", "--git-dir="+gitDir, "push", "origin", localRef+":refs/heads/"+branch); err != nil {
		return err
	}
	return nil
}

// SignBranch rewrites base..head so every commit carries an SSH signature made
// with keyFile and returns the rewritten head. Repositories whose rules require
// verified signatures reject an actor's unsigned commits, so signing happens
// here, once, in the controller rather than inside the sandbox.
func (m *Mirror) SignBranch(ctx context.Context, repo, base, head, keyFile, name, email string) (string, error) {
	if !validRev(base) || !validRev(head) {
		return "", fmt.Errorf("forge: sign needs a valid base and head")
	}
	if keyFile == "" {
		return "", errors.New("forge: sign needs a signing key")
	}
	root, err := m.absDir()
	if err != nil {
		return "", err
	}
	gitDir, err := m.ensureLocal(ctx, root, repo)
	if err != nil {
		return "", err
	}
	if base == head {
		return head, nil
	}
	scratch, err := os.MkdirTemp("", "minion-sign-")
	if err != nil {
		return "", fmt.Errorf("forge: sign: %w", err)
	}
	defer os.RemoveAll(scratch)
	r := m.runner(root)
	if _, err := r.run(ctx, "", "--git-dir="+gitDir, "worktree", "add", "--detach", scratch, head); err != nil {
		return "", err
	}
	defer func() {
		_, _ = r.run(context.WithoutCancel(ctx), "", "--git-dir="+gitDir, "worktree", "remove", "--force", scratch)
	}()
	// GitHub ties a verified signature to the account that owns the committer
	// email, so the rewrite carries the configured identity rather than the
	// sandbox's placeholder one.
	if name == "" || email == "" {
		return "", fmt.Errorf("forge: sign needs a signing identity (name and email)")
	}
	// The signing config must reach the git process that --exec starts, which
	// does not inherit the outer invocation's -c flags.
	signer := r.with(
		"GIT_CONFIG_COUNT=5",
		"GIT_CONFIG_KEY_0=gpg.format", "GIT_CONFIG_VALUE_0=ssh",
		"GIT_CONFIG_KEY_1=user.signingkey", "GIT_CONFIG_VALUE_1="+keyFile,
		"GIT_CONFIG_KEY_2=commit.gpgsign", "GIT_CONFIG_VALUE_2=true",
		"GIT_CONFIG_KEY_3=user.name", "GIT_CONFIG_VALUE_3="+name,
		"GIT_CONFIG_KEY_4=user.email", "GIT_CONFIG_VALUE_4="+email,
	)
	// The amended commit must keep its original dates: an SSH signature is
	// deterministic for identical content, so preserving the dates makes a
	// re-sign of the same branch produce the same SHA instead of a new one.
	const resign = `GIT_COMMITTER_DATE="$(git log -1 --format=%cI HEAD)" git commit --amend --no-edit --reset-author -S --date="$(git log -1 --format=%aI HEAD)"`
	if _, err := signer.run(ctx, scratch, "rebase", "--no-autostash", "--exec", resign, base); err != nil {
		return "", err
	}
	out, err := signer.run(ctx, scratch, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	signed := strings.TrimSpace(out)
	if !validRev(signed) {
		return "", fmt.Errorf("forge: sign produced no head")
	}
	return signed, nil
}

// RemoteHead reads branch as the remote currently has it.
func (m *Mirror) RemoteHead(ctx context.Context, repo, branch string) (string, error) {
	root, err := m.absDir()
	if err != nil {
		return "", err
	}
	gitDir, err := m.ensureLocal(ctx, root, repo)
	if err != nil {
		return "", err
	}
	out, err := m.runner(root).run(ctx, "", "--git-dir="+gitDir, "ls-remote", "origin", "refs/heads/"+branch)
	if err != nil {
		return "", err
	}
	fields := strings.Fields(out)
	if len(fields) < 1 {
		return "", nil
	}
	return fields[0], nil
}

// Tree returns the tree a revision points at.
func (m *Mirror) Tree(ctx context.Context, repo, rev string) (string, error) {
	root, err := m.absDir()
	if err != nil {
		return "", err
	}
	gitDir, err := m.ensureLocal(ctx, root, repo)
	if err != nil {
		return "", err
	}
	out, err := m.runner(root).run(ctx, "", "--git-dir="+gitDir, "rev-parse", rev+"^{tree}")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(out), nil
}

// Head resolves branch from the tracked remote branch, then from a local head.
func (m *Mirror) Head(ctx context.Context, repo, branch string) (string, error) {
	root, err := m.absDir()
	if err != nil {
		return "", err
	}
	gitDir, err := m.ensureLocal(ctx, root, repo)
	if err != nil {
		return "", err
	}
	r := m.runner(root)
	for _, ref := range []string{"refs/remotes/origin/" + branch, "refs/heads/" + branch} {
		if sha, err := revParse(ctx, r, gitDir, ref); err == nil {
			return sha, nil
		}
	}
	return "", fmt.Errorf("forge: branch %q is not in mirror %s", branch, repo)
}

// Checkout clears dir and extracts the tree of commit into it. The commit must
// already be present in the mirror.
func (m *Mirror) Checkout(ctx context.Context, repo, commit, dir string) error {
	root, err := m.absDir()
	if err != nil {
		return err
	}
	gitDir, err := m.ensureLocal(ctx, root, repo)
	if err != nil {
		return err
	}
	return checkoutTree(ctx, m.runner(root), gitDir, commit, dir)
}

// DiffNames lists the paths changed between two commits already in the mirror.
func (m *Mirror) DiffNames(ctx context.Context, repo, base, head string) ([]DiffEntry, error) {
	root, err := m.absDir()
	if err != nil {
		return nil, err
	}
	gitDir, err := m.ensureLocal(ctx, root, repo)
	if err != nil {
		return nil, err
	}
	return diffNames(ctx, m.runner(root), gitDir, base, head)
}

// checkoutTree replaces dir with the tree of commit. Only regular files and
// directories are materialised: a symlink or any other entry type would let the
// repository write outside dir.
func checkoutTree(ctx context.Context, r gitRunner, gitDir, commit, dir string) error {
	if strings.TrimSpace(dir) == "" {
		return errors.New("forge: checkout directory is empty")
	}
	sha, err := revParse(ctx, r, gitDir, commit)
	if err != nil {
		return fmt.Errorf("forge: commit %q is not in the repository: %w", commit, ErrBaseMismatch)
	}
	target, err := filepath.Abs(dir)
	if err != nil {
		return fmt.Errorf("forge: resolve checkout directory: %w", err)
	}
	if err := os.RemoveAll(target); err != nil {
		return fmt.Errorf("forge: clear checkout directory: %w", err)
	}
	if err := os.MkdirAll(target, 0o755); err != nil {
		return fmt.Errorf("forge: create checkout directory: %w", err)
	}
	stream, wait, err := r.start(ctx, "", "--git-dir="+gitDir, "archive", "--format=tar", sha)
	if err != nil {
		return err
	}
	extractErr := extractTar(stream, target)
	if extractErr != nil {
		_ = stream.Close()
		_ = wait()
		return extractErr
	}
	if err := wait(); err != nil {
		return err
	}
	return nil
}

// extractTar writes an archive beneath dir, preserving regular file
// permissions and refusing entries that are not files or directories.
func extractTar(source io.Reader, dir string) error {
	reader := tar.NewReader(source)
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("forge: read archive: %w", err)
		}
		switch header.Typeflag {
		case tar.TypeXGlobalHeader, tar.TypeXHeader:
			// git writes a PAX global header ahead of the entries.
			continue
		case tar.TypeDir:
			entry, err := archiveTarget(dir, header.Name)
			if err != nil {
				return err
			}
			if err := os.MkdirAll(entry, 0o755); err != nil {
				return fmt.Errorf("forge: create %s: %w", header.Name, err)
			}
		case tar.TypeReg:
			entry, err := archiveTarget(dir, header.Name)
			if err != nil {
				return err
			}
			if err := os.MkdirAll(filepath.Dir(entry), 0o755); err != nil {
				return fmt.Errorf("forge: create parent of %s: %w", header.Name, err)
			}
			// Git records only the executable bit, and git archive applies its
			// own tar.umask, so normalise to the two modes a commit can carry
			// instead of inheriting the archive's group-write bits.
			perm := os.FileMode(0o644)
			if header.Mode&0o111 != 0 {
				perm = 0o755
			}
			file, err := os.OpenFile(entry, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
			if err != nil {
				return fmt.Errorf("forge: write %s: %w", header.Name, err)
			}
			if _, err := io.Copy(file, reader); err != nil {
				file.Close()
				return fmt.Errorf("forge: write %s: %w", header.Name, err)
			}
			if err := file.Close(); err != nil {
				return fmt.Errorf("forge: write %s: %w", header.Name, err)
			}
			if err := os.Chmod(entry, perm); err != nil {
				return fmt.Errorf("forge: chmod %s: %w", header.Name, err)
			}
		case tar.TypeSymlink:
			return fmt.Errorf("forge: archive entry %q is a symlink, which checkout refuses", header.Name)
		default:
			return fmt.Errorf("forge: archive entry %q has unsupported type %d", header.Name, header.Typeflag)
		}
	}
}

// archiveTarget resolves an archive path beneath dir and rejects any path that
// is absolute or escapes it.
func archiveTarget(dir, name string) (string, error) {
	if name == "" || strings.HasPrefix(name, "/") {
		return "", fmt.Errorf("forge: archive entry %q is absolute", name)
	}
	clean := path.Clean(name)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") {
		return "", fmt.Errorf("forge: archive entry %q escapes the target directory", name)
	}
	target := filepath.Join(dir, filepath.FromSlash(clean))
	rel, err := filepath.Rel(dir, target)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("forge: archive entry %q escapes the target directory", name)
	}
	return target, nil
}

// diffNames reports the changed paths between base and head. A rename reports
// its destination path.
func diffNames(ctx context.Context, r gitRunner, gitDir, base, head string) ([]DiffEntry, error) {
	baseSHA, err := revParse(ctx, r, gitDir, base)
	if err != nil {
		return nil, fmt.Errorf("forge: base %q is not in the repository: %w", base, ErrBaseMismatch)
	}
	headSHA, err := revParse(ctx, r, gitDir, head)
	if err != nil {
		return nil, fmt.Errorf("forge: head %q is not in the repository: %w", head, ErrBaseMismatch)
	}
	out, err := r.run(ctx, "", "--git-dir="+gitDir, "-c", "core.quotePath=false",
		"diff", "--name-status", "--find-renames", baseSHA, headSHA)
	if err != nil {
		return nil, err
	}
	entries := make([]DiffEntry, 0, 16)
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimRight(line, "\r")
		if strings.TrimSpace(line) == "" {
			continue
		}
		fields := strings.Split(line, "\t")
		if len(fields) < 2 || fields[0] == "" || fields[1] == "" {
			return nil, fmt.Errorf("forge: unexpected diff line %q", line)
		}
		status := fields[0][:1]
		entryPath := fields[1]
		if (status == "R" || status == "C") && len(fields) >= 3 && fields[2] != "" {
			entryPath = fields[2]
		}
		entries = append(entries, DiffEntry{Status: status, Path: entryPath})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Path < entries[j].Path })
	return entries, nil
}

func revParse(ctx context.Context, r gitRunner, gitDir, ref string) (string, error) {
	if !validRev(ref) {
		return "", fmt.Errorf("forge: invalid ref %q", ref)
	}
	out, err := r.run(ctx, "", "--git-dir="+gitDir, "rev-parse", "--verify", "--quiet", ref+"^{commit}")
	if err != nil {
		return "", err
	}
	sha := strings.TrimSpace(out)
	if i := strings.IndexByte(sha, '\n'); i >= 0 {
		sha = strings.TrimSpace(sha[:i])
	}
	if sha == "" {
		return "", fmt.Errorf("forge: ref %q resolves to nothing", ref)
	}
	return sha, nil
}

// createBundle writes a bundle of everything reachable from commit. git only
// names refs it was given, and a raw commit names none, so a temporary ref
// carries the commit for the duration of the write.
func createBundle(ctx context.Context, r gitRunner, gitDir, tmpRoot, commit string) ([]byte, error) {
	commit = strings.TrimSpace(commit)
	if !validRev(commit) {
		return nil, fmt.Errorf("forge: invalid bundle commit %q: %w", commit, ErrBaseMismatch)
	}
	sha, err := revParse(ctx, r, gitDir, commit)
	if err != nil {
		return nil, fmt.Errorf("forge: commit %q is not in the repository: %w", commit, ErrBaseMismatch)
	}
	if err := os.MkdirAll(tmpRoot, 0o700); err != nil {
		return nil, fmt.Errorf("forge: create bundle directory: %w", err)
	}
	dir, err := os.MkdirTemp(tmpRoot, "bundle-")
	if err != nil {
		return nil, fmt.Errorf("forge: create bundle scratch: %w", err)
	}
	defer os.RemoveAll(dir)
	bundlePath := filepath.Join(dir, "bundle")
	// The bundle's head must sit in refs/heads: `git clone` of a bundle whose
	// only head is a scratch ref produces an empty repository, so an actor
	// cloning its workspace would commit onto an unrelated root.
	ref := "refs/heads/minion-base-" + randomHex(8)
	if _, err := r.run(ctx, "", "--git-dir="+gitDir, "update-ref", ref, sha); err != nil {
		return nil, err
	}
	defer func() {
		_, _ = r.run(context.Background(), "", "--git-dir="+gitDir, "update-ref", "-d", ref)
	}()
	// The bundle advertises only the commit under refs/heads/minion-base-*: a
	// clone of it leaves the worktree empty but carries the objects, and the
	// actor checks out its target commit explicitly. A mirror's own HEAD can
	// point at an unborn branch (a fresh bare clone has only remote-tracking
	// refs), so naming HEAD here fails the bundle outright.
	if _, err := r.run(ctx, "", "--git-dir="+gitDir, "bundle", "create", bundlePath, ref); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(bundlePath)
	if err != nil {
		return nil, fmt.Errorf("forge: read bundle: %w", err)
	}
	return data, nil
}

// receiveBundle verifies and imports bundle, then enforces the expected base.
func receiveBundle(ctx context.Context, r gitRunner, gitDir, tmpRoot string, bundle []byte, expectBase string) (string, error) {
	if len(bundle) == 0 {
		return "", errors.New("forge: bundle is empty")
	}
	if err := os.MkdirAll(tmpRoot, 0o700); err != nil {
		return "", fmt.Errorf("forge: create bundle directory: %w", err)
	}
	dir, err := os.MkdirTemp(tmpRoot, "incoming-")
	if err != nil {
		return "", fmt.Errorf("forge: create bundle scratch: %w", err)
	}
	defer os.RemoveAll(dir)
	bundlePath := filepath.Join(dir, "bundle")
	if err := os.WriteFile(bundlePath, bundle, 0o600); err != nil {
		return "", fmt.Errorf("forge: write bundle: %w", err)
	}
	if _, err := r.run(ctx, "", "--git-dir="+gitDir, "bundle", "verify", bundlePath); err != nil {
		return "", fmt.Errorf("forge: bundle does not apply to %s: %w", gitDir, err)
	}
	heads, err := r.run(ctx, "", "--git-dir="+gitDir, "bundle", "list-heads", bundlePath)
	if err != nil {
		return "", err
	}
	source, err := pickBundleHead(heads)
	if err != nil {
		return "", err
	}
	if _, err := r.run(ctx, "", "--git-dir="+gitDir, "fetch", "--no-tags", bundlePath, "+"+source+":"+incomingRef); err != nil {
		return "", err
	}
	head, err := revParse(ctx, r, gitDir, incomingRef)
	if err != nil {
		return "", fmt.Errorf("forge: read bundle head: %w", err)
	}
	if expectBase != "" {
		if !validRev(expectBase) {
			return "", fmt.Errorf("forge: invalid base %q: %w", expectBase, ErrBaseMismatch)
		}
		if _, err := revParse(ctx, r, gitDir, expectBase); err != nil {
			return "", fmt.Errorf("forge: base %s is not in the repository: %w", shortSHA(expectBase), ErrBaseMismatch)
		}
		if _, err := r.run(ctx, "", "--git-dir="+gitDir, "merge-base", "--is-ancestor", expectBase, head); err != nil {
			if gitExitCode(err) != 1 {
				return "", err
			}
			return "", fmt.Errorf("forge: head %s does not descend from %s: %w", shortSHA(head), shortSHA(expectBase), ErrBaseMismatch)
		}
	}
	return head, nil
}

// pickBundleHead names the head a bundle records. A controller-issued bundle
// carries the commit under refs/heads/minion-base-* alongside HEAD (so a clone
// checks something out); that ref is the published head, not the mirror's HEAD.
// Otherwise HEAD wins, then the single remaining ref.
func pickBundleHead(listHeads string) (string, error) {
	type head struct{ sha, ref string }
	var heads []head
	for _, line := range strings.Split(listHeads, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		heads = append(heads, head{sha: fields[0], ref: fields[len(fields)-1]})
	}
	if len(heads) == 0 {
		return "", errors.New("forge: bundle records no refs")
	}
	var committed []head
	for _, h := range heads {
		if strings.HasPrefix(h.ref, "refs/heads/minion-base-") {
			committed = append(committed, h)
		}
	}
	if len(committed) > 0 {
		sha := committed[0].sha
		for _, h := range committed[1:] {
			if h.sha != sha {
				return "", fmt.Errorf("forge: bundle records %d distinct minion-base heads", len(committed))
			}
		}
		return committed[0].ref, nil
	}
	for _, h := range heads {
		if h.ref == "HEAD" {
			return h.ref, nil
		}
	}
	return heads[0].ref, nil
}

func splitRepo(repo string) (owner, name string, err error) {
	parts := strings.Split(repo, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", fmt.Errorf("forge: repo %q is not owner/name", repo)
	}
	for _, part := range parts {
		if !validRefToken(part) {
			return "", "", fmt.Errorf("forge: repo %q has an invalid segment", repo)
		}
	}
	return parts[0], parts[1], nil
}

func splitRepoValid(repo string) error {
	_, _, err := splitRepo(repo)
	return err
}

func validRefToken(s string) bool {
	if s == "" || s == "." || s == ".." {
		return false
	}
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '.' || r == '_' || r == '-':
		default:
			return false
		}
	}
	return true
}

// validRev accepts a commit, tag or ref name that cannot be mistaken for a git
// option and cannot carry a shell/refspec separator.
func validRev(s string) bool {
	s = strings.TrimSpace(s)
	if s == "" || strings.HasPrefix(s, "-") {
		return false
	}
	if strings.ContainsAny(s, " \t\n\\:^~?*[]") {
		return false
	}
	return true
}

// validBranch accepts a branch name with path segments.
func validBranch(branch string) bool {
	if !validRev(branch) || strings.Contains(branch, "..") || strings.HasPrefix(branch, "/") || strings.HasSuffix(branch, "/") {
		return false
	}
	for _, part := range strings.Split(branch, "/") {
		if part == "" || part == "." || part == ".." {
			return false
		}
	}
	return true
}

func randomHex(n int) string {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return fmt.Sprintf("%d", os.Getpid())
	}
	return hex.EncodeToString(buf)
}

func shortSHA(sha string) string {
	if len(sha) <= 12 {
		return sha
	}
	return sha[:12]
}
