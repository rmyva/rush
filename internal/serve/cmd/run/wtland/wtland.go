// Shared policy loading, remote resolution, audit logging, argv
// guards and the guarded process runner for the worktree publish
// commands (push, pr, land).
package wtland

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
)

// publishPolicyKey is the config key that enables publishing; only the
// global rush config can set it.
const publishPolicyKey = "options.worktree.publish"

// publishPolicyMissingError is the refusal returned when the publish
// policy is absent from the global config.
func publishPolicyMissingError(command string) error {
	return fmt.Errorf("rush worktree %s: publishing is disabled: %s is not set "+
		"in the global rush config; add it to the global rush config "+
		"(global config only, a project rush.json cannot enable it), for example: "+
		`{"options":{"worktree":{"publish":{"remotes":["origin"],`+
		`"branch_patterns":["numeric-fk-*"],"land_into":["develop"]}}}}`,
		command, publishPolicyKey)
}

// loadPublishPolicy resolves the publish policy, wrapping config
// errors and refusing when the policy is absent.
func loadPublishPolicy(command string) (*config.WorktreePublishOptions, error) {
	policy, err := config.ResolveWorktreePublishPolicy()
	if err != nil {
		return nil, fmt.Errorf("rush worktree %s: %w", command, err)
	}
	if policy == nil {
		return nil, publishPolicyMissingError(command)
	}
	return policy, nil
}

// branchAllowed reports whether branch matches any configured branch
// pattern (gitignore-style via path.Match).
func branchAllowed(policy *config.WorktreePublishOptions, branch string) bool {
	for _, pattern := range policy.BranchPatterns {
		if ok, err := path.Match(pattern, branch); err == nil && ok {
			return true
		}
	}
	return false
}

// requireBranchAllowed refuses branches the policy does not allow.
func requireBranchAllowed(
	policy *config.WorktreePublishOptions, branch, command, slug string,
) error {
	if branchAllowed(policy, branch) {
		return nil
	}
	patterns := strings.Join(policy.BranchPatterns, ", ")
	if patterns == "" {
		patterns = "(none)"
	}
	return fmt.Errorf(
		"rush worktree %s: branch %q of worktree %s is not allowed by "+
			"%s.branch_patterns (%s)",
		command, branch, slug, publishPolicyKey, patterns)
}

// resolveRemote picks and validates the remote for a publish command:
// an explicit name must be in policy.Remotes; with no explicit name a
// single configured remote wins, push refuses ambiguity, and pr/land
// take the first policy remote that exists in the repository. The URL
// is always resolved from git, and a name outside policy.Remotes is
// never accepted.
func resolveRemote(
	ctx context.Context, mainRoot string,
	policy *config.WorktreePublishOptions, explicit, command string,
) (name, url string, err error) {
	allowed := strings.Join(policy.Remotes, ", ")
	switch {
	case explicit != "":
		allowedByName := false
		for _, r := range policy.Remotes {
			if r == explicit {
				allowedByName = true
				break
			}
		}
		if !allowedByName {
			return "", "", fmt.Errorf(
				"rush worktree %s: remote %q is not allowed by %s.remotes (allowed: %s)",
				command, explicit, publishPolicyKey, allowed)
		}
		name = explicit
	case len(policy.Remotes) == 1:
		name = policy.Remotes[0]
	case len(policy.Remotes) > 1 && command == "push":
		return "", "", fmt.Errorf(
			"rush worktree push: pass --remote <name>: %s.remotes allows several remotes (%s)",
			publishPolicyKey, allowed)
	case len(policy.Remotes) > 1:
		configured, cfgErr := gitIn(ctx, mainRoot, "remote")
		if cfgErr != nil {
			return "", "", cfgErr
		}
		for _, candidate := range policy.Remotes {
			for _, line := range strings.Split(configured, "\n") {
				if strings.TrimSpace(line) == candidate {
					name = candidate
					break
				}
			}
			if name != "" {
				break
			}
		}
		if name == "" {
			return "", "", fmt.Errorf(
				"rush worktree %s: none of the remotes allowed by %s.remotes (%s) "+
					"is configured in this repository",
				command, publishPolicyKey, allowed)
		}
	default:
		return "", "", fmt.Errorf(
			"rush worktree %s: %s.remotes lists no remote",
			command, publishPolicyKey)
	}

	rawURL, urlErr := gitIn(ctx, mainRoot, "remote", "get-url", name)
	if urlErr != nil {
		return "", "", fmt.Errorf(
			"rush worktree %s: remote %q is not configured in this repository: %w",
			command, name, urlErr)
	}
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return "", "", fmt.Errorf(
			"rush worktree %s: remote %q is not configured in this repository: "+
				"git remote get-url returned an empty url",
			command, name)
	}
	return name, rawURL, nil
}

// validateBranchName refuses branch names git would misinterpret or
// that could smuggle extra git arguments or refspecs: empty names,
// leading '-', whitespace or control characters, "..", "@" and "@{",
// the characters ~^:?*[\, leading or trailing '/', a trailing '.',
// a trailing ".lock", and "//".
func validateBranchName(branch string) error {
	if branch == "" {
		return fmt.Errorf("branch name must not be empty")
	}
	if strings.HasPrefix(branch, "-") {
		return fmt.Errorf("branch name %q must not start with '-'", branch)
	}
	for _, r := range branch {
		if r <= ' ' || r == 0x7f {
			return fmt.Errorf("branch name %q must not contain whitespace "+
				"or control characters", branch)
		}
	}
	if strings.Contains(branch, "..") {
		return fmt.Errorf("branch name %q must not contain %q", branch, "..")
	}
	if branch == "@" || strings.Contains(branch, "@{") {
		return fmt.Errorf("branch name %q must not be or contain %q", branch, "@{")
	}
	if strings.ContainsAny(branch, "~^:?*[\\") {
		return fmt.Errorf("branch name %q must not contain any of ~^:?*[\\",
			branch)
	}
	if strings.HasPrefix(branch, "/") || strings.HasSuffix(branch, "/") {
		return fmt.Errorf("branch name %q must not start or end with '/'", branch)
	}
	if strings.HasSuffix(branch, ".") {
		return fmt.Errorf("branch name %q must not end with '.'", branch)
	}
	if strings.HasSuffix(branch, ".lock") {
		return fmt.Errorf("branch name %q must not end with %q", branch, ".lock")
	}
	if strings.Contains(branch, "//") {
		return fmt.Errorf("branch name %q must not contain %q", branch, "//")
	}
	return nil
}

// parseRepoFromRemoteURL extracts "owner/repo" from a GitHub-style
// remote URL: scheme-based (https, http, ssh, git) or scp-like
// (user@host:owner/repo). Local paths return ok=false.
func parseRepoFromRemoteURL(rawURL string) (repo string, ok bool) {
	raw := strings.TrimSpace(rawURL)
	raw = strings.TrimSuffix(strings.TrimSuffix(raw, "/"), ".git")
	if raw == "" {
		return "", false
	}
	if strings.ContainsAny(raw, "?#") {
		return "", false
	}

	var host, tail string
	if i := strings.Index(raw, "://"); i > 0 {
		scheme := raw[:i]
		switch scheme {
		case "https", "http", "ssh", "git":
		default:
			return "", false
		}
		rest := raw[i+3:]
		slash := strings.Index(rest, "/")
		if slash < 0 {
			return "", false
		}
		host = rest[:slash]
		tail = rest[slash+1:]
	} else if i := strings.Index(raw, ":"); i > 0 {
		host = raw[:i]
		// A Windows drive path like D:/tmp/remote.git would otherwise
		// masquerade as scp-like with host "D"; require a real host.
		if !strings.Contains(host, "@") && !strings.Contains(host, ".") {
			return "", false
		}
		tail = raw[i+1:]
	} else {
		return "", false
	}

	host = strings.TrimPrefix(host, "ssh://")
	if at := strings.LastIndex(host, "@"); at >= 0 {
		host = host[at+1:]
	}
	if h, _, hasPort := strings.Cut(host, ":"); hasPort {
		host = h
	}
	if host == "" {
		return "", false
	}

	segments := strings.Split(tail, "/")
	var nonEmpty []string
	for _, seg := range segments {
		if seg != "" {
			nonEmpty = append(nonEmpty, seg)
		}
	}
	if len(nonEmpty) != 2 || nonEmpty[0] == "" || nonEmpty[1] == "" {
		return "", false
	}
	return nonEmpty[0] + "/" + nonEmpty[1], true
}

// repoFlagFromRemoteURL returns the owner/repo value for gh's --repo
// flag, or "" when the remote URL is not GitHub-style.
func repoFlagFromRemoteURL(rawURL string) string {
	repo, ok := parseRepoFromRemoteURL(rawURL)
	if !ok {
		return ""
	}
	return repo
}

// auditEntry is one JSONL audit record.
type auditEntry struct {
	TS      string `json:"ts"`
	Command string `json:"command"`
	Slug    string `json:"slug"`
	Branch  string `json:"branch"`
	Remote  string `json:"remote"`
	SHA     string `json:"sha"`
	PR      *int   `json:"pr"`
	Result  string `json:"result"`
}

// newAuditEntry stamps a fresh audit record with the current UTC time.
func newAuditEntry() auditEntry {
	return auditEntry{TS: time.Now().UTC().Format(time.RFC3339Nano)}
}

// resolveAuditPath resolves the audit JSONL path: the default lives in
// the main checkout's .rush directory; a configured relative path is
// resolved against the main checkout root.
func resolveAuditPath(mainRoot string, policy *config.WorktreePublishOptions) string {
	if policy.AuditFile == "" {
		return filepath.Join(mainRoot, ".rush", "audit", "publish.jsonl")
	}
	if filepath.IsAbs(policy.AuditFile) {
		return policy.AuditFile
	}
	return filepath.Join(mainRoot, policy.AuditFile)
}

// auditSink is an append-only JSONL audit file.
type auditSink struct {
	path string
	file *os.File
}

// openAuditSink opens (creating parent directories) the audit file.
// It is called only after all preflight refusals, immediately before
// the first mutation.
func openAuditSink(
	mainRoot string, policy *config.WorktreePublishOptions,
) (*auditSink, error) {
	p := resolveAuditPath(mainRoot, policy)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return nil, fmt.Errorf("cannot write audit file %s: %w; refusing before any change",
			p, err)
	}
	f, err := os.OpenFile(p, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("cannot write audit file %s: %w; refusing before any change",
			p, err)
	}
	return &auditSink{path: p, file: f}, nil
}

// write appends one audit line and fsyncs it.
func (s *auditSink) write(entry auditEntry) error {
	if entry.TS == "" {
		entry.TS = time.Now().UTC().Format(time.RFC3339Nano)
	}
	line, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("cannot write audit line to %s: %w", s.path, err)
	}
	line = append(line, '\n')
	if _, err := s.file.Write(line); err != nil {
		return fmt.Errorf("cannot write audit line to %s: %w", s.path, err)
	}
	if err := s.file.Sync(); err != nil {
		return fmt.Errorf("cannot write audit line to %s: %w", s.path, err)
	}
	return nil
}

// close releases the audit file; errors are ignored.
func (s *auditSink) close() {
	_ = s.file.Close()
}

// runProcess runs program with args in dir, capturing stdout and
// stderr separately. On a non-zero exit the exit code is returned with
// a nil error; only a failure to start the process yields startErr.
func runProcess(
	ctx context.Context, dir, program string, args ...string,
) (stdout, stderr string, code int, startErr error) {
	cmd := platform.Command(ctx, program, args...)
	cmd.Dir = dir
	if program == "git" {
		stripHookGitEnv(cmd)
	}
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err := cmd.Run()
	stdout = outBuf.String()
	stderr = errBuf.String()
	if err == nil {
		return stdout, stderr, 0, nil
	}
	var exitErr *exec.ExitError
	if ok := isExitError(err, &exitErr); ok {
		return stdout, stderr, exitErr.ExitCode(), nil
	}
	return stdout, stderr, 0, fmt.Errorf("cannot start %s: %w", program, err)
}

// isExitError is a tiny errors.As wrapper kept separate so the exec
// import in this file stays type-only.
func isExitError(err error, target **exec.ExitError) bool {
	_, ok := err.(*exec.ExitError)
	if ok {
		*target = err.(*exec.ExitError)
	}
	return ok
}

// writeJSON writes v as a single JSON line followed by a newline.
func writeJSON(w io.Writer, v any) error {
	return json.NewEncoder(w).Encode(v)
}

// buildPushArgv is the only push argv land/push may execute: an exact,
// force-free refspec push of one branch.
func buildPushArgv(remote, branch string, setUpstream bool) []string {
	argv := []string{"-c", "push.followTags=false", "push"}
	if setUpstream {
		argv = append(argv, "--set-upstream")
	}
	argv = append(argv, remote, "refs/heads/"+branch+":refs/heads/"+branch)
	return argv
}

// pushForbiddenArg describes a push argv element that must never be
// executed, with the refusal fragment naming it.
func pushForbiddenArg(arg string) (string, bool) {
	switch arg {
	case "--force", "-f", "--mirror", "--delete", "-d", "--tags",
		"--follow-tags", "--all", "--branches", "--prune":
		return arg, true
	}
	if strings.HasPrefix(arg, "--force") {
		return arg, true
	}
	if strings.HasPrefix(arg, ":") || strings.HasPrefix(arg, "+") {
		return arg, true
	}
	if strings.Contains(arg, "+") {
		return arg, true
	}
	return "", false
}

// validatePushArgv first refuses every dangerous element (force,
// force-with-lease, mirror, deletes, tags, plus/colon refspecs) and
// any refspec that is not the exact expected one, then requires the
// argv to match buildPushArgv element by element.
func validatePushArgv(argv []string, remote, branch string, setUpstream bool) error {
	want := "refs/heads/" + branch + ":refs/heads/" + branch
	for _, arg := range argv {
		if forbidden, bad := pushForbiddenArg(arg); bad {
			return fmt.Errorf("rush worktree push: refusing to push: forbidden argument %q",
				forbidden)
		}
		if strings.HasPrefix(arg, "refs/") && arg != want {
			return fmt.Errorf("rush worktree push: refusing to push: refspec %q is not %q",
				arg, want)
		}
		if strings.Contains(arg, ":") && arg != want {
			return fmt.Errorf("rush worktree push: refusing to push: argument %q contains ':' "+
				"but is not the expected refspec %q", arg, want)
		}
	}
	wantArgv := buildPushArgv(remote, branch, setUpstream)
	if len(argv) != len(wantArgv) || !pushArgvEqual(argv, wantArgv) {
		return fmt.Errorf(
			"rush worktree push: refusing to push: argv differs from the allow-listed shape: got %q, want %q",
			strings.Join(argv, " "), strings.Join(wantArgv, " "))
	}
	return nil
}

// pushArgvEqual compares two argv slices element by element.
func pushArgvEqual(a, b []string) bool {
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// validateDeleteRemoteArgv requires the delete-remote-branch push argv
// to be exactly remote --delete refs/heads/<branch>.
func validateDeleteRemoteArgv(argv []string, remote, branch string) error {
	want := []string{remote, "--delete", "refs/heads/" + branch}
	if len(argv) != len(want) || !pushArgvEqual(argv, want) {
		return fmt.Errorf(
			"rush worktree land: refusing to delete remote branch: argv differs from "+
				"the allow-listed shape: got %q, want %q",
			strings.Join(argv, " "), strings.Join(want, " "))
	}
	for _, arg := range argv {
		if strings.Contains(arg, "+") || arg == "--force" ||
			strings.HasPrefix(arg, "--force") {
			return fmt.Errorf(
				"rush worktree land: refusing to delete remote branch: forbidden argument %q",
				arg)
		}
	}
	return nil
}

// validateDeleteLocalArgv requires the local branch deletion argv to
// be exactly branch -D <branch> with a validated branch name.
func validateDeleteLocalArgv(argv []string, branch string) error {
	if err := validateBranchName(branch); err != nil {
		return err
	}
	want := []string{"branch", "-D", branch}
	if len(argv) != len(want) || !pushArgvEqual(argv, want) {
		return fmt.Errorf(
			"rush worktree land: refusing to delete local branch: argv differs from "+
				"the allow-listed shape: got %q, want %q",
			strings.Join(argv, " "), strings.Join(want, " "))
	}
	for _, arg := range argv {
		if strings.Contains(arg, "+") || arg == "--force" ||
			strings.HasPrefix(arg, "--force") {
			return fmt.Errorf(
				"rush worktree land: refusing to delete local branch: forbidden argument %q",
				arg)
		}
	}
	return nil
}
