// Tests for `rush worktree exec`: the read-only allow-list table and the
// refusal/run/passthrough behavior against real temporary git
// repositories. Each test names the product regression its Revert-check
// catches.
package wtree

import (
	"bytes"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// wtRunExec invokes runWorktreeExec with cwd pointed at mainRoot and
// args as given ("slug", "--", ...), capturing stdout/stderr.
func wtRunExec(t *testing.T, mainRoot string, args ...string) (string, string, error) {
	t.Helper()
	wtRegisterCwdFlag(t, worktreeExecCmd, mainRoot)
	worktreeExecCmd.SetContext(t.Context())
	var stdout, stderr bytes.Buffer
	worktreeExecCmd.SetOut(&stdout)
	worktreeExecCmd.SetErr(&stderr)
	worktreeExecCmd.SetIn(strings.NewReader(""))
	err := runWorktreeExec(worktreeExecCmd, args)
	return stdout.String(), stderr.String(), err
}

func wtFindFile(t *testing.T, root, name string) string {
	t.Helper()
	found := ""
	require.NoError(t, filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.Name() == name {
			found = path
		}
		return nil
	}))
	return found
}

func TestWorktreeExecAllowListIsReadOnly(t *testing.T) {
	// Revert-check: if a mutating entry sneaks into worktreeExecAllow
	// (e.g. git commit, git checkout, git reset, git clean, git branch
	// -D, git stash push, git worktree remove), exec becomes a write
	// primitive into any lane's worktree.
	// Every (program, subcommand) pair in the table must be in this
	// hard-coded read-only set, written out as literals so a mutating
	// addition to the package vars (worktreeExecGitReadSubcommands or
	// worktreeExecSessionsSubcommands) cannot sneak past this test.
	readOnly := map[string]bool{
		"git status": true, "git diff": true, "git log": true,
		"git show": true, "git rev-parse": true, "git ls-files": true,
		"git describe": true, "git cat-file": true,
		"git rev-list": true, "git shortlog": true, "git grep": true,
		"git branch": true, "git stash": true, "git worktree": true,
		"rush result": true, "rush worktree": true,
		"rush sessions status": true, "rush sessions last": true,
		"rush sessions why": true, "rush sessions show": true,
		"rush sessions watch": true, "rush sessions jobs": true,
		"rush sessions list": true,
		"ls":                 true, "dir": true, "cat": true, "type": true,
		"wc": true, "head": true, "tail": true, "find": true,
	}
	mutating := []string{
		"commit", "checkout", "reset", "clean", "push",
		"rm", "add", "apply", "pop", "drop", "-D", "-d", "-m", "-M",
		"remove", "prune", "merge", "rebase", "revert", "cherry-pick",
	}
	seen := map[string]bool{}
	for _, rule := range worktreeExecAllow {
		require.NotEmpty(t, rule.Program)
		require.NotContains(t, rule.Program, "/", "program must be a bare name")
		if len(rule.Subcommands) == 0 {
			require.True(t, readOnly[rule.Program], "viewer %s not in expected read-only set", rule.Program)
			seen[rule.Program] = true
			continue
		}
		for _, sub := range rule.Subcommands {
			key := rule.Program + " " + sub
			if rule.Program == "rush" && slices.Contains(worktreeExecSessionsSubcommands, sub) {
				key = "rush sessions " + sub
			}
			require.True(t, readOnly[key], "allow-list entry %q is not in the expected read-only set", key)
			for _, bad := range mutating {
				require.NotEqual(t, bad, sub, "mutating subcommand %q in allow-list", bad)
			}
			seen[key] = true
		}
	}
	// Required spec entries must all be present.
	for _, key := range []string{
		"git status", "git diff", "git log", "git show", "git rev-parse",
		"git ls-files", "git describe", "git cat-file",
		"git rev-list", "git shortlog", "git grep",
		"git branch", "git stash", "git worktree",
		"rush result", "rush worktree",
		"rush sessions status", "rush sessions last", "rush sessions why",
		"rush sessions show", "rush sessions watch", "rush sessions jobs",
		"rush sessions list",
		"ls", "dir", "cat", "type", "wc", "head", "tail", "find",
	} {
		require.True(t, seen[key], "required allow-list entry %q missing", key)
	}
	// find must ban its mutating flags.
	var findRule *worktreeExecRule
	// Policies for the restricted git subcommands must stay strict.
	branchPolicies := map[string]worktreeExecSubPolicy{}
	for i := range worktreeExecAllow {
		r := &worktreeExecAllow[i]
		switch r.Program {
		case "find":
			findRule = r
		case "git":
			for _, sub := range r.Subcommands {
				if sub == "branch" || sub == "stash" || sub == "worktree" {
					branchPolicies[sub] = r.Policy
				}
			}
		}
	}
	require.NotNil(t, findRule)
	for _, bad := range []string{"-exec", "-execdir", "-delete", "-ok", "-okdir"} {
		require.Contains(t, findRule.ForbiddenFlags, bad)
	}
	require.Equal(t, wtExecBranchList, branchPolicies["branch"],
		"git branch row must keep the branchList policy")
	require.Equal(t, wtExecSubListOnly, branchPolicies["stash"],
		"git stash row must keep the subListOnly policy")
	require.Equal(t, wtExecSubListOnly, branchPolicies["worktree"],
		"git worktree row must keep the subListOnly policy")
}

func TestWorktreeExecAcceptsEveryTableEntry(t *testing.T) {
	// Revert-check: worktreeExecValidate used to aggregate a program's
	// allow-list rows incorrectly (it looked only at the FIRST row per
	// program), which REFUSED every multi-row entry: `git branch`,
	// `git stash list`, `git worktree list`, `rush sessions <sub>` and
	// `rush worktree list` all failed. Reverting to a single-row lookup
	// fails exactly those canonical invocations below.
	for _, rule := range worktreeExecAllow {
		if len(rule.Subcommands) == 0 {
			// Viewer row: the bare program is the canonical invocation.
			argv := []string{rule.Program}
			prog, args, err := worktreeExecValidate(argv)
			require.NoError(t, err, "viewer %s must be accepted", rule.Program)
			require.Equal(t, argv[0], prog)
			require.Equal(t, argv[1:], args)
			continue
		}
		for _, sub := range rule.Subcommands {
			variants := [][]string{{rule.Program, sub}}
			if rule.Policy == wtExecBranchList {
				variants = append(variants, []string{rule.Program, sub, "--list"})
			}
			if rule.Policy == wtExecSubListOnly {
				// list-only rows require the explicit "list" token.
				variants = [][]string{{rule.Program, sub, "list"}}
			}
			for _, argv := range variants {
				prog, args, err := worktreeExecValidate(argv)
				require.NoError(t, err, "table entry %v must be accepted", argv)
				require.Equal(t, argv[0], prog)
				want := argv[1:]
				if rule.Program == "git" && slices.Contains(worktreeExecGitNoExternal, sub) {
					want = []string{sub, "--no-ext-diff", "--no-textconv"}
				}
				require.Equal(t, want, args)
			}
		}
	}
	// Plain grep options still pass validation: -O/-O<cmd> is the only
	// git grep flag refused, ordinary search flags are read-only.
	prog, args, err := worktreeExecValidate([]string{"git", "grep", "-n", "pattern"})
	require.NoError(t, err)
	require.Equal(t, "git", prog)
	require.Equal(t, []string{"grep", "-n", "pattern"}, args)
}

func TestWorktreeExecUnknownSlug(t *testing.T) {
	// Revert-check: if slug resolution silently accepts an unknown slug,
	// exec could run a command in the wrong directory.
	main := makeWorktreeTestRepo(t)
	wtAddWorktree(t, main, "task-a")
	_, _, err := wtRunExec(t, main, "nope", "--", "git", "status")
	require.Error(t, err)
	require.Contains(t, err.Error(), "nope")
	require.Contains(t, err.Error(), "task-a")

	// And with no worktrees at all the error says so.
	bare := makeWorktreeTestRepo(t)
	_, _, err2 := wtRunExec(t, bare, "nope", "--", "git", "status")
	require.Error(t, err2)
	require.Contains(t, err2.Error(), "nope")
	require.Contains(t, err2.Error(), "no rush-managed worktrees exist under")
}

func TestWorktreeExecRunsInWorktreeAndPassesThrough(t *testing.T) {
	// Revert-check: if exec ran in the caller's directory instead of the
	// worktree (no c.Dir), rev-parse would print the main branch, not
	// the lane's branch; if the exit code stopped passing through,
	// orchestrators could no longer see child failures.
	main := makeWorktreeTestRepo(t)
	wt := wtAddWorktree(t, main, "task-a")

	stdout, _, err := wtRunExec(t, main, "task-a", "--", "git", "rev-parse", "--abbrev-ref", "HEAD")
	require.NoError(t, err)
	require.Equal(t, "task-a", strings.TrimSpace(stdout))

	// Byte-for-byte passthrough of a failing git invocation.
	ref := platform.Command(t.Context(), "git", "rev-parse", "--verify", "refs/heads/does-not-exist")
	ref.Dir = wt
	var refOut, refErr bytes.Buffer
	ref.Stdout, ref.Stderr = &refOut, &refErr
	refErrRun := ref.Run()
	require.Error(t, refErrRun)
	refCode := refErrRun.(*exec.ExitError).ExitCode()
	require.Positive(t, refCode)

	stdout2, stderr2, err2 := wtRunExec(t, main, "task-a", "--", "git",
		"rev-parse", "--verify", "refs/heads/does-not-exist")
	var exitErr *WorktreeExecExitError
	require.ErrorAs(t, err2, &exitErr)
	require.Equal(t, refCode, exitErr.Code)
	require.Equal(t, refOut.String(), stdout2)
	require.Equal(t, refErr.String(), stderr2)

	// Every allow-listed shape of the table must actually run against
	// the real worktree: a row-aggregation regression in
	// worktreeExecValidate (only the first row per program consulted)
	// refuses exactly these.
	for _, argv := range [][]string{
		{"git", "branch", "--list"},
		{"git", "stash", "list"},
		{"git", "worktree", "list"},
		{"git", "status", "--porcelain"},
		{"git", "log", "--oneline", "-1"},
		{"git", "ls-files"},
	} {
		out3, _, err3 := wtRunExec(t, main, append([]string{"task-a", "--"}, argv...)...)
		require.NoError(t, err3, "exec %v must succeed", argv)
		switch argv[1] {
		case "branch":
			require.Contains(t, out3, "task-a")
		case "stash":
			require.Empty(t, out3)
		case "worktree":
			require.Contains(t, out3, "task-a")
		case "log", "ls-files":
			require.NotEmpty(t, strings.TrimSpace(out3))
		}
	}
}

func TestWorktreeExecRefusesDangerousCommands(t *testing.T) {
	// Revert-check: weakening any allow-list check (path-qualified
	// programs, leading git options, branch -D, find -delete/-exec,
	// off-list programs) turns exec into arbitrary code execution in
	// the worktree; the sentinel assertions prove nothing ran.
	main := makeWorktreeTestRepo(t)
	wt := wtAddWorktree(t, main, "task-a")
	require.NoError(t, os.WriteFile(filepath.Join(wt, "sentinel.txt"), []byte("keep"), 0o644))
	headBefore := wtTestGitRun(t, wt, "rev-parse", "HEAD")
	statusBefore := wtTestGitRun(t, wt, "status", "--porcelain")

	absGit := "git"
	if p, err := exec.LookPath("git"); err == nil {
		absGit = p
	}
	cases := [][]string{
		{"git", "commit", "-m", "x"},
		{"git", "checkout", "-b", "x"},
		{"git", "reset", "--hard"},
		{"git", "clean", "-fd"},
		{"git", "branch", "-D", "main"},
		{"git", "stash"},
		{"git", "stash", "push"},
		{"git", "worktree", "remove", wt},
		{"git", "-c", "core.pager=cat", "status"},
		{"git", "--exec-path"},
		{"git", "-C", filepath.Join(main, "worktrees"), "status"},
		{"git", "--git-dir", filepath.Join(wt, ".git"), "status"},
		{"git", "--work-tree", wt, "status"},
		{"git", "diff", "--output=" + filepath.Join(wt, "out.patch")},
		{"git", "stash", "list", "--output=" + filepath.Join(wt, "out.patch")},
		{"git", "grep", "-Orm", "x"},
		{"find", ".", "-delete"},
		{"find", ".", "-name", "x", "-exec", "echo", "{}", ";"},
		{"find", ".", "-ok", "rm", "{}", ";"},
		{"rm", "sentinel.txt"},
		{"sh", "-c", "touch pwned.txt"},
		{"git", "branch", "-d", "task-a"},
		{absGit, "status"},
		{"./git", "status"},
		{"../git", "status"},
	}
	if runtime.GOOS == "windows" {
		cases = append(cases, []string{"cmd", "/c", "del sentinel.txt"})
	}
	for _, argv := range cases {
		argv := argv
		t.Run(strings.Join(argv, " "), func(t *testing.T) {
			full := append([]string{"task-a", "--"}, argv...)
			_, _, err := wtRunExec(t, main, full...)
			require.Error(t, err)
			var refused *WorktreeExecRefusedError
			require.ErrorAs(t, err, &refused)
			require.Equal(t, 126, refused.ExitCode())
			require.Contains(t, err.Error(), "allow-list")
			require.Contains(t, err.Error(), refused.Program)
			// Nothing ran: sentinel intact, no pwned/out.patch file,
			// HEAD and status unchanged.
			require.FileExists(t, filepath.Join(wt, "sentinel.txt"))
			require.Empty(t, wtFindFile(t, wt, "pwned.txt"))
			require.Empty(t, wtFindFile(t, wt, "out.patch"))
			require.Equal(t, headBefore, wtTestGitRun(t, wt, "rev-parse", "HEAD"))
			require.Equal(t, statusBefore, wtTestGitRun(t, wt, "status", "--porcelain"))
		})
	}
}

func TestWorktreeExecNoShellInterpretation(t *testing.T) {
	// Revert-check: routing the args through a shell (sh -c / cmd /c)
	// would make `;`, `&&`, `|`, `$(...)` live and create pwned.txt.
	main := makeWorktreeTestRepo(t)
	wt := wtAddWorktree(t, main, "task-a")
	stdout, stderr, err := wtRunExec(t, main, "task-a", "--", "git",
		"rev-parse", "--verify", "HEAD;touch pwned.txt", "&&", "touch",
		"pwned.txt", "|", "echo", "$(touch pwned.txt)")
	require.Error(t, err)
	require.Empty(t, wtFindFile(t, wt, "pwned.txt"), "shell interpreted the arguments")
	require.NotRegexp(t, `(?m)^[0-9a-f]{40}$`, strings.TrimSpace(stdout))
	require.Contains(t, stderr, "fatal:")
}

func TestWorktreeExecHelp(t *testing.T) {
	// Revert-check: the help text is the only user-facing
	// documentation of the allow-list and of the 126/127 exit codes;
	// dropping the Long text or the registration hides the safety
	// contract (and breaks the root command tree golden).
	root := NewWorktreeCmd()
	var execCmd *cobra.Command
	for _, sub := range root.Commands() {
		if sub.Name() == "exec" {
			execCmd = sub
		}
	}
	require.NotNil(t, execCmd, "exec subcommand not registered")
	var buf bytes.Buffer
	execCmd.SetOut(&buf)
	require.NoError(t, execCmd.Help())
	help := buf.String()
	for _, want := range []string{
		"git", "branch", "stash", "worktree", "find", "-delete",
		"rush", "sessions", "shell", "126", "127", "allow-list",
	} {
		require.Contains(t, help, want, "help text must mention %q", want)
	}

	// `runWorktreeExec` with args ["--help"] prints help and succeeds.
	var helpBuf bytes.Buffer
	wtRegisterCwdFlag(t, worktreeExecCmd, ".")
	worktreeExecCmd.SetContext(t.Context())
	worktreeExecCmd.SetOut(&helpBuf)
	worktreeExecCmd.SetErr(&helpBuf)
	require.NoError(t, runWorktreeExec(worktreeExecCmd, []string{"--help"}))
	require.Contains(t, helpBuf.String(), "allow-list")
}

func TestWorktreeExecKeepsExternalProgramsOff(t *testing.T) {
	// Revert-check: without the forced --no-ext-diff/--no-textconv a
	// lane repository's diff.external / textconv config makes `git diff`,
	// `git log -p` and `git show` start an arbitrary program; accepting
	// --ext-diff/--textconv/--filters or `git blame` undoes the same
	// guarantee from the argument side.
	for _, sub := range []string{"diff", "log", "show"} {
		prog, args, err := worktreeExecValidate([]string{"git", sub, "-p", "HEAD"})
		require.NoError(t, err, sub)
		require.Equal(t, "git", prog)
		require.Equal(t, []string{sub, "--no-ext-diff", "--no-textconv", "-p", "HEAD"}, args,
			"the forced flags must sit right after the subcommand, before user arguments")
	}
	// Other read subcommands are passed through untouched.
	_, args, err := worktreeExecValidate([]string{"git", "status", "--short"})
	require.NoError(t, err)
	require.Equal(t, []string{"status", "--short"}, args)

	for _, argv := range [][]string{
		{"git", "diff", "--ext-diff"},
		{"git", "log", "-p", "--textconv"},
		{"git", "show", "--textconv=x"},
		{"git", "cat-file", "--filters", "HEAD:a"},
		{"git", "cat-file", "--textconv", "HEAD:a"},
		{"git", "blame", "a.txt"},
	} {
		_, _, err := worktreeExecValidate(argv)
		var refused *WorktreeExecRefusedError
		require.ErrorAs(t, err, &refused, "%v must be refused", argv)
	}
}
