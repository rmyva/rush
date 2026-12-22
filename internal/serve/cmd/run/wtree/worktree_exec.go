// `rush worktree exec <slug> -- <command> [args...]`: run a
// read-only allow-listed command with its working directory set to a
// rush-managed worktree, so an orchestrator can inspect what a lane did
// without leaving its own directory. No shell is involved: the arguments
// are passed to the program verbatim, never interpreted (`;`, `|`, `&&`,
// `$(...)` are inert data). Anything not on the allow-list is refused
// BEFORE any process is started, with a typed error and exit code 126.
package wtree

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/PHPCraftdream/rush/internal/kit/sys/gitcmd"
	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	"github.com/spf13/cobra"
)

// worktreeExecSubPolicy constrains the arguments AFTER an allowed
// subcommand. any = pass everything through (minus per-rule forbidden
// flags); branchList = git branch's read-only shapes only;
// subListOnly = the token after the subcommand must be exactly "list".
type worktreeExecSubPolicy int

const (
	wtExecAnyArgs worktreeExecSubPolicy = iota
	wtExecBranchList
	wtExecSubListOnly
)

// worktreeExecRule is one row of the allow-list table. Program is a bare
// name (path-qualified programs are always refused). Subcommands empty
// means the program itself is allowed with any args (viewers). Forbidden
// flags are refused as exact tokens anywhere in the tail (find's
// -exec/-delete family); git read subcommands additionally refuse
// --output[=...] so nothing can be written to disk.
type worktreeExecRule struct {
	Program        string
	Subcommands    []string
	Policy         worktreeExecSubPolicy
	ForbiddenFlags []string
}

var worktreeExecGitReadSubcommands = []string{
	"status", "diff", "log", "show", "rev-parse", "ls-files",
	"describe", "cat-file", "rev-list", "shortlog", "grep",
}

// worktreeExecGitNoExternal are the git subcommands that may start a
// config-driven external program (diff.external, diff.<driver>.command,
// textconv). They always run with --no-ext-diff --no-textconv, and the
// opposite flags are refused, so a lane's repository config cannot turn a
// read into program execution.
var worktreeExecGitNoExternal = []string{"diff", "log", "show"}

var worktreeExecSessionsSubcommands = []string{
	"status", "last", "why", "show", "watch", "jobs", "list",
}

// worktreeExecAllow is THE table: every runnable (program, subcommand)
// pair, one row each. It is read-only by construction and asserted so by
// TestWorktreeExecAllowListIsReadOnly.
var worktreeExecAllow = []worktreeExecRule{
	{
		Program: "git", Subcommands: worktreeExecGitReadSubcommands, Policy: wtExecAnyArgs,
		ForbiddenFlags: []string{
			"--output", "-O", "--open-files-in-pager",
			"--ext-diff", "--textconv", "--filters",
		},
	},
	{
		Program: "git", Subcommands: []string{"branch"}, Policy: wtExecBranchList,
		ForbiddenFlags: []string{"--output"},
	},
	{
		Program: "git", Subcommands: []string{"stash"}, Policy: wtExecSubListOnly,
		ForbiddenFlags: []string{"--output"},
	},
	{
		Program: "git", Subcommands: []string{"worktree"}, Policy: wtExecSubListOnly,
		ForbiddenFlags: []string{"--output"},
	},
	{Program: "rush", Subcommands: []string{"result"}, Policy: wtExecAnyArgs},
	{Program: "rush", Subcommands: worktreeExecSessionsSubcommands, Policy: wtExecAnyArgs},
	{Program: "rush", Subcommands: []string{"worktree"}, Policy: wtExecSubListOnly},
	{Program: "ls"},
	{Program: "dir"},
	{Program: "cat"},
	{Program: "type"},
	{Program: "wc"},
	{Program: "head"},
	{Program: "tail"},
	{Program: "find", ForbiddenFlags: []string{
		"-exec", "-execdir", "-delete", "-ok", "-okdir",
	}},
}

// WorktreeExecRefusedError is returned when the requested (program,
// args) vector is not on the allow-list. NOTHING was run. The process
// exits 126 (see the --help Long text).
type WorktreeExecRefusedError struct {
	Program string
	Arg     string
	Reason  string
}

func (e *WorktreeExecRefusedError) Error() string {
	msg := "rush worktree exec: refused program " + e.Program
	if e.Arg != "" {
		msg += " with argument " + e.Arg
	}
	if e.Reason != "" {
		msg += ": " + e.Reason
	}
	return msg + "; only the allow-list may run: " + worktreeExecAllowListText()
}

// ExitCode makes the CLI runner exit 126 for a refusal ("nothing was run").
func (e *WorktreeExecRefusedError) ExitCode() int { return 126 }

// WorktreeExecExitError wraps a child's non-zero exit (or a start
// failure, code 127). Stdout/stderr already streamed through unchanged,
// so the CLI error handler must stay silent for this error.
type WorktreeExecExitError struct {
	Code int
}

func (e *WorktreeExecExitError) Error() string {
	return fmt.Sprintf("command exited with status %d", e.Code)
}

func (e *WorktreeExecExitError) ExitCode() int { return e.Code }

// worktreeExecAllowListText renders the allow-list for refusal messages.
func worktreeExecAllowListText() string {
	return "git (" + strings.Join(worktreeExecGitReadSubcommands, ", ") +
		"), git branch (no args, --list or -l only), git stash list, " +
		"git worktree list, rush (result; sessions " +
		strings.Join(worktreeExecSessionsSubcommands, "/") +
		"; worktree list), and the viewers ls, dir, cat, type, wc, " +
		"head, tail, find (find without -exec/-execdir/-delete/-ok/-okdir)"
}

var worktreeExecCmd = &cobra.Command{
	Use:                "exec <slug> -- <command> [args...]",
	Short:              "Run a read-only allow-listed command inside a worktree",
	Args:               cobra.ArbitraryArgs,
	RunE:               runWorktreeExec,
	DisableFlagParsing: true,
	Long: "Run a command with its working directory set to the " +
		"rush-managed worktree <slug> (the same resolution every other " +
		"`rush worktree` subcommand uses), so an orchestrator can read " +
		"what a lane did without leaving its own directory.\n\n" +

		"No shell: the arguments are passed to the program verbatim. " +
		"Shell metacharacters (`;`, `|`, `&&`, `$(...)`) are inert data " +
		"and are never interpreted.\n\n" +

		"Read-only allow-list (everything else is refused before anything " +
		"runs):\n" +
		"  git " + strings.Join(worktreeExecGitReadSubcommands, ", ") + "\n" +
		"  git branch (with no argument, or --list/-l plus non-flag patterns)\n" +
		"  git stash list; git worktree list\n" +
		"  rush result; rush sessions status|last|why|show|watch|jobs|list; rush worktree list\n" +
		"  ls, dir, cat, type, wc, head, tail\n" +
		"  find without -exec, -execdir, -delete, -ok, -okdir\n\n" +

		"Path-qualified programs (/bin/git, ./git, C:/...) are refused; " +
		"only the bare names above may run. Git options BEFORE the " +
		"subcommand are refused (`git -C elsewhere status`, " +
		"--git-dir, --work-tree, -c, --exec-path, --no-pager, ...): the " +
		"first argument after git must be one of the read-only " +
		"subcommands. `git diff/log/show --output[=file]` is refused too " +
		"(it would write a patch file to disk), as is `git grep " +
		"-O<cmd>/--open-files-in-pager` (it would run a pager program). " +
		"`git diff/log/show` always run with --no-ext-diff --no-textconv, " +
		"and --ext-diff/--textconv/--filters are refused, so a repository's " +
		"own config cannot start an external program.\n\n" +

		"Exit codes: the child's own exit code is passed through; 126 " +
		"means the command was refused by the allow-list (nothing was " +
		"run); 127 means the program could not be started.",
	Example: `  rush worktree exec task-a -- git status
  rush worktree exec task-a -- git log --oneline -5
  rush worktree exec task-a -- git rev-parse --abbrev-ref HEAD`,
}

// runWorktreeExec implements `rush worktree exec <slug> -- <command> ...`.
func runWorktreeExec(cmd *cobra.Command, args []string) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		return cmd.Help()
	}
	slug := args[0]
	if err := ValidateWorktreeSlug(slug); err != nil {
		return err
	}
	if len(args) < 2 {
		return fmt.Errorf("usage: rush worktree exec <slug> -- <command> [args...]")
	}
	tail := args[1:]
	// Strip ONE leading "--" (pflag does not remove it when flag
	// parsing is disabled).
	if tail[0] == "--" {
		tail = tail[1:]
		if len(tail) == 0 {
			return fmt.Errorf("usage: rush worktree exec <slug> -- <command> [args...]")
		}
	}

	program, childArgs, refErr := worktreeExecValidate(tail)
	if refErr != nil {
		return refErr
	}

	ctx := cmd.Context()
	// ResolveCwd chdirs the process when a --cwd flag is set; restore
	// it afterwards so the process never keeps the worktree (or main
	// checkout) as its working directory.
	prevWd, err := os.Getwd()
	if err != nil {
		return fmt.Errorf("failed to get current working directory: %w", err)
	}
	startDir, err := cmdkit.ResolveCwd(cmd)
	if err != nil {
		return err
	}
	defer func() { _ = os.Chdir(prevWd) }()
	mainRoot, err := MainCheckoutRoot(ctx, startDir)
	if err != nil {
		return err
	}
	wtPath, err := worktreeExecResolveSlug(ctx, mainRoot, slug)
	if err != nil {
		return err
	}

	c := platform.Command(ctx, program, childArgs...)
	c.Dir = wtPath
	c.Stdout = cmd.OutOrStdout()
	c.Stderr = cmd.ErrOrStderr()
	c.Stdin = cmd.InOrStdin()
	if worktreeExecNormalizeProgram(program) == "git" {
		gitcmd.StripHookEnv(c)
	}
	if err := c.Run(); err != nil {
		var exitErr *os.PathError
		if errors.As(err, &exitErr) {
			fmt.Fprintf(cmd.ErrOrStderr(), "rush worktree exec: cannot start %s: %v\n",
				program, err)
			return &WorktreeExecExitError{Code: 127}
		}
		code, ok := gitcmd.ExitCode(err)
		if !ok {
			fmt.Fprintf(cmd.ErrOrStderr(), "rush worktree exec: cannot start %s: %v\n",
				program, err)
			return &WorktreeExecExitError{Code: 127}
		}
		if code <= 0 {
			code = 1
		}
		return &WorktreeExecExitError{Code: code}
	}
	return nil
}

// worktreeExecResolveSlug resolves slug among the rush-managed worktrees
// of the repository rooted at mainRoot; the error names the slug and
// every known slug.
func worktreeExecResolveSlug(ctx context.Context, mainRoot, slug string) (string, error) {
	entries, err := ListGitWorktrees(ctx, mainRoot)
	if err != nil {
		return "", err
	}
	var known []string
	var path string
	for _, e := range entries {
		if s, ok := worktreeSlugOf(mainRoot, e.Path); ok {
			known = append(known, s)
			if s == slug {
				path = e.Path
			}
		}
	}
	if path == "" {
		if len(known) == 0 {
			return "", fmt.Errorf("unknown worktree slug %q; no rush-managed "+
				"worktrees exist under %s", slug,
				filepath.Join(mainRoot, WorktreeDirName))
		}
		return "", fmt.Errorf("unknown worktree slug %q; known rush-managed "+
			"worktrees: %s", slug, strings.Join(known, ", "))
	}
	return path, nil
}

// worktreeExecNormalizeProgram lowercases and strips a trailing .exe on
// Windows, so lookup matches how the OS would find the binary.
func worktreeExecNormalizeProgram(name string) string {
	n := strings.ToLower(name)
	if runtime.GOOS == "windows" {
		n = strings.TrimSuffix(n, ".exe")
	}
	return n
}

// worktreeExecValidate checks (program, args) against the allow-list and
// returns the program name to run plus its argument vector. It returns a
// *WorktreeExecRefusedError before any process is started when anything
// is off-list. REVERT-CHECK for the -C refusal: the single rule below —
// the first argument after git must be a bare subcommand word — is what
// refuses EVERY git global option before the subcommand, including
// `-C`, `--git-dir`, `--work-tree`, `-c` (config override), `--exec-path`
// and `--no-pager`; do not "simplify" it away.
func worktreeExecValidate(argv []string) (string, []string, error) {
	rawProgram := argv[0]
	if strings.ContainsAny(rawProgram, `/\:`) {
		return "", nil, &WorktreeExecRefusedError{
			Program: rawProgram,
			Reason: "path-qualified programs are refused; only the bare " +
				"allow-listed names may run",
		}
	}
	program := worktreeExecNormalizeProgram(rawProgram)
	rows, ok := worktreeExecRowsFor(program)
	if !ok {
		return "", nil, &WorktreeExecRefusedError{
			Program: rawProgram,
			Reason:  "not on the allow-list",
		}
	}
	// A program may have several rows (e.g. git's read subcommands,
	// branch, stash, worktree; rush's result, sessions, worktree).
	// Aggregate them: a row with empty Subcommands marks the program as
	// a viewer (any args pass through, minus the merged forbidden
	// flags); otherwise the first argument must be one of the union of
	// all rows' subcommands, and the matching row's policy applies.
	viewer := false
	allSubs := make([]string, 0, 16)
	for i := range rows {
		if len(rows[i].Subcommands) == 0 {
			viewer = true
		}
		allSubs = append(allSubs, rows[i].Subcommands...)
	}
	rest := argv[1:]
	if viewer {
		// Viewers: any args pass through, except the forbidden flags
		// merged from all of the program's rows.
		for i := range rows {
			if err := worktreeExecCheckForbiddenFlags(&rows[i], program, rest); err != nil {
				return "", nil, err
			}
		}
		return rawProgram, rest, nil
	}
	if len(rest) == 0 {
		return "", nil, &WorktreeExecRefusedError{
			Program: rawProgram,
			Reason: fmt.Sprintf("a subcommand is required (one of: %s)",
				strings.Join(allSubs, ", ")),
		}
	}
	sub := rest[0]
	if strings.HasPrefix(sub, "-") {
		// Refuses every option before the subcommand (-C, --git-dir,
		// --work-tree, -c, --exec-path, --no-pager, ...): such options
		// change what git reads or writes.
		return "", nil, &WorktreeExecRefusedError{
			Program: rawProgram, Arg: sub,
			Reason: "options before the subcommand are refused",
		}
	}
	var subRow *worktreeExecRule
	for i := range rows {
		if worktreeExecContains(rows[i].Subcommands, sub) {
			subRow = &rows[i]
		}
	}
	if subRow == nil {
		return "", nil, &WorktreeExecRefusedError{
			Program: rawProgram, Arg: sub,
			Reason: fmt.Sprintf("subcommand not on the allow-list (one of: %s)",
				strings.Join(allSubs, ", ")),
		}
	}
	tail := rest[1:]
	// Every matched row can carry forbidden flags (--output for the git
	// rows, -O/--open-files-in-pager for grep): check the tail once here,
	// before the per-policy shape checks.
	if err := worktreeExecCheckForbiddenFlags(subRow, program, tail); err != nil {
		return "", nil, err
	}
	switch subRow.Policy {
	case wtExecAnyArgs:
		// Anything else passes through (forbidden flags already checked).
	case wtExecBranchList:
		// git branch: no args, or --list/-l followed only by non-flag
		// patterns. -d/-D/-m/-M/--delete/... start with '-' and so are
		// refused here.
		if len(tail) == 0 {
			// `git branch` with no argument lists — allowed.
		} else if tail[0] == "--list" || tail[0] == "-l" {
			for _, a := range tail[1:] {
				if strings.HasPrefix(a, "-") {
					return "", nil, &WorktreeExecRefusedError{
						Program: rawProgram,
						Arg:     a, Reason: "branch list patterns must not be flags",
					}
				}
			}
		} else {
			return "", nil, &WorktreeExecRefusedError{
				Program: rawProgram,
				Arg:     tail[0], Reason: "git branch allows only --list/-l (or no argument)",
			}
		}
	case wtExecSubListOnly:
		// git stash / git worktree / rush worktree: the token after the
		// subcommand must be exactly "list"; after it, pass through
		// (list mode only reads).
		if len(tail) == 0 || tail[0] != "list" {
			got := "(none)"
			if len(tail) > 0 {
				got = tail[0]
			}
			return "", nil, &WorktreeExecRefusedError{
				Program: rawProgram,
				Arg:     got, Reason: "only the list subcommand is allowed here",
			}
		}
	}
	if program == "git" && worktreeExecContains(worktreeExecGitNoExternal, sub) {
		forced := append([]string{sub, "--no-ext-diff", "--no-textconv"}, tail...)
		return rawProgram, forced, nil
	}
	return rawProgram, rest, nil
}

// worktreeExecRowsFor collects ALL allow-list rows for a normalized
// program (a program may have several rows: git has the read
// subcommands, branch, stash and worktree; rush has result, sessions
// and worktree).
func worktreeExecRowsFor(program string) ([]worktreeExecRule, bool) {
	var rows []worktreeExecRule
	for _, r := range worktreeExecAllow {
		if r.Program == program {
			rows = append(rows, r)
		}
	}
	return rows, len(rows) > 0
}

func worktreeExecContains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// worktreeExecCheckForbiddenFlags refuses the rule's forbidden flags as
// exact tokens anywhere in the tail (plus a `-flag=...` spelling).
func worktreeExecCheckForbiddenFlags(rule *worktreeExecRule, program string, args []string) error {
	for _, arg := range args {
		for _, bad := range rule.ForbiddenFlags {
			// A bare short flag like "-O" must also match its attached
			// spelling ("-Orm"): no allowed git read subcommand has any
			// other option starting with "-O", so the prefix is safe.
			if bad == "-O" {
				if arg == "-O" || strings.HasPrefix(arg, "-O") {
					return &WorktreeExecRefusedError{
						Program: program, Arg: arg,
						Reason: fmt.Sprintf("the flag %s is forbidden here", bad),
					}
				}
				continue
			}
			if arg == bad || strings.HasPrefix(arg, bad+"=") {
				return &WorktreeExecRefusedError{
					Program: program, Arg: arg,
					Reason: fmt.Sprintf("the flag %s is forbidden here", bad),
				}
			}
		}
	}
	return nil
}
