// Orchestration of one `rush worktree sync` run: ref resolution,
// refusals, the merge itself, conflict strategy application, post
// commands, hooks, and report emission (text and --json).
package wtsync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/sys/gitcmd"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/run/wthooks"
	"github.com/spf13/cobra"
)

// syncUsageLine is the usage error printed when the arguments are wrong.
const syncUsageLine = "usage: rush worktree sync <slug> [--from <ref>] [--fetch] " +
	"[--strategy <glob>=<strategy>]... [--keep-conflicts] [--force] [--json]"

// SyncReport is the full result of one sync attempt; its JSON form is
// the --json contract.
type SyncReport struct {
	Slug        string         `json:"slug"`
	LaneBranch  string         `json:"lane_branch"`
	From        string         `json:"from"`
	Result      string         `json:"result"` // merged|up_to_date|conflict
	MergeCommit string         `json:"merge_commit"`
	Files       []SyncFile     `json:"files"`
	Conflicts   []SyncConflict `json:"conflicts"`
}

// SyncConflictError is returned when a real conflicted merge was aborted.
// The lane worktree is restored; the CLI exits 66.
type SyncConflictError struct {
	Slug      string
	Branch    string
	From      string
	Conflicts []SyncConflict
}

// Error renders the aborted-conflict message with the conflicted paths.
func (e *SyncConflictError) Error() string {
	paths := make([]string, 0, len(e.Conflicts))
	for _, c := range e.Conflicts {
		paths = append(paths, c.Path)
	}
	return fmt.Sprintf("sync of worktree %s with %s conflicted in %s; the merge was "+
		"aborted and worktree %s is restored", e.Slug, e.From, e.Branch, e.Slug) +
		" (" + strings.Join(paths, ", ") + ")"
}

// ExitCode is the dedicated conflict exit code shared with
// `rush worktree merge`.
func (e *SyncConflictError) ExitCode() int {
	return SyncConflictExitCode
}

// syncMergeParams carries everything the merge phase needs after the
// refusals and ref resolution are done.
type syncMergeParams struct {
	slug          string
	branch        string
	from          string
	lanePath      string
	rules         []SyncRule
	hooks         []wthooks.Hook
	keepConflicts bool
	asJSON        bool
}

// LiveProbe reports a session that is running in the worktree right now (empty
// sessionID when none) and the command that stops it; wtree supplies it.
type LiveProbe func(ctx context.Context, wtPath, mainRoot string) (sessionID, killCommand string, err error)

// runWorktreeSync implements `rush worktree sync <slug>`.
func runWorktreeSync(cmd *cobra.Command, args []string, probe LiveProbe) error {
	ctx := cmd.Context()
	if len(args) != 1 {
		return errors.New(syncUsageLine)
	}
	slug := args[0]
	if err := ValidateWorktreeSlug(slug); err != nil {
		return err
	}
	from, _ := cmd.Flags().GetString("from")
	fromChanged := cmd.Flags().Changed("from")
	fetch, _ := cmd.Flags().GetBool("fetch")
	strategyValues, _ := cmd.Flags().GetStringArray("strategy")
	keepConflicts, _ := cmd.Flags().GetBool("keep-conflicts")
	force, _ := cmd.Flags().GetBool("force")
	asJSON, _ := cmd.Flags().GetBool("json")

	flagRules, err := parseStrategyFlags(strategyValues)
	if err != nil {
		return err
	}

	prevWd, err := os.Getwd()
	if err != nil {
		return fmt.Errorf("failed to get current working directory: %w", err)
	}
	startDir, err := cmdkit.ResolveCwd(cmd)
	if err != nil {
		return err
	}
	defer func() { _ = os.Chdir(prevWd) }()

	mainRoot, err := gitcmd.MainCheckoutRoot(ctx, startDir)
	if err != nil {
		return err
	}
	entries, err := gitcmd.ListWorktrees(ctx, mainRoot)
	if err != nil {
		return err
	}
	plan, err := planSyncWorktree(entries, mainRoot, slug)
	if err != nil {
		return err
	}
	if plan.Branch == "" {
		return fmt.Errorf("worktree %s is detached; it has no branch to sync", slug)
	}
	fileRules, err := loadSyncRules(mainRoot)
	if err != nil {
		return err
	}
	rules := append(append([]SyncRule{}, flagRules...), fileRules...)

	wo, err := config.ResolveWorktreeOptions(mainRoot, syncDataDirFlag(cmd))
	if err != nil {
		return err
	}
	hooks := make([]wthooks.Hook, 0, len(wo.AfterSync))
	for _, h := range wo.AfterSync {
		hooks = append(hooks, wthooks.Hook{Cmd: h.Cmd, Paths: h.Paths})
	}

	// Every refusal below happens BEFORE any mutation or fetch. The
	// merge-in-progress check comes first: during a conflicted merge
	// the lane reports unmerged entries, so the dirty refusal would
	// otherwise shadow the merge-in-progress refusal.
	merging, err := mergeInProgress(ctx, plan.Path)
	if err != nil {
		return err
	}
	if merging {
		return fmt.Errorf("worktree %s has a merge in progress in %s; finish it "+
			"or run `git merge --abort` first", slug, plan.Path)
	}
	dirty, err := gitcmd.IsDirty(ctx, plan.Path)
	if err != nil {
		return err
	}
	if dirty {
		return fmt.Errorf("worktree %s has uncommitted or untracked changes; "+
			"commit or clean them before syncing", slug)
	}
	if !force {
		sessionID, killCommand, err := probe(ctx, plan.Path, mainRoot)
		if err != nil {
			return fmt.Errorf("could not probe live sessions for worktree %s: %w",
				slug, err)
		}
		if sessionID != "" {
			return fmt.Errorf("worktree %s has a live run: session %s holds a "+
				"session lock; stop it first (`%s`) or pass --force",
				slug, sessionID, killCommand)
		}
	}

	// Resolve the from ref.
	cameFromOption := false
	if fromChanged {
		from = strings.TrimSpace(from)
		if from == "" {
			return fmt.Errorf("--from must not be empty")
		}
	} else if base := strings.TrimSpace(wo.DefaultBase); base != "" {
		from = base
		cameFromOption = true
	} else {
		if _, err := gitcmd.In(ctx, mainRoot, "rev-parse", "--verify", "--quiet",
			"origin/main^{commit}"); err != nil {
			return fmt.Errorf("no --from given, options.worktree.default_base is " +
				"unset, and origin/main does not exist; pass --from <ref> or set " +
				"options.worktree.default_base")
		}
		from = "origin/main"
	}

	if fetch {
		if remote, ref, ok := splitRemoteRef(ctx, mainRoot, from); ok {
			if err := fetchRemoteRef(ctx, mainRoot, remote, ref); err != nil {
				return err
			}
		}
	}
	if err := verifyRef(ctx, plan.Path, from); err != nil {
		if cameFromOption {
			return fmt.Errorf("options.worktree.default_base: ref %q does not "+
				"resolve to a commit in this repository; pass --from with a valid "+
				"ref or update/remove the option", from)
		}
		return fmt.Errorf("--from ref %q does not resolve to a commit in this repository", from)
	}

	// Up to date: nothing to merge, nothing runs at all.
	anc, err := gitcmd.IsAncestor(ctx, plan.Path, from, "HEAD")
	if err != nil {
		return err
	}
	if anc {
		emitSyncReport(cmd, SyncReport{
			Slug:        slug,
			LaneBranch:  plan.Branch,
			From:        from,
			Result:      "up_to_date",
			MergeCommit: "",
			Files:       []SyncFile{},
			Conflicts:   []SyncConflict{},
		}, asJSON)
		return nil
	}

	return runSyncMerge(cmd, ctx, syncMergeParams{
		slug:          slug,
		branch:        plan.Branch,
		from:          from,
		lanePath:      plan.Path,
		rules:         rules,
		hooks:         hooks,
		keepConflicts: keepConflicts,
		asJSON:        asJSON,
	})
}

// runSyncMerge performs the real merge, applies conflict strategies when
// the merge conflicts, and finishes as merged or conflicted.
func runSyncMerge(cmd *cobra.Command, ctx context.Context, params syncMergeParams) error {
	pre, err := gitcmd.In(ctx, params.lanePath, "rev-parse", "HEAD")
	if err != nil {
		return err
	}
	_, mergeErr := gitcmd.Combined(ctx, params.lanePath, "merge", "--no-edit", params.from)
	if mergeErr == nil {
		return finishSyncMerged(cmd, ctx, params, pre)
	}
	code, ok := gitcmd.ExitCode(mergeErr)
	if !ok || code != 1 {
		// A genuine git failure (not a conflict exit).
		return undoMerge(ctx, params, mergeErr)
	}
	conflicts, err := syncConflictsFromStatus(ctx, params.lanePath)
	if err != nil {
		return undoMerge(ctx, params, err)
	}
	if len(conflicts) == 0 {
		// Exit 1 without unmerged entries is not a resolvable conflict.
		return undoMerge(ctx, params, mergeErr)
	}

	resolvedByRule := make([][]string, len(params.rules))
	var unresolved []SyncConflict
	for _, c := range conflicts {
		idx := matchRuleIndex(params.rules, c.Path)
		if idx < 0 {
			unresolved = append(unresolved, c)
			continue
		}
		ok, err := resolveConflictWithRule(ctx, params.lanePath, params.rules[idx],
			c.Path, cmd.ErrOrStderr())
		if err != nil {
			return undoMerge(ctx, params, fmt.Errorf("could not resolve %s with strategy %s: %w",
				c.Path, params.rules[idx].Strategy, err))
		}
		if !ok {
			unresolved = append(unresolved, c)
			continue
		}
		resolvedByRule[idx] = append(resolvedByRule[idx], c.Path)
	}
	if len(unresolved) > 0 {
		return handleSyncConflict(cmd, ctx, params, unresolved)
	}

	// Every conflict was resolved by a strategy: finalize the merge.
	if _, err := gitcmd.In(ctx, params.lanePath, "commit", "--no-edit"); err != nil {
		return undoMerge(ctx, params, fmt.Errorf("could not finalize the resolved merge commit in %s: %w",
			params.lanePath, err))
	}
	for i, rule := range params.rules {
		paths := resolvedByRule[i]
		if len(paths) == 0 {
			continue
		}
		if strings.TrimSpace(rule.Post) == "" {
			continue
		}
		if err := runRulePost(ctx, params.lanePath, rule, cmd.ErrOrStderr()); err != nil {
			return fmt.Errorf("merge committed in %s, but %w", params.lanePath, err)
		}
		if err := stageGitPaths(ctx, params.lanePath, paths); err != nil {
			return fmt.Errorf("merge committed in %s, but %w", params.lanePath, err)
		}
	}
	return finishSyncMerged(cmd, ctx, params, pre)
}

// undoMerge restores the lane after a failure in the middle of the merge. The
// caller's context may be the reason (Ctrl-C), so the abort does not use it.
func undoMerge(ctx context.Context, params syncMergeParams, cause error) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	merging, err := mergeInProgress(ctx, params.lanePath)
	if err == nil && !merging {
		return cause
	}
	if err == nil {
		_, err = gitcmd.In(ctx, params.lanePath, "merge", "--abort")
	}
	if err != nil {
		return fmt.Errorf("%w; the merge could not be undone, run git merge --abort in %s: %w", cause, params.lanePath, err)
	}
	return fmt.Errorf("%w; the merge was aborted and the worktree is restored", cause)
}

// finishSyncMerged runs after_sync hooks, commits any staged changes (into the
// merge commit when there is one), and emits the merged report.
func finishSyncMerged(
	cmd *cobra.Command, ctx context.Context, params syncMergeParams, pre string,
) error {
	if len(params.hooks) > 0 {
		// Both streams go to stderr so the --json stdout stays clean.
		if err := wthooks.Run(ctx, params.lanePath, wthooks.ConfigKeyAfterSync,
			params.hooks, cmd.ErrOrStderr(), cmd.ErrOrStderr()); err != nil {
			return fmt.Errorf("merge committed in %s, but %w", params.lanePath, err)
		}
	}
	staged, err := hasStagedChanges(ctx, params.lanePath)
	if err != nil {
		return err
	}
	if staged {
		// After a fast-forward HEAD is the base's own commit: never rewrite it.
		args := []string{"commit", "-m", "chore: update files after sync"}
		merge, err := isMergeCommit(ctx, params.lanePath)
		if err != nil {
			return err
		}
		if merge {
			args = []string{"commit", "--amend", "--no-edit"}
		}
		if _, err := gitcmd.In(ctx, params.lanePath, args...); err != nil {
			return fmt.Errorf("could not commit staged hook/post changes in "+
				"%s: %w", params.lanePath, err)
		}
	}
	head, err := gitcmd.In(ctx, params.lanePath, "rev-parse", "HEAD")
	if err != nil {
		return err
	}
	emitSyncReport(cmd, SyncReport{
		Slug:        params.slug,
		LaneBranch:  params.branch,
		From:        params.from,
		Result:      "merged",
		MergeCommit: head,
		Files:       syncNameStatus(ctx, params.lanePath, pre, head),
		Conflicts:   []SyncConflict{},
	}, params.asJSON)
	return nil
}

// handleSyncConflict either leaves the conflicted merge in place
// (--keep-conflicts, exit 0) or aborts it (exit 66).
func handleSyncConflict(
	cmd *cobra.Command, ctx context.Context, params syncMergeParams, unresolved []SyncConflict,
) error {
	if params.keepConflicts {
		emitSyncReport(cmd, SyncReport{
			Slug:        params.slug,
			LaneBranch:  params.branch,
			From:        params.from,
			Result:      "conflict",
			MergeCommit: "",
			Files:       []SyncFile{},
			Conflicts:   unresolved,
		}, params.asJSON)
		if params.asJSON {
			fmt.Fprintf(cmd.ErrOrStderr(),
				"conflicted sync of %s with %s left in place in %s; undo with: "+
					"git merge --abort (run in %s)\n",
				params.from, params.branch, params.lanePath, params.lanePath)
			return nil
		}
		out := cmd.OutOrStdout()
		fmt.Fprintf(out, "conflicted sync of %s into %s left in place in %s\n",
			params.from, params.branch, params.lanePath)
		for _, c := range unresolved {
			fmt.Fprintf(out, "  %-14s %s\n", c.Kind, c.Path)
		}
		fmt.Fprintf(out, "resolve the conflicts and commit, or undo with: "+
			"git merge --abort (run in %s)\n", params.lanePath)
		return nil
	}

	if _, abortErr := gitcmd.In(ctx, params.lanePath, "merge", "--abort"); abortErr != nil {
		return fmt.Errorf("sync conflicted and `git merge --abort` failed: %w "+
			"(the conflict in %s is still in place)", abortErr, params.lanePath)
	}
	emitSyncReport(cmd, SyncReport{
		Slug:        params.slug,
		LaneBranch:  params.branch,
		From:        params.from,
		Result:      "conflict",
		MergeCommit: "",
		Files:       []SyncFile{},
		Conflicts:   unresolved,
	}, params.asJSON)
	if !params.asJSON {
		out := cmd.OutOrStdout()
		fmt.Fprintf(out, "merge of %s into %s conflicted; the merge was aborted "+
			"and worktree %s is restored\n", params.from, params.branch, params.slug)
		for _, c := range unresolved {
			fmt.Fprintf(out, "  %-14s %s\n", c.Kind, c.Path)
		}
	}
	return &SyncConflictError{
		Slug:      params.slug,
		Branch:    params.branch,
		From:      params.from,
		Conflicts: unresolved,
	}
}

// emitSyncReport prints the sync report: exactly one JSON document on
// stdout with --json, or human-readable text otherwise.
func emitSyncReport(cmd *cobra.Command, report SyncReport, asJSON bool) {
	if report.Files == nil {
		report.Files = []SyncFile{}
	}
	if report.Conflicts == nil {
		report.Conflicts = []SyncConflict{}
	}
	if asJSON {
		enc, err := json.Marshal(report)
		if err != nil {
			fmt.Fprintf(cmd.ErrOrStderr(), "could not encode sync report: %v\n", err)
			return
		}
		fmt.Fprintln(cmd.OutOrStdout(), string(enc))
		return
	}
	out := cmd.OutOrStdout()
	switch report.Result {
	case "up_to_date":
		fmt.Fprintf(out, "up to date: %s is already contained in %s\n",
			report.From, report.LaneBranch)
	case "merged":
		fmt.Fprintf(out, "merged %s into %s\n", report.From, report.LaneBranch)
		fmt.Fprintf(out, "  merge commit  %s\n", report.MergeCommit)
		fmt.Fprintf(out, "  files changed %d\n", len(report.Files))
		for _, f := range report.Files {
			fmt.Fprintf(out, "  %-3s %s\n", f.Status, f.Path)
		}
	case "conflict":
		// The conflict text is printed by the callers (headline, per-
		// path lines, undo hint); emitting it here would duplicate it.
	}
}
