// The `rush worktree sync` cobra command: definition, flags and help.
package wtsync

import (
	"sync"

	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

var syncCmd = &cobra.Command{
	Use:   "sync <slug>",
	Short: "Sync a rush-managed worktree with its base ref",
	Args:  cobra.MaximumNArgs(1),
	Long: "Sync the rush-managed worktree <mainRoot>/worktrees/<slug> with its " +
		"base ref by running a real `git merge --no-edit <from>` inside the lane " +
		"worktree. Rush never rebases, never resets, never pushes, and never " +
		"touches any other worktree. --force is for the live session lock only " +
		"and is never passed to git.\n\n" +

		"Usage: rush worktree sync <slug> [--from <ref>] [--fetch] " +
		"[--strategy <glob>=<strategy>]... [--keep-conflicts] [--force] [--json]\n\n" +

		"--from resolution: an explicit --from wins; otherwise " +
		"options.worktree.default_base when set; otherwise origin/main when that " +
		"ref resolves to a commit locally; otherwise the command refuses naming " +
		"options.worktree.default_base. A configured default_base or --from that " +
		"does not resolve to a commit refuses (the default_base error names " +
		"options.worktree.default_base). --fetch fetches the remote of the " +
		"resolved ref first using exactly `git fetch --no-tags <remote> <ref>` " +
		"(only when the ref is <remote>/<ref> or refs/remotes/<remote>/<ref> and " +
		"<remote> is a configured remote; tags are never fetched); a fetch " +
		"failure refuses before merging.\n\n" +

		"Refusals (every refusal changes nothing): invalid or unknown worktree " +
		"slug, detached lane worktree, uncommitted or untracked changes in the " +
		"lane, a merge already in progress (MERGE_HEAD present), a live session " +
		"lock held on the lane unless --force, invalid strategy flag, malformed " +
		".rush/sync.toml, invalid config, fetch failure, unresolvable ref.\n\n" +

		"Outcomes:\n" +
		"  merged      the merge commit and files changed are printed; exit 0.\n" +
		"  up_to_date  the base is already contained in the lane branch; nothing " +
		"changes; hooks and post commands do not run; exit 0.\n" +
		"  conflict    by default the merge is aborted so the lane worktree and " +
		"index are restored byte-identical, conflicted files are listed with " +
		"their kind (content / add-add / delete-modify / rename), and the " +
		"process exits 66, the same dedicated conflict code as `rush worktree " +
		"merge`. With --keep-conflicts the conflicted merge is left in place, " +
		"the exact `git merge --abort` undo hint is printed with the lane " +
		"directory, and the process exits 0; any files a strategy did resolve " +
		"stay resolved and staged.\n\n" +

		"Conflict resolution rule: a conflict counts as resolved only when ALL " +
		"conflicted files have a matching strategy that resolved them; otherwise " +
		"the whole merge is treated as a conflict (abort, or keep in place with " +
		"--keep-conflicts), and no post command or hook runs.\n\n" +

		"Conflict strategies are matched against the conflicted path (git " +
		"/-separated) with doublestar globs (** supported). Precedence: " +
		"--strategy flags first in command-line order, then .rush/sync.toml " +
		"rules in file order; the FIRST matching rule wins. " +
		"--strategy <glob>=cmd is refused because a flag cannot supply a command.\n" +
		"  theirs        take the base (incoming) side, git stage 3.\n" +
		"  ours          keep the lane side, git stage 2.\n" +
		"  union-lines   take the lane side's lines first, then the base side's " +
		"lines, preserving order and dropping duplicate lines (exact match, " +
		"including blank lines; output newline-terminated). A file one side " +
		"deleted stays a conflict for both union strategies.\n" +
		"  union-blocks  treat blank-line separated blocks as units, lane blocks " +
		"first then base blocks, dropping duplicate blocks (exact match; blocks " +
		"joined by one blank line, newline-terminated).\n" +
		"  manual        never auto-resolves (the file stays a conflict).\n" +
		"  cmd           run the configured argv command `<cmd...> <base-file> " +
		"<ours-file> <theirs-file> <out-file>` in the lane directory with NO " +
		"shell (missing index stages are passed as empty files); exit 0 with a " +
		"readable out-file resolves the file from <out-file>, any non-zero " +
		"exit, start failure, or missing out-file leaves it a conflict. The cmd " +
		"command comes ONLY from .rush/sync.toml, never from a flag.\n\n" +

		".rush/sync.toml: a file in the MAIN checkout root at .rush/sync.toml " +
		"(not the lane worktree). A strict TOML subset: [[rule]] tables only, in " +
		"evaluation order, keys glob (string, required), strategy (string, " +
		"required: theirs, ours, union-lines, union-blocks, manual, cmd), cmd " +
		"(array of strings, required for and only valid with strategy = \"cmd\"; " +
		"argv prefix), post (optional string, any strategy). `#` comments, " +
		"double-quoted basic strings with \\\\ \\\" \\n \\t \\r escapes or " +
		"single-quoted literal strings. Unknown tables/keys, missing required " +
		"keys, duplicate keys, unterminated strings and bad arrays refuse the " +
		"sync before any merge.\n\n" +

		"Worked example of .rush/sync.toml:\n" +
		"  # Regenerate after taking the incoming Cargo.lock.\n" +
		"  [[rule]]\n" +
		"  glob = \"**/Cargo.lock\"\n" +
		"  strategy = \"theirs\"\n" +
		"  post = \"cargo generate-lockfile\"\n\n" +
		"  # Generated TypeScript files always follow the base.\n" +
		"  [[rule]]\n" +
		"  glob = \"**/*.gen.ts\"\n" +
		"  strategy = \"theirs\"\n" +
		"  post = \"npm run regenerate\"\n\n" +
		"  # A line registry merged by a custom no-shell argv driver.\n" +
		"  [[rule]]\n" +
		"  glob = \"assets/lines.registry\"\n" +
		"  strategy = \"cmd\"\n" +
		"  cmd = [\"./tools/merge-registry\", \"--mode\", \"lines\"]\n" +
		"  post = \"./tools/validate-registry\"\n\n" +
		"  # JSON policy files always need a human.\n" +
		"  [[rule]]\n" +
		"  glob = \"**/*.json\"\n" +
		"  strategy = \"manual\"\n\n" +

		"post: runs ONCE after a successful merge, in the lane directory via the " +
		"embedded shell, for each rule that resolved at least one conflicted " +
		"file in this merge (in rule order); after the post command succeeds the " +
		"paths that rule resolved are staged with `git add -A -- <path>` and any " +
		"staged changes are amended into the merge commit " +
		"(`git commit --amend --no-edit`). A failing post command fails the " +
		"command (exit 1) with the merge commit already in place.\n\n" +

		"Hooks config: options.worktree.after_sync and options.worktree." +
		"before_commit, each a list of { \"cmd\": [\"prog\", \"arg\", ...], " +
		"\"paths\": [\"lane/relative/path\", ...] } entries in the " +
		"global/project/workspace config layers. cmd is an argv list run " +
		"directly in the lane directory with NO shell (never a shell string); " +
		"paths are staged after the command with `git add` (never -f; missing " +
		"paths and paths matched by .gitignore are skipped).\n" +
		"Example:\n" +
		"  {\n" +
		"    \"options\": {\n" +
		"      \"worktree\": {\n" +
		"        \"after_sync\": [\n" +
		"          { \"cmd\": [\"cargo\", \"generate-lockfile\"], \"paths\": [\"Cargo.lock\"] }\n" +
		"        ],\n" +
		"        \"before_commit\": [\n" +
		"          { \"cmd\": [\"npm\", \"run\", \"lint\"], \"paths\": [\"package-lock.json\"] }\n" +
		"        ]\n" +
		"      }\n" +
		"    }\n" +
		"  }\n" +
		"after_sync is run by this command only after a real successful merge " +
		"(clean or fully auto-resolved) and never on up_to_date, conflict, or " +
		"refusal; its staged changes are amended into the merge commit, or " +
		"committed separately when the merge was a fast-forward. " +
		"before_commit is declared, validated (errors name the key, e.g. " +
		"options.worktree.after_sync[0].cmd or options.worktree.after_sync[0]." +
		"paths[0]) and documented here, and is run by `rush worktree commit`, " +
		"not by this command.\n\n" +

		"--json: stdout carries exactly ONE JSON document with fields slug, " +
		"lane_branch, from, result (merged | up_to_date | conflict), " +
		"merge_commit (empty unless merged), files ([{path,status}]), conflicts " +
		"([{path,kind}]); prose hints and hook/post/driver output go to stderr.\n\n" +

		"Exit codes: 0 merged, up to date, or a conflict left in place with " +
		"--keep-conflicts; 66 a conflicted merge that was aborted; 1 every " +
		"refusal or error.",
	Example: `  rush worktree sync task-a
  rush worktree sync task-a --from origin/main --fetch
  rush worktree sync task-a --strategy '**/Cargo.lock=theirs' --json`,
}

var syncCmdOnce sync.Once

// NewSyncCmd returns a fresh deep copy of the sync command with its flags
// registered exactly once.
func NewSyncCmd(probe LiveProbe) *cobra.Command {
	syncCmdOnce.Do(func() {
		syncCmd.RunE = func(cmd *cobra.Command, args []string) error { return runWorktreeSync(cmd, args, probe) }
		f := syncCmd.Flags()
		f.String("from", "", "Base ref to merge into the lane worktree "+
			"(default: options.worktree.default_base, else origin/main if it "+
			"resolves locally, else refused naming the option)")
		f.Bool("fetch", false, "Fetch the remote of the resolved ref first "+
			"with `git fetch --no-tags <remote> <ref>` (only <remote>/<ref> or "+
			"refs/remotes/<remote>/<ref> where <remote> is a configured remote); "+
			"a fetch failure refuses")
		f.StringArray("strategy", nil, "Per-path conflict strategy: "+
			"--strategy <glob>=<strategy>, repeatable (theirs, ours, "+
			"union-lines, union-blocks, manual; cmd is only available from "+
			".rush/sync.toml). Flags win over file rules; first matching rule wins")
		f.Bool("keep-conflicts", false, "On unresolved conflicts leave the "+
			"merge in place in the lane worktree, print the `git merge --abort` "+
			"undo hint, and exit 0 instead of aborting with exit 66")
		f.Bool("force", false, "Bypass only the live session lock refusal; "+
			"never passes --force to git and never discards changes")
		f.Bool("json", false, "Print the sync result as exactly one JSON "+
			"document on stdout (prose, post commands and hook output go to stderr)")
	})
	return cmdkit.DeepFreshCmd(syncCmd)
}

// syncDataDirFlag reads the shared --data-dir flag (own or inherited) so
// config resolution uses the same data directory as the enclosing app.
func syncDataDirFlag(cmd *cobra.Command) string {
	for _, flags := range []*pflag.FlagSet{cmd.Flags(), cmd.InheritedFlags()} {
		if flags == nil {
			continue
		}
		if f := flags.Lookup("data-dir"); f != nil {
			return f.Value.String()
		}
	}
	return ""
}
