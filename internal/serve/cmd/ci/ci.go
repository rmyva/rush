// Package ci implements the `rush ci` command group: rate-limited waiting on
// GitHub Actions check runs through the gh CLI.
package ci

import (
	"github.com/spf13/cobra"
)

// NewCICmd builds the `rush ci` command group.
func NewCICmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "ci",
		Short: "Wait on GitHub Actions checks without burning the shared API rate limit",
		Long: `Wait on GitHub Actions checks without burning the shared API rate limit.

"rush ci wait" waits for every check run on a pull request, a workflow run
or a head SHA. It uses only the gh CLI (no direct API calls from Rush) and
polls at most once per 300 seconds, sending one conditional API request per
poll (a 304 Not Modified response reuses cached state and is not charged to
the rate limit).

This repository's CI workflow is dispatched with workflow_dispatch (not
push or pull_request), so workflow run ids matter: pass the run id, the PR
number or the head SHA.

See "rush ci wait --help" for flags, result values and exit codes.`,
		Example: `  # Wait for all check runs of workflow run 1234
  rush ci wait 1234

  # Wait in another repository and print one JSON result object
  rush ci wait 42592777832 --repo PHPCraftdream/rush --json

  # Tolerate a failing macOS check and rerun not-acquired runs at most twice
  rush ci wait 0123456789abcdef0123456789abcdef01234567 --allow-fail "macos" --rerun-unacquired 2`,
	}
	cmd.AddCommand(NewWaitCmd())
	return cmd
}
