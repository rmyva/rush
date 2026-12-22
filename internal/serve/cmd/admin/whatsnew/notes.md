## 0.3.0-alpha.1

- `rush worktree list`, `rush worktree remove <slug>` (`--keep-branch`, `--force`), `rush worktree exec <slug> -- <cmd>`, and the new `rush worktree prune`.
- `rush run --worktree <slug>` with `--base`, `--branch`, `--fetch`, `--isolated-store`; config `options.worktree.default_base`.
- `rush worktree merge <slug> --into <branch>` with `--dry-run`, `--ff`, `--message`, `--keep-conflicts`, `--json`, `--force`.
- `rush run --verify <cmd>` with `--verify-rounds`, `--verify-lock`, `--verify-env`, `--verify-timeout`.
- `rush run --findings-from <session|file>`, `rush result <session|file>` with `--json`, `--review`, `--field`, `--history`, `--reconstruct`, `--check-capture`, and `rush run --fail-on-review`.
- `rush sessions status <id>`, `rush sessions list --all-stores / --store <path>`, `rush sessions inject --status`.
- `rush limits show|set|clear`, `rush run --slot-wait`, `rush run --wait-quota-reset`.
- `rush tokens create|list|show|revoke`, `rush serve --route batch`, `rush api task`, `rush api batch run|show|wait|stop|output|answer`.
- `rush web --allow-cleartext` is required for non-loopback hosts; `rush serve --allow-cleartext`.
- `rush lock run|list`, `rush stop`.
- New agent tool: `delete_files`.
- The lane cycle for the parent: `rush worktree commit`, `sync`, `push`, `pr`, `land` (publishing is off until `options.worktree.publish` is set in the global config), and `rush worktree status|diff|log`.
- `rush wait <session>...`, `rush ci wait <pr|run|sha>`, `rush sessions verify <session>`.
- `rush run --write-scope`, `--write-deny`, `--scope-revert`; `--until-review-pass` with `--max-attempts`; repeatable `--prompt-file` and `--system-prompt-include`; `--out` and `--err`; `--verify-row` and `--verify-wrap`.
- `rush whatsnew`.
- Durable local batches: `"resumable": true` or `rush batch run --questions durable` pauses on a sub-agent's question (exit 6); `rush batch answer` and `rush batch resume` finish it.
- A runaway stream of tool-call arguments is cut and retried once (`exit_reason: "runaway_tool_input"`).
- A batch task may declare `continue_on_error: true`: its ordinary failure no longer stops the sequence or fails the root, and stays visible as `tolerated`.
