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
