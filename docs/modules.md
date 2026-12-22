# Module Registry

**Status: regenerated 2026-12-06 from the actual tree (lane docsg, task #1).**
Counts in the "src" column are exact **direct-child, non-test `.go` file counts** observed with directory listings of this worktree (not recursive, not touch counts). The former DRAFT's 60-day file-touch counts and `frozen/stable/active/hot` statuses are retired: they were stale after the Sprint 0 package splits and must not be read as source counts. Statuses will be re-derived in a later pass.

Registry layout notes (verified this pass):

- `internal/` currently contains exactly the seven layer directories: `kit`, `store`, `session`, `config`, `agent`, `app`, `serve`.
- **`internal/agent` root intentionally remains 27 direct non-test `.go` files** for the core `*coordinator` / `*sessionAgent` implementation (see the sprint plan — no §10.4 section exists in `docs/plans/` as of this pass).
- **`internal/agent/tools/mcp` was folded in place, not split** (PR #598): the MCP root files remain in the `mcp` package; the existing subpackages `mcpdial`, `textadmission` and `internal/contextlock` predate/spawned separately and are listed as their own rows.
- Rows for grouping directories (0 source files, subpackages only) are kept with `src 0`.
- `public API` is carried over from the DRAFT for rows whose path and role are unchanged; `—` means not re-surveyed this pass (new split packages).

## Registry

| module | src | purpose | public API | layer |
|---|---|---|---|---|
`internal/kit` | 0 | Shared low-level utility library family | aggregates sub-families below | kit
`internal/kit/text` | 0 | Text processing family | aggregates sub-packages below | kit
`internal/kit/text/stringext` | 1 | Small string helpers (truncate, capitalize, base64) | `Truncate`, `TruncateEnd`, `TruncateAt`, `Capitalize`, `NormalizeSpace`, `IsValidBase64` | kit
`internal/kit/text/ansiext` | 1 | ANSI escape handling | `Escape`, `TruncateDisplay` | kit
`internal/kit/text/format` | 1 | UI formatting primitives (spinner) | `NewSpinner`, `Spinner` | kit
`internal/kit/text/diff` | 1 | Unified diff generation | `GenerateDiff` | kit
`internal/kit/text/diffdetect` | 1 | Detect unified-diff content in tool output | `Inspect`, `IsUnifiedDiff`, `Signal` | kit
`internal/kit/text/ktavcodec` | 1 | KTAV lossless config/text codec (JSON <-> KTAV) | `Tree`, `DecodeKtav`, `EncodeKtav`, `ToJSON`, `ParseJSONLossless`, `ConvertJSONToKtav`, `Equivalent` | kit
`internal/kit/fs` | 0 | Filesystem family: globbing, paths, locks, home dir | aggregates sub-packages below | kit
`internal/kit/fs/fsext` | 7 | File utilities, gitignore-aware globbing, atomic writes | `GlobGitignoreAware`, `FastGlobWalker`, `AtomicWriteFile`, `Expand`, `PrettyPath` | kit
`internal/kit/fs/filepathext` | 1 | Path join/abs helpers tolerant of mixed separators | `SmartJoin`, `SmartIsAbs` | kit
`internal/kit/fs/filelock` | 7 | Cross-platform advisory file locks + host probing | `AcquireFileLock`, `TryAcquireFileLock`, `AcquireFileLockContext`, `FileLock`, `ErrLockContended`, `ProbeShared` | kit
`internal/kit/fs/home` | 1 | Home directory resolution and path shortening | `Dir`, `Config`, `Short`, `Long` | kit
`internal/kit/fs/stopcontrol` | 1 | Cooperative stop-signal control primitive | — | kit
`internal/kit/sync` | 0 | Concurrency primitives family | aggregates sub-packages below | kit
`internal/kit/sync/csync` | 6 | Generic concurrent collections (map/slice/queue/value) | `Map`, `Slice`, `LazySlice`, `KeyedQueue`, `Value`, `VersionedMap` + `New*` constructors | kit
`internal/kit/sync/pubsub` | 2 | Generic typed pub/sub broker | `NewBroker`, `Broker`, `Subscriber`, `Payload` | kit
`internal/kit/sync/event` | 4 | App lifecycle/telemetry event bus | `AppExited`, `AppInitialized`, `SessionCreated`, `PromptSent`, `PromptResponded`, `SessionDeleted` etc. | kit
`internal/kit/sys` | 0 | OS/system integration family | aggregates sub-packages below | kit
`internal/kit/sys/machinelock` | 7 | Cross-process single-instance machine lock with idle/progress liveness and per-platform process-tree sampling (Windows counters; Linux procfs `process_proc_linux.go`; macOS/Unix `ps` sampling `process_ps_*.go`, PR #599 split of the old `process_unix.go`) | `Acquire`, `Release`, `RunWithOptions`, `Options`, `ProcessAlive`, `ProcessTreeCPU`, `ProcessTreeCPUSample`, `Record`, `List`, `ForgetProcessTree` | kit
`internal/kit/sys/platform` | 6 | Platform process launching (window hiding, job objects, source-tree guard) | `Command`, `HideConsoleWindow`, `AssignToNewJobObject`, `GuardSourceTreeRun`, `IsInSourceTree` | kit
`internal/kit/sys/procinfo` | 7 | Process liveness probing and kill | `Alive`, `Probe`, `StartToken`, `IsProcessAlive`, `KillProcess` | kit
`internal/kit/sys/proctrack` | 5 | Tracking and tearing down spawned process trees | `TrackProcessTree`, `UntrackProcessTree`, `KillAllTrackedTrees`, `TrackedProcessCount`, `StartProcessUnlessStopping` | kit
`internal/kit/sys/shell` | 4 | Embedded shell execution family, command policy | aggregates sub-packages below | kit
`internal/kit/sys/shell/shellbg` | 6 | Background shell manager and completion holds (`BackgroundShellManager` family; consumer of `machinelock` CPU sampling) | `BackgroundShellManager`, `GetBackgroundShellManager`, `BackgroundExecution` | kit
`internal/kit/sys/shell/shexec` | 7 | Embedded sh interpreter exec handlers, process-group isolation | `ProcessGroupExecHandler`, `CoreUtilsExecHandler`, `UseGoCoreUtils`, `IsolateProcess`, `KillRetainedProcess` | kit
`internal/kit/sys/shell/shpolicy` | 4 | Shell command policy/blocking rules | `ArgumentsBlocker`, `CommandsBlocker`, `BannedCommands`, `CanonicalBlockFuncs`, `ParseCommandCandidates`, `CommandBlocked` | kit
`internal/kit/sys/env` | 1 | Environment variable abstraction | `Env`, `New`, `NewFromMap`, `NewOverlay` | kit
`internal/kit/sys/gitcmd` | 2 | Git child processes of the `rush worktree` commands (hook-env stripping, output capture, exit codes, worktree listing, repository queries) | `Command`, `In`, `Bytes`, `Combined`, `Output`, `ExitCode`, `StripHookEnv`, `WithoutHookEnv`, `ListWorktrees`, `MainCheckoutRoot`, `IsIgnored`, `BranchExists`, `IsAncestor`, `IsDirty` | kit
`internal/kit/sys/dns` | 1 | Android DNS workaround wiring | internal init hook (`android.go`, no exported API) | kit
`internal/kit/diag` | 0 | Diagnostics family: logging, audit, version | aggregates sub-packages below | kit
`internal/kit/diag/log` | 6 | slog-based logging, HTTP logging transport, goroutine dumps | `NewLogger`, `Initialized`, `RecoverPanic`, `NewHTTPClient`, `DumpGoroutines`, `WriteGoroutineDump`, `RetryTransport` | kit
`internal/kit/diag/audit` | 4 | Append-only audit event files | `Write`, `Files`, `Prune`, `SetDirFunc`, `Event` | kit
`internal/kit/diag/version` | 1 | Build version strings | `FullVersion`, `VersionLine` | kit
`internal/kit/dev` | 0 | Developer tooling family (codegen, sync, test guard) | aggregates sub-packages below | kit
`internal/kit/dev/cahgen` | 6 | CAH (catalog/skill asset) code generator pipeline | `Run`, `RefreshBuild`, `CheckCommitted`, `CheckInvariants`, `Acquire`, `Publish`, `Options`, `Dependencies` | kit
`internal/kit/dev/cahsync` | 1 | CAH sync helper (package main utility) | `main` only | kit
`internal/kit/dev/testguard` | 1 | Test isolation guard | `Main`, `Isolate` | kit
`internal/kit/tasktree` | 4 | Task-tree batch execution spec/lab framework | `New`, `API`, `Run`, `REPL`, `Service`, `CheckEnvelope`, `ReadCheckpoint`, `ReadScenario` | kit
`internal/kit/tasktree/lab` | 7 | Scenario/checkpoint codec and runner (lab harness) | `Run`, `REPL`, `Scenario`, `Checkpoint`, `Report`, `ReadCheckpoint`, `WriteCheckpoint` | kit
`internal/kit/tasktree/memory` | 1 | In-memory task-tree store | `NewStore`, `Store` | kit
`internal/kit/tasktree/protocol` | 6 | Task-tree tool protocol types and limits | `API`, `New`, `Backend`, `Invocation`, `ToolResult`, `MaxPayloadBytes`, `MaxPayloadDepth` | kit
`internal/store` | 0 | Persistence layer family | aggregates sub-packages below | store
`internal/store/db` | 27 | SQLite store: sqlc-generated queries and schema | `Queries` (+ `*.sql.go` row/params types), `db` facade | store
`internal/store/db/dbconn` | 4 | DB connection pooling, compaction, integrity | `Connect`, `ConnectRead`, `Release`, `Compact`, `Stats`, `IntegrityCheck`, `CheckpointTruncate` | store
`internal/store/db/dbtest` | 3 | Test helpers for opening store DBs | `Open`, `OpenFK`, `OpenSingle`, `DSN`, `ApplyFinalizationFencingSchema` | store
`internal/store/db/migrater` | 7 | Schema migrations and legacy store import | `OpenDB`, `OpenReadDB`, `ImportLegacyStore`, `LegacyFS`, `ErrLegacyImportFutureVersion` | store
`internal/store/db/sql` | 0 | sqlc source `.sql` queries (embedded, no Go files) | consumed by `db` via sqlc codegen | store
`internal/store/db/storepath` | 1 | Store file path helpers | `ActivePath`, `StoreV1Path`, `DataDirPath` | store
`internal/store/message` | 7 | Message content model and CRUD over the store | `Message`, `MessageRole`, `TextContent`, `ToolCall`, `ContentPart`, `PromptWithTextAttachments`, `Service` | store
`internal/store/history` | 1 | File history service (prompt/file snapshots) | `NewService`, `Service`, `File` | store
`internal/store/filetracker` | 1 | Tracked-file registry service | `NewService`, `Service` | store
`internal/session` | 1 | Session layer root: `session_notice_store.go` plus package tests; state/batch/run/service families live in subpackages below | `NoticeStore` and re-exports of subpackages | session
`internal/session/batch` | 0 | Batch persistence family grouping | aggregates sub-packages below | session
`internal/session/batch/findebt` | 3 | Finalization debt tracking and settle | — | session
`internal/session/batch/finfacts` | 3 | Finalization facts reads (descendants, holds, hosts) | — | session
`internal/session/batch/finholds` | 5 | Finalization holds registry (assembly, seal) | — | session
`internal/session/batch/finterm` | 4 | Terminal batch commit/delivery facts | — | session
`internal/session/batch/sessionbatch` | 7 | Batch store: control, pull, reaction, recovery, stop | — | session
`internal/session/batch/sessionbatchread` | 6 | Read-side batch store queries | — | session
`internal/session/heartbeat` | 5 | Provider heartbeat/usage recording and context plumbing | `Init`, `AddUsage`, `RecordRequest`, `RecordFailure`, `FromContext`, `WithContext`, `DefaultDir` | session
`internal/session/jobbatch` | 6 | Job-batch engine: admission, execution, commit, errors | `Engine`, `NewEngine`, `Executor`, `ControlledExecutor`, `Batch`, `Limits`, `CommitFault` | session
`internal/session/jobbatch/lab` | 5 | Batch lab harness: scenarios, replay, oracle | `LoadScenario`, `ValidateScenario`, `Replay`, `NewOracle`, `JournalFormat` | session
`internal/session/jobbatch/lab/controlled` | 6 | Controlled executor variants for the lab harness | `NewProcessExecutor` and controlled executor types | session
`internal/session/jobbatch/lab/process` | 4 | Process executor for lab scenarios | process-backed scenario executor | session
`internal/session/jobbatch/lab/testdata/process/helper` | 1 | Lab process helper binary (package main) | `main` only | session
`internal/session/proc` | 0 | Session process/lock family grouping | aggregates sub-packages below | session
`internal/session/proc/sessioncgroup` | 5 | Session cgroup assignment/teardown (Linux) | — | session
`internal/session/proc/sessionlock` | 7 | Session host locks: acquire/release, register-race handling, sanitized lock file names | session host lock API | session
`internal/session/run` | 0 | Session run family grouping | aggregates sub-packages below | session
`internal/session/run/sessionrun` | 6 | Run queue and pump (run rows, costs, subtree spend) | run queue store/service API | session
`internal/session/run/sessiontest` | 3 | Run-queue test helpers | test support | session
`internal/session/service` | 6 | Session service facade and lifecycle | `Service` (session), lifecycle and driver APIs | session
`internal/session/service/components` | 0 | Session service components grouping | aggregates below | session
`internal/session/service/components/finqueue` | 5 | Finalization queue (reservation, ingress, pump) | finalization queue API | session
`internal/session/service/components/requirements` | 2 | Session execution requirement assembly | `SessionExecutionRequirement` types | session
`internal/session/service/components/rolecontract` | 1 | Role contract store | `RoleContract` store API | session
`internal/session/service/components/sessguard` | 5 | Session guards (inject/mailbox/lock fencing) | guard API | session
`internal/session/service/components/sesstypes` | 5 | Core session service types | session service types | session
`internal/session/state` | 0 | Session state family grouping | aggregates sub-packages below | session
`internal/session/state/mcpoutput` | 1 | MCP output state | MCP output state API | session
`internal/session/state/sessionfacts` | 2 | Session facts rows | session facts API | session
`internal/session/state/sessionhosts` | 6 | Session host registry and driver facts | host registry API | session
`internal/session/state/sessionnotice` | 4 | Session notice store | notice store API | session
`internal/session/state/sessionwake` | 4 | Wake schedule store and firing | wake schedule API | session
`internal/config` | 4 | Configuration layer root facade: load/init/fingerprints policy over the domain/store/io/model subpackages below | `Config`, `ConfigStore`, `APIRemote` + `Set/Get/ListAPIRemote*` | config
`internal/config/domains` | 0 | Configuration domain family grouping | aggregates sub-packages below | config
`internal/config/domains/apiremote` | 1 | API remote/token domain | `APIRemote` types | config
`internal/config/domains/apitoken` | 2 | API token domain | API token types | config
`internal/config/domains/datadir` | 7 | Data directory resolution, discovery, global-dir isolation | data-dir resolution API (moved from old `internal/config` root helpers) | config
`internal/config/domains/listeners` | 1 | Listener settings domain | listener settings API | config
`internal/config/domains/oauth` | 1 | OAuth device-auth token flows (provider-neutral) | `NewClient`, `ExchangeToken`, `InitiateDeviceAuth`, `PollForToken`, `RefreshTokenFromDisk`, `Headers`, `Token` (moved from the former `config/oauth` package grouping, whose old directory no longer exists — see `docs/package-moves.md`) | config
`internal/config/domains/oauth/codex` | 1 | Codex-specific OAuth endpoints | codex token/device variants of oauth API | config
`internal/config/domains/oauth/copilot` | 5 | Copilot-specific OAuth endpoints | copilot token/device variants of oauth API | config
`internal/config/domains/oauth/hyper` | 1 | Hyper-specific OAuth endpoints | hyper token/device variants of oauth API | config
`internal/config/domains/peak` | 5 | Peak-hours window configuration | peak window API | config
`internal/config/io` | 0 | Configuration IO family grouping | aggregates sub-packages below | config
`internal/config/io/cfgcommit` | 7 | Atomic config commit/rollback and rename primitives | commit API | config
`internal/config/io/cfghooks` | 1 | Config hooks IO | hooks IO API | config
`internal/config/io/docread` | 7 | Doc/directive reading for config | docread API | config
`internal/config/io/fsx/casefold` | 7 | Case-folding filesystem handling | casefold API | config
`internal/config/io/fsx/fileid` | 3 | File identity/fingerprint IO | fileid API | config
`internal/config/io/fsx/fswap` | 6 | File swap/atomic replace IO | fswap API | config
`internal/config/io/slotmigrate` | 6 | Config slot migration | slot migration API | config
`internal/config/io/slots` | 5 | Config slot IO (ktav slots) | slots API | config
`internal/config/model` | 5 | Config model and loading (`config.go` with `resolveReadOnlyTools`, network, resolve) moved here from the old `internal/config` root | config model types and loaders | config
`internal/config/model/envresolve` | 1 | Environment overlay resolution | env resolve API | config
`internal/config/model/merge` | 3 | Config merge/overlay semantics | merge API | config
`internal/config/providers` | 0 | Provider catalog/discovery family grouping (moved from the removed packages formerly at `config/catalog` and `config/discover` paths, see `docs/package-moves.md`) | aggregates sub-packages below | config
`internal/config/providers/catalog` | 2 | Embedded provider/model catalog constants | `LocalCLIProviderID`, `LocalCLIProviderType`, `LocalCLIModel`, `HyperName`, `HyperBaseURL`, `HyperEmbedded` | config
`internal/config/providers/catalogsrc` | 7 | Embedded catalog source data/codegen glue | catalog source API | config
`internal/config/providers/discover` | 5 | Model discovery/enrichment per provider | `DiscoverModels`, `Resolver`, `Enricher`, `RegisterEnricher`, `ApplyModelFacts` | config
`internal/config/providers/provresolve` | 5 | Provider resolution/merge for loaded config | provider resolve API | config
`internal/config/store` | 0 | Configuration persistence family grouping | aggregates sub-packages below | config
`internal/config/store/cfgstore` | 7 | Config store persistence and reload | `ConfigStore` persistence API | config
`internal/config/store/mcpstore` | 7 | MCP admission config store slots | MCP store API | config
`internal/config/store/oauthcred` | 7 | OAuth credential store (disk sync, digests) | oauth credential store API | config
`internal/config/store/oauthjournal` | 6 | OAuth journal (outbox, quarantine, recovery) | oauth journal API | config
`internal/config/store/settings` | 7 | Settings lock/authority store (kdf, migration, exemptions) | settings lock store API | config
`internal/agent` | 27 | Agent core root: `*coordinator` / `*sessionAgent` implementation (intentionally 27 direct non-test files; see the sprint plan — no §10.4 exists), turns, tools wiring, batch roots, finalization | `Agent`, `Coordinator`, `New`, batch/finalization/heartbeat/prompt entry points (many files) | agent
`internal/agent/agentresult` | 7 | Result/error spec compilation for agent outputs | `Spec`, `Compile`, `DecodeSpec`, `Compiled`, `Error`, `Code`, `Diagnostic` | agent
`internal/agent/provider` | 0 | Provider layer grouping | aggregates sub-packages below | agent
`internal/agent/provider/cliprovider` | 1 | Local CLI provider (claude/codex CLIs) as fantasy.Provider — root facade | `New`, `ExternalMCPProxy`, `ExternalMCPTool`, `Available`, `CLISpec`, context keys | agent
`internal/agent/provider/cliprovider/clipmcp` | 4 | CLI provider MCP proxy glue | — | agent
`internal/agent/provider/cliprovider/clipproc` | 2 | CLI provider process acquisition | — | agent
`internal/agent/provider/cliprovider/clipspec` | 6 | CLI specs per provider binary | `CLISpec` variants | agent
`internal/agent/provider/cliprovider/clipstream` | 7 | CLI provider stream parsing | — | agent
`internal/agent/provider/cliprovider/cliptool` | 4 | CLI provider tool shaping | — | agent
`internal/agent/provider/codexprovider` | 7 | Codex responses/WebSocket provider | `New`, `NewWithSource`, `TokenSource`, `WebSocket*` types | agent
`internal/agent/provider/hyper` | 1 | Hyper hosted provider client | `New`, `Option`, `With*`, `ErrNoCredits`, `BaseURL` | agent
`internal/agent/provider/nettransport` | 7 | HTTP/WebSocket transport for providers (`responses_ws*.go`) | `BuildHTTPClient`, `BuildTransport`, `DialResponsesWebSocket`, `ResponsesWSConn`, `ResponsesWSOptions` | agent
`internal/agent/runtime` | 0 | Agent runtime family grouping (exec/policy/batch leaves below) | aggregates sub-packages below | agent
`internal/agent/runtime/batch` | 0 | Agent batch runtime family grouping | aggregates sub-packages below | agent
`internal/agent/runtime/batch/batchadapter` | 5 | Batch adapter: family delivery, scope recovery, agent reaction scope | — | agent
`internal/agent/runtime/batch/batchadapter/delegation` | 5 | Batch delegation depth adapter (depth/context/fetch/queue/tool pinning) | — | agent
`internal/agent/runtime/batch/batchadapter/subagents` | 3 | Batch subagent reaction adapter | — | agent
`internal/agent/runtime/batch/batchcli` | 1 | Batch CLI surface (params/route stamps) | — | agent
`internal/agent/runtime/batch/batchcore` | 6 | Batch core: runtime, stop gates, supervision, model control hash | — | agent
`internal/agent/runtime/batch/batchcore/finalize` | 7 | Batch finalization wait loop and holds providers (`wait_loop.go`, `holds.go` extracted from the deleted root file `internal/agent/finalization_wiring.go` in PR #594, which also extended `execution.go` — partial extraction, not a full move) | `finalize.RunFinalizationWait`, `NewFinalizationBatchRootHoldsProviderFromSource`, `NewFinalizationTrackedProcessHoldsProvider` | agent
`internal/agent/runtime/batch/batchcore/modelcontrol` | 4 | Batch model control (run add, same-call retry) | — | agent
`internal/agent/runtime/batch/batchexec` | 8 | Batch exec: exec argv/shell/generic execution (`batch_exec.go`, moved from agent root) | — | agent
`internal/agent/runtime/batch/batchexec/batchdispatch` | 3 | Batch restricted/role dispatch | — | agent
`internal/agent/runtime/batch/batchexec/childagent` | 6 | Batch child agent exec | — | agent
`internal/agent/runtime/batch/batchexec/childagent/state` | 6 | Batch child agent state machine | — | agent
`internal/agent/runtime/batch/batchflow` | 8 | Batch flow: question resolution, await, timeouts, delivery | — | agent
`internal/agent/runtime/batch/batchinst` | 5 | Batch install: ingress, admission, tools inventory | — | agent
`internal/agent/runtime/batch/batchinst/diskport` | 4 | Batch install disk provider ports | — | agent
`internal/agent/runtime/batch/batchinst/gate` | 3 | Batch install admission gates (construction scope) | — | agent
`internal/agent/runtime/batch/batchinst/installwire` | 5 | Batch install wiring (install bridge, model tools glue) | — | agent
`internal/agent/runtime/batch/batchlife` | 9 | Batch lifecycle: stop, dispose, terminal handoff, detached owners, rehome | — | agent
`internal/agent/runtime/batch/batchmeta` | 6 | Batch metadata: invocation, profile, notices, toolset inventory | — | agent
`internal/agent/runtime/bground` | 6 | Background execution: bg shells, observers, `subagentrun.go` (moved from agent root `subagents_component.go`) | — | agent
`internal/agent/runtime/contract` | 0 | Contract package grouping | groups `agentcall` | agent
`internal/agent/runtime/contract/agentcall` | 7 | Session-call <-> permission/role contract conversion | `SessionAgentCall`, `CallOptions`, `FromSession*`/`ToSession*`, `BuildSessionExecutionRequirement` | agent
`internal/agent/runtime/exec` | 0 | Agent runtime exec family grouping | aggregates sub-packages below | agent
`internal/agent/runtime/exec/drainctl` | 9 | Drain control: attempts, handover, gates, launch verdicts, turn arbiter | — | agent
`internal/agent/runtime/exec/mailbox` | 7 | Session mailbox/inject plumbing | — | agent
`internal/agent/runtime/exec/responsesws` | 4 | Responses WebSocket runtime: public OpenAI WS, coordinator responses-WS wiring/policy, codex WS policy, provider construction (`provider_build.go` from PR #595) | `responsesws.ProviderBuildComponent`, `IsExactoSupported`, `HasRefreshableCredential`, `RegisterCodexVersionPersister` | agent
`internal/agent/runtime/exec/sessionowner` | 2 | Session owner acquisition/release | — | agent
`internal/agent/runtime/exec/sessionprompt` | 4 | Session prompt order/target family resolution | — | agent
`internal/agent/runtime/exec/titlegen` | 3 | Title generation (`generate.go`, moved from agent root `agent_title.go`; templates under `titlegen/templates/`) | — | agent
`internal/agent/runtime/exec/toolset` | 2 | Agent toolset assembly ports | — | agent
`internal/agent/runtime/exec/turnstep` | 10 | Turn step execution incl. `summarize_flow.go` (moved from agent root `agent_compaction.go`) and checkpoint/stall handling | — | agent
`internal/agent/runtime/exec/watchdog` | 5 | Stream watchdog and stall probes | — | agent
`internal/agent/runtime/interrupt` | 6 | Interrupt handling: generation, replacement, idle-detached runs | — | agent
`internal/agent/runtime/modelkit` | 10 | Model/provider kit: provider options and construction helpers, model cache/resolve/build, custom role runtime, retry backoff | provider options/models build/resolve API | agent
`internal/agent/runtime/policy` | 0 | Agent runtime policy family grouping | aggregates sub-packages below | agent
`internal/agent/runtime/policy/agenticfetch` | 1 | Agentic fetch policy | agentic fetch policy API | agent
`internal/agent/runtime/policy/callbeat` | 5 | Heartbeat provider wrapper policy (`callbeat.NewHeartbeatProvider`) | — | agent
`internal/agent/runtime/policy/clibridge` | 2 | CLI tool bridge policy | — | agent
`internal/agent/runtime/policy/promptcache` | 4 | Prompt cache invariants policy | — | agent
`internal/agent/runtime/policy/provauth` | 8 | Provider auth: credential refresh, unauthorized retry, rebuild inputs (`credential_refresh.go` from PR #595) | `provauth.CredentialRefreshComponent`, `ErrUnauthorizedRefreshUnavailable()`, `ErrUnauthorizedRebuildUnavailable()` | agent
`internal/agent/runtime/policy/retrycls` | 1 | Retry classification policy | — | agent
`internal/agent/runtime/policy/supervision` | 2 | Supervision policy (arming/debt floors) | — | agent
`internal/agent/runtime/policy/toolwrap` | 7 | Tool wrap/shaping policy (pinning, logged doors, restricted dispatch) | — | agent
`internal/agent/runtime/policy/usage` | 6 | Usage accounting policy incl. peak-hours request gate | — | agent
`internal/agent/runtime/wakectl` | 8 | Wake control: schedulers, once-wake schedules, wake tools | — | agent
`internal/agent/safety` | 0 | Safety family grouping (guard, limits, notify, permission) | groups sub-packages | agent
`internal/agent/safety/agentguard` | 7 | Command safety screening (banned cmds, git writes, window openers) | `Check`, `CheckAll`, `CheckArgs`, `CheckGitWrites`, `CommandBlockFunc`, `DeniedError` | agent
`internal/agent/safety/limitwords` | 2 | Provider rate-limit/limit-word classification | `Classify`, `Input`, `Class`, `GeminiDetails`, `GroqRetryDelay` | agent
`internal/agent/safety/lockwrap` | 1 | Machine-lock wrapper for agent-side locks (consumer of `internal/kit/sys/machinelock`) | — | agent
`internal/agent/safety/notify` | 1 | Notification payload types for agent notices | `Notification`, `Type` | agent
`internal/agent/safety/permission` | 7 | Permission service: folder scopes, run allowlists, session policy | `Service`, `PermissionRequest`, `FolderScope`, `BuildFolderScope`, `RunAllowlistSpec`, `RestrictedRun*Authorizer` | agent
`internal/agent/prompt` | 5 | System prompt assembly and context loading | `prompt.go` API + re-exports of commands/skills (`LoadCustomCommands`, `DiscoverBuiltin`) | agent
`internal/agent/prompt/commands` | 1 | Custom command and MCP prompt loading | `LoadCustomCommands`, `LoadSkillCommands`, `LoadMCPPrompts`, `GetMCPPrompt`, `CustomCommand` | agent
`internal/agent/prompt/skills` | 4 | Skill discovery, embedding, filtering | `Discover`, `DiscoverWithStates`, `DiscoverBuiltin`, `BuiltinFS`, `Filter`, `Deduplicate`, `Skill` | agent
`internal/agent/tools` | 9 | Agent tool root: fs/edit/bash/fetch constructors, agent control, mcp tool surface (remaining direct files) | `NewAskQuestionTool`, `AgentControl`, tool constructors | agent
`internal/agent/tools/fs` | 9 | Filesystem tools (read/write/edit/glob) | fs tool constructors | agent
`internal/agent/tools/hooks` | 3 | Lifecycle hook runner (external hook scripts) | `NewRunner`, `Runner`, `HookResult`, `BuildPayload`, `HaltExitCode` | agent
`internal/agent/tools/libraryroot` | 2 | Embeddable library root tool wiring | — | agent
`internal/agent/tools/mcp` | 10 | MCP server lifecycle: init, admission, mutation, leasing — **folded in place, not split (PR #598)** | `Initialize`, `InitializeSingle`, `AddServer`, `ReplaceServer`, `EnableServer`, `DisableServer`, `WaitForInit`, `TextAdmission` | agent
`internal/agent/tools/mcp/internal/contextlock` | 1 | MCP internal context lock | — | agent
`internal/agent/tools/mcp/mcpdial` | 3 | MCP dial/transport (stdio process groups, transport pool) | — | agent
`internal/agent/tools/mcp/textadmission` | 1 | MCP text admission helper | `TextAdmission` support types | agent
`internal/agent/tools/regularopen` | 7 | Regular tool-open plumbing (permission-gated tool doors) | — | agent
`internal/agent/tools/toolcore` | 5 | Core tool interface/registry helpers | — | agent
`internal/agent/templates` | 0 | Prompt template assets (`agent_tool.md`; no Go files) | embedded template data | agent
`internal/app` | 10 | Application root: `App`, run entry (`app_run.go`), async CLI loop family (`app_run_async*`), accessors, bridge/lifecycle, reviewer outcome; run/batch/recovery bodies live in apprun/appbatch/apprecovery below | `App`, `New`, `ExecuteRun`, `LoopHost` | app
`internal/app/appbatch` | 8 | Batch runtime owned by the app layer: `BatchRuntime`, install/factory, cutover hosts, maintenance, fault output, finalization wiring (`finalization_wiring.go` from PR #600) | `appbatch.BatchRuntime`, `NewBatchRuntime` | app
`internal/app/apprecovery` | 1 | App-layer recovery of interrupted turns/work | — | app
`internal/app/apprun` | 8 | App run engine: request (`request.go`), run loop (`run_loop.go`), reviewer methods (`reviewer_methods.go`), reconciliation (`reconcile.go`), gates (`gates.go`) — moved from `internal/app` root by PR #597; setup/prepareExecuteRun remains in the root `internal/app/app_run_setup.go` and was NOT moved | `apprun.LoopHost` and run-engine API | app
`internal/app/apprun/review` | 6 | Reviewer pass verdicts and evidence reads | — | app
`internal/app/itest` | 1 | End-to-end integration test suites (test-only package) | `doc.go` + `_test.go` suites only | app
`internal/app/projects` | 1 | Project registry persistence | `List`, `Load`, `Register`, `Save`, `Project`, `ProjectList` | app
`internal/serve` | 0 | Serve layer family: API server, CLI, client, ops | aggregates sub-packages | serve
`internal/serve/client` | 0 | Serve client grouping | re-exports of `apiclient` API | serve
`internal/serve/client/apiclient` | 6 | REST/WS client for the serve API | `Batch`, `BatchNode`, `TaskRequest`, `SessionsOptions`, `BatchTerminalSuccess`, `BatchPollInterval` | serve
`internal/serve/client/proto` | 6 | Wire DTO conversion between client and message store | `Attachment`, `ContentPart`, `MarshalParts`, `UnmarshalParts`, `AttachmentFromMessage`, `MCPEvent` | serve
`internal/serve/cmd` | 0 | CLI command surface grouping (admin/cli/modelctl/run/sessions below) | cobra-style command tree | serve
`internal/serve/cmd/admin` | 0 | Admin command family grouping | aggregates below | serve
`internal/serve/cmd/admin/diag` | 7 | Diagnostics commands | diag commands | serve
`internal/serve/cmd/admin/install` | 4 | Install/deploy commands (self-install paths, locking) | install commands | serve
`internal/serve/cmd/admin/install/targets` | 7 | Install target classification (`ClassifyDeployTarget`, `DeployTargetKind`) | — | serve
`internal/serve/cmd/admin/login` | 4 | Login/auth commands | login commands | serve
`internal/serve/cmd/admin/migrate` | 4 | Store migration commands | migrate commands | serve
`internal/serve/cmd/admin/reports` | 6 | Report commands: `stats.go` renders the usage-statistics report (token usage, costs, activity patterns; embedded HTML/CSS/JS assets under the `stats/` subdir) plus projects, result, roles, stop and system-prompt reports | report commands | serve
`internal/serve/cmd/admin/serverctl/api` | 4 | Server-control API client commands | serverctl api commands | serve
`internal/serve/cmd/admin/serverctl/api/remote` | 3 | Remote management commands | — | serve
`internal/serve/cmd/admin/serverctl/api/runs` | 3 | Runs management commands | — | serve
`internal/serve/cmd/admin/serverctl/api/sessions` | 2 | Sessions management commands | — | serve
`internal/serve/cmd/admin/serverctl/queuecmd` | 5 | Queue control commands | — | serve
`internal/serve/cmd/admin/serverctl/serve` | 2 | Serve start/stop commands | — | serve
`internal/serve/cmd/admin/settings` | 7 | Settings management commands | settings commands | serve
`internal/serve/cmd/cli` | 2 | Interactive CLI loop entry commands | — | serve
`internal/serve/cmd/cli/cmdkit` | 4 | CLI loop kit: `appdb.go` opens the process DB (`connectAppDB`) and bootstraps the data dir (`createDotRushDir` creates the `.rush` dir and writes/updates its `.gitignore` from the embedded legacy/default templates under `gitignore/`); flags/parse/appopen host-loop plumbing | — | serve
`internal/serve/cmd/cli/cmdkit/journal` | 1 | CLI loop journal | — | serve
`internal/serve/cmd/cli/cmdkit/out` | 4 | CLI output rendering | — | serve
`internal/serve/cmd/cli/cmdkit/proc` | 7 | CLI child-process control (sigpipe, deadline) | — | serve
`internal/serve/cmd/cli/cmdtest` | 7 | CLI command test harness | test support | serve
`internal/serve/cmd/cli/clie2etest` | 0 | CLI end-to-end test suites (test-only package; `_test.go` files only) | n/a (test-only) | serve
`internal/serve/cmd/cli/batchclitest` | 0 | Batch-CLI end-to-end test suites (test-only package; `_test.go` files only) | n/a (test-only) | serve
`internal/serve/cmd/modelctl` | 0 | Model management command family grouping | aggregates below | serve
`internal/serve/cmd/modelctl/models` | 1 | Models commands facade | models commands | serve
`internal/serve/cmd/modelctl/models/atoms` | 3 | Model atom operations | — | serve
`internal/serve/cmd/modelctl/models/opts` | 5 | Model options commands | — | serve
`internal/serve/cmd/modelctl/models/use` | 6 | Model use/assignment commands | — | serve
`internal/serve/cmd/modelctl/ping` | 2 | Provider ping commands | — | serve
`internal/serve/cmd/modelctl/providers` | 6 | Provider management commands | providers commands | serve
`internal/serve/cmd/modelctl/providers/peakhours` | 3 | Peak-hours provider commands | — | serve
`internal/serve/cmd/notification` | 5 | Desktop notification backends | `Backend`, `Notification`, `NewNativeBackend`, `NoopBackend` | serve
`internal/serve/cmd/queue` | 1 | Task queue service backed by the store | `NewService`, `NewServiceWithWorkspace`, `Service`, `Task`, `TaskStatus` | serve
`internal/serve/cmd/run` | 5 | `rush run` command family facade | run commands | serve
`internal/serve/cmd/run/finish` | 7 | Run finish handling (envelope, on-finish hooks) | — | serve
`internal/serve/cmd/run/wtree` | 4 | Worktree run commands | — | serve
`internal/serve/cmd/sessions` | 1 | Sessions command family facade | sessions commands | serve
`internal/serve/cmd/sessions/cleanup` | 5 | Sessions cleanup/gc commands | — | serve
`internal/serve/cmd/sessions/live` | 6 | Sessions live-watch commands (locks, why, tail) | — | serve
`internal/serve/cmd/sessions/live/locks` | 7 | Session lock listing/reap (`LockStems`, prune) | — | serve
`internal/serve/cmd/sessions/report/audit` | 7 | Session audit reports | — | serve
`internal/serve/cmd/sessions/report/batch` | 2 | Session batch reports | — | serve
`internal/serve/cmd/sessions/report/cost` | 3 | Session cost reports | — | serve
`internal/serve/cmd/sessions/sesskit` | 7 | Sessions command shared kit | — | serve
`internal/serve/cmd/sessions/state` | 5 | Sessions state/reset commands | — | serve
`internal/serve/cmd/sessions/view` | 5 | Sessions list/view commands | — | serve
`internal/serve/cmd/sessions/view/scan` | 6 | Session list scanning | — | serve
`internal/serve/ops` | 0 | Operational tooling grouping (deploy/verify/update) | re-exports of deploy/update | serve
`internal/serve/ops/deploy` | 1 | Self-deploy/install path resolution and locking | `AcquireDeployLock`, `DeployLockPath`, `DefaultInstallPath` | serve
`internal/serve/ops/deploy/testdata/sleeper` | 1 | Deploy fixture binary (package main) | `main` only | serve
`internal/serve/ops/update` | 1 | Release update checking | `Check`, `Info`, `Release`, `Client`, `Default` | serve
`internal/serve/ops/verify` | 2 | Release gate verification runner | — | serve
`internal/serve/ops/verify/static` | 4 | Static release gate checks | — | serve
`internal/serve/server` | 0 | HTTP API server family grouping | aggregates sub-packages | serve
`internal/serve/server/apiauth` | 6 | API auth chain, rate limiting, redaction | `Chain`, `FingerprintAuth`, `Principal`, `PrincipalFrom`, `NewRateLimiter`, `Redact`, `RecordScope` | serve
`internal/serve/server/hub` | 6 | WS hub: clients, gates, pins | hub API: UI/API WebSocket gate mounted in `internal/serve/server/server/serve.go` (`hub.NewGate`); implementation in `hub/gate.go` (`gate.handleWS`) | serve
`internal/serve/server/listener` | 6 | Listener policies, TLS, token pinning | `ListenerPolicy`, `ValidateListenerSet`, `EffectiveListenerPins`, `ValidateEffectivePins`, TLS helpers | serve
`internal/serve/server/rest` | 0 | REST API family grouping | aggregates below | serve
`internal/serve/server/rest/api` | 7 | REST mux, routes, read/run/event handlers, permissions | `api_*` handlers/mux, `Chain` | serve
`internal/serve/server/rest/apibatch` | 4 | REST batch endpoints | batch API handlers | serve
`internal/serve/server/rest/servertest` | 3 | REST server test harness | test support | serve
`internal/serve/server/server` | 5 | Server assembly: serve loop, bridges, dispatch, events, listener bring-up (`serve.go` with `Server.handleWS`) | `Server`, `NewAuth`, `PrincipalFrom` wiring | serve
`internal/serve/server/server/r15bfixture` | 2 | Test fixture server (r15b) | test fixture binaries | serve
`internal/serve/server/wire` | 5 | Wire protocol payloads for UI/server events | `EventCustomRoles`, `CustomRolesWire`, `PeakHours*Wire` payloads, `protocol.go` constants | serve
`internal/serve/server/wire/finalgate` | 1 | Finalization-gated stream wrappers | `FinalizationGatedStream`, `FinalizationGatedAPIEventStream`, `FinalizationGatedMessageStream`, `FinalizationGatedSessionStream`, `GateFor` | serve
`internal/serve/server/ws` | 0 | WS transport family grouping | aggregates below | serve
`internal/serve/server/ws/wsapi` | 5 | WS API surface | — | serve
`internal/serve/server/ws/wsconfig` | 5 | WS config sync handlers | — | serve
`internal/serve/server/ws/wswork` | 5 | WS work/open-work handlers | — | serve

## Notes

1. **Counts are filesystem counts.** Every `src` number is the direct-child count of non-test `.go` files listed in this worktree (2026-12-06). The DRAFT's parenthesised touch counts (e.g. `hot (4423)`, `active (89)`) were 60-day git-touch figures and are retired; they never equaled source-file counts.
2. **`internal/agent` root size is intentional.** 27 direct non-test `.go` files remain for the core `*coordinator` / `*sessionAgent` implementation (see the sprint plan — no §10.4 section exists in `docs/plans/`).
3. **MCP folding.** `internal/agent/tools/mcp` was folded in place (PR #598, mcpfold): no new sibling packages were created; `mcpdial`, `textadmission`, `internal/contextlock` are the only subpackages and existed independently of that fold.
4. **Former rows dropped** because the packages/dirs no longer exist: `internal/config/catalog`, `internal/config/discover`, `internal/config/oauth{,/,/codex,/copilot,/hyper}` (moved to `internal/config/providers/*` and `internal/config/domains/oauth*` — recorded in `docs/package-moves.md`), `internal/serve/cmd/stats` and `internal/serve/cmd/gitignore` were not "removed asset dirs": the stats command was relocated to `internal/serve/cmd/admin/reports` (`stats.go` with embedded assets under `reports/stats/`), and the gitignore templates are embedded in `internal/serve/cmd/cli/cmdkit` (`appdb.go` embeds `gitignore/old` and `gitignore/default` to bootstrap the `.rush` data dir via `createDotRushDir`), `internal/store/db/dbconn`'s old sibling rows that were split into `internal/session/batch|proc|run|service|state` (old `internal/session` monolith), and the old flat `internal/serve/cmd` / `internal/serve/server` rows now covered by their subpackage rows.
5. Grouping rows with `src 0` are directories that contain only subpackages (or, for `internal/agent/templates` and `internal/store/db/sql`, only non-Go assets).
