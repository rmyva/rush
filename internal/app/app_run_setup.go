package app

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/sessionprompt"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/app/apprun"
	"github.com/PHPCraftdream/rush/internal/app/apprun/review"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/text/format"
	core "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/charmbracelet/x/term"
	"github.com/google/uuid"
)

// prepareAdmittedRun performs ExecuteRun's admission-time session writes
// (#1101): clear a stale one-shot cancel request, persist the budget so
// `sessions show` / `sessions locks` can display "cost vs limit", and clear
// ended_reason since the session is being (re)started. Best effort, like the
// pre-admission writes it replaced; runs on a context detached from the
// turn's so a cancelled run cannot silently drop the bookkeeping.
func prepareAdmittedRun(env RunEnv, ctx context.Context, sessionID string, overrides RunOverrides) {
	actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := env.Sessions().ClearCancelRequest(actx, sessionID); err != nil {
		slog.Warn("Failed to clear cancel request flag", "session_id", sessionID, "err", err)
	}
	if err := env.Sessions().SetBudget(actx, sessionID, overrides.MaxCost, overrides.MaxTokens, int64(overrides.Timeout.Seconds())); err != nil {
		slog.Warn("Failed to persist budget", "session_id", sessionID, "err", err)
	}
	if err := env.Sessions().SetEndedReason(actx, sessionID, ""); err != nil {
		slog.Warn("Failed to clear ended_reason", "session_id", sessionID, "err", err)
	}
}

// runExecSetup bundles the values ExecuteRun's request-to-config setup
// computes and everything after it reads. Every field here is written
// exactly once, inside prepareExecuteRun, and never reassigned afterward
// -- verified by grep across the rest of ExecuteRun before this split, so
// bundling them into a struct returned once changes nothing about when or
// how each value is produced. Split out of app_run.go's ExecuteRun when
// the 1000-line-per-function limit landed; ExecuteRun itself was 1197
// lines, of which this setup was ~300.
type runExecSetup struct {
	stdout, stderr io.Writer
	credsRunner    credentialsRunner

	smartOverride, fastOverride *agent.ModelOverride
	modelOverrideRequested      bool

	spinner     *format.Spinner
	stopSpinner func()
	stderrTTY   bool
	progress    bool

	runSpec         permission.RunAllowlistSpec
	folderScope     *permission.FolderScope
	folderScopeSpec *permission.FolderScopeSpec

	failIfSessionBusy bool
	callOpts          *agent.CallOptions
	providerIntent    sessionExecutionProviderIntent
	// callBindingRelease releases the Call owner of callOpts's immutable
	// disk binding (nil when the run carries no custom provider). ExecuteRun
	// defers it: the outer release point of the SDK invocation.
	callBindingRelease func()
}

// The session-execution provider intent lives in appbatch (Sh4: the
// persist helper takes explicit params, no *App receiver); package app
// keeps its historical names as aliases.
type sessionExecutionProviderIntent = appbatch.SessionExecutionProviderIntent

const (
	sessionExecutionProviderOmitted = appbatch.SessionExecutionProviderOmitted
	sessionExecutionProviderCustom  = appbatch.SessionExecutionProviderCustom
	sessionExecutionProviderOS      = appbatch.SessionExecutionProviderOS
)

func explicitSessionExecutionProviderIntent(provider tools.DiskProvider) sessionExecutionProviderIntent {
	if tools.IsCustomDiskProvider(provider) {
		return sessionExecutionProviderCustom
	}
	if tools.IsOSDisk(provider) {
		return sessionExecutionProviderOS
	}
	return sessionExecutionProviderOmitted
}

// prepareExecuteRun performs ExecuteRun's request-to-config setup: context
// tagging, per-call credential validation, model-override resolution, the
// spinner, the MCP-init wait, the run-allowlist and folder-scope
// compilation, and the immutable per-call CallOptions.
//
// Returns the (possibly wrapped) ctx and its cancel func: the caller owns
// deferring cancel(), matching the single `defer cancel()` this block
// carried before the split. On error, cancel has already been fired by
// this function's own deferred cleanup -- the same "cancel exactly once,
// immediately on any early return, otherwise whenever the caller's own
// deferred call fires" behaviour context.WithCancel plus a single
// `defer cancel()` gave the block when it still lived inline.
//
// Every error return passes the real cancel through rather than nil: the
// deferred cleanup below reads the SAME named-return variable, so an
// explicit `nil` here would overwrite it before the defer runs and the
// defer would then call a nil func -- a real panic this function hit
// once, caught by the package's own -race suite. The caller has nothing
// to do with the returned cancel on the error path; it is only ever
// meant to be deferred on success.
func prepareExecuteRun(env RunEnv, ctx context.Context, req RunRequest) (_ context.Context, cancel context.CancelFunc, setup *runExecSetup, err error) {
	overrides := req.Overrides
	if err := resolveRunRole(env, &overrides); err != nil {
		return nil, cancel, nil, err
	}
	if overrides.RoleContract() != nil {
		if overrides.ModelRole != "" || req.LoopControls().ReviewerConfig || req.LoopControls().ReviewerTurn {
			return nil, cancel, nil, errors.New("custom role cannot be combined with built-in role execution")
		}
	}
	req.Overrides = overrides
	req.Overrides.SetRoleContract(overrides.RoleContract().Clone())
	hideSpinner := req.HideSpinner
	smartModel := apprun.OwnModel(overrides)
	fastModel := overrides.FastModel

	stdout := io.Writer(io.Discard)
	if req.Stdout != nil {
		stdout = req.Stdout
	}
	stderr := io.Writer(io.Discard)
	if req.Stderr != nil {
		stderr = req.Stderr
	}

	ctx, cancel = context.WithCancel(ctx)
	ok := false
	// callBindingRelease is the Call owner's rollback, installed IMMEDIATELY
	// after registration below (R12-H2 §1.2): setup failure releases here,
	// success hands it to ExecuteRun's outer release defer.
	var callBindingRelease func()
	defer func() {
		if !ok {
			cancel()
			// Call-owner rollback right after registration: a setup
			// failure after the binding was minted releases it here
			// (R12-H2 §1.2), never only via the caller's outer defer.
			if callBindingRelease != nil {
				callBindingRelease()
			}
		}
	}()

	// Fork patch: batch 14 — mark the agent context as non-interactive.
	// cliprovider.Stream reads this and forces bypass-permissions on the
	// inner CLI sub-process (claude / codex / gemini) so it doesn't hang
	// waiting for a permission prompt that no human is there to answer.
	// See cliprovider.NonInteractiveContextKey.
	ctx = context.WithValue(ctx, cliprovider.NonInteractiveContextKey, true)
	// Tag the entry-channel origin on the turn context: resolveSession
	// reads it to persist the origin on a freshly created session, and
	// buildCall stamps it onto the call so createUserMessage persists it
	// on the user message. Empty/unspecified leaves both untouched.
	// The reserved harness continuation marker is normalized away first
	// (normalizeAppRunOrigin): only the coordinator's retry loop may
	// persist it (task #219).
	req.Origin = normalizeAppRunOrigin(req.Origin)
	ctx = sessionprompt.WithCallOrigin(ctx, req.Origin)

	// CLI-origin runs with their own stderr get the rate-limit wait
	// diagnostics on THAT stderr (the CLI loop passes l.errOut(), so the
	// line lands on the loop's sink, not the process stderr). Non-CLI
	// origins (web/SDK/library) carry no sink and get nothing. The sink
	// is per-run context state, never shared app state.
	if req.Origin == message.OriginCLI && req.Stderr != nil {
		ctx = agent.WithRateLimitNotifySink(ctx, stderr)
	}

	// The ask_question tool reads this to tell "a question asked while the
	// session's own background work is still running" (turn continues, the
	// tool hands back a hint) apart from "genuinely blocked" (the run ends
	// with awaiting_answer). The fact is read at tool-call time through the
	// activity classifier's live-work facts.
	ctx = tools.WithOwnRunningJobsReader(ctx, func(ctx context.Context, sessionID string) (int, bool) {
		act, err := env.SessionActivity(ctx, sessionID)
		if err != nil {
			return 0, false
		}
		// Live delegations count too (#1270): a question asked while a
		// delegation runs would end the run and orphan that child work
		// exactly like an own job would.
		return act.Facts.OwnRunningJobs + act.Facts.LiveDelegations, true
	})

	// Per-call credentials (sdk.Client.RunWithCredentials): validate the
	// bundle and selected custom-role coverage before any session work, and
	// keep the credentials-capable coordinator for the run handoff below.
	var credsRunner credentialsRunner
	if req.Credentials != nil {
		if err := req.Credentials.Validate(); err != nil {
			return nil, cancel, nil, fmt.Errorf("invalid per-call credentials: %w", err)
		}
		cr, ok := env.Coord().(credentialsRunner)
		if !ok {
			return nil, cancel, nil, fmt.Errorf("per-call credentials are not supported by this coordinator")
		}
		credsRunner = cr
		if roleContract := overrides.RoleContract(); roleContract != nil && roleContract.Name != "" {
			if _, covered := req.Credentials.Models[agent.Role(roleContract.Name)]; !covered &&
				!req.Credentials.AllowConfiguredRoleFallback {
				return nil, cancel, nil, fmt.Errorf("credential set does not cover requested custom role %q", roleContract.Name)
			}
		}
	}

	smartOverride, fastOverride, err := env.ResolveModelOverrides(smartModel, fastModel)
	if err != nil {
		return nil, cancel, nil, fmt.Errorf("failed to override models: %w", err)
	}
	modelOverrideRequested := smartOverride != nil || fastOverride != nil

	// #1221: no effort across a model switch unless explicit for that slot.
	if overrides.ReasoningEffort != "" && (overrides.RoleSmart || overrides.ModelRole != "") && smartOverride != nil {
		smartOverride.ReasoningEffort = overrides.ReasoningEffort
	}
	if fastOverride != nil {
		fastOverride.ReasoningEffort = overrides.FastReasoningEffort
		if !overrides.RoleSmart && overrides.ReasoningEffort != "" {
			fastOverride.ReasoningEffort = overrides.ReasoningEffort
		}
	}

	var (
		spinner   *format.Spinner
		stderrTTY bool
		progress  bool
	)

	stderrTTY = term.IsTerminal(os.Stderr.Fd())
	progress = env.Config.Config().Options.Progress == nil || *env.Config.Config().Options.Progress

	if !hideSpinner && stderrTTY {
		spinner = format.NewSpinner()
		spinner.Start()
	}

	stopSpinner := func() {
		if !hideSpinner && spinner != nil {
			spinner.Stop()
			spinner = nil
		}
	}

	// Wait for MCP initialization to complete before reading MCP tools. A
	// library-mode App deliberately has no MCP owner, so it must not observe
	// or wait on the application mode's process-wide initialization barrier.
	if env.MCPOwner() != nil {
		if err := env.MCPOwner().WaitForInit(ctx); err != nil { // bound to this App's own owner, not the installed owner's barrier
			return nil, cancel, nil, fmt.Errorf("failed to wait for MCP initialization: %w", err)
		}
	}

	// T10 (SDK folder scopes): the restricted-run spec merge is assembled
	// HERE, before the per-call CallOptions below is frozen, because the
	// folder scope's KeepCommandTools decision and the fs_* AllowTools
	// append both derive from it. This is the same pure config+overrides
	// merge that used to sit just above BuildRunAllowlist further down;
	// everything with side effects (BuildRunAllowlist, the session
	// baseline pin, the WithRunAllowlist ctx attachments) stays at its
	// original spot because it needs the resolved session and the final
	// ctx.
	runSpec := runAllowlistSpecFromConfig(env.Config.Config().Permissions)
	if overrides.RestrictedRun {
		runSpec.Restrict = true
	}
	runSpec.AllowBash = append(runSpec.AllowBash, overrides.AllowBash...)
	runSpec.AllowTools = append(runSpec.AllowTools, overrides.AllowTools...)
	if runSpec.Restrict {
		// Delegation is the parent turn's policy-carrying mechanism; the
		// child turn is separately gated with the inherited allowlist.
		// Keep delegation tools dispatchable so their child permission
		// requests can produce the authoritative decided notification.
		for _, name := range subAgentToolNames {
			if !slices.Contains(runSpec.AllowTools, name) {
				runSpec.AllowTools = append(runSpec.AllowTools, name)
			}
		}
	}

	writeScope, err := apprun.ResolveWriteScope(env.Config.Config().Permissions, overrides, env.Config.WorkingDir())
	if err != nil {
		return nil, cancel, nil, err
	}

	// R12-H2a (P0): a typed-nil DiskProvider override (a non-nil interface
	// holding a nil concrete value) passes tools.HasDiskProvider but panics
	// on its first method call — which would happen inside the folder-scope
	// canonicalization below, AFTER partial setup work. Reject it here,
	// before any disk-touching work (canonicalization, provider traffic).
	if err := agent.EnsureUsableDiskProvider(overrides.DiskProvider); err != nil {
		return nil, cancel, nil, err
	}

	// R14-2 (P0, SDK review round 14): a config with no real workspace
	// (sdk.ModeLibrary with no WorkingDir) must never resolve per-call
	// FolderScopes against the real OS disk. The R6-1 sentinel guard
	// (tools.rejectRealDiskUnderLibraryVirtualRoot) is lexical and only
	// catches paths under the sentinel root: an ABSOLUTE scope Dir
	// pointing at any real host directory is joined through SmartJoin
	// unchanged and canonicalizes straight through OSDisk. Enforce the
	// README's precondition HERE, before any canonicalization or
	// provider traffic: on such a config, FolderScopes require a custom
	// (non-OSDisk) DiskProvider, full stop. The opposite-direction
	// checks (DiskProvider without FolderScopes, and DiskProvider with
	// a command-keeping scope) are kept unchanged below.
	if cfgOpts := env.Config.Config().Options; cfgOpts != nil && cfgOpts.NoRealWorkspace &&
		len(overrides.FolderScopes) > 0 &&
		!tools.IsCustomDiskProvider(overrides.DiskProvider) {
		return nil, cancel, nil, errors.New(
			"folder scopes on a session with no real working directory require a custom DiskProvider: " +
				"RunOverrides.FolderScopes is set but DiskProvider is nil or the real OS disk, and an " +
				"ephemeral session has no real filesystem to resolve the scope against")
	}

	// T10: a non-empty FolderScopes scopes this call's filesystem
	// toolset. A malformed entry is a HARD error, deliberately unlike the
	// allowErr handling further down: dropping a bad run-allowlist
	// pattern only narrows access (safe to log and skip), but a
	// folder-scope entry can be a deny carve-out, and silently dropping
	// one would WIDEN access — BuildFolderScope refuses the whole spec
	// rather than guess, and this run fails before any session work or
	// provider traffic.
	var folderScope *permission.FolderScope
	var folderScopeSpec *permission.FolderScopeSpec
	if len(overrides.FolderScopes) > 0 {
		spec := permission.FolderScopeSpec{
			WorkingDir: env.Config.WorkingDir(),
			Entries:    overrides.FolderScopes,
			// Command-executing tools stay in a scoped toolset only when
			// the restricted-run gate is armed AND this run grants actual
			// command patterns: keeping them is a deliberate grant (their
			// commands stay subject to those patterns), not a default.
			KeepCommandTools: runSpec.Restrict && len(runSpec.AllowBash) > 0,
		}
		// R5-2 (P0 security review): canonicalize every entry (and
		// WorkingDir itself) through the SAME longest-existing-prefix +
		// EvalSymlinks algorithm and the SAME DiskProvider used to resolve
		// every REQUESTED item path, before compiling the matcher. Without
		// this a scope's roots were matched in lexical form while
		// requested paths were matched after symlink resolution, so a
		// nested deny carve-out could stop matching while its broader
		// parent grant kept matching — see
		// tools.CanonicalizeFolderScopeSpec's doc comment. A
		// canonicalization failure is a hard error here, exactly like the
		// BuildFolderScope compile failure below: the run never starts, so
		// there is nothing to fail open into.
		canonSpec, err := tools.CanonicalizeFolderScopeSpec(ctx, overrides.DiskProvider, spec)
		if err != nil {
			return nil, cancel, nil, fmt.Errorf("invalid folder scopes: %w", err)
		}
		compiledScope, err := permission.BuildFolderScope(canonSpec)
		if err != nil {
			return nil, cancel, nil, fmt.Errorf("invalid folder scopes: %w", err)
		}
		folderScope = &compiledScope
		// T12: keep the exact RAW (pre-canonicalization) spec the compiled
		// scope came from so it can travel on the context below and be
		// persisted on any durable run-queue row this call produces. A
		// durable restart re-canonicalizes it against the real disk (see
		// RebuildSessionAgentCall) — a DiskProvider is never persisted, so
		// persisting the already-canonicalized form here would buy
		// nothing and would go stale if the on-disk symlink structure
		// changes before a restart.
		folderScopeSpec = &spec
		// Mandatory restricted-run companion: under RestrictedRun an
		// EMPTY AllowTools table denies every plain (non-command) tool
		// (RunAllowlist.toolAllowed), so "scoped + restricted" would deny
		// the very first fs_* write at the permission gate and silently
		// make the two features incompatible. Append exactly the fs_*
		// names this scope grants so the run gate and the scoped toolset
		// agree; the fs_* tools still judge every item against the scope
		// themselves. The command tools need no entry: their requests are
		// command-shaped and governed by AllowBash alone.
		runSpec.AllowTools = append(runSpec.AllowTools, fsToolsForScope(folderScope)...)
	}

	// #859: two hard errors for RunOverrides.DiskProvider, both before
	// any session work or provider traffic, mirroring "invalid folder
	// scopes" above.
	if tools.HasDiskProvider(overrides.DiskProvider) {
		// (1) A DiskProvider without a FolderScope is a footgun: the
		// legacy single-target file tools (view/write/edit/multiedit/
		// glob/grep/ls) stay in the toolset when there is no scope to
		// strip them (applyCallFolderScope only runs when
		// CallOptions.FolderScope != nil), so the model could read the
		// virtual file with fs_read and overwrite the REAL one with
		// write in the same turn.
		if folderScope == nil {
			return nil, cancel, nil, errors.New("disk provider requires at least one folder scope: " +
				"RunOverrides.DiskProvider is set but RunOverrides.FolderScopes is empty")
		}
		// (2) A DiskProvider combined with a scope that keeps
		// command-executing tools means bash sees the REAL disk while
		// fs_* sees the virtual one in the same turn — an invisible
		// split the model has no way to know about (the prompt does not
		// change for a disk-provider call, see sdk/README.md).
		if folderScope.KeepsCommandTools() {
			return nil, cancel, nil, errors.New("disk provider cannot be combined with a folder scope that keeps command tools: " +
				"bash would see the real disk while the fs_* tools see the virtual one")
		}
	}

	// #859 (Layer 3, §7): a DiskProvider-carrying run never queues behind
	// another turn, even if the caller didn't ask for FailIfSessionBusy.
	// Queueing is what creates the orphan-restart risk Layers 1/2 refuse
	// outright — forcing fail-fast here means a provider-carrying call
	// never reaches that path in the first place. This applies to EVERY
	// DiskProvider override (nil means no provider), including the
	// canonical OS disk; a typed-nil provider was already rejected above
	// by EnsureUsableDiskProvider, so HasDiskProvider is safe here.
	failIfSessionBusy := req.FailIfSessionBusy || tools.HasDiskProvider(overrides.DiskProvider)

	// R1-1 (P0): build this run's IMMUTABLE per-call execution context
	// and attach it to the run's context. Everything below that used to
	// pin per-invocation settings onto SHARED coordinator/permission
	// state — SetActiveModelRole, SetAgentTimeoutOptions, SetRunLimits,
	// SetAllowPeakHours, the published-config DisableSubAgents
	// mutation, and the process-wide SetRunAllowlist — now travels in
	// this one value instead. On one *App (web server, sdk.Client) two
	// overlapping runs each carry their own policy: previously they
	// raced for every one of those shared fields, and a run could
	// execute under another run's role, caps, bypass, allowlist or
	// stripped toolset. The coordinator's Set* methods remain the
	// fallback path for legacy (non-ExecuteRun) callers and are
	// deliberately untouched.
	//
	// Attached before session resolution on purpose: the coordinator's
	// per-call toolset build (resolveSessionModels -> buildTools) reads
	// the DisableSubAgents filter and ModelRole from this context, and
	// buildAgent captures the role synchronously at registration time.
	maxAgentDepth := agent.DefaultAgentDepth
	if overrides.MaxAgentDepth != nil {
		maxAgentDepth = *overrides.MaxAgentDepth
	}
	if maxAgentDepth < 0 || maxAgentDepth > 32 {
		return nil, cancel, nil, errors.New("max_agent_depth must be between 0 and 32")
	}
	callOpts := &agent.CallOptions{
		MaxAgentDepth:            maxAgentDepth,
		AgentDepthSet:            true,
		ModelRole:                overrides.ModelRole,
		RoleContract:             overrides.RoleContract().Clone(),
		TimeoutExtendsOnProgress: overrides.TimeoutExtendsOnProgress,
		TimeoutHardCap:           overrides.TimeoutHardCap,
		// R3-6: RunOverrides cannot distinguish "flag not passed" from
		// "flag passed as false/0" (plain bool/duration fields; the CLI
		// reads them with GetBool/GetString defaults), so presence is
		// still derived from the same predicate the turn-time check
		// used, and CLI behaviour is unchanged. F3 (2026-09-01 SDK
		// review): an in-process caller can additionally set
		// Overrides.TimeoutOptionsSet to make even an all-zero policy
		// deliberate instead of an inheritance of the sessionAgent's
		// shared fields. The derived predicate stays in the OR because
		// removing it would silently break the CLI's
		// --timeout-extends-on-progress / --timeout-hard-cap flags,
		// whose only presence signal is this predicate. See
		// CallOptions.TimeoutOptionsSet.
		TimeoutOptionsSet: overrides.TimeoutOptionsSet || overrides.TimeoutExtendsOnProgress || overrides.TimeoutHardCap > 0,
		IdleTimeout:       overrides.IdleTimeout,
		MaxCost:           overrides.MaxCost,
		MaxTokens:         overrides.MaxTokens,
		AllowPeakHours:    overrides.AllowPeakHours,
		DisableSubAgents:  overrides.DisableSubAgents,
		// Supervision (design doc §7): per-run opt-out/retune, `rush run
		// --no-supervision`/`--supervision-interval`. Zero-value overrides
		// (false/0) mean "no override", identically to every other field
		// here.
		SupervisionDisabled: overrides.NoSupervision,
		SupervisionInterval: overrides.SupervisionInterval,
		// Opt-in default deadline for background bash/run_command jobs with
		// no explicit timeout (`rush run --job-timeout`). Zero = off.
		BackgroundJobDefaultTimeout: overrides.BackgroundJobDefaultTimeout,
		// T10: the compiled folder scope for THIS call (nil = unscoped).
		// The coordinator's applyCallFolderScope rebuilds the toolset
		// from it per call; rejectScopedCallOnCLIProvider (T9) refuses
		// the call outright when the resolved provider is a CLI provider.
		FolderScope:       folderScope,
		DiskProvider:      overrides.DiskProvider,
		FailIfSessionBusy: failIfSessionBusy,
		WriteScope:        writeScope,
	}
	if tools.IsCustomDiskProvider(overrides.DiskProvider) {
		// (persisted Apps) and falls back to the ephemeral App's in-memory
		// registry; nil still fails closed with the same sentinel — a
		// persisted App whose install genuinely failed, or a flag-ON
		// ephemeral App built before the field existed, must not run.
		bindings := env.DiskBindings()
		if bindings == nil {
			return nil, cancel, nil, agent.ErrDiskProviderUnavailable
		}
		// R12-H2 §1.2: the Call owner is acquired ONCE when the trusted
		// call state is created, before any provider-backed tool is
		// constructed; the immutable binding handle rides the SAME options
		// value (the rest of the per-call policy is preserved).
		_, release, err := agent.BindCallDiskProvider(
			bindings, overrides.DiskProvider, uuid.NewString(), callOpts)
		if err != nil {
			return nil, cancel, nil, err
		}
		// Rollback installed IMMEDIATELY after registration: any later
		// setup failure releases the Call owner here, and the ExecuteRun
		// defer is only the outer release point on success.
		callBindingRelease = release
	}
	// R12-H2b §2.2: stamp the requirement envelope this invocation
	// establishes onto the trusted call state. The fence ROW is persisted
	// under exclusive admission (ExecuteRun, after ReserveExclusive); the
	// stamp rides the same immutable options value from here on. Owner is
	// informational until H4 makes it authoritative.
	callOpts.Requirement = agent.BuildSessionExecutionRequirement(
		callOpts.DiskBindingID, "app", time.Now().UnixNano(), folderScopeSpec, runSpec, callOpts)
	// Every ExecuteRun call owns a build-resource scope for its tool
	// constructions (R12-H2 §1.2) — ordinary calls included; provider calls
	// got theirs with the binding handle above.
	agent.EnsureCallBuildScope(callOpts)
	// Turn-stall policy: resolve --stall-timeout (default 30m) onto this call.
	applyTurnStallCallTimeout(callOpts, env.Config.Config().Options)
	ctx = agent.WithCallOptions(ctx, callOpts)
	// R6 (docs/plans/2026-10-15-role-models-hot-reload.md): --effort on a
	// non-smart role run rides the role-slot resolution (roleSlotOverride)
	// for every turn of this invocation; it is never persisted for
	// worker/reviewer — the role model itself is not persisted either.
	if overrides.ReasoningEffort != "" && !(overrides.RoleSmart && smartOverride != nil) {
		ctx = agent.WithRoleReasoningEffort(ctx, overrides.ReasoningEffort)
	}
	if modelOverrideRequested {
		// Model choices belong to this ExecuteRun invocation only. Neither the
		// explicit override nor its effort selection is written to session prefs.
		ctx = agent.WithRunModelOverrides(ctx, overrides.ModelRole, overrides.FastReasoningEffort, smartOverride, fastOverride)
	}

	// Fork patch (orchestrator UX): --agents single. The agent /
	// agentic_fetch tools are stripped from the coder's toolset for THIS
	// run only, via CallOptions.DisableSubAgents consumed inside the
	// coordinator's per-build toolset filter (applyCallDisableSubAgents).
	// The former implementation mutated the PUBLISHED coder AllowedTools
	// and restored it via defer (the R3 fix): on one *App that write raced
	// every concurrent run's buildTools for the whole duration of the
	// mutating run, so a DisableSubAgents:false call could observe the
	// delegating call's stripped toolset until the restore fired. Nothing
	// shared is touched anymore — there is nothing to snapshot or restore
	// (shouldBypassSubAgentBan/disableToolsInConfig stay in
	// app_run_gates.go for their direct tests and as the config-level
	// gate utility).
	//
	// Plan phase 2 exception is preserved with identical semantics: when
	// this run is --role smart with a Worker model configured, the
	// filter restores ONLY the `agent` tool — a configured worker means
	// delegation is the intended workflow, even when --agents single was
	// passed explicitly. `agentic_fetch` stays stripped either way.

	// R3-1: the former per-run UpdateModels(ctx) call is GONE. It was the
	// publisher that leaked THIS run's per-call tool filter onto shared
	// state: it rebuilt the coder toolset with this ctx's CallOptions and
	// SetTools'd the result onto the ONE shared currentAgent — before
	// session resolution and before ReserveExclusive — so a same-session
	// fail-fast loser clobbered the winner's live toolset, and calls with
	// opposite DisableSubAgents raced each other's in-flight turns (which
	// re-read the shared slice at every PrepareStep). Per-call toolsets are
	// now built and pinned inside the coordinator's resolveSessionModels;
	// UpdateModels remains only as a global config/MCP refresh and no
	// longer consumes per-call state at all.

	ok = true
	return ctx, cancel, &runExecSetup{
		stdout:                 stdout,
		stderr:                 stderr,
		credsRunner:            credsRunner,
		smartOverride:          smartOverride,
		fastOverride:           fastOverride,
		modelOverrideRequested: modelOverrideRequested,
		spinner:                spinner,
		stopSpinner:            stopSpinner,
		stderrTTY:              stderrTTY,
		progress:               progress,
		runSpec:                runSpec,
		folderScope:            folderScope,
		folderScopeSpec:        folderScopeSpec,
		failIfSessionBusy:      failIfSessionBusy,
		callOpts:               callOpts,
		providerIntent:         explicitSessionExecutionProviderIntent(overrides.DiskProvider),
		callBindingRelease:     callBindingRelease,
	}, nil
}

// buildReviewerPassTurn assembles the review turn: the CallOptions of a
// plain `rush run --role reviewer` invocation (reviewer model role,
// sub-agents disabled — the same default an explicit --role reviewer gets
// when --agents is unset) with the original call's budget/scope/timeout
// constraints carried over so the review turn cannot escape the run's
// declared cost/token/timeout ceiling, plus the runFn that invokes
// RunWithOverrides with the configured Reviewer model. The fast override
// stays nil: RunWithOverrides inherits the session's recorded fast slot
// by itself.
//
// The review turn's toolset is read-only: with ModelRole=reviewer on the
// CallOptions, buildTools applies applyCallReviewerReadOnly
// (coordinator_tools_reviewer.go) and the review turn may only read files
// (view, grep, glob, ls, git_read, the fs_* read tools and
// read_delegation_transcript). It cannot write, run a shell command, spawn a
// sub-agent, reach the network or ask a question, so a reviewer pass can
// never mutate the workspace it is auditing.
//
// The returned context is the run ctx with the review CallOptions
// attached (shadowing the primary call's), and with two inherited values
// deliberately cleared:
//   - WithSessionModelPersistence: the review is a one-off — a later
//     `rush run --session <same-id>` must still resolve the session's
//     normal smart model, so the reviewer override must never persist.
//   - the reserved-ownership era token (fail-fast callers): the primary
//     turn consumed or released that era, and the token is one-shot; an
//     unclaimed leftover must not be stale-claimed into a dead epoch by
//     the review turn — it is cleared so the review turn re-claims like
//     any fresh call. R2-3: a fail-fast caller keeps that contract on
//     the review turn too — FailIfSessionBusy is carried over from the
//     primary options, so if another caller claims the session between
//     the primary phase ending and the review turn being admitted, the
//     mailbox's atomic submit check refuses the review call outright
//     instead of queueing it behind the other owner for later execution,
//     and ExecuteRun fails fast with an error wrapping
//     agent.ErrSessionBusy rather than returning ErrRunQueued.
func buildReviewerPassTurn(env RunEnv, ctx context.Context, primary *agent.CallOptions) (turnRunFunc, context.Context) {
	reviewerCfg := env.Config.Config().Models[config.SelectedModelTypeReviewer]
	reviewerOverride := &agent.ModelOverride{
		Provider:        reviewerCfg.Provider,
		Model:           reviewerCfg.Model,
		ReasoningEffort: reviewerCfg.ReasoningEffort,
	}
	reviewCallOpts := reviewerCallOptions(primary)
	reviewCtx := agent.WithCallOptions(ctx, reviewCallOpts)
	// R5-1: carry the temporary reviewer override on the review turn's
	// ctx so the 401 rebuild path (coordinator.resolveCallModels)
	// re-applies the SAME override instead of silently resetting the
	// model identity to the session/config smart slot after a
	// credential refresh. Persistence stays cleared below, so the
	// override still never lands in the durable session slots.
	reviewCtx = agent.WithModelOverrides(reviewCtx, reviewerOverride, nil)
	reviewCtx = agent.WithSessionModelPersistence(reviewCtx, nil, nil)
	reviewCtx = agent.ClearReservedOwnership(reviewCtx)
	reviewRunFn := func(ctx context.Context, sessionID, prompt string) (*fantasy.AgentResult, error) {
		// A hang-guard, not a work limit: the review turn runs under the
		// run's own context (--timeout, the 6h cap), which alone would let a
		// reviewer that reads forever hold the process open indefinitely.
		reviewCtx, cancel := context.WithTimeout(ctx, reviewerPassTimeout)
		defer cancel()
		return env.Coord().RunWithOverrides(reviewCtx, sessionID, prompt, reviewerOverride, nil)
	}
	return reviewRunFn, reviewCtx
}

// reviewerCallOptions is the review turn's CallOptions: every field of the
// caller's primary options carries over except ModelRole and DisableSubAgents,
// overridden on purpose (TestReviewerCallOptionsCarryEveryPrimaryField keeps a
// future field from being forgotten).
func reviewerCallOptions(primary *agent.CallOptions) *agent.CallOptions {
	opts := &agent.CallOptions{
		ModelRole:                   config.SelectedModelTypeReviewer,
		RoleContract:                primary.RoleContract.Clone(),
		DisableSubAgents:            true,
		MaxAgentDepth:               primary.MaxAgentDepth,
		AgentDepthSet:               primary.AgentDepthSet,
		TimeoutExtendsOnProgress:    primary.TimeoutExtendsOnProgress,
		TimeoutHardCap:              primary.TimeoutHardCap,
		TimeoutOptionsSet:           primary.TimeoutOptionsSet,
		IdleTimeout:                 primary.IdleTimeout,
		TurnStallTimeout:            primary.TurnStallTimeout,
		MaxCost:                     primary.MaxCost,
		MaxTokens:                   primary.MaxTokens,
		AllowPeakHours:              primary.AllowPeakHours,
		SupervisionDisabled:         primary.SupervisionDisabled,
		SupervisionInterval:         primary.SupervisionInterval,
		BackgroundJobDefaultTimeout: primary.BackgroundJobDefaultTimeout,
		// Inert for the reviewer role (WebModelPolicy excludes it); carried
		// so the review turn keeps the caller's origin marker.
		WebTurnOptIn: primary.WebTurnOptIn,
		// R2-3: honor the caller's fail-fast busy policy on the review
		// turn too. The decision itself stays at the mailbox reservation
		// (sessionAgent.Run -> mailbox.submit), which is atomic under
		// mb.mu: a competing claim between the phases is rejected for
		// this call with nothing left in the other owner's queue.
		FailIfSessionBusy: primary.FailIfSessionBusy,
		FolderScope:       primary.FolderScope,
		DiskProvider:      primary.DiskProvider,
		WriteScope:        primary.WriteScope,
		// H2a §1.2 borrow semantics: a reviewer follow-up on a
		// provider-dependent invocation keeps the SAME binding (the
		// caller's trusted identity, borrowed as an immutable handle — no
		// new owner is acquired, the caller's Call owner retains it) so its
		// work never falls back to OS disk. buildScope is deliberately NOT
		// shared: the review turn's tool builds own their scope via the
		// normal per-call setup.
		DiskBindingID: primary.DiskBindingID,
		// R12-H2b §2.4: a reviewer follow-up keeps the invocation's
		// trusted binding identity (and its requirement envelope) so its
		// work never falls back to OS disk.
		Requirement: primary.Requirement,
	}
	opts.BorrowDiskBindingFrom(primary)
	// R12-H2a round 2: the review turn owns its OWN build-resource scope
	// (the borrow copies the immutable binding handle, never the primary's
	// scope). finishToolAssembly refuses a custom provider without one, and
	// RunWithOverrides' entry defer closes this scope when the review turn
	// returns, releasing its constructions.
	agent.EnsureCallBuildScope(opts)
	return opts
}

// ---------------------------------------------------------------------------
// M1 (task #14): the run-gate bodies moved verbatim into
// internal/app/apprun/gates.go behind GateParams; everything below is the
// root-side half of that move — the sub-agent tool-name copy, the fresh
// GateParams builder, and the same-package test forwarders (no new root
// file; root stays at 13).
// ---------------------------------------------------------------------------

// subAgentToolNames lists every tool name that the default `rush run`
// sub-agent ban strips from the coder agent's AllowedTools. Split out so
// callers that want to restore a subset (see the smart+worker bypass in
// RunNonInteractive) can strip everything EXCEPT that subset instead of
// duplicating the loop in disableSubAgentToolsInConfig. Root-local copy
// (M1): the declaration moved here from app_run_gates.go; the child's copy
// lives in apprun/gates.go and drift is guarded by
// run_subagent_bypass_test.go, not by a shim.
var subAgentToolNames = []string{"agent", "agentic_fetch"}

// apprunSubAgentToolNames hands the child a FRESH copy of the root list —
// never the slice itself, and never an exported mutable var.
func apprunSubAgentToolNames() []string {
	names := make([]string, len(subAgentToolNames))
	copy(names, subAgentToolNames)
	return names
}

// runGateParams builds the GateParams port freshly at each entry (never
// cached: the pause-shrink tests mutate cliDBRetryPause between calls, so
// only per-call construction keeps their mutations observable). The
// AfterDrainAttempt closure reads the root seam var at call time; the
// sleep closure is the root sleepOrCtxDone function value itself.
func runGateParams(env RunEnv) apprun.GateParams {
	return apprun.GateParams{
		Env: env,
		AfterDrainAttempt: func(sessionID string) {
			if drainPendingAfterAttemptSeam != nil {
				drainPendingAfterAttemptSeam(sessionID)
			}
		},
		SubAgentToolNames:        apprunSubAgentToolNames,
		RetryPause:               cliDBRetryPause,
		SleepOrCtxDone:           sleepOrCtxDone,
		ReviewerScopeOpenRetries: apprun.ReviewerScopeOpenRetries,
	}
}

// reviewerPassScopeOpenRetries is a root untyped-const forwarder onto the
// child's bound (M1) so the scope-retry test line compiles unchanged.
const reviewerPassScopeOpenRetries = apprun.ReviewerScopeOpenRetries

// drainPendingAfterAttemptSeam stays root-private (tests assign it); the
// child fires it through GateParams.AfterDrainAttempt.
var drainPendingAfterAttemptSeam func(string)

// Same-package test forwarders over the moved gate bodies (grep-verified
// direct callers in §1.1): bodies live in apprun/gates.go now.
func shouldBypassSubAgentBan(role config.SelectedModelType, cfg *config.Config) bool {
	return apprun.ShouldBypassSubAgentBan(role, cfg)
}

func shouldRunReviewerPass(role config.SelectedModelType, cfg *config.Config) bool {
	return apprun.ShouldRunReviewerPass(role, cfg)
}

func runAllowlistSpecFromConfig(p *config.Permissions) permission.RunAllowlistSpec {
	return apprun.RunAllowlistSpecFromConfig(p)
}

func fsToolsForScope(scope *permission.FolderScope) []string {
	return apprun.FsToolsForScope(scope)
}

// resolveSession forwards session resolution onto the moved gate body
// (apprun.ResolveSession) so async call sites keep the root-private name.
func resolveSession(env RunEnv, ctx context.Context, continueSessionID string, useLast bool) (core.Session, error) {
	return apprun.ResolveSession(runGateParams(env), ctx, continueSessionID, useLast)
}

// captureReviewBasis forwards review-basis capture onto the moved gate body
// (apprun.CaptureReviewBasis) so async call sites keep the root-private name.
func captureReviewBasis(env RunEnv, ctx context.Context, role config.SelectedModelType, prompt string, start time.Time) *review.ReviewBasis {
	return apprun.CaptureReviewBasis(runGateParams(env), ctx, role, prompt, start)
}

// turnStallCallTimeout forwards to the appbatch-owned threshold resolver; the
// behavior moved verbatim to appbatch.TurnStallCallTimeout.
func turnStallCallTimeout(opts *config.Options) time.Duration {
	return appbatch.TurnStallCallTimeout(opts)
}

// applyTurnStallCallTimeout forwards to the appbatch-owned applier; the
// behavior moved verbatim to appbatch.ApplyTurnStallCallTimeout.
func applyTurnStallCallTimeout(call *agent.CallOptions, opts *config.Options) {
	appbatch.ApplyTurnStallCallTimeout(call, opts)
}

// normalizeAppRunOrigin rejects the reserved harness continuation marker
// ("continuation" or any "continuation:<channel>" variant,
// message.OriginIsContinuation) by mapping it to OriginUnspecified: the
// marker is stamped solely by the coordinator's transient-retry loop, never
// by an external run request (task #219). Every other origin passes through
// unchanged.
func normalizeAppRunOrigin(o message.Origin) message.Origin {
	if message.OriginIsContinuation(o) {
		return message.OriginUnspecified
	}
	return o
}

// cliOpenScopeWaitNoticeInterval bounds how often the loop prints its "still
// waiting on open work" stderr heartbeat (C17 fix): the first line comes when
// the loop starts waiting, then at most one per interval over the WHOLE run
// (the cadence is not restarted by a Drain). An `Unknown` host-liveness
// verdict keeps a session's scope reported open for up to `sessions gc`'s 6h
// horizon with NO observable signal otherwise. A var so a test can shrink it.
var cliOpenScopeWaitNoticeInterval = 60 * time.Second

// cliDBErrorRetryOverallLimit bounds the DB-read-error retry loop (C17 fix): a
// persistent DB failure (disk issue, corruption) was previously retried
// forever with only a slog.Warn line. A var so a test can shrink it.
var cliDBErrorRetryOverallLimit = 30 * time.Second

// runReviewerTurn runs the reviewer pass: a plain turn on the claimed session,
// no Drain marker on its ctx.
func (l *cliLoop) runReviewerTurn() (*RunResult, *bytes.Buffer, error) {
	buffered, turnOutput := l.turnSink()
	// The loop-private controls travel through the exported control API
	// (design §3.3).
	req := RunRequest{
		Overrides: l.turnOverrides, Mode: l.mode,
		ContinueSessionID: l.sessionID,
		Origin:            l.overrides.Origin, Stdout: turnOutput, Stderr: l.errOut(),
		HideSpinner: l.hideSpinner,
	}
	req.SetLoopControls(RunLoopControls{
		CaptureResult:     true,
		LoopTurn:          true,
		ReviewerTurn:      true,
		ReviewerReport:    l.final.FinalText,
		ReviewBasis:       l.reviewBasis,
		OnSessionResolved: l.claim,
	})
	result, err := l.host.executeRun(l.ctx, req)
	if cliLoopTurnDoneSeam != nil {
		cliLoopTurnDoneSeam()
	}
	return result, buffered, err
}
