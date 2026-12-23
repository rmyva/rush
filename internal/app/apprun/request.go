package apprun

import (
	"context"
	"database/sql"
	"io"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/app/apprun/review"
	"github.com/PHPCraftdream/rush/internal/config"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// RunMode picks the output format for RunNonInteractive.
type RunMode int

const (
	// RunModeTerse: tool-call names on stderr, final assistant message on
	// stdout. Default — small output, friendly to wrapper scripts.
	RunModeTerse RunMode = iota
	// RunModeStream: every assistant token streams to stdout as it arrives.
	// Legacy behaviour; useful when a human is watching.
	RunModeStream
	// RunModeJSON: stdout gets exactly one JSON object summarising the run
	// (session id, final text, tool-call counts, token usage, duration,
	// exit reason). Tool-call heartbeat still goes to stderr so wrappers
	// can show progress without parsing JSON deltas.
	RunModeJSON
)

// RunOverrides bundles the optional per-invocation overrides for
// RunNonInteractive so the signature doesn't keep growing.
//
// Model and reasoning-effort overrides are invocation-only: they do not
// replace the session's saved model or reasoning-effort preferences.
type RunOverrides struct {
	SmartModel   string // "model" or "provider/model"; overrides selected large
	FastModel    string // same as SmartModel, for the fast slot
	SystemPrompt string // persisted on the session (Sessions.UpdateSystemPrompt)
	// ReasoningEffort applies to whichever slot is active for this run.
	ReasoningEffort string
	RoleSmart       bool
	// FastReasoningEffort is the effort named on the fast model itself; it
	// follows that model into role=fast delegations.
	FastReasoningEffort string
	// ModelRole is the built-in policy-driving slot for this invocation.
	// Custom profile selection uses RequestedRole and never enters this field.
	ModelRole config.SelectedModelType
	// RequestedRole selects an exact custom role profile, case-sensitively.
	RequestedRole string
	// roleContract is the immutable contract snapshot shared only within this
	// invocation's turns. A new Run resolves from current configuration.
	roleContract *session.RoleContract

	// Fork patch (orchestrator UX): DisableSubAgents drops the `agent`
	// and `agentic_fetch` tools from the coder agent for this run so a
	// `rush run --agents single` invocation cannot fan out. Mutation
	// is per-process — `rush run` is single-shot, so the change does
	// not leak across invocations. StripJSONFences asks
	// RunNonInteractive to post-process the envelope's final_text
	// (markdown fence + prose preamble removal); the unstripped
	// original is preserved in RunResult.AssistantNotes.
	DisableSubAgents bool
	// MaxAgentDepth narrows this invocation's delegation budget; nil uses default 2.
	MaxAgentDepth   *int
	StripJSONFences bool
	// NoSupervision disables the periodic root-session supervision check-in
	// (design doc §7) for this run (`rush run --no-supervision`). false
	// (default) defers to config's supervision_enabled (on by default).
	NoSupervision bool
	// SupervisionInterval overrides the check-in's silence interval
	// (`rush run --supervision-interval`). Zero = no override.
	SupervisionInterval time.Duration
	// BackgroundJobDefaultTimeout is the opt-in default terminate_and_wake
	// deadline for background bash/run_command jobs that pass no explicit
	// timeout (`rush run --job-timeout`). Zero = off.
	BackgroundJobDefaultTimeout time.Duration
	// Verify, when non-nil, arms `rush run --verify`: after the agent's
	// turn ends cleanly the harness runs cfg.Command under the named
	// machine lock, and a failing round feeds its tail back as a fix turn.
	Verify *VerifyConfig
	// AggregationMode controls how sub-agent fan-out output reaches
	// the orchestrator. "" / "summary" = upstream default (parent
	// composes a wrap-up, sub-agent details live in the DB only).
	// "concat" = the user prompt carries a nudge asking the parent to
	// include each sub-agent's reply verbatim in final_text. "attach"
	// = after Run the app collects each sub-session's last assistant
	// text into RunResult.SubAgentOutputs so the orchestrator gets
	// the structured set even if parent over-summarised.
	// See run_format.go and the 2026-05-17 session-#3 audit feedback.
	AggregationMode string
	// CheckpointInterval, when > 0, enables mid-stream auto-checkpointing
	// of the in-progress assistant Parts to DB. Bounds text loss on
	// SIGTERM during final composition. 0 (default) = disabled.
	// Fork patch: batch 8.
	CheckpointInterval time.Duration
	// TimeoutExtendsOnProgress, when true, makes the stream watchdog
	// reset its deadline every time streaming progress occurs.
	// Fork patch: batch 8.
	TimeoutExtendsOnProgress bool
	// TimeoutHardCap is the maximum wall-clock time the watchdog will
	// allow even with continuous progress. 0 = no cap.
	// Fork patch: batch 8.
	TimeoutHardCap time.Duration
	// TimeoutOptionsSet marks the two timeout fields above as THIS
	// invocation's deliberate policy, even when both are zero ("no
	// watchdog extension, no hard cap, on purpose"). It exists for
	// in-process (SDK) callers, which construct RunOverrides as a Go
	// struct and can set it explicitly; the CLI never sets it, because
	// cobra flags cannot distinguish "not passed" from "passed as
	// false/0" — ExecuteRun keeps deriving presence from the two fields
	// when this bit is clear. Not persisted on the session. Fork patch
	// (F3, 2026-09-01 SDK review).
	TimeoutOptionsSet bool
	ReportRetries     int
	// OnFinishHook is an optional shell command to execute after the run
	// completes. Environment variables are set with run metadata.
	// Errors from the hook are printed to stderr but don't affect exit code.
	// Fork patch: batch 24.
	OnFinishHook string
	// MaxCost aborts the run if total session cost (USD) exceeds this value.
	// 0 = no cap. Fork patch: batch 30.
	MaxCost float64
	// MaxTokens aborts the run if total prompt+completion tokens exceed this
	// value. 0 = no cap. Fork patch: batch 30.
	MaxTokens int64
	// AllowPeakHours, when true, bypasses the per-provider peak_hours refusal
	// for this single invocation. `rush run --allow-peak-hours` sets it.
	// There is intentionally NO config-level "always allow" equivalent: the
	// whole point is a conscious one-off override. Fork patch (peak-hours
	// bypass).
	AllowPeakHours bool
	// WaitQuotaReset, when true (`rush run --wait-quota-reset`), makes the CLI
	// loop wait out a hard provider quota whose reset instant is known and
	// inside the run's remaining total cap (the run context's deadline), then
	// continue the same session with ContinueUnfinishedPrompt, instead of
	// exiting provider_limit. Never reroutes to another model or provider.
	WaitQuotaReset bool
	// Timeout is the original --timeout duration, carried for budget
	// persistence so `sessions show` / `sessions locks` can display it.
	// The context-level deadline is applied separately by the caller.
	// Fork patch (operator UX).
	Timeout time.Duration
	// IdleTimeout overrides the stream watchdog's idle-stall threshold
	// for this call (agent.CallOptions.IdleTimeout) and makes a stall
	// terminal instead of transparently retried — see that field's doc.
	// `rush run --idle-timeout` (default 15m) sets this; 0 means "no
	// override for this call" (agent.buildReviewerPassTurn's follow-up
	// turn leaves it unset on purpose, see below).
	IdleTimeout time.Duration
	// RestrictedRun enables the restricted-run permission model for
	// this non-interactive invocation, merged with
	// permissions.run.restrict from config. When armed, only allowlist
	// matches are auto-approved; everything else is denied cleanly.
	// Fork patch (run allowlist).
	RestrictedRun bool
	// WriteScope and WriteDeny are glob patterns relative to the run's
	// working directory restricting file writes for this invocation,
	// merged with permissions.run.write_paths / write_deny_paths. Deny
	// globs win over scope. Empty means unrestricted.
	WriteScope []string
	WriteDeny  []string
	// ScopeRevert restores violating paths after a scope violation: tracked
	// paths from HEAD, untracked ones deleted; pre-dirty paths are refused.
	ScopeRevert bool
	// AllowBash appends bash command patterns for this run, merged with
	// permissions.run.allow_bash from config. Fork patch (run allowlist).
	AllowBash []string
	// AllowTools appends tool (or tool:action) entries for this run,
	// merged with permissions.run.allow_tools from config.
	// Fork patch (run allowlist).
	AllowTools []string
	// FolderScopes, when non-empty, replaces this run's default coder
	// toolset with the scoped, batch-capable fs_* family for THIS call:
	// the legacy single-target file tools and the escape-hatch tools are
	// stripped, only the fs_* tools whose operation the scope grants
	// survive, and every fs_* item is checked against the scope per item
	// (an out-of-scope item is a per-item denial inside the batch, not a
	// whole-call error). Unlike SmartModel/SystemPrompt this is per-call
	// only and NEVER persisted on the session — a later run on the same
	// session without it is unscoped again. Refused outright (hard error,
	// before any provider traffic) when the resolved provider is a CLI
	// provider, because those run file tools inside a subprocess that
	// cannot see the scope (T9, coordinator's
	// rejectScopedCallOnCLIProvider). Entries are compiled with
	// permission.BuildFolderScope; any malformed entry fails the whole
	// run. Fork patch (SDK folder scopes, T10).
	FolderScopes []permission.FolderScopeEntry
	// DiskProvider, when non-nil, replaces the real filesystem for THIS
	// run's fs_* tools (fs_read, fs_list, fs_find, fs_grep, fs_write,
	// fs_replace, fs_write_lines, fs_delete) and for the path resolution
	// their folder-scope checks run on. Per-call only and NEVER
	// persisted on the session, exactly like FolderScopes above.
	//
	// Two hard errors, both before any provider traffic: (1) a non-nil
	// DiskProvider with an empty FolderScopes — without a scope the
	// legacy single-target file tools (view/write/edit/multiedit/glob/
	// grep/ls) stay in the toolset and can silently touch the REAL disk
	// in the same turn a virtual one is being used; (2) a non-nil
	// DiskProvider combined with a scope that keeps command-executing
	// tools (RestrictedRun with bash patterns granted) — bash would see
	// the real disk while fs_* sees the virtual one, an invisible split
	// the model has no way to know about.
	//
	// A run carrying one is refused outright if it would be durably
	// queued (a caller-supplied Go value cannot be serialized onto a
	// run-queue row) — see agent.ErrDiskProviderNotDurable. Fork patch
	// (SDK disk provider, T13/#859).
	DiskProvider tools.DiskProvider
	// Origin marks the entry channel of this invocation. This is the
	// CLI's transport for the origin: `rush run` sets OriginCLI here and
	// RunNonInteractive forwards it into the RunRequest it builds
	// (RunNonInteractive takes parameters directly, not a RunRequest).
	// Empty = unspecified.
	Origin message.Origin
	// SlotWaitMs is how long this invocation waited for a machine-wide run
	// slot before starting (0 = no wait). The CLI run gate sets it; the run
	// loop copies it into the envelope's additive slot_wait_ms field.
	SlotWaitMs int64
}

// OwnModel is the run's own model flag; on a fast run FastModel stands in
// for a missing SmartModel.
func OwnModel(o RunOverrides) string {
	if o.SmartModel == "" && o.ModelRole == config.SelectedModelTypeFast {
		return o.FastModel
	}
	return o.SmartModel
}

// RoleContract returns the immutable contract snapshot shared only within
// this invocation's turns (nil when none was resolved).
func (o RunOverrides) RoleContract() *session.RoleContract {
	return o.roleContract
}

// SetRoleContract replaces the immutable contract snapshot.
func (o *RunOverrides) SetRoleContract(c *session.RoleContract) {
	o.roleContract = c
}

// PrepareRoleContract applies the custom-role invocation semantics of the
// CLI loop's setup (design §3.3): a resolved contract snapshot is cloned
// so the invocation owns its own copy and sub-agents are disabled.
func (o *RunOverrides) PrepareRoleContract() {
	if o.RoleContract() != nil {
		o.DisableSubAgents = true
		o.SetRoleContract(o.RoleContract().Clone())
	}
}

// RunRequest bundles everything one ExecuteRun invocation needs,
// including the streams it may write to. Nil Stdout/Stderr fall back
// to io.Discard so a library caller can opt out of streaming output.
type RunRequest struct {
	Prompt            string
	Overrides         RunOverrides
	Mode              RunMode
	ContinueSessionID string
	UseLast           bool
	Stdout            io.Writer // nil → io.Discard
	Stderr            io.Writer // nil → io.Discard
	HideSpinner       bool
	// onSessionResolved lets the CLI wait for jobs even if this turn later fails,
	// and claims the session's durable driver marker. It runs right after the
	// session resolves, before draining pending work and before any session
	// write, so a non-nil error (the session is driven by another live loop)
	// aborts the run having changed nothing.
	onSessionResolved func(string) error
	// captureResult returns a structured outcome even in terse or stream mode.
	captureResult bool
	// loopTurn marks every turn the `rush run` loop issues (first turn, Drains,
	// reviewer pass): ExecuteRun does not write ended_reason for it, because the
	// column is empty while a run is in progress and the loop's exit is the only
	// writer (persistEndedReason, R8A-1). Callers that are not the loop keep the
	// per-turn write.
	loopTurn bool
	// drainTurn marks a `rush run` loop Drain iteration: mutation-free setup (the
	// invocation's own setup ran once with the first turn) and no ended_reason
	// write when it ran no turn.
	drainTurn bool
	// reviewerTurn makes this call the automatic reviewer pass and nothing else:
	// the `rush run` loop issues it once, from its scope-closed exit, as an
	// ordinary (non-Drain) turn on the session it already claimed. Setup is
	// mutation-free like a Drain's.
	reviewerTurn bool
	// nudgeTurn marks the loop's unfinished-todos reminder turn: a follow-up
	// of the same invocation, so its setup is mutation-free like a Drain's.
	nudgeTurn bool
	// reportTurn marks the loop's report-recovery turn: a follow-up of the
	// same invocation, so its setup is mutation-free like a Drain's.
	reportTurn bool
	// deferReviewer tells ExecuteRun not to run the reviewer pass itself: the
	// `rush run` loop runs it once when its scope closes (reviewerTurn).
	deferReviewer bool
	// reviewerConfig makes a Drain run on the reviewer pass's call options and
	// model (buildReviewerPassTurn): set for the loop's Drains after its reviewer
	// turn, which react to the async work that turn started.
	reviewerConfig bool
	reviewerReport string
	// reviewBasis is the deterministic evidence the reviewer pass needs: the
	// run's start time, prompt, working dir and a git snapshot taken before the
	// first turn. Captured once by the first turn and threaded to the loop's
	// reviewer turn, because ExecuteRun's mutation-free follow-up calls
	// (reviewerTurn/Drain) do not re-run the first turn's setup. Nil for every
	// call that is not a `rush run` loop's first turn.
	reviewBasis *review.ReviewBasis
	// onTurnSubmitted runs right before the turn is launched: every setup step
	// that can fail has passed. It lets the loop tell a first turn that never
	// reached the model from one that ran and failed.
	onTurnSubmitted func()

	// Credentials, when non-nil, runs THIS invocation on the given
	// provider credentials instead of whatever rush.json/env would
	// resolve — the per-tenant entry point of the embeddable SDK
	// (sdk.Client.RunWithCredentials). The set replaces model/provider
	// resolution for every role it covers; nothing is merged with config
	// or environment credentials, and roles it does not cover fall back
	// to the ordinary resolution path. Ordinary Run leaves it nil and
	// behaves exactly as before.
	Credentials *agent.CredentialSet
	// FailIfSessionBusy changes what happens when the resolved session
	// already has an in-process owner (AgentCoordinator.IsSessionBusy).
	// The zero value (false) keeps the historical behaviour: the prompt
	// is silently queued behind the running turn — the mailbox queue the
	// CLI and the web server rely on. true rejects the request
	// immediately, before any turn goroutine is started, with an error
	// wrapping agent.ErrSessionBusy. The SDK's Run/RunWithCredentials set
	// it so embedders get a fail-fast answer instead of a hidden queue.
	FailIfSessionBusy bool
	// Origin marks the entry channel of this request
	// (message.OriginCLI/Web/SDK). Persisted on the session this run
	// creates or attaches to, and stamped on the user message the turn
	// creates. The zero value (unspecified) preserves the historical
	// behaviour. The SDK's Run/RunWithCredentials default it to
	// message.OriginSDK when the caller left it unspecified.
	Origin message.Origin
}

// RunLoopControls bundles the twelve loop-private RunRequest controls
// behind an exported accessor pair so the control plane can move to the
// apprun package (design §3.3) without any root code touching
// child-private fields.
type RunLoopControls struct { // exactly the 12 private controls, ≤12 members
	OnSessionResolved func(string) error  // old onSessionResolved
	CaptureResult     bool                // old captureResult
	LoopTurn          bool                // old loopTurn
	DrainTurn         bool                // old drainTurn
	ReviewerTurn      bool                // old reviewerTurn
	NudgeTurn         bool                // old nudgeTurn
	ReportTurn        bool                // old reportTurn
	DeferReviewer     bool                // old deferReviewer
	ReviewerConfig    bool                // old reviewerConfig
	ReviewerReport    string              // old reviewerReport
	ReviewBasis       *review.ReviewBasis // old reviewBasis
	OnTurnSubmitted   func()              // old onTurnSubmitted
}

// LoopControls returns the request's loop-private controls.
func (r RunRequest) LoopControls() RunLoopControls {
	return RunLoopControls{
		OnSessionResolved: r.onSessionResolved,
		CaptureResult:     r.captureResult,
		LoopTurn:          r.loopTurn,
		DrainTurn:         r.drainTurn,
		ReviewerTurn:      r.reviewerTurn,
		NudgeTurn:         r.nudgeTurn,
		ReportTurn:        r.reportTurn,
		DeferReviewer:     r.deferReviewer,
		ReviewerConfig:    r.reviewerConfig,
		ReviewerReport:    r.reviewerReport,
		ReviewBasis:       r.reviewBasis,
		OnTurnSubmitted:   r.onTurnSubmitted,
	}
}

// SetLoopControls writes the request's loop-private controls.
func (r *RunRequest) SetLoopControls(c RunLoopControls) {
	r.onSessionResolved = c.OnSessionResolved
	r.captureResult = c.CaptureResult
	r.loopTurn = c.LoopTurn
	r.drainTurn = c.DrainTurn
	r.reviewerTurn = c.ReviewerTurn
	r.nudgeTurn = c.NudgeTurn
	r.reportTurn = c.ReportTurn
	r.deferReviewer = c.DeferReviewer
	r.reviewerConfig = c.ReviewerConfig
	r.reviewerReport = c.ReviewerReport
	r.reviewBasis = c.ReviewBasis
	r.onTurnSubmitted = c.OnTurnSubmitted
}

// MutationFree reports a follow-up call of a `rush run` invocation (a Drain
// iteration, the loop's reviewer pass, todo reminder or report recovery): the
// invocation's own session setup --
// system prompt, reasoning effort, model slots, cancel flag, budget,
// ended_reason -- ran once with the first turn and is not repeated.
func (r RunRequest) MutationFree() bool {
	return r.drainTurn || r.reviewerTurn || r.nudgeTurn || r.reportTurn
}

// C6 (design §3.1): the child-owned LoopHost with 12 exported methods.
// Nothing consumes it before the C7 cutover (RunLoop.host retype);
// the root loopHost adapter implements both method sets (lowercase set
// stays in app_bridge.go for cliLoop and test hosts).
type LoopHost interface {
	ExecuteRun(ctx context.Context, req RunRequest) (*review.RunResult, error)
	DrainPendingBeforeRun(ctx context.Context, sessionID string) error
	WaitLocalOwnerReleased(ctx context.Context, sessionID string) error
	CaptureReviewBasis(ctx context.Context, role config.SelectedModelType, prompt string, start time.Time) *review.ReviewBasis
	AttachReview(ctx context.Context, final *review.RunResult, sessionID, reviewText string, stderr io.Writer)
	ReconcileTerminalMessage(ctx context.Context, sessionID string, baselineIDs map[string]struct{}, baselineKnown bool, runStart time.Time, ownID string, ownIDs map[string]struct{}) (TerminalReconciliation, error)
	CollectSubAgentOutputs(ctx context.Context, parentSessionID string) []review.SubAgentOutput
	SubAgentSummaryStats(ctx context.Context, parentSessionID string) (count int, totalChars int)
	FindOrphanPartial(ctx context.Context, sessionID string) *review.RecoveredPartial
	BatchCutoverWriter() *sql.DB
	BatchCutoverReader(writer *sql.DB) *sql.DB
	BatchFinishedWork(ctx context.Context, sessionID string) ([]appbatch.QuotaWorkRow, bool, error)
}

// C6 (design §5): turnRunFunc is the child-owned shape of the per-turn
// runner the phase loop hands to its turn goroutine. The root keeps its
// own same-shaped turnRunFunc until the C7 cutover; the two named types
// are mutually assignable (identical underlying type).
type turnRunFunc func(ctx context.Context, sessionID, prompt string) (*fantasy.AgentResult, error)

// C6.5 (design §3.5): the run-loop test seams move to exported apprun vars
// so both the root invoke sites and the package-app test assigners retarget
// (and the loop file can move at C7 without a root dependency).
var (
	// MessageEventsClosedSeam is a test-only hook fired once, the first time
	// RunNonInteractive's event loop observes messageEvents closed (H-2, task
	// #779). nil in production. Lets tests assert the closed-channel branch was
	// actually taken exactly once (not spun on) rather than only inferring it
	// from wall-clock loop termination.
	MessageEventsClosedSeam func()
	// ExecuteRunBeforeTurnLaunchSeam is a test-only hook called after the live
	// message subscription is installed and immediately before the turn starts.
	// nil in production.
	ExecuteRunBeforeTurnLaunchSeam func()
	// ExecuteRunDoneCaseSeam is a test-only hook invoked after the done result is
	// selected and before queued message events are drained. nil in production.
	ExecuteRunDoneCaseSeam func()
)

// TurnRunFunc converts a same-shaped root turn-runner into the child-owned
// turnRunFunc (the two named types share an identical underlying type; Go
// requires an explicit conversion between two named types).
func TurnRunFunc(fn func(ctx context.Context, sessionID, prompt string) (*fantasy.AgentResult, error)) turnRunFunc {
	return fn
}
