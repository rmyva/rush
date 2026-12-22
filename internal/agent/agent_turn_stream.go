package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	mailboxpkg "github.com/PHPCraftdream/rush/internal/agent/runtime/exec/mailbox"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/sessionprompt"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/turnstep"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/watchdog"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"

	"charm.land/fantasy"
	"charm.land/fantasy/providers/anthropic"
	"charm.land/fantasy/providers/google"
	"charm.land/fantasy/providers/openai"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchcore/finalize"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst/gate"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/promptcache"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/retrycls"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/transportnote"
	"github.com/PHPCraftdream/rush/internal/session"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// Fork patch (#1147): models sometimes hallucinate tool names. Suggesting a
// nearby real name (or listing available tools) lets them self-correct.

// toolNameSuggestion returns the closest available tool name for missing,
// or "" when nothing is close enough. "Close" means: case-insensitive
// prefix match within two characters of extra length, or edit distance
// of at most two (so "gash"→"bash", "brep"→"grep", but a wholly unrelated
// name gets no guess — a wrong guess costs more than a list).
func toolNameSuggestion(missing string, available []string) string {
	missing = strings.ToLower(missing)
	best := ""
	bestDist := -1
	for _, candidate := range available {
		lower := strings.ToLower(candidate)
		if strings.HasPrefix(lower, missing) || strings.HasPrefix(missing, lower) {
			if abs(len(lower)-len(missing)) <= 2 {
				return candidate
			}
		}
		dist := levenshtein(missing, lower)
		if dist <= 2 && (bestDist == -1 || dist < bestDist) {
			best = candidate
			bestDist = dist
		}
	}
	return best
}

// augmentUnknownToolResult enriches fantasy's bare "tool not found: X"
// with a nearby name or the available-tool list; other results pass through.
func (a *sessionAgent) augmentUnknownToolResult(result message.ToolResult) message.ToolResult {
	if !result.IsError {
		return result
	}
	missing, ok := strings.CutPrefix(result.Content, "tool not found: ")
	if !ok || missing == "" || strings.ContainsAny(missing, " \n") {
		return result
	}
	var available []string
	for _, tool := range a.tools.Copy() {
		available = append(available, tool.Info().Name)
	}
	if suggestion := toolNameSuggestion(missing, available); suggestion != "" {
		result.Content = fmt.Sprintf(
			"tool not found: %q — did you mean %q? (no tool with that name exists in this session)",
			missing, suggestion,
		)
		return result
	}
	result.Content = fmt.Sprintf(
		"tool not found: %q — no close match exists. Available tools: %s",
		missing, strings.Join(available, ", "),
	)
	return result
}

func abs(n int) int {
	if n < 0 {
		return -n
	}
	return n
}

func levenshtein(a, b string) int {
	if a == b {
		return 0
	}
	prev := make([]int, len(b)+1)
	curr := make([]int, len(b)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(a); i++ {
		curr[0] = i
		for j := 1; j <= len(b); j++ {
			cost := 1
			if a[i-1] == b[j-1] {
				cost = 0
			}
			curr[j] = min(prev[j]+1, curr[j-1]+1, prev[j-1]+cost)
		}
		prev, curr = curr, prev
	}
	return prev[len(b)]
}

// compositionPhase replaces runTurn's original bare bool sawToolBoundary.
// The two states are exactly the two the bool encoded; this only makes the
// callback code that flips it self-documenting at each of its five call
// sites (OnTextDelta, OnToolInputStart, OnToolCall, OnToolResult,
// OnStepFinish — one more than an earlier pass over this function counted,
// since OnToolInputStart is also a boundary).
type compositionPhase int

const (
	// phaseToolBoundary means the stream just crossed a tool call/result
	// boundary, or a step just finished: the NEXT text delta starts a new
	// "final composition" span and should log its start.
	phaseToolBoundary compositionPhase = iota
	// phaseComposing means the current span's start was already logged;
	// further text deltas append silently.
	phaseComposing
)

// turnStreamConfig groups newTurnStream's inputs. Several are identically
// typed func() callbacks (bumpActivity/toolStarted/toolFinished/
// startCheckpoint/stopCheckpoint); a plain struct literal with field names
// prevents them from being silently transposed the way same-typed
// constructor positional arguments could be.
type turnStreamConfig struct {
	a      *sessionAgent
	ctx    context.Context
	genCtx context.Context
	cancel context.CancelFunc
	call   SessionAgentCall
	genID  uint64
	stall  *activeStallClock
	// att is the Drain leg being accounted (nil for any other call).
	att *drainAttempt
	// fatalTools records the turn-ending tool error (tool_fatal_error.go).
	fatalTools *toolwrap.FatalToolCollector

	smartModel      Model
	promptPrefix    string
	historyIDs      map[string]struct{}
	currentSession  coresession.Session
	recovery        *codexRecoveryState
	bumpActivity    func()
	toolStarted     func()
	toolFinished    func()
	startCheckpoint func()
	stopCheckpoint  func()
	notifyUI        func() error
	drainPendingUI  func()

	wd               watchdog.StreamWatchdog
	watchdogCauseVal *atomic.Int32
	toolMaxDuration  time.Duration
	timeoutHardCap   time.Duration
	idleTimeout      time.Duration
}

// turnStream is runTurn's fantasy.AgentStreamCall callback state, all in one
// type because the callbacks do not divide along topic (streaming vs. tools
// vs. step-lifecycle) the way their names suggest — they divide along
// OWNERSHIP instead. An earlier plan gave each theme its own type
// (streamRouter/toolsRouter/stepRouter); it was dropped because the theme
// boundary does not match the ownership boundary — e.g. compositionPhase
// above is written from five callbacks spanning all three proposed themes.
//
// Fields fall into three groups:
//
//   - callback-sequence only, no lock: fantasy invokes every callback for
//     one agent.Stream call sequentially from a single loop, never
//     concurrently with each other, so state touched only from inside
//     these methods needs no lock. currentSession belongs here too — it
//     looks turn-wide-shared, but nothing outside this callback sequence
//     ever reads or writes it (the ticker goroutines below only touch
//     currentAssistant), so the original code never locked it either.
//   - shared with this turn's ticker goroutines (turnCheckpointWriter,
//     turnUINotifier, peakHoursWatcher) and so always touched under mu:
//     currentAssistant.
//   - stepMessages/stepTools: written under mu in prepareStep, read
//     without mu in onStepFinish's applyStepUsage. Investigated as task
//     #941: not a real race despite the asymmetry — prepareStep and
//     onStepFinish for a given step (and across steps) never run
//     concurrently with EACH OTHER (same "fantasy invokes every callback
//     sequentially from one loop" guarantee documented on recordStepFinish
//     below), and no ticker goroutine reads either field directly; every
//     value handed to scheduleCacheKeepAlive is a slice-header copy, not a
//     pointer back into these fields. The mu.Lock is vestigial but retained
//     to avoid an unrelated change.
type turnStream struct {
	a      *sessionAgent
	ctx    context.Context // outer ctx: survives genCtx's cancellation, used where a write must land even mid-cancel
	genCtx context.Context // this turn's cancelable ctx
	cancel context.CancelFunc
	call   SessionAgentCall
	genID  uint64
	stall  *activeStallClock
	att    *drainAttempt

	fatalTools      *toolwrap.FatalToolCollector
	askStepRegistry agentcall.AskStepRegistry

	finalization      *finalize.FinalizationExecution
	finalizationStamp gate.Stamp
	// finalizationCandidate is the last committed candidate of this turn.
	finalizationCandidate finalize.PersistedFinalizationCandidate
	fenceCheckpoint       func() int64

	smartModel   Model
	promptPrefix string

	historyIDs map[string]struct{}

	bumpActivity    func()
	toolStarted     func()
	toolFinished    func()
	startCheckpoint func()
	stopCheckpoint  func()
	notifyUI        func() error
	drainPendingUI  func()

	wd               watchdog.StreamWatchdog
	watchdogCauseVal *atomic.Int32
	toolMaxDuration  time.Duration
	timeoutHardCap   time.Duration
	idleTimeout      time.Duration

	// callback-sequence-only state — see doc above.
	phase               compositionPhase
	stepHistory         []fantasy.StepResult
	loopDetected        bool
	loopDetail          loopDetail
	sanitizedToolCalls  map[string]bool
	shouldSummarize     bool
	silentCompactNeeded bool
	currentSession      coresession.Session
	recovery            *codexRecoveryState
	runTotalTokens      int64

	// progress is the in-turn progress guard's state (turn_progress_guard.go).
	// Scoped to ONE turn — a new turn starts from zero, cross-turn chains are
	// #1113's business. Written only by prepareStep (coverage resets, the
	// guard snapshot) and by onStepFinish's recordStepHistory (the step's class,
	// the streak, stopped), read by StopWhen: the same sequential callback
	// sequence as stepHistory/loopDetected above, so it needs no lock either.
	// The guard snapshot itself (progress.guard) is a plain value handed to the
	// step's tool wrappers, which may run concurrently for parallel tools.
	progress turnProgress

	// carriedSplices is every mid-turn insertion (notice pulls AND mailbox
	// injects) this turn's PrepareStep has spliced into a step's prompt,
	// each with the position it landed at (phase-4 step 3, doc sec.3.4's
	// second bullet). fantasy builds each step's input as initialPrompt +
	// step responses, so a splice made at one step's boundary is otherwise
	// visible to that ONE step only; spliceCarried re-inserts every one at
	// its original position at every later step's boundary (BEFORE window
	// trimming and cache marking). Callback-sequence-only state, like
	// stepHistory above.
	carriedSplices []carriedSplice

	// currentAssistant is shared with the ticker goroutines; every touch,
	// from ANY goroutine including these callbacks, holds mu.
	mu               sync.Mutex
	currentAssistant *message.Message
	// retryStale arms the lazy truncation of the cut attempt's streamed
	// content after a provider retry: onRetry sets it, the retried
	// attempt's first content callback consumes it, and the per-step
	// reset (beginAssistantStep) clears it so it can never leak into a
	// later step. Kept under mu alongside the currentAssistant it acts
	// on, though the callbacks themselves are sequential.
	retryStale bool
	// toolInput stops a degenerate stream of tool-call arguments.
	toolInput *retrycls.ToolInputGuard
	// promptInHistory: a re-issued step finds the user message in its reloaded history.
	promptInHistory bool

	// See the struct doc's third bullet: asymmetric locking preserved as-is.
	stepMessages []fantasy.Message
	stepTools    []fantasy.AgentTool
	// Sequential PrepareStep/OnStepFinish state; never read by tickers.
	cacheDiagnostic      promptcache.CachePreparedDiagnostic
	cachePreparedAt      time.Time
	cachePrepareDuration time.Duration
	// toolReceipts is the per-step receipt sink installed by
	// prepareStepWithToolReceipts and consumed by call ID in onToolResult;
	// toolResultErr latches the first fused-persistence failure so the NEXT
	// PrepareStep surfaces it (fantasy ignores OnToolResult errors).
	toolResultMu  sync.Mutex
	toolReceipts  *toolResultReceiptSink
	toolResultErr error
}

func (ts *turnStream) logCacheStepUsage(usage fantasy.Usage, estimated bool, metadata fantasy.ProviderMetadata) {
	ts.noteCacheRequest(usage, estimated, metadata)
	if !slog.Default().Enabled(context.Background(), slog.LevelDebug) {
		return
	}
	d := ts.cacheDiagnostic
	provider := promptcache.ProviderName(ts.smartModel.Model)
	var cachedTokens any
	if observed := promptcache.ObservedCacheReadTokens(usage, estimated, provider, metadata); observed != nil {
		cachedTokens = *observed
	}
	slog.Debug("agent: prompt cache observation",
		"session_hash", coresession.HashID(ts.call.SessionID),
		"provider", ts.smartModel.ModelCfg.Provider,
		"model", ts.smartModel.ModelCfg.Model,
		"prefix_fingerprint", d.PrefixFingerprint,
		"tools_fingerprint", d.ToolsFingerprint,
		"prefix_logical_bytes", d.PrefixBytes,
		"tools_logical_bytes", d.ToolsBytes,
		"message_logical_bytes", d.MessageBytes,
		"tool_count", d.ToolCount,
		"prepare_ms", ts.cachePrepareDuration.Milliseconds(),
		"step_elapsed_ms", time.Since(ts.cachePreparedAt).Milliseconds(),
		"cached_tokens", cachedTokens,
		"estimated", estimated,
		"semantic_invalidation_expectation", "changed prefix or tool definitions may invalidate reuse; counters do not identify the cause",
		"byte_measurement", "logical JSON, not wire bytes or cache savings")
}

// A request whose provider-reported cache read is below cacheMissRatioPercent of
// its prompt, on a prompt of at least cacheMissMinPromptTokens, is logged once
// as a miss together with what changed since the previous request of the same
// session. The log line answers the one question usage counters cannot: did we
// send a different prefix, or did the provider drop a prefix we kept stable.
// Independently, every non-estimated usage with a positive prompt also emits
// one INFO `agent: cache request` line joined with transport facts, labeled
// with its cache evidence (reported / explicit_zero / unreported_zero),
// including zero reads without typed proof.
func (ts *turnStream) noteCacheRequest(usage fantasy.Usage, estimated bool, metadata fantasy.ProviderMetadata) {
	ts.noteCacheRequestAt(usage, estimated, metadata, time.Now())
}

func (ts *turnStream) noteCacheRequestAt(usage fantasy.Usage, estimated bool, metadata fantasy.ProviderMetadata, observedAt time.Time) {
	d := ts.cacheDiagnostic
	sessionHash := coresession.HashID(ts.call.SessionID)
	model := ts.smartModel.ModelCfg.Provider + "/" + ts.smartModel.ModelCfg.Model
	provider := promptcache.ProviderName(ts.smartModel.Model)
	var cur, prev *promptcache.CacheRequestObs
	if d.PrefixFingerprint != "" || len(d.MessageDigests) > 0 {
		cur = promptcache.NewCacheRequestObs(d, model, observedAt)
		prev = promptcache.SwapCacheObs(sessionHash, cur)
	}
	evidence, cached := promptcache.CacheEvidence(usage, estimated, provider, metadata)
	prompt := usage.InputTokens + usage.CacheReadTokens + usage.CacheCreationTokens
	if evidence == "" || prompt <= 0 {
		// Estimated usage, or nothing to count: no INFO line; drop any
		// transport note so a later request cannot inherit these facts.
		transportnote.TakeTransport(sessionHash)
		return
	}
	note, hasNote := transportnote.TakeTransport(sessionHash)
	promptcache.LogCacheRequest(promptcache.CacheRequestLog{SessionHash: sessionHash, Model: model, PreparedAt: ts.cachePreparedAt, Prev: prev, Transport: note, HasTransport: hasNote, PromptTokens: prompt, CachedTokens: cached, Evidence: evidence})
	if evidence == promptcache.CacheEvidenceUnreportedZero {
		return
	}
	// cur == nil (not prev): a first diagnostic-bearing request keeps its miss line.
	if cur == nil || prompt < promptcache.CacheMissMinPromptTokens || cached*100 >= prompt*promptcache.CacheMissRatioPercent {
		return
	}
	cause, common := promptcache.ClassifyCacheMiss(prev, cur)
	idle, idleKnown := promptcache.CacheIdleSeconds(ts.cachePreparedAt, prev)
	promptcache.LogCacheMiss(promptcache.CacheMissLog{
		SessionHash: sessionHash, Model: model, PromptTokens: prompt, CachedTokens: cached, Cause: cause,
		Messages: len(cur.Digests), Common: common, Idle: idle, IdleKnown: idleKnown, PrevMessages: prev.MessageCount(),
		Cur: cur, Prev: prev,
	})
}

func newTurnStream(cfg turnStreamConfig) *turnStream {
	return &turnStream{
		a:                  cfg.a,
		ctx:                cfg.ctx,
		genCtx:             cfg.genCtx,
		cancel:             cfg.cancel,
		call:               cfg.call,
		att:                cfg.att,
		fatalTools:         cfg.fatalTools,
		finalization:       finalizationExecutionFor(cfg.ctx, cfg.call),
		genID:              cfg.genID,
		stall:              cfg.stall,
		smartModel:         cfg.smartModel,
		promptPrefix:       cfg.promptPrefix,
		historyIDs:         cfg.historyIDs,
		currentSession:     cfg.currentSession,
		recovery:           cfg.recovery,
		bumpActivity:       cfg.bumpActivity,
		toolStarted:        cfg.toolStarted,
		toolFinished:       cfg.toolFinished,
		startCheckpoint:    cfg.startCheckpoint,
		stopCheckpoint:     cfg.stopCheckpoint,
		notifyUI:           cfg.notifyUI,
		drainPendingUI:     cfg.drainPendingUI,
		wd:                 cfg.wd,
		watchdogCauseVal:   cfg.watchdogCauseVal,
		toolMaxDuration:    cfg.toolMaxDuration,
		timeoutHardCap:     cfg.timeoutHardCap,
		idleTimeout:        cfg.idleTimeout,
		phase:              phaseToolBoundary,
		sanitizedToolCalls: make(map[string]bool),
		runTotalTokens:     cfg.call.RecoverySpentTokens,
	}
}

// streamCall builds the fantasy.AgentStreamCall for this turn's agent.Stream
// invocation. Once every callback is a turnStream method value instead of a
// closure, this is the whole "router": one flat struct literal, no branching.
func (ts *turnStream) streamCall(history []fantasy.Message, files []fantasy.FilePart, maxOutputTokens *int64) fantasy.AgentStreamCall {
	prompt := message.PromptWithTextAttachments(ts.call.Prompt, ts.call.Attachments)
	if ts.call.RecoveryContinuation {
		prompt = codexRecoveryNudge
	} else if ts.promptInHistory {
		prompt = ""
	} else if _, present := ts.historyIDs[ts.call.ExistingMessageID]; ts.call.ExistingMessageID != "" && present {
		prompt = ""
	}
	return fantasy.AgentStreamCall{
		MaxRetries:       &agentcall.ProviderMaxRetries,
		Prompt:           prompt,
		Files:            files,
		Messages:         history,
		Headers:          sessionHeaders(ts.call.SessionID),
		ProviderOptions:  ts.call.ProviderOptions,
		MaxOutputTokens:  maxOutputTokens,
		TopP:             ts.call.TopP,
		Temperature:      ts.call.Temperature,
		PresencePenalty:  ts.call.PresencePenalty,
		TopK:             ts.call.TopK,
		FrequencyPenalty: ts.call.FrequencyPenalty,
		PrepareStep:      ts.prepareStepWithToolReceipts,
		OnReasoningStart: ts.onReasoningStart,
		OnReasoningDelta: ts.onReasoningDelta,
		OnReasoningEnd:   ts.onReasoningEnd,
		OnTextDelta:      ts.onTextDelta,
		OnToolInputStart: ts.onToolInputStart,
		OnToolInputDelta: ts.onToolInputDelta,
		OnToolInputEnd:   ts.onToolInputEnd,
		OnRetry:          ts.onRetry,
		OnWarnings:       ts.onWarnings,
		OnToolCall:       ts.onToolCall,
		OnToolResult:     ts.onToolResult,
		OnStepFinish:     ts.onStepFinish,
		StopWhen:         ts.stopConditions(),
	}
}

type toolReceiptContextKey struct{}

type toolResultReceiptSink = batchmeta.ReceiptSink

func (ts *turnStream) prepareStepWithToolReceipts(ctx context.Context, opts fantasy.PrepareStepFunctionOptions) (context.Context, fantasy.PrepareStepResult, error) {
	ts.toolResultMu.Lock()
	priorErr := ts.toolResultErr
	ts.toolResultMu.Unlock()
	if priorErr != nil {
		return ctx, fantasy.PrepareStepResult{}, priorErr
	}
	sink := &toolResultReceiptSink{}
	ts.toolResultMu.Lock()
	ts.toolReceipts = sink
	ts.toolResultMu.Unlock()
	updated, prepared, err := ts.prepareStep(ctx, opts)
	if err != nil {
		return updated, prepared, err
	}
	prepared.Tools = toolwrap.WithFatalToolErrors(prepared.Tools, ts.fatalTools)
	return context.WithValue(updated, toolReceiptContextKey{}, sink), prepared, nil
}

// takeToolReceipt removes THIS step's receipt for the call, if the delivery
// registered one. The sink is per-step and installed only by
// prepareStepWithToolReceipts, so it never leaks across steps or turns.
func (ts *turnStream) takeToolReceipt(callID string) (batchmeta.Receipt, bool) {
	ts.toolResultMu.Lock()
	sink := ts.toolReceipts
	ts.toolResultMu.Unlock()
	if sink == nil {
		return batchmeta.Receipt{}, false
	}
	return sink.Take(callID)
}

func (ts *turnStream) recordToolReceiptError(err error) {
	if err == nil {
		return
	}
	ts.toolResultMu.Lock()
	if ts.toolResultErr == nil {
		ts.toolResultErr = err
	}
	ts.toolResultMu.Unlock()
}

// beginAssistantStep installs a freshly created step assistant row as the
// stream target and resets per-step callback state: a retry flag armed by
// an earlier step's failed attempt must never truncate this step's content.
func (ts *turnStream) beginAssistantStep(msg *message.Message) {
	ts.mu.Lock()
	ts.currentAssistant = msg
	ts.retryStale = false
	ts.toolInput.BeginStep()
	ts.mu.Unlock()
}

func (ts *turnStream) onReasoningStart(id string, reasoning fantasy.ReasoningContent) error {
	ts.bumpActivity()
	ts.stall.RecordStreamEvent("reasoning_start")
	slog.Debug("agent: OnReasoningStart called", "id", id)
	ts.mu.Lock()
	// ReasoningStart carries the retried attempt's first reasoning text and persists immediately, so
	// the lazy truncation fires here too — before that text lands. Its own Update below then persists
	// the already-truncated state; no extra write is needed.
	ts.truncateStaleRetryContentLocked()
	ts.currentAssistant.StartReasoningContent(reasoning.Text)
	if anthropicData, ok := reasoning.ProviderMetadata[anthropic.Name]; ok {
		if metadata, ok := anthropicData.(*anthropic.ReasoningOptionMetadata); ok && metadata.RedactedData != "" {
			ts.currentAssistant.SetReasoningRedactedData(metadata.RedactedData)
		}
	}
	snap := ts.currentAssistant.Clone()
	ts.mu.Unlock()
	return ts.a.messages.Update(ts.genCtx, snap)
}

func (ts *turnStream) onReasoningDelta(id string, text string) error {
	ts.bumpActivity()
	ts.stall.RecordStreamEvent("reasoning_delta")
	if ts.stall != nil {
		ts.stall.AddReasoning(int64(len(text))) // diagnostics only: never moves lastProgress
	}
	slog.Debug("agent: OnReasoningDelta called", "len", len(text))
	ts.mu.Lock()
	truncSnap := ts.truncateStaleRetryContentLocked()
	ts.currentAssistant.AppendReasoningContent(text)
	ts.mu.Unlock()
	ts.persistTruncatedRetrySnap(truncSnap)
	return ts.notifyUI()
}

func (ts *turnStream) onReasoningEnd(id string, reasoning fantasy.ReasoningContent) error {
	ts.bumpActivity()
	ts.stall.RecordStreamEvent("reasoning_end")
	ts.mu.Lock()
	// handle anthropic signature
	if anthropicData, ok := reasoning.ProviderMetadata[anthropic.Name]; ok {
		if reasoning, ok := anthropicData.(*anthropic.ReasoningOptionMetadata); ok {
			ts.currentAssistant.AppendReasoningSignature(reasoning.Signature)
			if reasoning.RedactedData != "" {
				ts.currentAssistant.SetReasoningRedactedData(reasoning.RedactedData)
			}
		}
	}
	if googleData, ok := reasoning.ProviderMetadata[google.Name]; ok {
		if reasoning, ok := googleData.(*google.ReasoningMetadata); ok {
			ts.currentAssistant.AppendThoughtSignature(reasoning.Signature, reasoning.ToolID)
		}
	}
	if openaiData, ok := reasoning.ProviderMetadata[openai.Name]; ok {
		if reasoning, ok := openaiData.(*openai.ResponsesReasoningMetadata); ok {
			ts.currentAssistant.SetReasoningResponsesData(reasoning)
		}
	}
	ts.currentAssistant.FinishThinking()
	snap := ts.currentAssistant.Clone()
	ts.mu.Unlock()
	return ts.a.messages.Update(ts.genCtx, snap)
}

func (ts *turnStream) onTextDelta(id string, text string) error {
	ts.bumpActivity()
	ts.stall.RecordStreamEvent("text_delta")
	ts.stall.MarkProgress()
	// Fork patch: batch 8 — start the checkpoint ticker on the
	// first text delta of this step (lazily, once only).
	ts.startCheckpoint()
	ts.mu.Lock()
	// First content delta after a retry: drop the cut attempt's
	// streamed text/reasoning before the retry's own delta lands.
	// Revert check: without this the saved answer reads as the cut
	// attempt's partial followed by the retry's full answer.
	truncSnap := ts.truncateStaleRetryContentLocked()
	// Fork patch: batch 8 — emit final-composition log at most
	// once per step, on the first text delta after a tool boundary.
	if ts.phase == phaseToolBoundary && ts.currentAssistant != nil {
		ts.phase = phaseComposing
		slog.Info(
			"agent: final composition started",
			"session_id", ts.call.SessionID,
			"message_id", ts.currentAssistant.ID,
			"chars_in_message_so_far", len(ts.currentAssistant.FullText()),
		)
	}
	// Strip leading newline from initial text content. This is is
	// particularly important in non-interactive mode where leading
	// newlines are very visible.
	if len(ts.currentAssistant.Parts) == 0 {
		text = strings.TrimPrefix(text, "\n")
	}

	ts.currentAssistant.AppendContent(text)
	ts.mu.Unlock()
	ts.persistTruncatedRetrySnap(truncSnap)
	return ts.notifyUI()
}

func (ts *turnStream) onToolInputStart(id string, toolName string) error {
	ts.bumpActivity()
	ts.stall.RecordStreamEvent("tool_input_start")
	ts.phase = phaseToolBoundary // Fork patch: batch 8
	toolCall := message.ToolCall{
		ID:               id,
		Name:             toolName,
		ProviderExecuted: false,
		Finished:         false,
	}
	ts.mu.Lock()
	ts.toolInput.Start(id, toolName)
	ts.currentAssistant.AddToolCall(toolCall)
	snap := ts.currentAssistant.Clone()
	ts.mu.Unlock()
	// Parent ctx instead of genCtx so the update succeeds even if the request is canceled mid-stream.
	return ts.a.messages.Update(ts.ctx, snap)
}

func (ts *turnStream) onToolInputDelta(id string, delta string) error {
	ts.bumpActivity()
	ts.stall.RecordStreamEvent("tool_input_delta")
	ts.mu.Lock()
	ts.currentAssistant.AppendToolCallInput(id, delta)
	err := ts.toolInput.Delta(id, len(delta)) // an error ends the step before any of its calls runs
	ts.mu.Unlock()
	return err // don't spam DB on every delta; ToolInputEnd will persist
}

func (ts *turnStream) onToolInputEnd(id string) error {
	ts.bumpActivity()
	ts.stall.RecordStreamEvent("tool_input_end")
	ts.mu.Lock()
	ts.toolInput.End(id)
	ts.currentAssistant.FinishToolCall(id)
	snap := ts.currentAssistant.Clone()
	ts.mu.Unlock()
	return ts.a.messages.Update(ts.genCtx, snap)
}

func (ts *turnStream) onRetry(err *fantasy.ProviderError, delay time.Duration) {
	ts.bumpActivity()
	ts.stall.RecordStreamEvent("retry")
	slog.Warn("Provider request failed, retrying", sessionprompt.ProviderRetryLogFields(err, delay)...)
	// fantasy re-runs the whole step on the SAME callbacks (its retry wraps Stream+processStepStream;
	// PrepareStep is not re-run), so the cut attempt's partial text/reasoning would ride under the
	// retry's deltas. Arming only — truncation happens lazily on the retried attempt's first content
	// callback; if the retries fail and no delta ever follows, the partial stays for the coordinator.
	ts.markRetryStale()
}

func (ts *turnStream) markRetryStale() {
	ts.mu.Lock()
	ts.retryStale = true
	ts.toolInput.BeginStep()
	ts.mu.Unlock()
}

// discardCutToolCalls removes the calls of a cut step from its row: none of them
// ran, and their arguments must not return to the model with the history.
func (ts *turnStream) discardCutToolCalls(hit *retrycls.RunawayToolInputError) {
	slog.Warn("agent: tool-call arguments cut before execution", "session_id", ts.call.SessionID, "tool", hit.Tool, "reason", hit.Reason)
	ts.mu.Lock()
	ts.currentAssistant.SetToolCalls(nil)
	if !ts.currentAssistant.IsFinished() {
		ts.currentAssistant.AddFinish(message.FinishReasonError, retrycls.RunawayToolInputFinishTitle, hit.Error())
	}
	snap := ts.currentAssistant.Clone()
	ts.mu.Unlock()
	if err := ts.a.messages.Update(ts.ctx, snap); err != nil {
		slog.Warn("agent: failed to persist a cut step", "session_id", ts.call.SessionID, "err", err)
	}
}

// truncateStaleRetryContentLocked drops the cut attempt's streamed
// text/reasoning on the first content callback of a retried attempt. Lazy
// by design: if no delta ever follows the retry, the partial stays in the
// message for the coordinator's continuation. Tool-call parts are kept —
// orphaned ones are filtered later by preparePrompt's orphaned-tool-call
// filters. Returns a snapshot of the truncated state to persist, or nil
// when nothing was armed or nothing was removed. Call with ts.mu held.
func (ts *turnStream) truncateStaleRetryContentLocked() *message.Message {
	if !ts.retryStale || ts.currentAssistant == nil {
		return nil
	}
	ts.retryStale = false
	if !ts.currentAssistant.TruncateStreamedContent() {
		return nil
	}
	snap := ts.currentAssistant.Clone()
	return &snap
}

// persistTruncatedRetrySnap lands the truncated snapshot on the outer ctx —
// it must survive a mid-stream cancel, like onToolInputStart's write.
func (ts *turnStream) persistTruncatedRetrySnap(snap *message.Message) {
	if snap == nil {
		return
	}
	if updateErr := ts.a.messages.Update(ts.ctx, *snap); updateErr != nil {
		slog.Warn("agent: failed to persist truncated assistant after retry",
			"session_id", ts.call.SessionID, "message_id", snap.ID, "err", updateErr)
	}
}

func (ts *turnStream) onWarnings(warnings []fantasy.CallWarning) error {
	ts.stall.RecordStreamEvent("provider_warning")
	for _, w := range warnings {
		slog.Warn("Provider warning", "type", w.Type, "message", w.Message)
	}
	return nil
}

func (ts *turnStream) onToolCall(tc fantasy.ToolCallContent) error {
	ts.bumpActivity()
	ts.stall.RecordStreamEvent("tool_call")
	// Pause the stall watchdog until the tool result arrives (OnToolResult); fantasy fires every
	// OnToolCall for a step before executing any tool, so this brackets the whole executeTools
	// window. The same toolMaxDuration cap bounds every tool, incl. sub-agent delegation
	// (toolExecutionMaxDefault's doc in agent.go).
	ts.toolStarted()
	ts.stall.ToolEnter(tc.ToolName, tc.ToolCallID)
	ts.stall.MarkProgress()
	ts.phase = phaseToolBoundary // Fork patch: batch 8
	input, wasSanitized := sessionprompt.SanitizeToolInput(tc.ToolName, tc.ToolCallID, tc.Input)
	if wasSanitized {
		ts.sanitizedToolCalls[tc.ToolCallID] = true
	}
	toolCall := message.ToolCall{
		ID:               tc.ToolCallID,
		Name:             tc.ToolName,
		Input:            input,
		ProviderExecuted: false,
		Finished:         true,
		IssuedAt:         time.Now().Unix(),
	}
	ts.mu.Lock()
	ts.currentAssistant.AddToolCall(toolCall)
	// CHILD RA2a: exact Parts index of this tool call, keyed by id, feeds the park ask's CallPosition.
	position := -1
	for i, part := range ts.currentAssistant.Parts {
		if c, ok := part.(message.ToolCall); ok && c.ID == tc.ToolCallID {
			position = i
			break
		}
	}
	ts.askStepRegistry.RecordToolCall(tc.ToolName, tc.ToolCallID, position)
	snap := ts.currentAssistant.Clone()
	ts.mu.Unlock()
	// Parent ctx instead of genCtx so the update succeeds even if the request is canceled mid-stream.
	return ts.a.messages.Update(ts.ctx, snap)
}

func (ts *turnStream) onToolResult(result fantasy.ToolResultContent) error {
	ts.bumpActivity()
	ts.stall.RecordStreamEvent("tool_result")
	// Tool finished — resume stall watchdog, restarting its idle window so tool runtime isn't counted against the provider.
	ts.toolFinished()
	ts.stall.ToolExit()
	ts.stall.MarkProgress()
	ts.phase = phaseToolBoundary // Fork patch: batch 8
	if fatalErr := ts.fatalTools.Current(); fatalErr != nil {
		var park *agentcall.ParkOutcome
		if errors.As(fatalErr, &park) {
			return nil
		}
	}
	toolResult := ts.a.convertToToolResult(result)
	toolResult.ResultAt = time.Now().Unix()
	// Hallucinated tool names get a self-correctable answer, not a bare error.
	toolResult = ts.a.augmentUnknownToolResult(toolResult)
	if ts.sanitizedToolCalls[result.ToolCallID] {
		toolResult.Content = "Tool call failed: arguments were not valid JSON. Please check your tool call format and try again."
		toolResult.IsError = true
	}
	ts.mu.Lock()
	sessionID := ts.currentAssistant.SessionID
	ts.mu.Unlock()
	params := message.CreateMessageParams{
		Role: message.Tool,
		Parts: []message.ContentPart{
			toolResult,
		},
	}
	receipt, hasReceipt := ts.takeToolReceipt(result.ToolCallID)
	if hasReceipt {
		identity := receipt.Identity()
		if identity.Owner != sessionID || identity.ToolCallID != result.ToolCallID {
			err := errors.New("batch tool result: receipt identity mismatch")
			ts.recordToolReceiptError(err)
			return err
		}
		// Fused delivery identity: the actual tool message IS the consumed
		// delivery. Ordinary persistence is skipped for this call.
		if _, _, err := receipt.Persist(ts.ctx, params); err != nil {
			ts.recordToolReceiptError(err)
			return err
		}
		return nil
	}
	// Batch-only: a batch delivery's result was persisted above through its fused receipt (the
	// tool message IS the consumed delivery); every other result is a plain Create. The outer
	// ctx is used so the message is created even if the request is canceled mid-stream.
	_, createMsgErr := ts.a.messages.Create(ts.ctx, sessionID, params)
	return createMsgErr
}

// RunTimeoutCause remains a compatibility alias for internal/app callers,
// which still construct timeout causes through the agent package.
type RunTimeoutCause = watchdog.RunTimeoutCause

// turnCheckpointWriter is the turnstep checkpoint-writer component: the
// state and ticker goroutine live in turnstep.TurnCheckpointWriter (task
// #114); this alias keeps the root-facing name and lets finalization tests
// keep building bare zero values.
type turnCheckpointWriter = turnstep.TurnCheckpointWriter

// handleStreamFailure, persistFailureFinish and their supporting free
// functions moved to turnstep.TurnFailureHandler (task #114); this wrapper
// snapshots this turnStream's shared state into the handler on each call.
// The five host closures hide agent-package collaborators (mailbox drain,
// Codex context recovery, agent-only error-text helpers, batch reaction
// store) so the leaf stays import-cycle free.
func (ts *turnStream) handleStreamFailure(result *fantasy.AgentResult, err error, userMessageCreated bool) (*fantasy.AgentResult, SessionAgentCall, bool, error) {
	h := &turnstep.TurnFailureHandler{
		Host: turnstep.TurnFailureHost{
			DrainAfterCancel: func() (SessionAgentCall, bool) { return ts.a.getMailbox(ts.call.SessionID).DrainAfterCancel() },
			RecoverCodexContext: func(ctx context.Context, call SessionAgentCall, model Model, prefix string) (SessionAgentCall, bool, error) {
				return ts.a.recoverCodexContext(ctx, call, model, prefix, ts.recovery)
			},
			CodexContextRejected:     codexContextRejectedBeforeOutput,
			AwaitingAnswerFinishText: awaitingAnswerStoppedFinishText,
			BatchReactionStore:       func() *session.BatchStore { return batchCutoverReactionStore(ts.a.coord) },
		},
		SmartModel: agentcall.Model(ts.smartModel), Wd: ts.wd, WatchdogCauseVal: ts.watchdogCauseVal, Att: ts.att,
		GenCtx: ts.genCtx, Ctx: ts.ctx, Call: ts.call, Cancel: ts.cancel, Messages: ts.a.messages,
		SessionLock: &ts.mu, Assistant: &ts.currentAssistant,
		ToolMaxDuration: ts.toolMaxDuration, TimeoutHardCap: ts.timeoutHardCap, IdleTimeout: ts.idleTimeout,
		PromptPrefix: ts.promptPrefix, RecoveryArmed: ts.recovery != nil,
	}
	return h.HandleStreamFailure(result, err, userMessageCreated)
}

// drainDueInjects is PrepareStep's mailbox-inject drain (design §5, stage
// 2.4), pulled out into a named method for the same reason handleWatchdogFire
// below was (task #243): a test must be able to drive the REAL production
// logic instead of a copy of it. The first version of this lived inline in
// the PrepareStep closure and its tests re-implemented the drain-and-dedup
// in a local helper — a mirror that passes whether or not production still
// matches it, which is exactly the shape #243 exists to stop.
//
// The rows are ALREADY in the DB (InjectMessage persisted them via
// createUserMessage), so callers only splice them into the current prompt —
// no second Create call.
//
// Two rules, one per half of P1-1:
//   - drainInjects(genID) returns only entries stamped at or before THIS
//     turn's generation, so an inject that landed after a previous turn's
//     last PrepareStep is picked up by this turn rather than stranded (the
//     LOSS half).
//   - historyIDs skips any inject whose row the preamble's
//     getSessionMessages already loaded, so a DB write that raced ahead of
//     the preamble does not appear both in history and in the splice (the
//     DUPLICATION half).
func (a *sessionAgent) drainDueInjects(sessionID string, genID uint64, historyIDs map[string]struct{}) []message.Message {
	due := a.getMailbox(sessionID).DrainInjects(genID)
	return turnstep.DedupInjects(due, historyIDs,
		func(inj mailboxpkg.PendingInject) string { return inj.Msg.ID },
		func(inj mailboxpkg.PendingInject) message.Message { return inj.Msg },
	)
}
