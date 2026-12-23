// Compaction and summarisation: the manual /compact path under mailbox
// ownership (Summarize/runSummarize), the inline body reused by auto-summarize
// (runSummarizeBody), and the summarize-queue accessors.
package turnstep

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"charm.land/fantasy"
	"charm.land/fantasy/providers/anthropic"
	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider"
	"github.com/PHPCraftdream/rush/internal/agent/provider/codexprovider"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/drainctl"
	mailboxpkg "github.com/PHPCraftdream/rush/internal/agent/runtime/exec/mailbox"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/callbeat"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/provauth"
	"github.com/PHPCraftdream/rush/internal/kit/sync/csync"
	"github.com/PHPCraftdream/rush/internal/session/heartbeat"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// SummarizeQueuedError returns the sentinel used when a summarize request is queued.
func SummarizeQueuedError() error { return errSummarizeQueued }

var errSummarizeQueued = errors.New("summarize queued")

// TurnBudgetPort carries the admission/lifecycle seams the summarize flow
// needs from the host agent: run admission, mailbox ownership, and the
// stream-watchdog timeout configuration.
//
// The summarize flow deliberately takes two separate port interfaces instead
// of an aggregate host: TurnBudgetPort for admission/lifecycle and
// SummarizeUsagePort below for prompt/usage/body. Components take both ports
// where they need both; there is no aggregate TurnBudgetHost.
type TurnBudgetPort interface {
	TryAdmitRun() (done func(), ok bool)
	GetMailbox(sessionID string) *mailboxpkg.Mailbox
	Run(ctx context.Context, call agentcall.SessionAgentCall) (*fantasy.AgentResult, error)
	AbandonOwnershipWithHandoff(sessionID string, epoch uint64)
	EffectiveStreamWatchdogTick() time.Duration
	StreamIdleTimeoutCfg() time.Duration
	TimeoutHardCapCfg() time.Duration
	TimeoutExtendsOnProgressCfg() bool
	DataDirCfg() string
	LockOptionsCfg() []sessionlock.LockOption
}

// SummarizeUsagePort carries the prompt/usage seams the summarize flow needs
// from the host agent: prompt preparation, session/message stores, and the
// provider usage/cost accounting.
type SummarizeUsagePort interface {
	PreparePrompt(msgs []message.Message, todos []session.Todo, targetFamily string, attachments ...message.Attachment) ([]fantasy.Message, []fantasy.FilePart)
	GetSessionMessages(ctx context.Context, session session.Session) ([]message.Message, error)
	OpenrouterCost(metadata fantasy.ProviderMetadata) *float64
	UpdateSessionUsage(model agentcall.Model, sess *session.Session, usage fantasy.Usage, overrideCost *float64) float64
	RecordMessageUsage(ctx context.Context, sessionID, messageID string, model agentcall.Model, usage fantasy.Usage, costDelta float64, estimated bool)
	CompactionSessions() session.Service
	CompactionMessages() message.Service
}

// CompactionHost carries the session/message stores the silent-compaction
// and recovery paths read and write.
type CompactionHost interface {
	CompactionSessions() session.Service
	CompactionMessages() message.Service
}

type RecoveryHost interface {
	CompactionHost
	PreparePrompt(msgs []message.Message, todos []session.Todo, targetFamily string, attachments ...message.Attachment) ([]fantasy.Message, []fantasy.FilePart)
	GetSessionMessages(ctx context.Context, sess session.Session) ([]message.Message, error)
	AccountRecoverySummary(ctx context.Context, sessionID, messageID string, model agentcall.Model, usage fantasy.Usage, cost float64, snapshot session.Session) error
	CheckRecoverySummaryInput(ctx context.Context, sessionID string, summary message.Message, tail, pinned []message.Message, todos []session.Todo, state *agentcall.CodexRecoveryState) error
	CheckRecoverySummaryCost(ctx context.Context, sessionID string, maxCost, delta float64) error
	OpenrouterCost(metadata fantasy.ProviderMetadata) *float64
	UpdateSessionUsage(model agentcall.Model, sess *session.Session, usage fantasy.Usage, overrideCost *float64) float64
	RecordMessageUsage(ctx context.Context, sessionID, messageID string, model agentcall.Model, usage fantasy.Usage, costDelta float64, estimated bool)
}

type TurnBudget struct {
	// summarizeQueue holds a pending manual-summarise snapshot per session,
	// queued while the session was busy. The snapshot contains the model,
	// provider options, and prompt prefix resolved from the target session,
	// ensuring the entire summarize operation uses consistent configuration
	// regardless of concurrent SetModels calls (task #341, P1-1).
	summarizeQueue *csync.Map[string, *agentcall.SummarizeSnapshot]
}

func (t *TurnBudget) SummarizeQueue() *csync.Map[string, *agentcall.SummarizeSnapshot] {
	return t.summarizeQueue
}

// NewTurnBudget builds the component state formerly constructed inline in
// the agent root's sessionAgent literal (task #114).
func NewTurnBudget() TurnBudget {
	return TurnBudget{summarizeQueue: csync.NewMap[string, *agentcall.SummarizeSnapshot]()}
}

// SummarizeRequested admits the manual /compact through the queue path:
// busy sessions get the snapshot parked on summarizeQueue and the request
// returns ErrSummarizeQueued.
func (t *TurnBudget) SummarizeRequested(h TurnBudgetPort, u SummarizeUsagePort, ctx context.Context, sessionID string, snapshot *agentcall.SummarizeSnapshot) error {
	return t.Summarize(h, u, ctx, sessionID, snapshot, true)
}

func (t *TurnBudget) SummarizeNow(h TurnBudgetPort, u SummarizeUsagePort, ctx context.Context, sessionID string, snapshot *agentcall.SummarizeSnapshot) error {
	if snapshot == nil {
		return fmt.Errorf("standalone summary snapshot is required")
	}
	return t.Summarize(h, u, ctx, sessionID, snapshot, false)
}

func (t *TurnBudget) Summarize(h TurnBudgetPort, u SummarizeUsagePort, ctx context.Context, sessionID string, snapshot *agentcall.SummarizeSnapshot, queueWhenBusy bool) error {
	var mb *mailboxpkg.Mailbox
	return SummarizeAdmit(SummarizeAdmission{
		Queue:       t.summarizeQueue,
		TryAdmitRun: h.TryAdmitRun,
		ShutdownErr: func() error { return agentcall.ErrAgentShuttingDown },
		QueuedErr:   SummarizeQueuedError,
		BusyErr:     func() error { return agentcall.ErrSessionBusy },
		BeginCompact: func(sessionID string, cancel context.CancelFunc) (uint64, bool) {
			mb = h.GetMailbox(sessionID)
			return mb.BeginCompact(cancel)
		},
		RunSummarize: func(ctx, genCtx context.Context, sessionID string, snapshot *agentcall.SummarizeSnapshot, epoch uint64, cancel context.CancelFunc, queueOnLockFailure bool) error {
			return t.RunSummarize(h, u, ctx, genCtx, sessionID, snapshot, mb, epoch, cancel, queueOnLockFailure)
		},
	}, ctx, sessionID, snapshot, queueWhenBusy)
}

// RunSummarize runs a manual /compact under mailbox ownership acquired by
// Summarize's beginCompact call. After the compaction body completes, it
// releases ownership via abandonOwnership (handing back any Run that queued
// behind it via mailbox.Submit during the stream) and starts a fresh Run for
// the first queued call — the same drain shape the old runSummarizeCore tail
// had, now operating on mailbox ownership instead of a synthetic
// activeRequests key.
//
// #312: Cross-process compaction serialization
//
// Manual compaction (this path) acquires the OS session lock before calling
// runSummarizeBody and releases it after. This prevents another process from
// starting a Run() for the same session while the compaction's commit phase
// (set SummaryMessageID + delete messages) is in flight.
//
// Inline compaction paths (runTurn's shouldSummarize and silentCompactNeeded)
// do NOT go through this function — they call runSummarizeBody or
// runSummarizeSilent directly while already holding the OS lock via the parent
// Run() call. No deadlock is possible because those paths never acquire a
// second lock.
//
// OS lock acquisition happens AFTER beginCompact succeeds and mb.Mu is
// released, avoiding #296's I/O-under-mu anti-pattern. The lock is held for
// the entire runSummarizeBody call to protect both the LLM stream and the
// commit phase, matching Run()'s lock-hold semantics.
//
// The snapshot parameter contains the model, provider options, and prompt
// prefix resolved from the target session (or shared state for sessions without
// overrides), ensuring the entire summarize operation uses consistent
// configuration regardless of concurrent SetModels calls (task #341, P1-1).
func (t *TurnBudget) RunSummarize(h TurnBudgetPort, u SummarizeUsagePort, ctx context.Context, genCtx context.Context, sessionID string, snapshot *agentcall.SummarizeSnapshot, mb *mailboxpkg.Mailbox, epoch uint64, cancel context.CancelFunc, queueOnLockFailure bool) error {
	// Resolve the idle timeout for the summarization stream watchdog (config
	// read, once, at the original point); the body itself lives in the
	// turnstep leaf as turnstep.RunSummarize — this wrapper is pure
	// adaptation: it resolves the leaf's deps (including narrow closures
	// over the package-private *mailboxpkg.Mailbox, whose test seams are read lazily
	// inside the closures) and forwards.
	idleTimeout := drainctl.StreamIdleTimeoutDefault
	if h.StreamIdleTimeoutCfg() > 0 {
		idleTimeout = h.StreamIdleTimeoutCfg()
	}
	// Original order preserved: stallSetPhase runs here, BEFORE the leaf reads
	// effectiveStreamWatchdogTick / starts the watchdog.
	drainctl.StallSetPhase(sessionID, "internal", "compaction")
	return RunSummarize(RunSummarizeDeps{
		Queue:     t.summarizeQueue,
		Requeue:   func() { t.RequeueSummarizeSnapshot(sessionID, snapshot) },
		TakeQueue: func() bool { _, queued := t.TakeSummarizeQueue(sessionID); return queued },

		IdleTimeout:        idleTimeout,
		WatchdogTick:       h.EffectiveStreamWatchdogTick(),
		ExtendsOnProgress:  h.TimeoutExtendsOnProgressCfg,
		HardCap:            h.TimeoutHardCapCfg,
		NotifyActivity:     provauth.NotifyActivity,
		WithWatchdogBump:   provauth.WithWatchdogBump,
		WithActivityNotify: provauth.WithActivityNotify,

		DataDir:     h.DataDirCfg,
		LockOptions: h.LockOptionsCfg,
		QueuedErr:   SummarizeQueuedError,
		BusyErr:     func() error { return agentcall.ErrSessionBusy },

		RunBody: func(bodyCtx context.Context) error {
			return t.RunSummarizeBody(u, bodyCtx, sessionID, snapshot.ProviderOptions, snapshot.Model, snapshot.PromptPrefix)
		},

		PreSnapshotSeam: func() {
			if mb.TestPreSnapshotConsumeSeam != nil {
				mb.TestPreSnapshotConsumeSeam()
			}
		},
		PreAbandonSeam: func() {
			if mb.TestPreAbandonSeam != nil {
				mb.TestPreAbandonSeam()
			}
		},
		BeginRelease:   mb.BeginRelease,
		FinishRelease:  func(epoch uint64) { mb.FinishRelease(epoch) },
		AbandonHandoff: func() { h.AbandonOwnershipWithHandoff(sessionID, epoch) },
		AbandonPopFirst: func() (agentcall.SessionAgentCall, bool) {
			return mb.AbandonOwnershipAndPopFirstSubmitted(epoch)
		},

		RunQueued: func(runCtx context.Context, call agentcall.SessionAgentCall) error {
			_, runErr := h.Run(runCtx, call)
			return runErr
		},
	}, ctx, genCtx, sessionID, snapshot, epoch, cancel, queueOnLockFailure)
}

// RequeueSummarizeSnapshot puts a compaction back in summarizeQueue after a
// lock-acquisition failure so the session's next owner drains and runs it.
// GetOrSet (not Set) never clobbers a newer queued request, and no compaction
// is spawned here, so a long-held lock cannot cause a busy retry loop.
func (t *TurnBudget) RequeueSummarizeSnapshot(sessionID string, snapshot *agentcall.SummarizeSnapshot) {
	RequeueSummarizeSnapshot(t.summarizeQueue, sessionID, snapshot)
}

func (t *TurnBudget) SummarizeQueued(sessionID string) bool {
	return SummarizeQueued(t.summarizeQueue, sessionID)
}

func (t *TurnBudget) TakeSummarizeQueue(sessionID string) (*agentcall.SummarizeSnapshot, bool) {
	return TakeSummarizeQueue(t.summarizeQueue, sessionID)
}

func (t *TurnBudget) CancelQueuedSummarize(sessionID string) {
	CancelQueuedSummarize(t.summarizeQueue, sessionID)
}

// RunSummarizeBody performs the actual summarisation: load messages, snapshot
// non-pinned IDs for deletion, create the summary message, stream the
// summary, persist it, wire up SummaryMessageID, and delete the old messages.
// It performs NO busy-check and NO ownership management — the caller must
// already hold sessionID's mailbox ownership (via beginCompact for
// standalone /compact, or via the turn loop's submit for inline
// auto-summarize). The caller's cancel is already registered in the mailbox
// (current.cancel), so Cancel(sessionID) naturally targets this compaction
// — no synthetic "sessionID-summarize" key.
//
// genCtx is the caller's already-cancel-scoped context (beginCompact's
// cancel for manual /compact, or the turn's genCtx for inline
// auto-summarize).
func (t *TurnBudget) RunSummarizeBody(u SummarizeUsagePort, ctx context.Context, sessionID string, opts fantasy.ProviderOptions, smartModel agentcall.Model, systemPromptPrefix string) error {
	return RunSummarizeBody(SummarizeBodyDeps{
		Sessions:           func() session.Service { return u.CompactionSessions() },
		Messages:           func() message.Service { return u.CompactionMessages() },
		NotifyActivity:     provauth.NotifyActivity,
		NotifyWatchdog:     provauth.NotifyWatchdog,
		PreparePrompt:      u.PreparePrompt,
		GetSessionMessages: u.GetSessionMessages,
		SummaryPrompt:      provauth.SummaryPromptText,
		CommitMaxDuration:  provauth.SummaryCommitMaxDuration,
		BuildSummaryPrompt: provauth.BuildSummaryPrompt,
		CompletionTokens:   provauth.SummaryCompletionTokens,
		SessionHeaders:     provauth.SessionHeaders,
		NormalizeUsage:     provauth.NormalizeProviderUsage,
		OpenrouterCost:     u.OpenrouterCost,
		UpdateSessionUsage: u.UpdateSessionUsage,
		RecordMessageUsage: u.RecordMessageUsage,
	}, ctx, sessionID, opts, smartModel, systemPromptPrefix)
}

type Recovery struct {
	host RecoveryHost
}

func NewRecovery(h RecoveryHost) *Recovery {
	return &Recovery{host: h}
}

// RunSummarizeSilent compacts the older portion of the session history
// synchronously under the caller's mailbox ownership without any visible
// change in the UI. It retains the recent tail verbatim, summarizes eligible
// older messages, creates a hidden summary, and deletes only the messages it
// summarized. Pinned messages are never deleted.
//
// DESIGN (intentional, not a bug): The sliding window preserves recent
// messages verbatim for continuity while replacing older context with a
// summary. Summarizing everything defeats that purpose. A prior review
// mistook the summary sorting after the retained tail (which hid it from the
// reader) for a design flaw; the summary belongs before the verbatim tail.
func (c *Recovery) RunSummarizeSilent(ctx context.Context, sessionID string, opts fantasy.ProviderOptions, smartModel agentcall.Model, systemPromptPrefix string) error {
	return c.RunSummarizeSilentForRecovery(ctx, sessionID, opts, smartModel, systemPromptPrefix, "", 0, nil)
}

func (c *Recovery) RunSummarizeSilentForRecovery(ctx context.Context, sessionID string, opts fantasy.ProviderOptions, smartModel agentcall.Model, systemPromptPrefix, retainUserID string, maxOutputTokens int64, state *agentcall.CodexRecoveryState) error {
	// Keep the ordinary silent-compaction path intact; recovery adds checks around
	// the same stream and persistence operations only when retainUserID is set.
	recovery := retainUserID != ""
	if recovery {
		if err := ctx.Err(); err != nil {
			return err
		}
		if state == nil {
			return errors.New("automatic context recovery state is unavailable")
		}
	}
	// Heartbeat attribution: same summary purpose, silent path (design pt. 1).
	role, source := callbeat.HbInherited(ctx)
	ctx = callbeat.WithHeartbeat(ctx, sessionID, heartbeat.PurposeSummary, role, source)
	currentSession, err := c.host.CompactionSessions().Get(ctx, sessionID)
	if err != nil {
		return fmt.Errorf("failed to get session: %w", err)
	}
	msgs, err := c.host.GetSessionMessages(ctx, currentSession)
	if err != nil {
		return err
	}
	if len(msgs) < 4 && retainUserID == "" {
		// Existing silent compaction keeps its historical minimum.
		return nil
	}

	// sliding window: keep the recent tail verbatim. Start at the first
	// eligible non-tool message in the latter half so a tool exchange is not
	// split; if none exists, summarize the entire history.
	boundary := len(msgs)
	for i := len(msgs) / 2; i < len(msgs); i++ {
		if msgs[i].Role != message.Tool {
			boundary = i
			break
		}
	}
	if retainUserID != "" {
		retainedBoundary, found := provauth.RetainHistoryBoundary(msgs, retainUserID)
		if !found {
			return errors.New("automatic context recovery cannot locate the original user message")
		}
		boundary = min(boundary, retainedBoundary)
		if boundary <= 0 {
			return errors.New("automatic context recovery has no eligible older history to summarize")
		}
	}
	var toSummarise []message.Message
	for _, m := range msgs[:boundary] {
		if !m.Pinned {
			toSummarise = append(toSummarise, m)
		}
	}
	if len(toSummarise) == 0 {
		if retainUserID != "" {
			return errors.New("automatic context recovery has no eligible older history to summarize")
		}
		return nil
	}
	aiMsgs, _ := c.host.PreparePrompt(toSummarise, nil, smartModel.Model.Provider())
	if recovery {
		if maxOutputTokens <= 0 {
			return errors.New("automatic context recovery requires known worker output limits")
		}
		preparedSummary := provauth.RecoverySummarySystemMessages(aiMsgs, provauth.BuildSummaryPrompt(currentSession.Todos))
		if err := provauth.RecoveryInputCapacity(smartModel, maxOutputTokens, systemPromptPrefix, preparedSummary, nil, nil); err != nil {
			return err
		}
	}

	agent := fantasy.NewAgent(
		smartModel.Model,
		fantasy.WithSystemPrompt(provauth.SummaryPromptText()),
	)
	// Create the summary message as hidden so it is invisible in the UI.
	summaryMessage, err := c.host.CompactionMessages().Create(ctx, sessionID, message.CreateMessageParams{
		Role:             message.Assistant,
		Model:            smartModel.Model.Model(),
		Provider:         smartModel.Model.Provider(),
		ReasoningEffort:  provauth.TurnSmartReasoningEffort(smartModel),
		IsSummaryMessage: true,
		Hidden:           true,
	})
	if err != nil {
		return err
	}

	summaryPromptText := provauth.BuildSummaryPrompt(currentSession.Todos)
	var discardRetryContent bool
	truncateAbandonedContent := func() error {
		if !discardRetryContent {
			return nil
		}
		discardRetryContent = false
		if !summaryMessage.TruncateStreamedContent() {
			return nil
		}
		return c.host.CompactionMessages().Update(ctx, summaryMessage.Clone())
	}

	var pinnedOutside []message.Message
	if recovery {
		for _, m := range msgs[:boundary] {
			if m.Pinned {
				pinnedOutside = append(pinnedOutside, m)
			}
		}
	}
	var outputLimit *int64
	if recovery {
		outputLimit = &maxOutputTokens
	}
	if recovery {
		if err := ctx.Err(); err != nil {
			return provauth.CleanupUncommittedSummary(c.host.CompactionMessages(), ctx, sessionID, summaryMessage.ID, err)
		}
	}
	var retryCount *int
	if recovery {
		zero := 0
		retryCount = &zero
	} else {
		retryCount = &agentcall.ProviderMaxRetries
	}
	streamCtx := ctx
	if recovery {
		streamCtx = context.WithValue(streamCtx, cliprovider.SessionIDContextKey, sessionID)
		if smartModel.Model.Provider() == codexprovider.Name {
			streamCtx = context.WithValue(streamCtx, cliprovider.ReasoningEffortContextKey, provauth.TurnSmartReasoningEffort(smartModel))
			streamCtx = context.WithValue(streamCtx, cliprovider.ServiceTierContextKey, TurnSmartServiceTier(smartModel))
		} else {
			streamCtx = context.WithValue(streamCtx, cliprovider.ReasoningEffortContextKey, "")
		}
	}
	resp, err := agent.Stream(streamCtx, fantasy.AgentStreamCall{
		MaxRetries:      retryCount,
		MaxOutputTokens: outputLimit,
		Prompt:          summaryPromptText,
		Messages:        aiMsgs,
		Headers:         provauth.SessionHeaders(sessionID),
		ProviderOptions: opts,
		PrepareStep: func(callContext context.Context, options fantasy.PrepareStepFunctionOptions) (_ context.Context, prepared fantasy.PrepareStepResult, err error) {
			prepared.Messages = options.Messages
			if systemPromptPrefix != "" {
				prepared.Messages = append([]fantasy.Message{fantasy.NewSystemMessage(systemPromptPrefix)}, prepared.Messages...)
			}
			return callContext, prepared, nil
		},
		OnRetry: func(_ *fantasy.ProviderError, _ time.Duration) {
			discardRetryContent = true
		},
		OnReasoningStart: func(id string, reasoning fantasy.ReasoningContent) error {
			provauth.NotifyActivity(ctx)
			provauth.NotifyWatchdog(ctx)
			if err := truncateAbandonedContent(); err != nil {
				return err
			}
			summaryMessage.StartReasoningContent(reasoning.Text)
			return c.host.CompactionMessages().Update(ctx, summaryMessage)
		},
		OnReasoningDelta: func(id string, text string) error {
			provauth.NotifyActivity(ctx)
			provauth.NotifyWatchdog(ctx)
			if err := truncateAbandonedContent(); err != nil {
				return err
			}
			summaryMessage.AppendReasoningContent(text)
			return c.host.CompactionMessages().Update(ctx, summaryMessage)
		},
		OnReasoningEnd: func(id string, reasoning fantasy.ReasoningContent) error {
			provauth.NotifyActivity(ctx)
			provauth.NotifyWatchdog(ctx)
			if anthropicData, ok := reasoning.ProviderMetadata["anthropic"]; ok {
				if signature, ok := anthropicData.(*anthropic.ReasoningOptionMetadata); ok && signature.Signature != "" {
					summaryMessage.AppendReasoningSignature(signature.Signature)
				}
			}
			summaryMessage.FinishThinking()
			return c.host.CompactionMessages().Update(ctx, summaryMessage)
		},
		OnTextDelta: func(id, text string) error {
			provauth.NotifyActivity(ctx)
			provauth.NotifyWatchdog(ctx)
			if err := truncateAbandonedContent(); err != nil {
				return err
			}
			summaryMessage.AppendContent(text)
			return c.host.CompactionMessages().Update(ctx, summaryMessage)
		},
	})
	if err != nil {
		if retainUserID != "" {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), provauth.SummaryCommitMaxDuration)
			deleteErr := c.host.CompactionMessages().Delete(cleanupCtx, sessionID, summaryMessage.ID)
			cleanupCancel()
			return errors.Join(fmt.Errorf("automatic context recovery summary stream: %w", err), deleteErr)
		}
		if errors.Is(err, context.Canceled) {
			// User cancelled summarize; remove the summary message.
			// Use a bounded cancel-immune context for cleanup (P1-4): the
			// stream's context is already canceled, so Delete would silently
			// fail and leave an orphaned summary message in the DB.
			cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), provauth.SummaryCommitMaxDuration)
			defer cleanupCancel()
			deleteErr := c.host.CompactionMessages().Delete(cleanupCtx, sessionID, summaryMessage.ID)
			if deleteErr != nil {
				slog.Warn("Silent summarize: failed to delete orphaned summary message after cancel", "session_id", sessionID, "err", deleteErr)
			}
		}
		return err
	}

	var recoveryUsage fantasy.Usage
	var recoverySpent int64
	var recoveryCostDelta float64
	var recoverySession session.Session
	var recoveryAccounted bool
	var recoverySpentAdded bool
	accountRecovery := func() error {
		if !recovery || recoveryAccounted {
			return nil
		}
		recoveryAccounted = true
		if !recoverySpentAdded {
			state.Spent.Add(recoverySpent)
			recoverySpentAdded = true
		}
		accountCtx, accountCancel := context.WithTimeout(context.WithoutCancel(ctx), provauth.SummaryCommitMaxDuration)
		defer accountCancel()
		return c.host.AccountRecoverySummary(accountCtx, sessionID, summaryMessage.ID, smartModel, recoveryUsage, recoveryCostDelta, recoverySession)
	}
	if recovery {
		recoveryUsage = provauth.NormalizeProviderUsage(smartModel.Model.Provider(), resp.TotalUsage)
		recoverySpent = provauth.AddStepUsageTokens(0, recoveryUsage)
		var providerCost *float64
		for _, step := range resp.Steps {
			if stepCost := c.host.OpenrouterCost(step.ProviderMetadata); stepCost != nil {
				if providerCost == nil {
					providerCost = new(float64)
				}
				*providerCost += *stepCost
			}
		}
		var usageBase session.Session
		recoveryCostDelta = c.host.UpdateSessionUsage(smartModel, &usageBase, recoveryUsage, providerCost)
		var usageErr error
		recoverySession, usageErr = c.host.CompactionSessions().Get(ctx, sessionID)
		if usageErr != nil {
			recoverySession = usageBase
			return errors.Join(errors.New("automatic context recovery cannot account summary usage"), accountRecovery())
		}
		provauth.UpdateSessionTokenCounters(&recoverySession, recoveryUsage)
		capacityErr := c.host.CheckRecoverySummaryInput(ctx, sessionID, summaryMessage, msgs[boundary:], pinnedOutside, currentSession.Todos, state)
		if strings.TrimSpace(summaryMessage.Content().Text) == "" {
			capacityErr = errors.Join(capacityErr, errors.New("automatic context recovery summary was empty"))
		}
		var tokenErr error
		if state.MaxTokens > 0 && state.Spent.Load()+recoverySpent > state.MaxTokens {
			tokenErr = errors.New("automatic context recovery would exceed the call token cap")
		}
		costErr := c.host.CheckRecoverySummaryCost(ctx, sessionID, state.MaxCost, recoveryCostDelta)
		if costErr != nil {
			accountErr := accountRecovery()
			return provauth.CleanupUncommittedSummary(c.host.CompactionMessages(), ctx, sessionID, summaryMessage.ID, errors.Join(costErr, accountErr))
		}
		if err := ctx.Err(); err != nil {
			capacityErr = errors.Join(capacityErr, err)
		}
		if capacityErr != nil || tokenErr != nil || costErr != nil {
			accountErr := accountRecovery()
			return provauth.CleanupUncommittedSummary(c.host.CompactionMessages(), ctx, sessionID, summaryMessage.ID, errors.Join(capacityErr, tokenErr, costErr, accountErr))
		}
		state.Spent.Add(recoverySpent)
		recoverySpentAdded = true
	}
	summaryMessage.AddFinish(message.FinishReasonEndTurn, "", "")
	cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), provauth.SummaryCommitMaxDuration)
	defer cleanupCancel()
	if err = c.host.CompactionMessages().Update(cleanupCtx, summaryMessage); err != nil {
		if recovery {
			return errors.Join(err, accountRecovery())
		}
		return err
	}

	// COMMIT PHASE — the order and the context were both wrong here, and
	// P0-4's own change is what made that reachable.
	//
	// Order: wire up SummaryMessageID BEFORE deleting the messages it
	// replaces, exactly as runSummarizeBody does (see its comment at the
	// equivalent point). This function did the opposite. Interrupted between
	// the two, that leaves the old half deleted with no summary pointer
	// standing in for it — getSessionMessages then finds neither, and the
	// history is unrecoverably holed.
	//
	// Context: the commit must not be tearable by cancellation. While the
	// silent compaction was a detached goroutine on context.WithoutCancel,
	// this window was unreachable. Making it synchronous (P0-4) put it on the
	// turn's cancellable genCtx and turned a long-standing latent ordering
	// bug into a live one, reachable via Stop in the web UI, CancelAll on
	// shutdown, --timeout, or the turn's own stream watchdog. Bounded rather
	// than unbounded: the provider stream is already finished, so what
	// remains is local DB work.
	commitCtx, commitCancel := context.WithTimeout(context.WithoutCancel(ctx), provauth.SummaryCommitMaxDuration)
	defer commitCancel()

	// Point SummaryMessageID at the new hidden summary and reset token
	// counters so the next call gets an accurate remaining-context estimate.
	freshSession, err := c.host.CompactionSessions().Get(commitCtx, sessionID)
	if err != nil {
		if recovery {
			return errors.Join(fmt.Errorf("silent summarise: failed to re-fetch session: %w", err), accountRecovery())
		}
		return fmt.Errorf("silent summarise: failed to re-fetch session: %w", err)
	}
	var openrouterCost *float64
	for _, step := range resp.Steps {
		if stepCost := c.host.OpenrouterCost(step.ProviderMetadata); stepCost != nil {
			if openrouterCost == nil {
				openrouterCost = new(float64)
			}
			*openrouterCost += *stepCost
		}
	}
	// Normalize once, upstream of both sinks (see agent_turn.go's OnStepFinish).
	totalUsage := provauth.NormalizeProviderUsage(smartModel.Model.Provider(), resp.TotalUsage)
	costDelta := c.host.UpdateSessionUsage(smartModel, &freshSession, totalUsage, openrouterCost)
	if recovery {
		freshSession.PromptTokens = recoverySession.PromptTokens
		freshSession.CompletionTokens = recoverySession.CompletionTokens
		freshSession.OwnCost = recoverySession.OwnCost
		costDelta = recoveryCostDelta
		totalUsage = recoveryUsage
	}
	if recovery {
		if ctx.Err() != nil {
			return provauth.CleanupUncommittedSummary(c.host.CompactionMessages(), ctx, sessionID, summaryMessage.ID, ctx.Err())
		}
		if err := c.host.CompactionSessions().SetUsage(commitCtx, freshSession.ID, recoverySession.PromptTokens, recoverySession.CompletionTokens); err != nil {
			_ = accountRecovery()
			return provauth.CleanupUncommittedSummary(c.host.CompactionMessages(), ctx, sessionID, summaryMessage.ID, err)
		}
		if recoveryCostDelta != 0 {
			if _, err := c.host.CompactionSessions().IncrementCost(commitCtx, freshSession.ID, recoveryCostDelta); err != nil {
				_ = accountRecovery()
				return provauth.CleanupUncommittedSummary(c.host.CompactionMessages(), ctx, sessionID, summaryMessage.ID, err)
			}
		}
		callbeat.AddHeartbeatUsage(ctx, smartModel.Model.Provider(), smartModel.Model.Model(), recoveryUsage, recoveryCostDelta)
		c.host.RecordMessageUsage(commitCtx, sessionID, summaryMessage.ID, smartModel, recoveryUsage, recoveryCostDelta, false)
		recoveryAccounted = true
	} else {
		callbeat.AddHeartbeatUsage(ctx, smartModel.Model.Provider(), smartModel.Model.Model(), totalUsage, costDelta)
		if costDelta != 0 {
			if _, err := c.host.CompactionSessions().IncrementCost(commitCtx, freshSession.ID, costDelta); err != nil {
				return err
			}
		}
		c.host.RecordMessageUsage(commitCtx, sessionID, summaryMessage.ID, smartModel, totalUsage, costDelta, false)
	}

	if boundary < len(msgs) {
		// Place summary immediately before the first kept message before
		// updating the pointer, or timestamp-based reads may omit it.
		// A pinned older row at keptAt sorts after the summary in the same second,
		// so it stays in the tail in chronological order; manual compaction differs.
		keptAt := msgs[boundary].CreatedAt
		timestampService, ok := c.host.CompactionMessages().(interface {
			SetSummaryCreatedAt(context.Context, string, string, int64) (bool, error)
		})
		if !ok {
			cleanupErr := c.host.CompactionMessages().Delete(commitCtx, sessionID, summaryMessage.ID)
			stampErr := errors.Join(errors.New("message service does not support summary timestamps"), cleanupErr)
			if recovery {
				return errors.Join(stampErr, accountRecovery())
			}
			return stampErr
		}
		if applied, stampErr := timestampService.SetSummaryCreatedAt(commitCtx, sessionID, summaryMessage.ID, keptAt-1); stampErr != nil || !applied {
			cleanupErr := c.host.CompactionMessages().Delete(commitCtx, sessionID, summaryMessage.ID)
			if recovery {
				if stampErr == nil && !applied {
					stampErr = errors.New("set sliding summary timestamp: no matching summary row updated")
				}
				return errors.Join(stampErr, cleanupErr, accountRecovery())
			}
			if stampErr != nil {
				failure := fmt.Errorf("set sliding summary timestamp: %w", stampErr)
				if recovery {
					return errors.Join(failure, cleanupErr, accountRecovery())
				}
				if cleanupErr != nil {
					return errors.Join(failure, fmt.Errorf("delete orphaned summary: %w", cleanupErr))
				}
				return failure
			}
			if cleanupErr != nil {
				cause := errors.New("set sliding summary timestamp: no matching summary row updated")
				if recovery {
					return errors.Join(cause, cleanupErr, accountRecovery())
				}
				return errors.Join(cause, fmt.Errorf("delete orphaned summary: %w", cleanupErr))
			}
			cause := errors.New("set sliding summary timestamp: no matching summary row updated")
			if recovery {
				return errors.Join(cause, accountRecovery())
			}
			return cause
		}
	}
	if recovery && ctx.Err() != nil {
		return provauth.CleanupUncommittedSummary(c.host.CompactionMessages(), ctx, sessionID, summaryMessage.ID, ctx.Err())
	}
	if err := c.host.CompactionSessions().SetSummaryAndUsage(commitCtx, freshSession.ID, summaryMessage.ID, 0, provauth.SummaryCompletionTokens(resp.Response.Usage, summaryMessage)); err != nil {
		if recovery {
			return errors.Join(err, accountRecovery())
		}
		// Nothing has been deleted yet, so the session is still whole: the
		// compaction simply did not happen, and the next turn retries it.
		return err
	}

	// Only now, with the summary persisted AND pointed at, drop what it
	// replaces. A failure here is survivable — the summary already stands in
	// for these rows, so the worst case is redundant history, not a hole.
	for _, m := range toSummarise {
		if delErr := c.host.CompactionMessages().Delete(commitCtx, sessionID, m.ID); delErr != nil {
			slog.Warn("silent summarise: failed to delete old message", "id", m.ID, "err", delErr)
		}
	}
	return nil
}
