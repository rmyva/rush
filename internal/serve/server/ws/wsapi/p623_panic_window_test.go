package wsapi

// Task #614 (F-2): handleRerunMessage panic window fix.
//
// Before this fix, handleRerunMessage set releaseOnBailout = false BEFORE
// calling RunWithReservedOwnership. If a panic occurred anywhere between that
// line and runOwned's deferred abandonOwnershipWithHandoff installing (e.g.
// in hub.Broadcast, in the coordinator wrapper, or in SessionAgent.
// RunWithReservedOwnership's pre-handoff body), the handler's bail-out defer
// was disarmed and nobody released the mailbox — it stayed mbOwned until
// restart.
//
// The fix adds an onHandoff callback that is invoked exactly at the handoff
// point in agent-level RunWithReservedOwnership. The handler passes
// func() { releaseOnBailout = false } as onHandoff, so the defer stays armed
// during the entire pre-handoff window (including Broadcast, coordinator work,
// and agent pre-handoff body) and is only disarmed when onHandoff fires,
// which is immediately before runOwned's defer takes over.
//
// This test adds a test-only seam rerunPreHandoffSeam that fires right where
// step 6 begins (before Broadcast). The test sets the seam to panic, drives
// handleRerunMessage via the existing server test harness, recovers, and then
// asserts the session is not busy (IsSessionBusy false or a fresh
// ReserveExclusive succeeds).

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/session"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// TestHandleRerunMessage_PanicBeforeHandoffReleasesReservation verifies that
// a panic occurring before the onHandoff callback fires results in the
// reservation being released by the handler's defer (not stuck mbOwned).
//
// Sequence:
//  1. Set rerunPreHandoffSeam to panic.
//  2. Drive handleRerunMessage via the test harness.
//  3. The handler panics at the seam (before Broadcast, i.e. before
//     RunWithReservedOwnership is called, so onHandoff never fires).
//  4. runRecovered in hub.go recovers the panic.
//  5. The handler's defer (releaseOnBailout still true) releases via
//     ReleaseExclusive.
//  6. Assert the session is not busy (fresh ReserveExclusive succeeds).
//
// Revert-check: restore the old pattern (set releaseOnBailout = false before
// the call and pass nil onHandoff). The session stays busy and the test fails.
func TestHandleRerunMessage_PanicBeforeHandoffReleasesReservation(t *testing.T) {
	tl := &panicTimeline{}
	rec := &panicRecorder{}
	defer tl.report(t, rec)
	t.Cleanup(func() { tl.report(t, rec) })
	tl.add("fixture setup started")
	// Cannot use t.Parallel() because newAttachmentsTestApp calls t.Setenv.
	workingDir := t.TempDir()
	dataDir := t.TempDir()
	// Make coordinator construction independent of whether the machine
	// running this test has a local CLI on PATH — see the helper's doc.
	// Without this, a CI runner with no claude/gemini/codex/qwen on PATH
	// leaves a.AgentCoordinator nil, mockCoord below wraps that nil, and
	// every delegated call nil-panics — including inside App.Shutdown's
	// cleanup, which crashes the whole test binary instead of failing
	// just this test.
	forceLocalCLIProviderForTest(t)
	a := newAttachmentsTestApp(t, workingDir, dataDir)
	require.NotNil(t, a.AgentCoordinator, "test app must build a real coordinator")
	tl.add("app and coordinator ready")
	sess, err := a.Sessions.Create(t.Context(), "test-panic-window")
	require.NoError(t, err)
	sessionID := sess.ID
	tl.add("session created")
	ctx := t.Context()

	tl.add("user message create started")
	userMsg, err := a.Messages.Create(ctx, sessionID, message.CreateMessageParams{
		Role:  message.User,
		Parts: []message.ContentPart{message.TextContent{Text: "panic test"}},
	})
	require.NoError(t, err)

	// Tail message to delete (the rerun target is the user message above).
	tl.add("user message created; tail message create started")
	tailMsg, err := a.Messages.Create(ctx, sessionID, message.CreateMessageParams{
		Role:  message.Assistant,
		Parts: []message.ContentPart{message.TextContent{Text: "old reply"}},
	})
	require.NoError(t, err)
	tailMsg.AddFinish(message.FinishReasonEndTurn, "", "")
	require.NoError(t, a.Messages.Update(ctx, tailMsg))
	tl.add("tail message updated")

	// Mock coordinator that tracks ownership for assertions.
	mockCoord := &panicWindowCoordinator{coordinator: a.AgentCoordinator, timeline: tl}
	a.AgentCoordinator = mockCoord

	// Arm the seam to panic before handoff.
	reachedSeam := make(chan struct{})
	panicValue := "boom - panic before handoff"
	rerunPreHandoffSeam = func() {
		tl.add("pre-handoff seam reached")
		close(reachedSeam)
		panic(panicValue)
	}
	t.Cleanup(func() { rerunPreHandoffSeam = nil })

	hub := newHub()
	client := newClient(hub, nil)
	client.ResizeSendChan(10)
	payload, err := json.Marshal(RerunMessagePayload{SessionID: userMsg.SessionID, MessageID: userMsg.ID})
	require.NoError(t, err)

	tl.add("fixture ready; launching handler")
	done := make(chan struct{})
	tl.snapshot = func() string { return panicHandlerSnapshot(ctx, done) }
	go func() {
		defer close(done)
		defer tl.add("handler returned")
		// Recover from panic like runRecovered does; the value is checked below.
		defer rec.capture()
		handleRerunMessage(ctx, a, client, WSMessage{ID: "req-1", Type: CmdRerunMessage, Payload: payload})
	}()

	// Wait until the handler reaches the seam and panics.
	select {
	case <-reachedSeam:
		tl.add("test observed seam")
	case <-time.After(5 * time.Second):
		t.Fatalf("handler never reached the pre-handoff seam; %s\n%s", rec, panicWindowGoroutines())
	}

	// Wait for the handler goroutine to finish (recover should have
	// recovered and returned).
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("handler never returned after panic; %s\n%s", rec, panicWindowGoroutines())
	}

	// Only the seam's own panic is expected: any other value (a nil
	// dereference in the coordinator, say) is a different bug.
	require.Equal(t, panicValue, rec.value(), "the handler must panic at the pre-handoff seam; %s", rec)

	// The decisive assertion: the session must NOT be busy — the handler's
	// defer should have released the reservation even though it panicked.
	if a.AgentCoordinator.IsSessionBusy(sessionID) {
		t.Fatalf("session must not be busy after panic before handoff (ReleaseExclusive called=%v)\n%s", mockCoord.released, panicWindowGoroutines())
	}

	// Verify by attempting a fresh ReserveExclusive — it should succeed.
	_, _, _, ok := a.AgentCoordinator.ReserveExclusive(ctx, sessionID)
	require.True(t, ok, "fresh ReserveExclusive must succeed after panic before handoff")
	require.True(t, mockCoord.released, "ReleaseExclusive must have been called by the defer")
}

// TestHandleRerunMessage_PanicBeforeHandoffRecreatesPrompt (task #645,
// twelfth-review N-2): the #638/#644 prompt-recreate check used to live
// inside `if err != nil`, which does not run when the function PANICS past
// step 3's delete. A panic at rerunPreHandoffSeam left the session with
// zero messages and the operator's prompt unrecoverable. The fix registers
// a defer after the commit-point delete, so the prompt is recreated even
// on panic unwind.
//
// Revert-check: make the defer a no-op (delete it) — the prompt-survival
// assertion below goes red while the reservation-release assertions above
// stay green.
func TestHandleRerunMessage_PanicBeforeHandoffRecreatesPrompt(t *testing.T) {
	tl := &panicTimeline{}
	rec := &panicRecorder{}
	defer tl.report(t, rec)
	t.Cleanup(func() { tl.report(t, rec) })
	tl.add("fixture setup started")
	// Cannot use t.Parallel() because newAttachmentsTestApp calls t.Setenv.
	workingDir := t.TempDir()
	dataDir := t.TempDir()
	// See the sibling test above for why this call is required.
	forceLocalCLIProviderForTest(t)
	a := newAttachmentsTestApp(t, workingDir, dataDir)
	require.NotNil(t, a.AgentCoordinator, "test app must build a real coordinator")
	tl.add("app and coordinator ready")
	sess, err := a.Sessions.Create(t.Context(), "test-panic-recreate")
	require.NoError(t, err)
	sessionID := sess.ID
	tl.add("session created")
	ctx := t.Context()

	promptText := "recreate me after panic"
	tl.add("user message create started")
	userMsg, err := a.Messages.Create(ctx, sessionID, message.CreateMessageParams{
		Role:  message.User,
		Parts: []message.ContentPart{message.TextContent{Text: promptText}},
	})
	require.NoError(t, err)

	rerunPreHandoffSeam = func() {
		tl.add("pre-handoff seam reached")
		panic("boom - panic before handoff")
	}
	t.Cleanup(func() { rerunPreHandoffSeam = nil })

	hub := newHub()
	client := newClient(hub, nil)
	client.ResizeSendChan(10)
	payload, err := json.Marshal(RerunMessagePayload{SessionID: userMsg.SessionID, MessageID: userMsg.ID})
	require.NoError(t, err)

	tl.add("fixture ready; launching handler")
	done := make(chan struct{})
	tl.snapshot = func() string { return panicHandlerSnapshot(ctx, done) }
	go func() {
		defer close(done)
		defer tl.add("handler returned")
		defer rec.capture() // expected panic — mirrors hub.runRecovered.
		handleRerunMessage(ctx, a, client, WSMessage{ID: "req-1", Type: CmdRerunMessage, Payload: payload})
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("handler never returned after panic; %s\n%s", rec, panicWindowGoroutines())
	}
	require.Equal(t, "boom - panic before handoff", rec.value(), "the handler must panic at the pre-handoff seam; %s", rec)

	// The decisive assertion: the operator's prompt must have been
	// recreated by the post-commit-point defer during panic unwind.
	msgs, err := a.Messages.List(ctx, sessionID)
	require.NoError(t, err)
	found := false
	for _, m := range msgs {
		if m.Role == message.User && m.Content().Text == promptText {
			found = true
		}
	}
	require.True(t, found,
		"original prompt must survive a pre-handoff panic (recreated by the defer); got %d messages", len(msgs))
}

// panicWindowCoordinator wraps a real coordinator and tracks whether
// ReleaseExclusive was called.
type panicWindowCoordinator struct {
	mu          sync.Mutex
	coordinator agent.Coordinator
	released    bool
	timeline    *panicTimeline
}

func (p *panicWindowCoordinator) Run(ctx context.Context, sessionID, prompt string, attachments ...message.Attachment) (*fantasy.AgentResult, error) {
	return p.coordinator.Run(ctx, sessionID, prompt, attachments...)
}

func (p *panicWindowCoordinator) RunWithOverrides(ctx context.Context, sessionID, prompt string, smart, fast *agent.ModelOverride, attachments ...message.Attachment) (*fantasy.AgentResult, error) {
	return p.coordinator.RunWithOverrides(ctx, sessionID, prompt, smart, fast, attachments...)
}

func (p *panicWindowCoordinator) Cancel(sessionID string) {
	p.coordinator.Cancel(sessionID)
}

func (p *panicWindowCoordinator) CancelAll() (stillBusy bool) {
	return p.coordinator.CancelAll()
}

func (p *panicWindowCoordinator) IsSessionBusy(sessionID string) bool {
	return p.coordinator.IsSessionBusy(sessionID)
}

func (p *panicWindowCoordinator) IsBusy() bool {
	return p.coordinator.IsBusy()
}

func (p *panicWindowCoordinator) QueuedPrompts(sessionID string) int {
	return p.coordinator.QueuedPrompts(sessionID)
}

func (p *panicWindowCoordinator) QueuedPromptsList(sessionID string) []string {
	return p.coordinator.QueuedPromptsList(sessionID)
}

func (p *panicWindowCoordinator) ClearQueue(sessionID string) {
	p.coordinator.ClearQueue(sessionID)
}

func (p *panicWindowCoordinator) InterruptAndSend(ctx context.Context, sessionID, prompt string, smart, fast *agent.ModelOverride, attachments ...message.Attachment) error {
	return p.coordinator.InterruptAndSend(ctx, sessionID, prompt, smart, fast, attachments...)
}

func (p *panicWindowCoordinator) InjectMessage(ctx context.Context, sessionID, prompt string, attachments ...message.Attachment) (message.Message, error) {
	return p.coordinator.InjectMessage(ctx, sessionID, prompt, attachments...)
}

func (p *panicWindowCoordinator) Summarize(ctx context.Context, sessionID string, snapshot *agent.SummarizeSnapshot) error {
	return p.coordinator.Summarize(ctx, sessionID, snapshot)
}

func (p *panicWindowCoordinator) SummarizeQueued(sessionID string) bool {
	return p.coordinator.SummarizeQueued(sessionID)
}

func (p *panicWindowCoordinator) TakeSummarizeQueue(sessionID string) (*agent.SummarizeSnapshot, bool) {
	return p.coordinator.TakeSummarizeQueue(sessionID)
}

func (p *panicWindowCoordinator) CancelQueuedSummarize(sessionID string) {
	p.coordinator.CancelQueuedSummarize(sessionID)
}

func (p *panicWindowCoordinator) Model() agent.Model {
	return p.coordinator.Model()
}

func (p *panicWindowCoordinator) UpdateModels(ctx context.Context) error {
	return p.coordinator.UpdateModels(ctx)
}

func (p *panicWindowCoordinator) GetSystemPrompt() string {
	return p.coordinator.GetSystemPrompt()
}

func (p *panicWindowCoordinator) BuildSystemPrompt(ctx context.Context) (string, error) {
	return p.coordinator.BuildSystemPrompt(ctx)
}

func (p *panicWindowCoordinator) BuildSystemPromptForSession(ctx context.Context, sessionID string) (string, error) {
	return p.coordinator.BuildSystemPromptForSession(ctx, sessionID)
}

func (p *panicWindowCoordinator) UpdateSessionSystemPrompt(ctx context.Context, sessionID, prompt string) error {
	return p.coordinator.UpdateSessionSystemPrompt(ctx, sessionID, prompt)
}

func (p *panicWindowCoordinator) SetAgentTimeoutOptions(extendsOnProgress bool, hardCap time.Duration) {
	p.coordinator.SetAgentTimeoutOptions(extendsOnProgress, hardCap)
}

func (p *panicWindowCoordinator) SetRunLimits(maxCost float64, maxTokens int64) {
	p.coordinator.SetRunLimits(maxCost, maxTokens)
}

func (p *panicWindowCoordinator) SetActiveModelRole(role config.SelectedModelType) {
	p.coordinator.SetActiveModelRole(role)
}

func (p *panicWindowCoordinator) SetAllowPeakHours(allow bool) {
	p.coordinator.SetAllowPeakHours(allow)
}

func (p *panicWindowCoordinator) SetPersistentMode(persistent bool) {
	p.coordinator.SetPersistentMode(persistent)
}

func (p *panicWindowCoordinator) ResetAutoResumeCounter(sessionID string) {
	p.coordinator.ResetAutoResumeCounter(sessionID)
}

func (p *panicWindowCoordinator) RebuildSessionAgentCall(ctx context.Context, rowID string, data coresession.SessionAgentCallData) (agent.SessionAgentCall, error) {
	return p.coordinator.RebuildSessionAgentCall(ctx, rowID, data)
}

func (p *panicWindowCoordinator) RunSessionAgentCall(ctx context.Context, call agent.SessionAgentCall) (*fantasy.AgentResult, error) {
	return p.coordinator.RunSessionAgentCall(ctx, call)
}

func (p *panicWindowCoordinator) CancelTurn(sessionID string) {
	p.coordinator.CancelTurn(sessionID)
}

// BatchRerunStopVoided implements the OPTIONAL agent.BatchRerunStopper
// surface when the wrapped coordinator does: the rerun handler's detached
// post-commit stop runs through here, so a panic in it stays inside the
// handler's own recover and the panic-window contract is unchanged.
func (p *panicWindowCoordinator) BatchRerunStopVoided(ctx context.Context, sessionID string, voided []session.BatchRerunVoidedNode) {
	if stopper, ok := p.coordinator.(agent.BatchRerunStopper); ok {
		stopper.BatchRerunStopVoided(ctx, sessionID, voided)
	}
}

func (p *panicWindowCoordinator) ReserveExclusive(ctx context.Context, sessionID string) (context.Context, uint64, context.CancelFunc, bool) {
	if p.timeline != nil {
		p.timeline.add("ReserveExclusive entered")
		defer p.timeline.add("ReserveExclusive returned")
	}
	return p.coordinator.ReserveExclusive(ctx, sessionID)
}

func (p *panicWindowCoordinator) ReleaseExclusive(sessionID string, epoch uint64, cancel context.CancelFunc) {
	if p.timeline != nil {
		p.timeline.add("ReleaseExclusive entered")
		defer p.timeline.add("ReleaseExclusive returned")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.released = true
	p.coordinator.ReleaseExclusive(sessionID, epoch, cancel)
}

func (p *panicWindowCoordinator) RunWithReservedOwnership(ctx context.Context, sessionID, prompt string, epoch uint64, cancel context.CancelFunc, onHandoff func(), smart, fast *agent.ModelOverride, attachments ...message.Attachment) (*fantasy.AgentResult, error) {
	return p.coordinator.RunWithReservedOwnership(ctx, sessionID, prompt, epoch, cancel, onHandoff, smart, fast, attachments...)
}

// panicTimeline, panicHandlerSnapshot, panicReportSink — small local copies
// (sprint 0 L4 escape rule): this file stays in package server (wsapi row;
// rerun seam) but its helpers lived in panic_timeline_test.go, which moved to
// hub (hub/panic_timeline_test.go, itself moved from
// panic_timeline_test.go:12-76 at HEAD). Verbatim copies; servertest (L6/L7)
// absorbs them.
type panicTimeline struct {
	mu       sync.Mutex
	start    time.Time
	events   []string
	reported bool
	snapshot func() string
}

func (tl *panicTimeline) add(event string) {
	tl.mu.Lock()
	defer tl.mu.Unlock()
	if tl.start.IsZero() {
		tl.start = time.Now()
	}
	tl.events = append(tl.events, fmt.Sprintf("+%s %s", time.Since(tl.start).Round(time.Millisecond), event))
}

func (tl *panicTimeline) report(t interface {
	Failed() bool
	Log(...any)
}, rec *panicRecorder,
) {
	if !t.Failed() {
		return
	}
	tl.mu.Lock()
	if tl.reported {
		tl.mu.Unlock()
		return
	}
	tl.reported = true
	snapshot := tl.snapshot
	tl.mu.Unlock()
	state := ""
	if snapshot != nil {
		state = snapshot()
	}
	t.Log("panic-window timeline:\n" + tl.String() + "\n" + state + rec.String() + "\n" + panicWindowGoroutines())
}

func (tl *panicTimeline) String() string {
	tl.mu.Lock()
	defer tl.mu.Unlock()
	return strings.Join(tl.events, "\n")
}

func panicHandlerSnapshot(ctx context.Context, done <-chan struct{}) string {
	returned := false
	select {
	case <-done:
		returned = true
	default:
	}
	deadline, hasDeadline := ctx.Deadline()
	return fmt.Sprintf("handler returned=%v context err=%v hasDeadline=%v deadline=%s\n", returned, ctx.Err(), hasDeadline, deadline.Format(time.RFC3339Nano))
}

type panicReportSink struct {
	failed bool
	logs   []any
}

func (s *panicReportSink) Failed() bool    { return s.failed }
func (s *panicReportSink) Log(args ...any) { s.logs = append(s.logs, args...) }
