package interrupt

// Unit coverage for the send, detached-run and tick contracts that no test
// pinned before the move out of the agent root (found by the production
// revert checks of the move): the ready wait of InterruptAndSend, the owned
// scope close on a not-transferred replacement, the lost-binding refusal and
// the finalization OnCancel order of StartDetachedRun, and the tick's refusals,
// vanished-row handling and delivery notice.

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst/diskport"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	rushfs "github.com/PHPCraftdream/rush/internal/agent/tools/fs"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// recordingSessions is a session service stand-in for the tick and the
// detached run: it serves one pending inject row and records the writes.
type recordingSessions struct {
	coresession.Service
	pending     *coresession.PendingInject
	consumeRet  *coresession.PendingInject
	consumeErr  error
	consumes    int
	deletes     int
	enqueues    int
	enqueueKeys []string
	onEnqueue   func()
}

func (s *recordingSessions) PeekInterruptInject(context.Context, string) (*coresession.PendingInject, error) {
	return s.pending, nil
}

func (s *recordingSessions) ConsumeInterruptInjectAndEnqueue(context.Context, string, string, string, []byte) (*coresession.PendingInject, error) {
	s.consumes++
	return s.consumeRet, s.consumeErr
}

func (s *recordingSessions) DeleteInterruptInject(context.Context, string, string) error {
	s.deletes++
	return nil
}

func (s *recordingSessions) EnqueueRunQueueEntry(_ context.Context, key, _ string, _ []byte) error {
	s.enqueues++
	s.enqueueKeys = append(s.enqueueKeys, key)
	if s.onEnqueue != nil {
		s.onEnqueue()
	}
	return nil
}

// recordingMessages serves the one inject message and records the notices.
type recordingMessages struct {
	message.Service
	msg      message.Message
	notified []string
}

func (m *recordingMessages) Get(context.Context, string, string) (message.Message, error) {
	return m.msg, nil
}

func (m *recordingMessages) Notify(msg message.Message) { m.notified = append(m.notified, msg.ID) }

// contractTickOps is a TickOps whose idle branch returns a configured call.
type contractTickOps struct {
	sessions     *recordingSessions
	messages     *recordingMessages
	idleCall     agentcall.SessionAgentCall
	idleReleases int
}

func (o *contractTickOps) Sessions() coresession.Service { return o.sessions }
func (o *contractTickOps) Messages() message.Service     { return o.messages }
func (o *contractTickOps) ReadyWait() error              { return nil }
func (o *contractTickOps) InjectTick() time.Duration     { return time.Hour }
func (o *contractTickOps) TickTimeout() time.Duration    { return time.Second }

func (o *contractTickOps) OwnDeferredCallScope(ctx context.Context) (context.Context, func(), bool) {
	return ctx, nil, false
}

func (o *contractTickOps) PrepareIdleContinuation(context.Context, string, string) (agentcall.SessionAgentCall, func(), error) {
	return o.idleCall, func() { o.idleReleases++ }, nil
}

func (o *contractTickOps) RestorePendingInjectRow(context.Context, *coresession.PendingInject) error {
	return nil
}

func (o *contractTickOps) ReconcileInterruptInjectEnqueue(context.Context, coresession.PendingInject, string) error {
	return nil
}

func newContractTick(idle agentcall.SessionAgentCall) (*contractTickOps, *recordingSessions, *recordingMessages, *fakeTickTree) {
	sessions := &recordingSessions{pending: &coresession.PendingInject{ID: "inj1", SessionID: "s1", MessageID: "m1", Interrupt: true}}
	messages := &recordingMessages{msg: message.Message{ID: "m1", Parts: []message.ContentPart{message.TextContent{Text: "stop now"}}}}
	ops := &contractTickOps{sessions: sessions, messages: messages, idleCall: idle}
	tree := &fakeTickTree{SessionAgent: &fakeSendAgent{replaceResult: false}}
	return ops, sessions, messages, tree
}

// stubDisk is a caller-supplied disk provider: only its presence matters.
type stubDisk struct{ rushfs.DiskProvider }

func TestHandleTickRefusesAnIdleCallCarryingADiskProvider(t *testing.T) {
	ops, sessions, _, tree := newContractTick(agentcall.SessionAgentCall{
		SessionID:   "s1",
		CallOptions: &agentcall.CallOptions{DiskProvider: stubDisk{}},
	})

	fired, err := HandleTick(tree, &fakeTickDurable{}, ops, context.Background(), "s1")
	require.False(t, fired)
	require.ErrorIs(t, err, diskport.ErrDiskProviderNotDurable)
	require.EqualError(t, err, diskport.ErrDiskProviderNotDurable.Error()+" (session=s1)")
	require.Equal(t, 1, ops.idleReleases, "ports.go mandates the release on every successful preparation, even one the tick refuses")
	require.Zero(t, sessions.consumes, "the peeked row is left as the operator's record, never consumed into a replayable row")
}

func TestHandleTickRefusesAnIdleCallCarryingTheBatchQuestionCapability(t *testing.T) {
	ops, sessions, _, tree := newContractTick(agentcall.SessionAgentCall{
		SessionID:     "s1",
		BatchQuestion: &agentcall.BatchChildQuestionState{},
	})

	fired, err := HandleTick(tree, &fakeTickDurable{}, ops, context.Background(), "s1")
	require.False(t, fired)
	require.ErrorIs(t, err, batchinst.ErrBatchQuestionCapabilityNotDurable)
	require.EqualError(t, err, batchinst.ErrBatchQuestionCapabilityNotDurable.Error()+" (session=s1)")
	require.Equal(t, 1, ops.idleReleases, "ports.go mandates the release on every successful preparation, even one the tick refuses")
	require.Zero(t, sessions.consumes)
}

func TestHandleTickReleasesTheIdleTokenWhenTheDurableOwnerHoldIsRefused(t *testing.T) {
	sentinel := errors.New("disk provider unavailable")
	ops, sessions, _, tree := newContractTick(agentcall.SessionAgentCall{
		SessionID:       "s1",
		DiskRequirement: &coresession.SessionExecutionRequirement{BindingID: "binding-lost"},
	})
	durable := &refusingDurable{fakeTickDurable{diskUnavailable: sentinel}}

	fired, err := HandleTick(tree, durable, ops, context.Background(), "s1")
	require.False(t, fired)
	require.ErrorIs(t, err, sentinel)
	require.Equal(t, 1, durable.holds)
	require.Equal(t, 1, ops.idleReleases, "a lost binding refuses the tick after the idle token was prepared: the token must not leak")
	require.Zero(t, sessions.consumes, "the peeked row is left untouched")
}

func TestHandleTickHandlesAVanishedRowAndReleasesTheIdleToken(t *testing.T) {
	ops, sessions, messages, tree := newContractTick(agentcall.SessionAgentCall{SessionID: "s1"})
	sessions.consumeRet = nil // the row vanished between the peek and the consume

	fired, err := HandleTick(tree, &fakeTickDurable{}, ops, context.Background(), "s1")
	require.NoError(t, err)
	require.False(t, fired)
	require.Equal(t, 1, sessions.consumes)
	require.Equal(t, 1, ops.idleReleases, "the idle prep token must not leak when the row vanished")
	require.Empty(t, messages.notified)
}

func TestHandleTickNotifiesAfterAnIdleDurableEnqueue(t *testing.T) {
	ops, sessions, messages, tree := newContractTick(agentcall.SessionAgentCall{SessionID: "s1"})
	sessions.consumeRet = sessions.pending

	fired, err := HandleTick(tree, &fakeTickDurable{}, ops, context.Background(), "s1")
	require.NoError(t, err)
	require.True(t, fired)
	require.Equal(t, []string{"m1"}, messages.notified, "the durable enqueue became the owner of the message: notify it")
	require.Equal(t, 1, ops.idleReleases)
}

func TestInterruptAndSendStopsOnAFailedReadyWait(t *testing.T) {
	sentinel := errors.New("coordinator not ready")
	host := &fakeSendHost{readyWaitErr: sentinel, agent: &fakeSendAgent{replaceResult: true}}

	err := InterruptAndSend(host, host, host, context.Background(), "s1", "stop", nil, nil)
	require.ErrorIs(t, err, sentinel)
	require.Empty(t, host.resolveLabel, "nothing is built before the coordinator is ready")
}

// credentialedSendHost builds a call that cannot be durably queued.
type credentialedSendHost struct{ *fakeSendHost }

func (h credentialedSendHost) BuildInterruptCall(ctx context.Context, sessionID, prompt string, smart, fast *agentcall.ModelOverride, attachments []message.Attachment, label string) (agentcall.SessionAgentCall, error) {
	call, err := h.fakeSendHost.BuildInterruptCall(ctx, sessionID, prompt, smart, fast, attachments, label)
	call.Credentials = &agentcall.CredentialSet{}
	return call, err
}

func TestInterruptAndSendClosesTheOwnedScopeWhenTheReplacementIsNotTransferred(t *testing.T) {
	inner := &fakeSendHost{ownedScope: true, agent: &fakeSendAgent{replaceResult: false}}
	host := credentialedSendHost{inner}

	err := InterruptAndSend(host, host, host, context.Background(), "s1", "stop", nil, nil)
	require.ErrorIs(t, err, diskport.ErrCredentialSetNotDurable)
	require.Equal(t, 1, inner.scopeClosed, "an idle session's refused detached run must not leak the owned build scope")
}

// detachedOps is a SendOps over a recording session service.
type detachedOps struct{ sessions coresession.Service }

func (o *detachedOps) Sessions() coresession.Service { return o.sessions }
func (o *detachedOps) ReadyWait() error              { return nil }
func (o *detachedOps) OwnDeferredCallScope(ctx context.Context) (context.Context, func(), bool) {
	return ctx, nil, false
}

func (o *detachedOps) BuildInterruptCall(context.Context, string, string, *agentcall.ModelOverride, *agentcall.ModelOverride, []message.Attachment, string) (agentcall.SessionAgentCall, error) {
	return agentcall.SessionAgentCall{}, nil
}

// refusingDurable reports every binding as already lost.
type refusingDurable struct{ fakeTickDurable }

func (d *refusingDurable) HoldDurableContinuationOwner(string, string) (func(), bool) {
	d.holds++
	return nil, false
}

func TestStartDetachedRunRefusesALostBindingBeforeAnyDestructiveStep(t *testing.T) {
	sentinel := errors.New("disk provider unavailable")
	durable := &refusingDurable{fakeTickDurable{diskUnavailable: sentinel}}
	sessions := &recordingSessions{}
	call := agentcall.SessionAgentCall{
		SessionID:       "s1",
		InjectID:        "inj1",
		LogicalCallID:   "L1",
		DiskRequirement: &coresession.SessionExecutionRequirement{BindingID: "binding-lost"},
	}

	err := StartDetachedRun(durable, &detachedOps{sessions: sessions}, context.Background(), call)
	require.ErrorIs(t, err, sentinel)
	require.Equal(t, 1, durable.holds)
	require.Zero(t, sessions.deletes, "the pending_injects row is deleted only after the holder is taken")
	require.Zero(t, sessions.enqueues)
}

func TestStartDetachedRunFiresFinalizationOnCancelBeforeTheEnqueue(t *testing.T) {
	durable := &fakeTickDurable{}
	sessions := &recordingSessions{}
	finalizedAtEnqueue := -1
	sessions.onEnqueue = func() { finalizedAtEnqueue = len(durable.finalized) }
	call := agentcall.SessionAgentCall{SessionID: "s1", LogicalCallID: "L1", Prompt: "p"}

	require.NoError(t, StartDetachedRun(durable, &detachedOps{sessions: sessions}, context.Background(), call))
	require.Equal(t, []string{"s1"}, durable.finalized)
	require.Equal(t, 1, finalizedAtEnqueue, "the interrupted owner's gate stops waiting strictly before the handoff to the pump")
	require.Equal(t, []string{"s1-L1"}, sessions.enqueueKeys)
}
