package state

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/batchdispatch"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	stopctl "github.com/PHPCraftdream/rush/internal/kit/fs/stopcontrol"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

func TestScopeResultPreservesTypedStop(t *testing.T) {
	stop := stopctl.Stop{End: time.Now().Add(time.Hour), Reason: "maintenance", Scope: "local"}
	err := &stopctl.ErrStopped{Stop: stop}
	result := ScopeResult(fantasy.ToolResponse{}, jobbatch.Outcome{}, err, true)
	require.Equal(t, jobbatch.StateFailed, result.State)
	require.Equal(t, "stopped", result.Code)
	require.Contains(t, result.Summary, "maintenance")
	require.Contains(t, result.Summary, "rush is stopped until")
	// Delivery prefers the envelope: it must carry the reason as an error
	// response, not the empty response of the interrupted child.
	var delivered fantasy.ToolResponse
	require.NoError(t, json.Unmarshal(result.Details, &delivered))
	require.True(t, delivered.IsError)
	require.Contains(t, delivered.Content, "maintenance")
}

func TestContextIdentityAndValueSnapshots(t *testing.T) {
	inv := BridgeInvocation{RegistryID: "pinned", MessageID: "m", AgentDepthSet: true}
	ctx := WithBridgeInvocation(context.Background(), inv)
	inv.RegistryID = "other"
	ctx = WithQuestionContext(ctx, 4)
	selected := false
	lifecycle := Lifecycle{NoChildSelected: func() { selected = true }}
	ctx = WithLifecycle(ctx, lifecycle)
	lifecycle.NoChildSelected = nil
	ctx.Value(LifecycleContextKey{}).(Lifecycle).NoChildSelected()
	got, ok := BridgeInvocationFrom(ctx)
	if !selected || !ok || got.RegistryID != "pinned" || got.MessageID != "m" || !got.AgentDepthSet || got.AgentDepth != 0 || QuestionDepth(ctx) != 4 {
		t.Fatalf("lifecycle=%v invocation=%+v valid=%v depth=%d", selected, got, ok, QuestionDepth(ctx))
	}
	if got, ok := BridgeInvocationFrom(context.Background()); ok || got != (BridgeInvocation{}) {
		t.Fatalf("unstamped context returned invocation=%+v valid=%v", got, ok)
	}
	invalid := WithBridgeInvocation(context.Background(), BridgeInvocation{MessageID: "m"})
	if got, ok := BridgeInvocationFrom(invalid); ok || got != (BridgeInvocation{}) {
		t.Fatalf("empty registry returned invocation=%+v valid=%v", got, ok)
	}
	require.Panics(t, func() {
		_, _ = BridgeInvocationFrom(nil) //nolint:staticcheck // the nil-context lookup order is under test: Value must be read before the ctx == nil guard.
	}, "nil context interface must panic on Value before reaching the ctx == nil guard")
}

func TestReactionFactsReadLateValues(t *testing.T) {
	ctx := context.Background()
	var scope ChildScope
	ready := false
	facts := ReactionFacts{
		Scope: func(context.Context, string) (ChildScope, error) { return scope, nil },
		Outcome: func(_ context.Context, id string, initial batchdispatch.AsyncCompletion) (batchdispatch.AsyncCompletion, bool) {
			return initial, ready && id == "child"
		},
	}
	if open, complete := CombineDescendantFacts(ctx, facts, "child", false, true); open || !complete {
		t.Fatalf("initial read = %v, %v", open, complete)
	}
	scope.DrainPaced, ready = true, true
	if open, complete := CombineDescendantFacts(ctx, facts, "child", false, false); !open || complete {
		t.Fatalf("late read must widen liveness without repairing incompleteness: %v, %v", open, complete)
	}
	if _, ok := facts.ChildFinalOutcome(ctx, "child", batchdispatch.AsyncCompletion{}); !ok {
		t.Fatal("late final outcome was not read")
	}
}

// TestResumeAuthorityRunsBeforeConsume pins the dormant C boundary: current
// authority is validated before any answer bytes are written to child history.
// Production revert: replace the ConsumeResumedAnswerWithAuthority call in
// internal/agent/batch_exec_agent.go with ConsumeResumedAnswer, deleting the
// request and validator arguments on that call.
func TestResumeAuthorityRunsBeforeConsume(t *testing.T) {
	reg := childagent.NewResumeRegistry()
	ref := childagent.ResumeRef{Owner: "owner", Root: "root", Node: "node"}
	entry := &childagent.ResumeEntry{Owner: "owner", Root: "root", Node: "node", ChildSessionID: "child", QuestionToken: 1, Seq: 1, RouteRevision: 1}
	reg.Register(*entry)
	denied := errors.New("current policy denies continuation")
	consumes := 0
	validate := func(context.Context, string, *childagent.ResumeEntry) error { return denied }
	err := ConsumeResumedAnswerWithAuthority(t.Context(), reg, nil,
		func(context.Context, string, string, resume.QuestionRef, int64, message.CreateMessageParams) (message.Message, bool, error) {
			consumes++
			return message.Message{}, false, nil
		}, entry, ref, "frozen", validate)
	require.ErrorIs(t, err, denied)
	require.Zero(t, consumes, "refused authority must leave the durable answer unconsumed")
	require.False(t, reg.Consumed(ref))

	var order []string
	err = ConsumeResumedAnswerWithAuthority(t.Context(), reg, nil,
		func(context.Context, string, string, resume.QuestionRef, int64, message.CreateMessageParams) (message.Message, bool, error) {
			order = append(order, "consume")
			return message.Message{}, false, nil
		}, entry, ref, "frozen", func(context.Context, string, *childagent.ResumeEntry) error {
			order = append(order, "validate")
			return nil
		})
	require.NoError(t, err)
	require.Equal(t, []string{"validate", "consume"}, order)
	require.True(t, reg.Consumed(ref))

	// A latched receipt only skips the WRITE; current authority is still
	// rechecked before it. (Revert: re-add the pre-validate
	// `if registry.Consumed(ref) { return consumeResumedAnswer(...) }`
	// shortcut in ConsumeResumedAnswerWithAuthority.)
	reg2 := childagent.NewResumeRegistry()
	ref2 := childagent.ResumeRef{Owner: "owner", Root: "root", Node: "node-2"}
	entry2 := &childagent.ResumeEntry{Owner: "owner", Root: "root", Node: "node-2", ChildSessionID: "child", QuestionToken: 1, Seq: 1, RouteRevision: 1}
	reg2.Register(*entry2)
	reg2.MarkConsumed(ref2)
	err = ConsumeResumedAnswerWithAuthority(t.Context(), reg2, nil,
		func(context.Context, string, string, resume.QuestionRef, int64, message.CreateMessageParams) (message.Message, bool, error) {
			t.Fatal("a refused authority must not reach the consume writer")
			return message.Message{}, false, nil
		}, entry2, ref2, "frozen", validate)
	require.ErrorIs(t, err, denied)
	require.True(t, reg2.Consumed(ref2))
}

// TestConsumeResumedAnswerReceipts pins the RA2b (task #378) C transaction:
// a consumed receipt skips the write entirely; a fresh entry is
// bounded-retried with the injected park wait and latches the receipt on
// success; exhaustion removes the registry entry (no stranded hold).
func TestConsumeResumedAnswerReceipts(t *testing.T) {
	reg := childagent.NewResumeRegistry()
	ref := childagent.ResumeRef{Owner: "o", Root: "r", Node: "n"}
	entry := &childagent.ResumeEntry{
		Owner: "o", Root: "r", Node: "n", QuestionToken: 3, Seq: 2,
		ChildSessionID: "c", RouteRevision: 1, Consumed: true,
	}
	reg.Register(*entry) // the latch lives on the registered entry
	var calls int
	require.NoError(t, ConsumeResumedAnswer(t.Context(), reg, nil,
		func(context.Context, string, string, resume.QuestionRef, int64, message.CreateMessageParams) (message.Message, bool, error) {
			calls++
			return message.Message{}, false, nil
		}, entry, ref))
	require.Zero(t, calls, "a consumed receipt skips the write entirely")

	entry2 := &childagent.ResumeEntry{
		Owner: "o", Root: "r", Node: "n", QuestionToken: 3, Seq: 2,
		ChildSessionID: "c", RouteRevision: 1,
	}
	reg.Register(*entry2)
	attempts, waits := 0, 0
	var gotRef resume.QuestionRef
	err := ConsumeResumedAnswer(t.Context(), reg, func(context.Context, int) { waits++ },
		func(_ context.Context, owner, child string, qref resume.QuestionRef, rev int64, _ message.CreateMessageParams) (message.Message, bool, error) {
			attempts++
			gotRef = qref
			if attempts < 3 {
				return message.Message{}, false, errors.New("tx down")
			}
			require.Equal(t, "o", owner)
			require.Equal(t, "c", child)
			require.Equal(t, int64(1), rev)
			return message.Message{}, false, nil
		}, entry2, ref)
	require.NoError(t, err)
	require.Equal(t, 3, attempts, "the C transaction is bounded-retried with the injected wait")
	require.Equal(t, 2, waits)
	require.Equal(t, resume.QuestionRef{RootID: "r", NodeID: "n", Token: 3, Sequence: 2}, gotRef)
	require.True(t, reg.Consumed(ref), "the receipt latches on success")

	// Audit item 6: an exact REPLAY (consumed=true, nothing written) is
	// equally terminal for the latch — the write is skipped from then on.
	reg6 := childagent.NewResumeRegistry()
	ref6 := childagent.ResumeRef{Owner: "o", Root: "r", Node: "n2"}
	reg6.Register(childagent.ResumeEntry{
		Owner: "o", Root: "r", Node: "n2", QuestionToken: 3, Seq: 4,
		ChildSessionID: "c", RouteRevision: 1,
	})
	require.NoError(t, ConsumeResumedAnswer(t.Context(), reg6, nil,
		func(context.Context, string, string, resume.QuestionRef, int64, message.CreateMessageParams) (message.Message, bool, error) {
			return message.Message{ID: "saved"}, true, nil // exact replay
		}, &childagent.ResumeEntry{Owner: "o", Root: "r", Node: "n2"}, ref6))
	require.True(t, reg6.Consumed(ref6), "a consumed=true replay latches the receipt")

	reg5 := childagent.NewResumeRegistry()
	entry3 := &childagent.ResumeEntry{Owner: "o", Root: "r", Node: "n", Scope: childagent.NewScope()}
	require.Error(t, ConsumeResumedAnswer(t.Context(), reg5, nil,
		func(context.Context, string, string, resume.QuestionRef, int64, message.CreateMessageParams) (message.Message, bool, error) {
			return message.Message{}, false, errors.New("tx refused")
		}, entry3, ref))
	require.Equal(t, 0, reg5.Len(), "exhaustion removes the entry — no stranded hold")
}
