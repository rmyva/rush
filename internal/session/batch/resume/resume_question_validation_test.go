package resume

// QuestionValidation: every field and bound of the P payload, both
// directions — every rejected shape must fail with ErrValidation (wrapped)
// and every accepted shape must pass; plus the sequence/wire canonical-decimal
// rules and the node open-ask uniqueness enforced at Publish.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/stretchr/testify/require"
)

func validAsk() Ask {
	return Ask{
		RootID: "root1", NodeID: "root1", OwnerSessionID: "owner", Token: 1, AttemptOrdinal: 1,
		ChildSessionID: "child", AssistantMessageID: "assistant-1", ToolCallID: "call-1",
		CallPosition: 0, QuestionText: "Which port?", RouteRevision: 1,
		RoutePrincipalKind: "human", RoutePrincipalID: "answerer", RouteReason: "initial",
		CreatedAt: 100, ExpiresAt: 0,
	}
}

func TestQuestionValidationFieldBoundsBothDirections(t *testing.T) {
	long := strings.Repeat("a", 17*1024)
	ok256 := strings.Repeat("o", 256)
	cases := []struct {
		name  string
		mut   func(a *Ask)
		valid bool
	}{
		{"baseline", func(a *Ask) {}, true},
		{"empty root", func(a *Ask) { a.RootID = "" }, false},
		{"oversized root", func(a *Ask) { a.RootID = long }, false},
		{"empty node", func(a *Ask) { a.NodeID = "" }, false},
		{"empty owner", func(a *Ask) { a.OwnerSessionID = "" }, false},
		{"zero token", func(a *Ask) { a.Token = 0 }, false},
		{"negative token", func(a *Ask) { a.Token = -1 }, false},
		{"zero attempt ordinal", func(a *Ask) { a.AttemptOrdinal = 0 }, false},
		{"empty child", func(a *Ask) { a.ChildSessionID = "" }, false},
		{"empty assistant message", func(a *Ask) { a.AssistantMessageID = "" }, false},
		{"empty tool call", func(a *Ask) { a.ToolCallID = "" }, false},
		{"negative call position", func(a *Ask) { a.CallPosition = -1 }, false},
		{"zero call position ok", func(a *Ask) {}, true},
		{"blank question text", func(a *Ask) { a.QuestionText = "  \n\t " }, false},
		{"NBSP-only question", func(a *Ask) { a.QuestionText = "\u00a0\u2003\u3000" }, false},
		{"NBSP-padded question ok", func(a *Ask) { a.QuestionText = "\u00a0x\u2003" }, true},
		{"empty question text", func(a *Ask) { a.QuestionText = "" }, false},
		{"16KiB question ok", func(a *Ask) { a.QuestionText = strings.Repeat("q", 16*1024) }, true},
		{"16KiB+1 question", func(a *Ask) { a.QuestionText = long }, false},
		{"17 options", func(a *Ask) { a.Options = make([]string, 17) }, false},
		{"blank option among valid", func(a *Ask) {
			a.Options = []string{ok256, " ", ""}
		}, false},
		{"one 256-byte option ok", func(a *Ask) { a.Options = []string{ok256} }, true},
		{"257-byte option", func(a *Ask) { a.Options = []string{ok256 + "x"} }, false},
		{"export id ok", func(a *Ask) { a.ExportID = "approval" }, true},
		{"oversized export id", func(a *Ask) { a.ExportID = strings.Repeat("e", 257) }, false},
		{"zero route revision", func(a *Ask) { a.RouteRevision = 0 }, false},
		{"bad route principal kind", func(a *Ask) { a.RoutePrincipalKind = "robot" }, false},
		{"empty route principal id", func(a *Ask) { a.RoutePrincipalID = "" }, false},
		{"oversized route principal id", func(a *Ask) { a.RoutePrincipalID = strings.Repeat("p", 513) }, false},
		{"empty route reason", func(a *Ask) { a.RouteReason = "" }, false},
		{"blank route reason", func(a *Ask) { a.RouteReason = "  " }, false},
		{"oversized route reason", func(a *Ask) { a.RouteReason = strings.Repeat("r", 257) }, false},
		{"token route principal ok", func(a *Ask) {
			a.RoutePrincipalKind = "token"
			a.RoutePrincipalID = "owner"
		}, true},
		{"zero created at", func(a *Ask) { a.CreatedAt = 0 }, false},
		{"negative expires at", func(a *Ask) { a.ExpiresAt = -1 }, false},
		{"zero expires at means none", func(a *Ask) {}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ask := validAsk()
			tc.mut(&ask)
			err := ValidateAsk(&ask)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, ErrValidation)
			}
		})
	}
}

func TestQuestionValidationAnswerTextAndRef(t *testing.T) {
	require.NoError(t, ValidateAnswerText("8080"))
	require.NoError(t, ValidateAnswerText(strings.Repeat("b", 16*1024)))
	require.ErrorIs(t, ValidateAnswerText(strings.Repeat("b", 16*1024+1)), ErrValidation)
	require.ErrorIs(t, ValidateAnswerText(""), ErrValidation)
	require.ErrorIs(t, ValidateAnswerText("\n \t"), ErrValidation)
	require.ErrorIs(t, ValidateAnswerText("\u00a0\u2003"), ErrValidation)             // Unicode-whitespace-only answer
	require.ErrorIs(t, ValidateAnswerText(string([]byte{0xff, 0xfe})), ErrValidation) // invalid UTF-8

	require.NoError(t, ValidateRef(QuestionRef{RootID: "r", NodeID: "n", Token: 1, Sequence: 1}))
	require.ErrorIs(t, ValidateRef(QuestionRef{RootID: "", NodeID: "n", Token: 1, Sequence: 1}), ErrValidation)
	require.ErrorIs(t, ValidateRef(QuestionRef{RootID: "r", NodeID: "n", Token: 0, Sequence: 1}), ErrValidation)
	require.ErrorIs(t, ValidateRef(QuestionRef{RootID: "r", NodeID: "n", Token: 1, Sequence: -2}), ErrValidation)
}

func TestQuestionValidationCanonicalDecimal(t *testing.T) {
	ok := map[string]int64{"1": 1, "9": 9, "123": 123, "9223372036854775807": 9223372036854775807}
	for in, want := range ok {
		v, err := ParsePositiveDecimal(in)
		require.NoError(t, err, in)
		require.Equal(t, want, v)
	}
	for _, in := range []string{
		"", "0", "01", "+1", "-1", " 1", "1 ", "1a", "0x1",
		"9223372036854775808", "99999999999999999999",
	} {
		_, err := ParsePositiveDecimal(in)
		require.ErrorIs(t, err, ErrValidation, in)
	}
}

func TestQuestionValidationPublishUniquenessAndSequence(t *testing.T) {
	conn, ctx, ref, _ := resumeFixture(t)
	require.Equal(t, int64(1), ref.Sequence)

	// Second open ask on the same node is refused while the first is unresolved.
	// The ask must carry its own real assistant tool_call message so the
	// placement guard passes and the node-open fence is the failure point.
	seedAssistantCallMessage(t, ctx, conn, "assistant-2", "call-2", 0)
	_, err := Publish(ctx, conn, func() Ask {
		a := validAsk()
		a.ToolCallID = "call-2"
		a.AssistantMessageID = "assistant-2"
		return a
	}())
	require.ErrorIs(t, err, ErrOpenQuestion)

	// Identical repeated P for the same tool call returns the same Q.
	replay, err := Publish(ctx, conn, validAsk())
	require.NoError(t, err)
	require.True(t, replay.Replayed)
	require.Equal(t, ref, replay.Ref)

	// Differing body for the same call conflicts.
	_, err = Publish(ctx, conn, func() Ask {
		a := validAsk()
		a.QuestionText = "Which port now?"
		return a
	}())
	require.ErrorIs(t, err, ErrConflict)

	// Invalid UTF-8 in an option is refused before any row is written.
	_, err = Publish(ctx, conn, func() Ask {
		a := validAsk()
		a.ToolCallID = "call-3"
		a.Options = []string{string([]byte{0xff})}
		return a
	}())
	require.ErrorIs(t, err, ErrValidation)

	// Unknown question address on A1.
	_, err = Accept(ctx, conn, AnswerInput{
		Ref:  QuestionRef{RootID: ref.RootID, NodeID: ref.NodeID, Token: ref.Token, Sequence: 99},
		Text: "x", ActorSessionID: "answerer", ActorKind: "human", RouteRevision: 1, AcceptedRevision: 1, AcceptedAt: 100,
	})
	require.True(t, errors.Is(err, ErrUnknownQuestion), "got %v", err)
}

func TestQuestionValidationPublishBindingAgainstStore(t *testing.T) {
	conn, ctx, _, _ := resumeFixture(t)
	stray := func() Ask {
		a := validAsk()
		a.ToolCallID = "call-bind"
		return a
	}
	// Mismatched root: no reserved node for that root.
	_, err := Publish(ctx, conn, func() Ask { a := stray(); a.RootID = "nosuch-root"; return a }())
	require.ErrorIs(t, err, ErrValidation)
	// Mismatched owner: no node row for that owner.
	_, err = Publish(ctx, conn, func() Ask { a := stray(); a.OwnerSessionID = "other-owner"; return a }())
	require.ErrorIs(t, err, ErrValidation)
	// Mismatched token: the node's current token is 1.
	_, err = Publish(ctx, conn, func() Ask { a := stray(); a.Token = 7; return a }())
	require.ErrorIs(t, err, ErrValidation)
	// Mismatched child: not the node's bound child session.
	_, err = Publish(ctx, conn, func() Ask { a := stray(); a.ChildSessionID = "other-child"; return a }())
	require.ErrorIs(t, err, ErrValidation)
	// Missing assistant message.
	_, err = Publish(ctx, conn, func() Ask { a := stray(); a.AssistantMessageID = "assistant-nope"; return a }())
	require.ErrorIs(t, err, ErrValidation)
	// Assistant message exists but belongs to another session.
	q := db.New(conn)
	_, err = q.CreateMessage(ctx, db.CreateMessageParams{
		ID: "assistant-stray", SessionID: "owner", Role: "assistant", Parts: "[]",
	})
	require.NoError(t, err)
	_, err = Publish(ctx, conn, func() Ask { a := stray(); a.AssistantMessageID = "assistant-stray"; return a }())
	require.ErrorIs(t, err, ErrValidation)
	// Nothing was inserted by any rejected publish.
	var questions int
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_questions WHERE tool_call_id='call-bind'").Scan(&questions))
	require.Zero(t, questions)
}

// TestQuestionValidationPublishCallPlacementGuard pins the exact assistant
// tool-call placement guard: Publish binds the ask only when the assistant
// message in the child history really carries a tool_call part at the ask's
// zero-based ordered position with the ask's exact call id. A wrong call id,
// a wrong position or a missing call is refused before any row is written;
// the correct call is accepted.
func TestQuestionValidationPublishCallPlacementGuard(t *testing.T) {
	conn, ctx, _, _ := resumeFixture(t)
	seedNode(t, ctx, conn, "node-place")
	ask := func(mut func(a *Ask)) Ask {
		a := validAsk()
		a.NodeID = "node-place"
		a.ToolCallID = "call-place"
		a.AssistantMessageID = "assistant-place"
		mut(&a)
		return a
	}
	noRow := func(call string) {
		var questions int64
		require.NoError(t, conn.QueryRowContext(ctx,
			"SELECT count(*) FROM batch_questions WHERE tool_call_id=?", call).Scan(&questions))
		require.Zero(t, questions, call)
	}
	resetMessage := func() {
		_, err := conn.ExecContext(ctx, "DELETE FROM messages WHERE id='assistant-place'")
		require.NoError(t, err)
	}

	// Missing call: the message exists but carries no tool_call part.
	resetMessage()
	_, err := db.New(conn).CreateMessage(ctx, db.CreateMessageParams{
		ID: "assistant-place", SessionID: "child", Role: "assistant", Parts: "[]",
	})
	require.NoError(t, err)
	_, err = Publish(ctx, conn, ask(func(a *Ask) {}))
	require.ErrorIs(t, err, ErrValidation)
	noRow("call-place")

	// Wrong call id at the ask's position.
	resetMessage()
	seedAssistantCallMessage(t, ctx, conn, "assistant-place", "call-other", 0)
	_, err = Publish(ctx, conn, ask(func(a *Ask) {}))
	require.ErrorIs(t, err, ErrValidation)
	noRow("call-place")

	// Wrong position: the call is real but sits at position 1, not 0.
	resetMessage()
	seedAssistantCallMessage(t, ctx, conn, "assistant-place", "call-place", 1)
	_, err = Publish(ctx, conn, ask(func(a *Ask) {}))
	require.ErrorIs(t, err, ErrValidation)
	noRow("call-place")
	// Position past the end of the parts array fails too.
	_, err = Publish(ctx, conn, ask(func(a *Ask) { a.CallPosition = 2 }))
	require.ErrorIs(t, err, ErrValidation)
	noRow("call-place")

	// The exact placement is accepted and commits the question row.
	resetMessage()
	seedAssistantCallMessage(t, ctx, conn, "assistant-place", "call-place", 0)
	res, err := Publish(ctx, conn, ask(func(a *Ask) {}))
	require.NoError(t, err)
	require.False(t, res.Replayed)
	require.Equal(t, int64(1), res.Ref.Sequence)
	// And the committed ask replays only for the same exact placement.
	replay, err := Publish(ctx, conn, ask(func(a *Ask) {}))
	require.NoError(t, err)
	require.True(t, replay.Replayed)
	require.Equal(t, res.Ref, replay.Ref)
}

func TestQuestionValidationPublishSequenceOverflow(t *testing.T) {
	conn, ctx, _, _ := resumeFixture(t)
	seedNode(t, ctx, conn, "nodeov")
	ask := func(call string) Ask {
		a := validAsk()
		a.NodeID = "nodeov"
		a.ToolCallID = call
		a.AssistantMessageID = "assistant-" + call
		return a
	}
	for _, call := range []string{"call-ov", "call-ov2"} {
		seedAssistantCallMessage(t, ctx, conn, "assistant-"+call, call, 0)
	}
	_, err := Publish(ctx, conn, ask("call-ov"))
	require.NoError(t, err)
	// Retire the open ask so the node-open fence does not mask the overflow,
	// then force the attempt's high-water mark to the int64 ceiling.
	_, err = conn.ExecContext(ctx,
		"UPDATE batch_questions SET phase='expired' WHERE tool_call_id='call-ov'")
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx,
		"UPDATE batch_resume_attempts SET last_question_seq = 9223372036854775807 WHERE node_id='nodeov'")
	require.NoError(t, err)
	_, err = Publish(ctx, conn, ask("call-ov2"))
	require.ErrorIs(t, err, ErrOverflow, "MaxInt64 must overflow before any write")
	// No new question row, no sequence wrap.
	var count, seq int64
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_questions WHERE tool_call_id='call-ov2'").Scan(&count))
	require.Zero(t, count)
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT last_question_seq FROM batch_resume_attempts WHERE node_id='nodeov'").Scan(&seq))
	require.Equal(t, int64(9223372036854775807), seq)
}

func TestQuestionValidationAcceptInputFences(t *testing.T) {
	conn, ctx, ref, _ := resumeFixture(t)
	base := acceptInput(ref, "8080", "answerer")
	// AcceptedAt must be a positive store-observed time.
	zero := base
	zero.AcceptedAt = 0
	_, err := Accept(ctx, conn, zero)
	require.ErrorIs(t, err, ErrValidation)
	neg := base
	neg.AcceptedAt = -5
	_, err = Accept(ctx, conn, neg)
	require.ErrorIs(t, err, ErrValidation)
	// Actor identity must be valid UTF-8 within MaxIDBytes.
	bad := base
	bad.ActorSessionID = string([]byte{0xff, 0xfe})
	_, err = Accept(ctx, conn, bad)
	require.ErrorIs(t, err, ErrValidation)
	oversized := base
	oversized.ActorSessionID = strings.Repeat("a", 513)
	_, err = Accept(ctx, conn, oversized)
	require.ErrorIs(t, err, ErrValidation)
	// The untouched baseline is a legal, acceptable input.
	_, err = Accept(ctx, conn, base)
	require.NoError(t, err)
}

func TestQuestionValidationPublishPersistsInitialRoute(t *testing.T) {
	conn, ctx, ref, _ := resumeFixture(t)
	// The initial route assignment is durable exactly once, keyed by
	// Q + route revision, with the ask's principal kind/identity and reason.
	var kind, pid, reason string
	var revision int64
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT route_revision, principal_kind, principal_id, route_reason FROM batch_question_routes "+
			"WHERE root_id=? AND node_id=? AND logical_token=? AND question_seq=?",
		ref.RootID, ref.NodeID, ref.Token, ref.Sequence).
		Scan(&revision, &kind, &pid, &reason))
	require.Equal(t, int64(1), revision)
	require.Equal(t, "human", kind)
	require.Equal(t, "answerer", pid)
	require.Equal(t, "initial", reason)
	var routes int
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_question_routes WHERE root_id='root1'").Scan(&routes))
	require.Equal(t, 1, routes, "exactly one initial assignment row")

	// Identical repeated P replays the same Q without a second route row.
	replay, err := Publish(ctx, conn, validAsk())
	require.NoError(t, err)
	require.True(t, replay.Replayed)
	require.Equal(t, ref, replay.Ref)
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_question_routes WHERE root_id='root1'").Scan(&routes))
	require.Equal(t, 1, routes)

	// A changed route payload on P replay conflicts without any write.
	changed := func(mut func(a *Ask)) Ask {
		a := validAsk()
		mut(&a)
		return a
	}
	_, err = Publish(ctx, conn, changed(func(a *Ask) { a.RoutePrincipalID = "other-owner" }))
	require.ErrorIs(t, err, ErrConflict)
	_, err = Publish(ctx, conn, changed(func(a *Ask) { a.RoutePrincipalKind = "token" }))
	require.ErrorIs(t, err, ErrConflict)
	_, err = Publish(ctx, conn, changed(func(a *Ask) { a.RouteReason = "escalated" }))
	require.ErrorIs(t, err, ErrConflict)
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_question_routes WHERE root_id='root1'").Scan(&routes))
	require.Equal(t, 1, routes, "route conflicts write nothing")
	// The immutable PK forbids a second row for the same Q/revision outright.
	_, err = conn.ExecContext(ctx,
		"INSERT INTO batch_question_routes (root_id, node_id, logical_token, question_seq, route_revision, principal_kind, principal_id, route_reason) "+
			"VALUES ('root1','root1',1,1,1,'human','owner','dup')")
	require.Error(t, err, "PK (Q, route_revision) must forbid a second assignment")
}

func TestQuestionValidationPublishAttemptIdentityImmutable(t *testing.T) {
	conn, ctx, _, _ := resumeFixture(t)
	seedAssistantCallMessage(t, ctx, conn, "assistant-call-att", "call-att", 0)
	stray := func(mut func(a *Ask)) Ask {
		a := validAsk()
		a.ToolCallID = "call-att"
		a.AssistantMessageID = "assistant-call-att"
		mut(&a)
		return a
	}
	// Owner and bound-child mismatches are refused by the node binding fence.
	_, err := Publish(ctx, conn, stray(func(a *Ask) { a.OwnerSessionID = "someone-else" }))
	require.ErrorIs(t, err, ErrValidation)
	_, err = Publish(ctx, conn, stray(func(a *Ask) { a.ChildSessionID = "other-child" }))
	require.ErrorIs(t, err, ErrValidation)
	// The attempt row now exists (the fixture published call-1): a differing
	// attempt ordinal must be refused as a conflict, not silently accepted.
	// Retire the fixture's open ask first so the node-open fence does not
	// mask the attempt-identity check.
	_, err = conn.ExecContext(ctx,
		"UPDATE batch_questions SET phase='expired' WHERE tool_call_id='call-1'")
	require.NoError(t, err)
	_, err = Publish(ctx, conn, stray(func(a *Ask) { a.AttemptOrdinal = 2 }))
	require.ErrorIs(t, err, ErrConflict)
	// No question row was written by any rejected publish.
	var questions int
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_questions WHERE tool_call_id='call-att'").Scan(&questions))
	require.Zero(t, questions)
}

func TestQuestionValidationAcceptRequiresAssignedRoutePrincipal(t *testing.T) {
	// Auth-bypass revert guard: Accept must enforce the persisted initial
	// route inside the transaction — for a NEW answer and for a replay —
	// with the non-disclosing ErrNotOriginalActor, and must fail closed when
	// the route row is absent. Storage-level equality only; the full
	// tenant/ancestry authorizer is NOT implemented here.
	conn, ctx, ref, _ := resumeFixture(t)
	const intruder = "intruder"

	// Wrong principal, same bytes: refused, no receipt disclosure, no write.
	_, err := Accept(ctx, conn, acceptInput(ref, "8080", intruder))
	require.ErrorIs(t, err, ErrNotOriginalActor,
		"a principal that is not the route principal must not be able to accept")
	// Wrong principal, different bytes: the SAME non-disclosing error, so the
	// intruder cannot use the error class to probe whether an answer exists.
	_, err = Accept(ctx, conn, acceptInput(ref, "9999", intruder))
	require.ErrorIs(t, err, ErrNotOriginalActor)
	var answers int
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_answers WHERE node_id=?", ref.NodeID).Scan(&answers))
	require.Zero(t, answers, "a rejected principal writes nothing")
	var phase string
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT phase FROM batch_questions WHERE node_id=? AND question_seq=?", ref.NodeID, ref.Sequence).Scan(&phase))
	require.Equal(t, PhaseWaiting, phase, "phase fence untouched by the rejected principal")

	// The assigned principal still accepts normally.
	_, err = Accept(ctx, conn, acceptInput(ref, "8080", "answerer"))
	require.NoError(t, err)

	// Replay by a principal that is not the assigned one: no receipt disclosure.
	_, err = Accept(ctx, conn, acceptInput(ref, "8080", intruder))
	require.ErrorIs(t, err, ErrNotOriginalActor)

	// Fail closed: with the route row removed, even the assigned principal is
	// refused, and no answer/receipt path succeeds.
	seedNode(t, ctx, conn, "node-no-route")
	orphan := publishAsk(t, ctx, conn, "node-no-route", "call-nr", 0)
	_, err = conn.ExecContext(ctx,
		"DELETE FROM batch_question_routes WHERE root_id=? AND node_id=?", ref.RootID, orphan.NodeID)
	require.NoError(t, err)
	_, err = Accept(ctx, conn, acceptInput(orphan, "8080", "answerer"))
	require.ErrorIs(t, err, ErrValidation, "missing route assignment must fail closed")
	var extra int
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_answers WHERE node_id=?", orphan.NodeID).Scan(&extra))
	require.Zero(t, extra)
}

func TestQuestionValidationAppendWorkRevisionOverflow(t *testing.T) {
	conn, ctx, ref, _ := resumeFixture(t)
	// Force the work ledger to the int64 ceiling; the next appendWork must
	// overflow before next+1 instead of wrapping.
	_, err := conn.ExecContext(ctx,
		"INSERT INTO batch_resume_events (root_id, owner_session_id, revision, kind, question_ref, dedupe_key, created_at) "+
			"VALUES ('root1','owner',9223372036854775807,'question_published','','ov-seed',1)")
	require.NoError(t, err)
	_, err = Accept(ctx, conn, acceptInput(ref, "8080", "answerer"))
	require.ErrorIs(t, err, ErrOverflow, "MaxInt64 work revision must overflow, not wrap")
	// The whole transaction rolled back: no answer, no phase change, and the
	// ledger revision did not wrap.
	var answers, waiting int64
	var maxRev int64
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_answers WHERE node_id='root1'").Scan(&answers))
	require.Zero(t, answers, "overflowed accept writes nothing")
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_questions WHERE node_id='root1' AND phase='answered'").Scan(&waiting))
	require.Zero(t, waiting, "phase fence change rolled back with the overflow")
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT COALESCE(max(revision),0) FROM batch_resume_events WHERE root_id='root1'").Scan(&maxRev))
	require.Equal(t, int64(9223372036854775807), maxRev, "revision must never wrap past MaxInt64")
}

// TestFirstAskEndToEndCommitsQuestionRouteAndWork is the end-to-end first-ask
// receipt on a real store: the very first Publish on a fresh attempt must
// COMMIT the question row, its initial route assignment and its ordered work
// event — a first ask must never be compared against a zero-valued local
// attempt and rejected as a conflict.
func TestFirstAskEndToEndCommitsQuestionRouteAndWork(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	conn, err := db.Connect(ctx, dir)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.ReleaseConn(conn)) }()
	q := db.New(conn)
	for _, id := range []string{"owner", "child"} {
		_, err := q.CreateSession(ctx, db.CreateSessionParams{ID: id, Title: id})
		require.NoError(t, err)
	}
	_, err = q.ReserveBatchNode(ctx, db.ReserveBatchNodeParams{
		NodeID: "root1", RootID: "root1", OwnerSessionID: "owner",
		HostID: "host-1", RunnerID: "runner-1", Ordinal: 0, Kind: "batch",
		ToolCallID: nullStr("call-root"), InputHash: nullStr("hash-root"),
		OriginCli: 1, Mode: nullStr("parallel"), Notify: nullStr("all"),
		State: "pending", ControlState: "none", RootSequence: 1, ProjectionSequence: 1,
		Token: 1, ChildSessionID: nullStr("child"), CreatedAt: 1, UpdatedAt: 1,
	})
	require.NoError(t, err)
	seedAssistantCallMessage(t, ctx, conn, "assistant-1", "call-1", 0)

	res, err := Publish(ctx, conn, validAsk())
	require.NoError(t, err, "the FIRST ask must commit, not conflict against a zero-valued attempt")
	require.False(t, res.Replayed)
	require.Equal(t, int64(1), res.Ref.Sequence)

	var phase string
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT phase FROM batch_questions WHERE root_id=? AND node_id=? AND logical_token=? AND question_seq=?",
		res.Ref.RootID, res.Ref.NodeID, res.Ref.Token, res.Ref.Sequence).Scan(&phase))
	require.Equal(t, PhaseWaiting, phase, "the committed first question row exists")
	var routes int
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_question_routes WHERE root_id=? AND question_seq=?",
		res.Ref.RootID, res.Ref.Sequence).Scan(&routes))
	require.Equal(t, 1, routes, "the initial route row commits with the question")
	var work int
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_resume_events WHERE root_id=? AND kind='question_published'",
		res.Ref.RootID).Scan(&work))
	require.Equal(t, 1, work, "the ordered work event commits with the question")
}

// TestQuestionValidationPublishExportParentScope pins the export uniqueness
// scope (root, parent, export): the same export name is unique per parent
// within the root, and two different parents may carry the same export. The
// root's no-parent sentinel is the EMPTY STRING (”), so it can never collide
// with a first-level child whose parent identity IS the root id.
func TestQuestionValidationPublishExportParentScope(t *testing.T) {
	conn, ctx, _, _ := resumeFixture(t)
	// Retire the fixture's open ask so the root node can take a second one.
	_, err := conn.ExecContext(ctx,
		"UPDATE batch_questions SET phase='consumed' WHERE tool_call_id='call-1'")
	require.NoError(t, err)
	ask := func(node, call string) Ask {
		a := validAsk()
		a.NodeID = node
		a.ToolCallID = call
		a.AssistantMessageID = "assistant-" + call
		a.ExportID = "approval"
		return a
	}

	// Every ask carries a real assistant tool_call part in the child history.
	for _, call := range []string{"call-exp-root", "call-exp-child", "call-exp-child2", "call-exp-grand"} {
		seedAssistantCallMessage(t, ctx, conn, "assistant-"+call, call, 0)
	}

	// Root node (no-parent sentinel '') publishes the export first.
	_, err = Publish(ctx, conn, ask("root1", "call-exp-root"))
	require.NoError(t, err)

	// A first-level child whose parent IS the root: DIFFERENT parent scope
	// ('' vs 'root1') → the same export name is allowed.
	seedNode(t, ctx, conn, "node-exp-child")
	_, err = Publish(ctx, conn, ask("node-exp-child", "call-exp-child"))
	require.NoError(t, err, "the root sentinel '' must not collide with a child scoped to 'root1'")

	// A second child of the root, same export: SAME parent scope → refused.
	seedNode(t, ctx, conn, "node-exp-child2")
	_, err = Publish(ctx, conn, ask("node-exp-child2", "call-exp-child2"))
	require.Error(t, err, "(root, parent, export) uniqueness must refuse a same-parent duplicate")

	// A grandchild (parent = node-exp-child): DIFFERENT parent scope → the
	// same export name is allowed.
	seedChildNode(t, ctx, conn, "node-exp-grand", "node-exp-child")
	_, err = Publish(ctx, conn, ask("node-exp-grand", "call-exp-grand"))
	require.NoError(t, err, "a different parent may carry the same export name")

	var questions int
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_questions WHERE export_id='approval'").Scan(&questions))
	require.Equal(t, 3, questions, "exactly root, first child and grandchild carry the export")
}

// TestQuestionValidationPublishAskCaps pins the hard ask caps: at most
// MaxOpenAsksPerOwner open asks per owner session and at most MaxAsksPerRoot
// questions per root.
func TestQuestionValidationPublishAskCaps(t *testing.T) {
	conn, ctx, _, _ := resumeFixture(t)
	ask := func(node, call string) Ask {
		a := validAsk()
		a.NodeID = node
		a.ToolCallID = call
		a.AssistantMessageID = "assistant-" + call
		return a
	}
	// The fixture question is open; fill the owner's open cap to exactly 64
	// with 63 more nodes, then prove the 65th open ask is refused.
	for i := 1; i <= int(MaxOpenAsksPerOwner)-1; i++ {
		node := fmt.Sprintf("node-cap-%d", i)
		seedNode(t, ctx, conn, node)
		call := "call-open-" + fmt.Sprint(i)
		seedAssistantCallMessage(t, ctx, conn, "assistant-"+call, call, 0)
		_, err := Publish(ctx, conn, ask(node, call))
		require.NoError(t, err, i)
	}
	seedNode(t, ctx, conn, "node-cap-overflow")
	seedAssistantCallMessage(t, ctx, conn, "assistant-call-open-overflow", "call-open-overflow", 0)
	_, err := Publish(ctx, conn, ask("node-cap-overflow", "call-open-overflow"))
	require.ErrorIs(t, err, ErrAskCap, "the 65th open ask per owner must be refused")

	// Retire every open ask, then fill the root's lifetime total to exactly
	// MaxAsksPerRoot and prove the 257th question is refused.
	_, err = conn.ExecContext(ctx,
		"UPDATE batch_questions SET phase='cancelled' WHERE phase='waiting_for_answer'")
	require.NoError(t, err)
	var total int64
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_questions WHERE root_id='root1'").Scan(&total))
	i := 0
	for total < int64(MaxAsksPerRoot) {
		i++
		node := fmt.Sprintf("node-cap-%d", i%int(MaxOpenAsksPerOwner-1)+1)
		call := "call-total-" + fmt.Sprint(i)
		seedAssistantCallMessage(t, ctx, conn, "assistant-"+call, call, 0)
		_, err := Publish(ctx, conn, ask(node, call))
		require.NoError(t, err, i)
		// Retire the just-created question so the open-owner cap is never
		// hit by this loop; phase-only update leaves lifetime count intact.
		_, err = conn.ExecContext(ctx,
			"UPDATE batch_questions SET phase='cancelled' WHERE tool_call_id=? AND phase='waiting_for_answer'", call)
		require.NoError(t, err, i)
		require.NoError(t, conn.QueryRowContext(ctx,
			"SELECT count(*) FROM batch_questions WHERE root_id='root1'").Scan(&total))
	}
	var open int
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_questions WHERE root_id='root1' AND phase='waiting_for_answer'").Scan(&open))
	require.Zero(t, open, "the total-fill loop retires every question it publishes")
	seedAssistantCallMessage(t, ctx, conn, "assistant-call-total-overflow", "call-total-overflow", 0)
	_, err = Publish(ctx, conn, ask("node-cap-overflow", "call-total-overflow"))
	require.ErrorIs(t, err, ErrAskCap, "the 257th question per root must be refused")
	var answers int
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_questions WHERE tool_call_id='call-total-overflow'").Scan(&answers))
	require.Zero(t, answers, "a capped publish writes nothing")
}

func TestQuestionValidationWorkLedgerIdentityAndCollision(t *testing.T) {
	conn, ctx, ref, _ := resumeFixture(t)
	// Two DISTINCT questions sharing token/sequence 1:1 across different nodes
	// must yield two distinct events — nothing is silently dropped.
	seedNode(t, ctx, conn, "node-d1")
	seedNode(t, ctx, conn, "node-d2")
	ref1 := publishAsk(t, ctx, conn, "node-d1", "call-d1", 0)
	ref2 := publishAsk(t, ctx, conn, "node-d2", "call-d2", 0)
	require.Equal(t, ref1.Token, ref2.Token)
	require.Equal(t, ref1.Sequence, ref2.Sequence)
	events, err := ListWork(ctx, conn, ref.RootID)
	require.NoError(t, err)
	require.Len(t, events, 3, "fixture + two node questions, no silent loss")
	seen := map[string]bool{}
	for _, e := range events {
		require.False(t, seen[e.DedupeKey], "every event carries a distinct full-Q/kind dedupe key")
		seen[e.DedupeKey] = true
		require.Contains(t, e.DedupeKey, "question_published", "the key carries the kind")
	}

	// Same-event retry idempotence: a replayed P and a replayed A1 add no
	// event row.
	replay, err := Publish(ctx, conn, validAsk())
	require.NoError(t, err)
	require.True(t, replay.Replayed)
	require.Equal(t, ref, replay.Ref)
	_, err = Accept(ctx, conn, acceptInput(ref, "8080", "answerer"))
	require.NoError(t, err)
	_, err = Accept(ctx, conn, acceptInput(ref, "8080", "answerer"))
	require.NoError(t, err)
	require.True(t, func() bool { r, _ := Accept(ctx, conn, acceptInput(ref, "8080", "answerer")); return r.Replayed }())
	events, err = ListWork(ctx, conn, ref.RootID)
	require.NoError(t, err)
	require.Len(t, events, 4, "exactly one new answer_accepted event for the A1 retry pair")

	// Different event under the same dedupe key: hard conflict, no write.
	var maxRev int64
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT COALESCE(max(revision),0) FROM batch_resume_events WHERE root_id=?", ref.RootID).Scan(&maxRev))
	_, err = conn.ExecContext(ctx,
		"INSERT INTO batch_resume_events (root_id, owner_session_id, revision, kind, question_ref, dedupe_key, created_at) "+
			"VALUES (?, 'owner', ?, 'question_expired', 'bogus', ?, 1)",
		ref.RootID, maxRev+1, eventKey("answer_accepted", ref2))
	require.NoError(t, err)
	_, err = Accept(ctx, conn, acceptInput(ref2, "8080", "answerer"))
	require.ErrorIs(t, err, ErrConflict, "a different event under an existing dedupe key must conflict")
	var answers int
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_answers WHERE node_id='node-d2'").Scan(&answers))
	require.Zero(t, answers, "the collided accept writes nothing")
}
