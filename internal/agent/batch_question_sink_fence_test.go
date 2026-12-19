package agent

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent/state"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchlife"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

func TestBatchQuestionSinkRejectsRetiredRoot(t *testing.T) {
	_, conn, _ := newTestBatchStore(t)
	ctx := context.Background()
	const owner, child = "retired-question-owner", "retired-question-child"
	createSessionRow(t, db.New(conn), ctx, owner)
	createSessionRow(t, db.New(conn), ctx, child)
	root, node := seedDelegation(t, conn, owner, "retired-question-call", child, 7)
	commitMarkerNotice(t, conn, owner, node, child, 7)
	_, err := conn.ExecContext(ctx, `UPDATE batch_nodes SET notice_selected=1, notice_kind='batch', notice_state='completed',
		notice_cause='', notice_sequence=1, notice_ordinal=0, delivery='void', wake=0 WHERE node_id = ?1`, root)
	require.NoError(t, err)
	runner := &bridgeFakeRunner{}
	sink, err := NewBatchHeldAnswerSink(conn, runner)
	require.NoError(t, err)
	_, err = sink.DeliverHeldAnswer(ctx, owner, child, "answer")
	require.ErrorIs(t, err, ErrBatchAgentStaleGeneration)
	require.Zero(t, runner.count())
}

func TestBatchQuestionSinkClosesOnlyAnsweredIncarnation(t *testing.T) {
	_, conn, _ := newTestBatchStore(t)
	ctx := context.Background()
	const owner, child = "scoped-question-owner", "scoped-question-child"
	createSessionRow(t, db.New(conn), ctx, owner)
	createSessionRow(t, db.New(conn), ctx, child)
	_, first := seedDelegation(t, conn, owner, "scoped-question-first", child, 7)
	commitMarkerNotice(t, conn, owner, first, child, 7)
	_, second := seedDelegation(t, conn, owner, "scoped-question-second", child, 8)
	commitMarkerNotice(t, conn, owner, second, child, 8)
	runner := &bridgeFakeRunner{}
	sink, err := NewBatchHeldAnswerSink(conn, runner)
	require.NoError(t, err)
	fact, err := sink.DeliverHeldAnswer(ctx, owner, child, "answer")
	require.NoError(t, err)
	require.Equal(t, second, fact.NodeID)
	require.Equal(t, 1, runner.count())
	for node, wantWake := range map[string]int{first: 1, second: 0} {
		var wake int
		require.NoError(t, conn.QueryRowContext(ctx,
			`SELECT wake FROM session_notices WHERE owner = ?1 AND instr(text, ?2) > 0`, owner, node).Scan(&wake))
		require.Equal(t, wantWake, wake, "notice for node %s", node)
	}
}

// exactLegacyStubSink is the minimal legacy sink fake for the identity-
// required guard test (the real store sink has its own dedicated tests,
// unchanged by this move).
type exactLegacyStubSink struct{}

func (exactLegacyStubSink) DeliverHeldAnswer(context.Context, string, string, string) (batchlife.BatchHeldQuestionFact, error) {
	return batchlife.BatchHeldQuestionFact{}, batchlife.ErrBatchHeldAnswerNone
}
func (exactLegacyStubSink) Close() {}

// ---- RE part B (task #412 lane REB): the exact parked-question answer
// through the coordinator. Real SQLite (testEnv), the REAL sessionbatch
// store half (BatchAcceptChildAnswerExact / BatchConsumeChildAnswer, part A),
// the real registry probe, the real drive helper and the real park-image
// ledger (ReadBatchParkImages); the engine park events cross a recording
// ParkPort fake that reproduces the engine's gates (a C before acknowledged
// quiescence is refused with ErrInvalidEvent, exactly like jobbatch's
// dry-run of the L-table) and COMMITS the park images a real engine would
// (answer_accepted on A1, park_acknowledged on Y), so the drive's read-only
// image reread sees durable truth. The last test drives the REAL
// jobbatch.Runner engine (P and Y through Runner.DeliverParkEvent, real
// admission loop, real R commit and a real second Start).

// TestBatchExactAnswerConflictsDenialsAndStaleRefused: different bytes
// conflict (store-classified on the ready-probe accept path); another actor
// is denied through the COORDINATOR path (persisted route principal);
// unknown node refused without touching anything.
func TestBatchExactAnswerConflictsDenialsAndStaleRefused(t *testing.T) {
	f := newExactAnswerFixture(t, "exact-conflict")
	ctx := context.Background()
	_, err := f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr, "8080")
	require.NoError(t, err)
	// Different bytes for the SAME question: conflict (ready probe, store
	// classification).
	_, err = f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr, "9090")
	require.ErrorIs(t, err, resume.ErrConflict)
	// Another actor through the COORDINATOR: the fixture's ask is routed to
	// a different principal, so the owner-session actor is denied before any
	// byte comparison — and before any write.
	f2 := newExactAnswerFixtureOpts(t, "exact-actor", exactFixtureOpts{foreignRoute: true})
	_, err = f2.coord.AnswerBatchQuestionExact(ctx, f2.ownerID, f2.addr, "8080")
	require.ErrorIs(t, err, resume.ErrNotOriginalActor)
	require.Equal(t, 0, f2.answerRowCount(t, f2.nodeID), "a denied actor writes nothing")
	require.Equal(t, 1, f2.noticeWake(t, f2.nodeID), "the armed notice is untouched")
	// Another node of the SAME child that has NO registry entry: retryable
	// not-ready, never a live fallback, nothing changed.
	f3 := newExactAnswerFixture(t, "exact-stale")
	other := f3.addr
	other.Ref.NodeID = f3.rootID + ".other-node"
	_, err = f3.coord.AnswerBatchQuestionExact(ctx, f3.ownerID, other, "8080")
	require.ErrorIs(t, err, batchlife.ErrBatchExactNotReady)
	require.Equal(t, 0, f3.answerRowCount(t, f3.nodeID))
	require.Equal(t, 1, f3.noticeWake(t, f3.nodeID), "the armed question notice is untouched")
}

// TestBatchExactAnswerRefusesLiveHeldAndMissingRegistry: LiveHeld/unknown
// kind is typed-unsupported with NO change (the notice is not retired);
// a question whose registry entry is missing is retryable not-ready with NO
// write (no batch_answers row, notice still armed).
func TestBatchExactAnswerRefusesLiveHeldAndMissingRegistry(t *testing.T) {
	f := newExactAnswerFixture(t, "exact-refuse")
	ctx := context.Background()
	live := f.addr
	live.Kind = ExactQuestionLiveHeld
	_, err := f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, live, "8080")
	require.ErrorIs(t, err, batchlife.ErrBatchExactUnsupportedKind)
	require.Equal(t, 1, f.noticeWake(t, f.nodeID), "nothing retired for an unsupported kind")
	require.Equal(t, 0, len(f.park.recorded()), "no engine event for an unsupported kind")
	// Kind is checked FIRST: an unknown kind gets the typed unsupported
	// error even with a NONEXISTENT child (no ownership lookup at all).
	unknown := f.addr
	unknown.Kind = ExactQuestionKind(7)
	unknown.ChildSessionID = "does-not-exist-child"
	_, err = f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, unknown, "8080")
	require.ErrorIs(t, err, batchlife.ErrBatchExactUnsupportedKind, "unknown Kind wins over the unknown child")
	// ...and even when the exact capability is ABSENT (fail closed, same
	// typed error, no capability disclosure).
	bareCoord := &coordinator{sessions: f.env.sessions}
	_, err = bareCoord.AnswerBatchQuestionExact(ctx, f.ownerID, unknown, "8080")
	require.ErrorIs(t, err, batchlife.ErrBatchExactUnsupportedKind)
	require.NotErrorIs(t, err, ErrBatchExactAnswerUnavailable)
	// A LiveHeld address with a nonexistent child on an unwired coordinator:
	// still the typed unsupported error, never the unavailable error.
	liveBare := live
	liveBare.ChildSessionID = "does-not-exist-child"
	_, err = bareCoord.AnswerBatchQuestionExact(ctx, f.ownerID, liveBare, "8080")
	require.ErrorIs(t, err, batchlife.ErrBatchExactUnsupportedKind)
	// No writes anywhere from any unsupported-kind attempt.
	require.Equal(t, 0, f.answerRowCount(t, f.nodeID))
	require.Equal(t, 1, f.noticeWake(t, f.nodeID))
	require.Equal(t, 0, len(f.park.recorded()))
	// Missing registry before accept, with NO retained receipt: not-ready,
	// no writes.
	f2 := newExactAnswerFixtureOpts(t, "exact-noreg", exactFixtureOpts{})
	f2.reg.Remove(childagent.ResumeRef{Owner: f2.ownerID, Root: f2.rootID, Node: f2.nodeID})
	_, err = f2.coord.AnswerBatchQuestionExact(ctx, f2.ownerID, f2.addr, "8080")
	require.ErrorIs(t, err, batchlife.ErrBatchExactNotReady)
	require.Equal(t, 0, f2.answerRowCount(t, f2.nodeID), "no writes without a registry entry")
	require.Equal(t, 1, f2.noticeWake(t, f2.nodeID))
	require.Equal(t, 0, f2.toolRows(t))
	// An AUTHENTICATED receipt replays even when the registry entry is
	// GONE: the read-only route returns the original receipt and writes
	// nothing new (the drive stays pending without the entry).
	f3 := newExactAnswerFixture(t, "exact-gone")
	first, err := f3.coord.AnswerBatchQuestionExact(ctx, f3.ownerID, f3.addr, "8080")
	require.NoError(t, err)
	require.False(t, first.Receipt.Replayed)
	f3.ackY(ctx, t, f3.nodeID, f3.ref.Sequence) // C trigger fires on the accepted C
	require.Eventually(t, func() bool {
		return f3.reg.Consumed(childagent.ResumeRef{Owner: f3.ownerID, Root: f3.rootID, Node: f3.nodeID})
	}, 5*time.Second, 2*time.Millisecond, "the resumed Start consumes (durable C)")
	eventsBefore := len(f3.park.recorded())
	f3.reg.Remove(childagent.ResumeRef{Owner: f3.ownerID, Root: f3.rootID, Node: f3.nodeID})
	again, err := f3.coord.AnswerBatchQuestionExact(ctx, f3.ownerID, f3.addr, "8080")
	require.NoError(t, err)
	require.True(t, again.Receipt.Replayed, "an existing receipt replays without a registry entry")
	require.Equal(t, first.Receipt.AcceptedRevision, again.Receipt.AcceptedRevision)
	require.Equal(t, ExactAnswerConsumed, again.Progress,
		"a consumed receipt replays consumed WITHOUT registry or engine calls")
	require.Equal(t, eventsBefore, len(f3.park.recorded()), "no engine event for a consumed replay")
	require.Equal(t, 1, f3.answerRowCount(t, f3.nodeID), "the replay wrote nothing new")
	// DIFFERENT bytes with the entry gone: the read-only replay route still
	// compares bytes -- typed conflict, no writes.
	_, err = f3.coord.AnswerBatchQuestionExact(ctx, f3.ownerID, f3.addr, "9999")
	require.ErrorIs(t, err, resume.ErrConflict, "the replay-only route compares bytes")
	require.Equal(t, 1, f3.answerRowCount(t, f3.nodeID), "the conflicting replay wrote nothing")
	_, err = f3.env.conn.ExecContext(ctx, "UPDATE batch_answers SET actor_session_id='other' WHERE node_id=?", f3.nodeID)
	require.NoError(t, err)
	_, err = f3.coord.AnswerBatchQuestionExact(ctx, f3.ownerID, f3.addr, "8080")
	require.ErrorIs(t, err, resume.ErrNotOriginalActor, "the replay-only route denies another actor")
	// An UNCONSUMED receipt with the entry gone stays pending until a committed
	// cancellation of this very question proves the abort.
	f4 := newExactAnswerFixture(t, "exact-gone-cancel")
	_, err = f4.coord.AnswerBatchQuestionExact(ctx, f4.ownerID, f4.addr, "8080")
	require.NoError(t, err)
	f4.reg.Remove(childagent.ResumeRef{Owner: f4.ownerID, Root: f4.rootID, Node: f4.nodeID})
	gone, err := f4.coord.AnswerBatchQuestionExact(ctx, f4.ownerID, f4.addr, "8080")
	require.NoError(t, err)
	require.Equal(t, ExactAnswerPending, gone.Progress, "nothing proves an abort yet")
	_, err = f4.env.conn.ExecContext(ctx, `INSERT INTO batch_park_images (root_id, node_id, owner_session_id, logical_token, question_seq, kind, phase, question_token, charged, quiesced, projection_sequence, created_at)
VALUES (?, ?, ?, ?, ?, 'cancel', 'cancelled', ?, 0, 1, 999, 1)`, f4.rootID, f4.nodeID, f4.ownerID, f4.ref.Token, f4.ref.Sequence, f4.ref.Token)
	require.NoError(t, err)
	gone, err = f4.coord.AnswerBatchQuestionExact(ctx, f4.ownerID, f4.addr, "8080")
	require.NoError(t, err)
	require.Equal(t, ExactAnswerAborted, gone.Progress, "a committed cancellation proves the abort")
}

// TestBatchExactAnswerDriveFailureKeepsReceiptPendingThenPostYRepairs: a
// post-commit drive failure returns the NONEMPTY receipt with pending
// progress and a NIL error (never "answer rejected"); the ACTUAL Y delivery
// (post-Y callback) alone repairs the drive to consumption — no second
// POST.
func TestBatchExactAnswerDriveFailureKeepsReceiptPendingThenPostYRepairs(t *testing.T) {
	f := newExactAnswerFixture(t, "exact-drivefail")
	ctx := context.Background()
	f.park.failA1 = true
	res, err := f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr, "8080")
	require.NoError(t, err, "a post-commit drive failure is never an answer rejection")
	require.NotEmpty(t, res.Receipt.Ref.NodeID, "the receipt is nonempty")
	require.Equal(t, ExactAnswerPending, res.Progress)
	require.Equal(t, 1, f.answerRowCount(t, f.nodeID), "the bytes are committed")
	f.park.failA1 = false
	// The same-bytes RETRY (no Y yet) repairs the drive: the missing A1 is
	// delivered now, the receipt replays, the state stays accepted_pending.
	res2, err := f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr, "8080")
	require.NoError(t, err)
	require.True(t, res2.Receipt.Replayed)
	require.Equal(t, ExactAnswerPending, res2.Progress)
	require.Equal(t, []jobbatch.EventType{jobbatch.EventAnswerAccepted},
		f.park.recorded(), "the retry delivered the previously failed A1 (the refused attempt was never recorded)")
	require.Equal(t, 1, f.answerRowCount(t, f.nodeID), "no second answer row")
	// Y + the C-triggered simulated Start complete consumption.
	f.ackY(ctx, t, f.nodeID, f.ref.Sequence)
	require.Eventually(t, func() bool {
		return f.reg.Consumed(childagent.ResumeRef{Owner: f.ownerID, Root: f.rootID, Node: f.nodeID})
	}, 5*time.Second, 2*time.Millisecond, "the post-Y callback repairs the pending drive (C accepted before the simulated Start)")
	require.Equal(t, 1, f.toolRows(t), "exactly one child tool message after the Y delivery alone")
}

// TestBatchExactAnswerYBeforeA1RepairsThroughCallback: the Y-before-A1
// arrival order. Y is delivered first (its callback drive fires BEFORE any
// accept POST and must deliver NOTHING -- no receipt yet); then ONE POST
// accepts (part A's fence takes waiting+quiesced), the drive A1s, the

// TestBatchExactAnswerPendingStopPreflight: a fresh accept refuses BEFORE
// any write when a matching pending Stop exists; an authenticated receipt
// replay bypasses the preflight; after the Stop settles the fresh path
// works again. Read errors fail closed (typed wrapper).
func TestBatchExactAnswerPendingStopPreflight(t *testing.T) {
	f := newExactAnswerFixture(t, "exact-stop")
	ctx := context.Background()
	// Accept first (receipt exists), then a pending Stop appears: the
	// REPLAY bypasses the preflight and returns the original receipt.
	first, err := f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr, "8080")
	require.NoError(t, err)
	require.False(t, first.Receipt.Replayed)
	f.createPendingStop(t, f.nodeID)
	replay, err := f.coord.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr, "8080")
	require.NoError(t, err, "an authenticated replay bypasses the Stop preflight")
	require.True(t, replay.Receipt.Replayed)
	// A FRESH accept on the sibling state is refused before any write.
	f2 := newExactAnswerFixture(t, "exact-stop2")
	f2.createPendingStop(t, f2.nodeID)
	_, err = f2.coord.AnswerBatchQuestionExact(ctx, f2.ownerID, f2.addr, "8080")
	require.ErrorIs(t, err, batchlife.ErrBatchExactAnswerStopPending)
	require.Equal(t, 0, f2.answerRowCount(t, f2.nodeID), "a Stop-preflight refusal writes nothing")
	require.Equal(t, 1, f2.noticeWake(t, f2.nodeID), "the marker stays armed")
	require.Equal(t, 0, len(f2.park.recorded()), "no engine event")
	// Once the Stop settles, the fresh accept works.
	_, err = f2.env.conn.ExecContext(ctx,
		`UPDATE batch_control_requests SET status='answered', answered_at=1, answer_sequence=1, answer_code='accepted' WHERE node_id=?`, f2.nodeID)
	require.NoError(t, err)
	res, err := f2.coord.AnswerBatchQuestionExact(ctx, f2.ownerID, f2.addr, "8080")
	require.NoError(t, err)
	require.False(t, res.Receipt.Replayed)
	require.Equal(t, 1, f2.answerRowCount(t, f2.nodeID), "the fresh accept commits after the Stop settles")
}

// TestBatchExactAnswerReplayReadErrorFailsClosed: an unreadable retained-
// receipt state refuses the fresh accept BEFORE any write (no answer row,
// marker armed, no engine event, no Stop decision).
func TestBatchExactAnswerReplayReadErrorFailsClosed(t *testing.T) {
	f := newExactAnswerFixture(t, "exact-readerr")
	ctx := context.Background()
	failingCoord := &coordinator{sessions: f.env.sessions}
	sink, err := batchlife.NewExactAnswerSink(batchlife.ExactAnswerDeps{
		Accept: func(ctx context.Context, o string, in sessionbatch.BatchAcceptAnswerInput) (resume.Receipt, error) {
			return f.store.BatchAcceptChildAnswerExact(ctx, o, in)
		},
		Park: f.port, Registry: f.reg,
		ReplayRead: func(context.Context, string, string, resume.QuestionRef) (db.BatchAnswer, bool, error) {
			return db.BatchAnswer{}, false, errors.New("injected receipt read outage")
		},
		ReadImages: func(ctx context.Context, o, root string) ([]db.BatchParkImageRow, error) {
			return db.New(f.env.conn).ReadBatchParkImages(ctx, o, root)
		},
		StopProbe: func(context.Context, string, string, string, string) (bool, error) {
			t.Fatal("the Stop preflight must not run when the receipt read failed")
			return false, nil
		},
		Host: "host-reb",
	})
	require.NoError(t, err)
	SetCoordinatorBatchHeldAnswerSink(failingCoord, exactProfileSink{ExactAnswerSink: sink})
	t.Cleanup(func() { SetCoordinatorBatchHeldAnswerSink(failingCoord, nil) })
	_, err = failingCoord.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr, "8080")
	require.Error(t, err, "a receipt-read outage fails closed")
	require.Contains(t, err.Error(), "receipt reread unavailable")
	require.Equal(t, 0, f.answerRowCount(t, f.nodeID), "no write happened")
	require.Equal(t, 1, f.noticeWake(t, f.nodeID), "the marker stays armed")
	require.Equal(t, 0, len(f.park.recorded()), "no engine event")
}

func countOf(events []jobbatch.EventType, want jobbatch.EventType) int {
	n := 0
	for _, e := range events {
		if e == want {
			n++
		}
	}
	return n
}

// TestBatchExactAnswerLegacyDeliveryIdentityRequired: without the exact
// capability the legacy bridge is byte-identical (bridge miss -> the
// ErrBatchHeldAnswerNone sentinel); WITH the exact capability installed the
// legacy delivery is refused with an explicit identity requirement — never
// the bridge-miss sentinel, so there is no mailbox fallback.
func TestBatchExactAnswerLegacyDeliveryIdentityRequired(t *testing.T) {
	f := newExactAnswerFixture(t, "exact-legacy")
	ctx := context.Background()
	// Absent capability fails closed at the exact API.
	bare := &coordinator{sessions: f.env.sessions}
	_, err := bare.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr, "8080")
	require.ErrorIs(t, err, ErrBatchExactAnswerUnavailable)
	// Legacy path without the exact capability: the same bridge-miss shape
	// as before this change.
	legacyCoord := &coordinator{sessions: f.env.sessions}
	SetCoordinatorBatchHeldAnswerSink(legacyCoord, &bridgeFakeSink{})
	_, err = legacyCoord.AnswerBatchHeldQuestion(ctx, f.ownerID, f.childID, "x")
	require.ErrorIs(t, err, ErrBatchHeldAnswerNone)
	// With the exact capability installed: legacy delivery requires the
	// exact address (identity required), NOT the bridge-miss sentinel.
	_, err = f.coord.AnswerBatchHeldQuestion(ctx, f.ownerID, f.childID, "x")
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrBatchHeldAnswerNone)
	require.Contains(t, err.Error(), "identity required")
}

// TestBatchExactAnswerStopProbeErrorFailsClosedAndWrongHostIgnored: the
// trusted Host is REQUIRED at construction and lives only in
// ExactAnswerDeps (never in the address). A Stop read error refuses the
// fresh accept before any write; a pending Stop row under a DIFFERENT
// trusted host is invisible to the preflight (the host comes from deps,
// not from the caller address); the CORRECT pending Stop refuses before
// any write.
func TestBatchExactAnswerStopProbeErrorFailsClosedAndWrongHostIgnored(t *testing.T) {
	ctx := context.Background()
	f := newExactAnswerFixture(t, "exact-stoperr")
	// Empty trusted Host fails closed, even with every other port present.
	_, err := batchlife.NewExactAnswerSink(batchlife.ExactAnswerDeps{
		Accept: func(context.Context, string, sessionbatch.BatchAcceptAnswerInput) (resume.Receipt, error) {
			return resume.Receipt{}, nil
		},
		Park: f.port, Registry: f.reg,
		ReplayRead: func(context.Context, string, string, resume.QuestionRef) (db.BatchAnswer, bool, error) {
			return db.BatchAnswer{}, false, nil
		},
		ReadImages: func(context.Context, string, string) ([]db.BatchParkImageRow, error) {
			return nil, nil
		},
		StopProbe: func(context.Context, string, string, string, string) (bool, error) { return false, nil },
	})
	require.Error(t, err, "an empty trusted Host must fail closed")
	require.Contains(t, err.Error(), "trusted host identity is required")
	install := func(f *exactAnswerFixture, host string, stop func(context.Context, string, string, string, string) (bool, error)) *coordinator {
		sink, serr := batchlife.NewExactAnswerSink(batchlife.ExactAnswerDeps{
			Accept: func(ctx context.Context, o string, in sessionbatch.BatchAcceptAnswerInput) (resume.Receipt, error) {
				return f.store.BatchAcceptChildAnswerExact(ctx, o, in)
			},
			Park: f.port, Registry: f.reg,
			ReplayRead: func(context.Context, string, string, resume.QuestionRef) (db.BatchAnswer, bool, error) {
				return db.BatchAnswer{}, false, nil
			},
			ReadImages: func(ctx context.Context, o, root string) ([]db.BatchParkImageRow, error) {
				return db.New(f.env.conn).ReadBatchParkImages(ctx, o, root)
			},
			StopProbe: stop, Host: host,
		})
		require.NoError(t, serr)
		c := &coordinator{sessions: f.env.sessions}
		SetCoordinatorBatchHeldAnswerSink(c, exactProfileSink{ExactAnswerSink: sink})
		t.Cleanup(func() { SetCoordinatorBatchHeldAnswerSink(c, nil) })
		return c
	}
	// Stop reader error: refuse before any write (fails if fail-closed gone).
	errCoord := install(f, "host-reb", func(context.Context, string, string, string, string) (bool, error) {
		return false, errors.New("injected stop read outage")
	})
	_, err = errCoord.AnswerBatchQuestionExact(ctx, f.ownerID, f.addr, "8080")
	require.Error(t, err, "a Stop read outage fails closed")
	require.Contains(t, err.Error(), "pending stop probe unavailable")
	require.Equal(t, 0, f.answerRowCount(t, f.nodeID), "no write")
	// A pending Stop under the WRONG trusted host is invisible: the deps
	// host (not the address) selects the row, so the accept proceeds.
	f2 := newExactAnswerFixture(t, "exact-hostwrong")
	f2.createPendingStop(t, f2.nodeID)
	realStop := func(ctx context.Context, o, host, root, node string) (bool, error) {
		rows, rerr := f2.store.PendingControls(ctx, o, host, root)
		if rerr != nil {
			return false, rerr
		}
		for _, r := range rows {
			if r.Status == "pending" && r.NodeID == node {
				return true, nil
			}
		}
		return false, nil
	}
	wrongHost := install(f2, "host-elsewhere", realStop)
	_, err = wrongHost.AnswerBatchQuestionExact(ctx, f2.ownerID, f2.addr, "8080")
	require.NoError(t, err, "a row under another host cannot block (or be reached by) this trusted host")
	require.Equal(t, 1, f2.answerRowCount(t, f2.nodeID))
	// The CORRECT pending Stop is refused before any write.
	f3 := newExactAnswerFixture(t, "exact-hostright")
	f3.createPendingStop(t, f3.nodeID)
	correctStop := func(ctx context.Context, o, host, root, node string) (bool, error) {
		rows, rerr := f3.store.PendingControls(ctx, o, host, root)
		if rerr != nil {
			return false, rerr
		}
		for _, r := range rows {
			if r.Status == "pending" && r.NodeID == node {
				return true, nil
			}
		}
		return false, nil
	}
	stopCoord := install(f3, "host-reb", correctStop)
	_, err = stopCoord.AnswerBatchQuestionExact(ctx, f3.ownerID, f3.addr, "8080")
	require.ErrorIs(t, err, batchlife.ErrBatchExactAnswerStopPending)
	require.Equal(t, 0, f3.answerRowCount(t, f3.nodeID), "the Stop refusal writes nothing")
	require.Equal(t, 1, f3.noticeWake(t, f3.nodeID), "the marker stays armed")
	require.Equal(t, 0, len(f3.park.recorded()), "no engine event")
}

// exactFakePark is the recording park port: it records the delivered event
// types in order, refuses a C while quiesced (Y) is false, mirrors the
// engine's image commits, and can fail A1 deliveries (post-commit drive
// transport failure).
type exactFakePark struct {
	mu         sync.Mutex
	events     []jobbatch.EventType
	quiesced   map[string]bool
	failA1     bool
	refusals   int32 // C deliveries refused while un-quiesced (attempted, not recorded)
	terminalA1 bool  // when set, A1 is refused with a TERMINAL engine error
	proj       int64 // monotone projection sequence for committed images
	onConsumed func(node string, seq int64)

	conn  *sql.DB
	owner string
	root  string
	node  string
	token int64
	t     *testing.T
}

func (p *exactFakePark) commitImage(ctx context.Context, node string, seq uint64, kind, phase string, charged, quiesced bool) {
	// The engine commits an image ONLY for an applied edge: a no-op replay
	// (e.g. a repeated A1) writes nothing -- never a duplicate kind row.
	var exists int
	switch serr := p.conn.QueryRowContext(ctx,
		`SELECT 1 FROM batch_park_images WHERE root_id=? AND node_id=? AND logical_token=? AND question_seq=? AND kind=?`,
		p.root, node, p.token, seq, kind).Scan(&exists); {
	case serr == nil && exists == 1:
		return // the edge already committed: a replay writes nothing
	case !errors.Is(serr, sql.ErrNoRows):
		require.NoError(p.t, serr, "probe the image ledger")
	}
	proj := atomic.AddInt64(&p.proj, 1) // engine commit order, strictly increasing
	require.NoError(p.t, db.New(p.conn).InsertBatchParkImagesTx(ctx, p.owner, p.root, proj, []db.BatchParkImageRow{{
		NodeID: node, Token: p.token, Seq: int64(seq), Kind: kind,
		State: db.BatchParkImageState{
			Phase: phase, QuestionToken: p.token, Charged: charged, Quiesced: quiesced,
		},
		ProjectionSequence: proj,
	}}))
}

func (p *exactFakePark) DeliverParkEvent(ctx context.Context, e jobbatch.Event) error {
	p.mu.Lock()
	if e.Type == jobbatch.EventAnswerConsumed && !p.quiesced[string(e.Node)] {
		p.refusals++
		p.mu.Unlock()
		return fmt.Errorf("%w: %s: consume before acknowledged quiescence", jobbatch.ErrInvalidEvent, e.Type)
	}
	if e.Type == jobbatch.EventAnswerAccepted && p.failA1 {
		p.mu.Unlock()
		return errors.New("exactFakePark: drive transport down")
	}
	if e.Type == jobbatch.EventAnswerAccepted && p.terminalA1 {
		p.mu.Unlock()
		return fmt.Errorf("%w: terminal", jobbatch.ErrTerminal)
	}
	p.events = append(p.events, e.Type)
	p.mu.Unlock()
	if e.Type == jobbatch.EventAnswerConsumed && p.onConsumed != nil {
		node, seq := string(e.Node), int64(e.Seq)
		go p.onConsumed(node, seq)
	}
	// Mirror the engine's durable image commits (test-only engine stand-in).
	switch e.Type {
	case jobbatch.EventAnswerAccepted:
		if p.quiesced[string(e.Node)] {
			// A1 after Y: phase answered, charge already released.
			p.commitImage(ctx, string(e.Node), e.Seq, "answer_accepted", resume.PhaseAnswered, false, true)
		} else {
			p.commitImage(ctx, string(e.Node), e.Seq, "answer_accepted", resume.PhaseAnswered, true, false)
		}
	case jobbatch.EventParkAcknowledged:
		// The engine's Y (park.Release) keeps the ATTEMPT's phase: answered
		// when A1 already applied, waiting otherwise (part A's fence accepts
		// waiting+quiesced after Y).
		phase := resume.PhaseWaiting
		var answered int
		if serr := p.conn.QueryRowContext(ctx,
			`SELECT 1 FROM batch_park_images WHERE root_id=? AND node_id=? AND logical_token=? AND question_seq=? AND kind='answer_accepted'`,
			p.root, string(e.Node), p.token, int64(e.Seq)).Scan(&answered); serr == nil && answered == 1 {
			phase = resume.PhaseAnswered
		} else if !errors.Is(serr, sql.ErrNoRows) {
			require.NoError(p.t, serr, "probe the attempt phase")
		}
		p.commitImage(ctx, string(e.Node), e.Seq, "park_acknowledged", phase, false, true)
	}
	return nil
}

func (p *exactFakePark) recorded() []jobbatch.EventType {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]jobbatch.EventType(nil), p.events...)
}

// exactProfileSink is the per-install binding value that carries BOTH the
// legacy sink interface and the OPTIONAL exact capability (the coordinator
// type-asserts the latter).
type exactProfileSink struct {
	batchlife.BatchHeldAnswerSink
	*batchlife.ExactAnswerSink
}

// exactAnswerFixture seeds real parked questions: owner + task child
// (controlChild-verifiable), a REAL reserved root + one or two task nodes
// bound to the SAME child (two live nodes, the two-node case), the parked
// assistant tool-call row, the REAL published questions (markers +
// resume.Ask frames with the stored sequence numbers), the armed held park
// scopes, committed park images and the registry entries — the RA2b park
// fixture shape (batch_exec_agent_trace_test.go), not a fork. The exact
// capability is installed on the coordinator binding with the REAL drive:
// the post-Y callback (YCallbackParkPort) invokes the SAME DriveExactAnswer.
type exactAnswerFixture struct {
	env               fakeEnv
	store             *sessionbatch.BatchStore
	coord             *coordinator
	reg               *childagent.ResumeRegistry
	scopes            map[string]*childagent.Scope
	park              *exactFakePark
	port              childagent.ParkPort // the WRAPPED port (Y callback wired)
	ownerID           string
	childID           string
	rootID            string
	nodeID            string
	nodeToken         int64
	node2ID           string
	resumeStart       func(t *testing.T, node string)
	createPendingStop func(t *testing.T, node string)
	ref               resume.QuestionRef
	ref2              resume.QuestionRef
	routeRev          int64 // PORT-A: the attached profile's real route revision
	addr              ExactQuestionAddress
	addr2             ExactQuestionAddress
	drive             func(addr ExactQuestionAddress) (childagent.ExactDriveProgress, error)
}

// exactFixtureOpts tunes the shared fixture.
type exactFixtureOpts struct {
	secondNode   bool  // reserve and publish a SECOND live node for the same child
	foreignRoute bool  // the ask's persisted route principal differs from the owner
	noReplayRead bool  // leave the read-only replay reread unwired
	routeRev     int64 // PORT-A: attached profile route revision (0 = first-attempt 1)
}

func newExactAnswerFixture(t *testing.T, name string) *exactAnswerFixture {
	return newExactAnswerFixtureOpts(t, name, exactFixtureOpts{})
}

func newExactAnswerFixtureOpts(t *testing.T, name string, opts exactFixtureOpts) *exactAnswerFixture {
	t.Helper()
	env := testEnv(t)
	store := session.NewBatchStore(env.conn)
	owner, err := env.sessions.Create(t.Context(), name+"-owner")
	require.NoError(t, err)
	child, err := env.sessions.CreateTaskSession(t.Context(), name+"-child", owner.ID, name+"-child")
	require.NoError(t, err)
	children := []sessionbatch.BatchReservationNode{{
		Values: db.ReserveBatchNodeParams{
			Kind: "task", TaskKind: sql.NullString{String: "agent", Valid: true},
			State: "running", ControlState: "none", Token: 1,
			ChildSessionID: sql.NullString{String: child.ID, Valid: true},
		},
	}}
	if opts.secondNode {
		children = append(children, sessionbatch.BatchReservationNode{
			Values: db.ReserveBatchNodeParams{
				Kind: "task", TaskKind: sql.NullString{String: "agent", Valid: true},
				State: "running", ControlState: "none", Token: 1,
				ChildSessionID: sql.NullString{String: child.ID, Valid: true},
			},
		})
	}
	res, err := store.Reserve(t.Context(), sessionbatch.BatchReservation{
		Owner: owner.ID, Host: "host-reb", RunnerID: "runner-reb", ToolCallID: "call-" + name, InputHash: "hash-" + name, Sequence: 1,
		Root: sessionbatch.BatchReservationNode{
			Values: db.ReserveBatchNodeParams{
				Kind: "batch", Mode: sql.NullString{String: "parallel", Valid: true},
				State: "running", ControlState: "none",
			},
			Children: children,
		},
	})
	require.NoError(t, err)
	rootID, nodeID := string(res.Snapshot.Root.RootID), string(res.Snapshot.Nodes[1].NodeID)
	var nodeToken int64
	require.NoError(t, env.conn.QueryRowContext(t.Context(),
		"SELECT token FROM batch_nodes WHERE node_id=?", nodeID).Scan(&nodeToken))
	principalKind, principalID := "session", owner.ID
	if opts.foreignRoute {
		principalKind, principalID = "human", "someone-else"
	}
	rev := int64(1) // PORT-A: attached profile revision; 0 keeps the first-attempt 1.
	if opts.routeRev > 0 {
		rev = opts.routeRev
	}
	newAssistant := func(id, toolCallID string) {
		_, err := db.New(env.conn).CreateMessage(t.Context(), db.CreateMessageParams{
			ID: id, SessionID: child.ID, Role: "assistant",
			Parts: fmt.Sprintf(`[{"type":"tool_call","data":{"id":%q,"name":"question","input":"{}","provider_executed":false,"finished":true}}]`, toolCallID),
		})
		require.NoError(t, err)
	}
	ask := func(node, messageID, toolCallID string) resume.Ask {
		return resume.Ask{
			RootID: rootID, NodeID: node, OwnerSessionID: owner.ID, Token: nodeToken, AttemptOrdinal: 1,
			ChildSessionID: child.ID, AssistantMessageID: messageID, ToolCallID: toolCallID,
			CallPosition: 0, QuestionText: "Which port?", RouteRevision: rev,
			RoutePrincipalKind: principalKind, RoutePrincipalID: principalID, RouteReason: "batch child parked ask",
			CreatedAt: time.Now().Unix(),
		}
	}
	publish := func(node string, a resume.Ask) resume.QuestionRef {
		marker := fmt.Sprintf("[batch-question node=%s token=%d sequence=%d depth=%d child=%s]\n", node, nodeToken, 1, 1, child.ID)
		require.NoError(t, store.BatchPublishQuestion(t.Context(), owner.ID, node, nodeToken, marker, marker+"SUB-AGENT QUESTION: Which port?\nAnswer with inject_agent.", a))
		var seq int64
		require.NoError(t, env.conn.QueryRowContext(t.Context(),
			"SELECT question_seq FROM batch_questions WHERE node_id=?", node).Scan(&seq))
		return resume.QuestionRef{RootID: rootID, NodeID: node, Token: nodeToken, Sequence: seq}
	}
	newAssistant("assistant-"+name, "call-1")
	ref := publish(nodeID, ask(nodeID, "assistant-"+name, "call-1"))
	// The exact committed park image for Q1 (part A's store fence reads it,
	// not just the registry).
	require.NoError(t, db.New(env.conn).InsertBatchParkImagesTx(t.Context(), owner.ID, rootID, 1, []db.BatchParkImageRow{{
		NodeID: nodeID, Token: nodeToken, Seq: ref.Sequence, Kind: "park_published",
		State:              db.BatchParkImageState{Phase: resume.PhaseWaiting, QuestionToken: nodeToken, Charged: true},
		ProjectionSequence: 1,
	}}))
	// The armed held park scope + registry entry (exactly the watcher's
	// post-P registration facts).
	reg := childagent.NewResumeRegistry()
	scopes := map[string]*childagent.Scope{}
	holdScope := func(node string) *childagent.Scope {
		scope := childagent.NewScope()
		held, err := scope.HoldPark(1)
		require.NoError(t, err)
		require.NoError(t, scope.PublishQuestion(func(uint64) error { return nil }))
		require.Equal(t, uint64(1), held.Sequence())
		scopes[node] = scope
		return scope
	}
	reg.Register(childagent.ResumeEntry{
		Owner: owner.ID, Root: rootID, Node: nodeID, QuestionToken: nodeToken, Seq: ref.Sequence,
		ChildSessionID: child.ID, RouteRevision: rev, ToolCallID: "call-1", Scope: holdScope(nodeID),
	})
	f := &exactAnswerFixture{
		env: env, store: store, coord: nil, reg: reg, scopes: scopes,
		ownerID: owner.ID, childID: child.ID, rootID: rootID, nodeID: nodeID, nodeToken: nodeToken,
		routeRev: rev,
		ref:      ref,
		addr:     ExactQuestionAddress{Kind: ExactQuestionParked, Ref: ref, ChildSessionID: child.ID, Depth: 1, RouteRevision: rev},
	}
	if opts.secondNode {
		f.node2ID = string(res.Snapshot.Nodes[2].NodeID)
		newAssistant("assistant-"+name+"-2", "call-2")
		f.ref2 = publish(f.node2ID, ask(f.node2ID, "assistant-"+name+"-2", "call-2"))
		require.NoError(t, db.New(env.conn).InsertBatchParkImagesTx(t.Context(), owner.ID, rootID, 2, []db.BatchParkImageRow{{
			NodeID: f.node2ID, Token: nodeToken, Seq: f.ref2.Sequence, Kind: "park_published",
			State:              db.BatchParkImageState{Phase: resume.PhaseWaiting, QuestionToken: nodeToken, Charged: true},
			ProjectionSequence: 2,
		}}))
		reg.Register(childagent.ResumeEntry{
			Owner: owner.ID, Root: rootID, Node: f.node2ID, QuestionToken: nodeToken, Seq: f.ref2.Sequence,
			ChildSessionID: child.ID, RouteRevision: rev, ToolCallID: "call-2", Scope: holdScope(f.node2ID),
		})
		f.addr2 = ExactQuestionAddress{Kind: ExactQuestionParked, Ref: f.ref2, ChildSessionID: child.ID, Depth: 1, RouteRevision: rev}
	}
	park := &exactFakePark{
		conn: env.conn, owner: owner.ID, root: rootID, node: nodeID, token: nodeToken, t: t,
	}
	// TRIGGER-ONLY start simulation: when the engine ACCEPTS the C event the
	// (simulated) admission dispatches the resumed Start, whose
	// state.ConsumeResumedAnswer is the only child-C writer. The fixture
	// wires the park port so a successful C triggers that Start consume --
	// no test ever calls it manually in arrival-order tests.
	park.onConsumed = func(node string, seq int64) {
		// The engine ACCEPTED C: the (simulated) admission dispatches the
		// resumed Start, whose state.ConsumeResumedAnswer is the ONLY child-C
		// writer. The drive itself never consumes.
		if f.resumeStart != nil {
			f.resumeStart(t, node)
		}
	}
	queries := db.New(env.conn)
	consume := func(ctx context.Context, o, c string, r resume.QuestionRef, rev int64, _ message.CreateMessageParams) (message.Message, bool, error) {
		msg, consumed, cerr := store.BatchConsumeChildAnswer(ctx, env.messages, o, c, r, rev, message.CreateMessageParams{Role: message.Tool})
		if cerr == nil {
			reg.MarkConsumed(childagent.ResumeRef{Owner: o, Root: r.RootID, Node: r.NodeID})
		}
		return msg, consumed, cerr
	}
	// resumeStart stands in for the engine admission + START dispatch of the
	// fake-engine tests: the resumed Start's state.ConsumeResumedAnswer is
	// the ONLY writer of the child tool result (the drive never consumes).
	f.resumeStart = func(t *testing.T, node string) {
		t.Helper()
		entry, verdict := reg.Resolve(childagent.ResumeRef{Owner: owner.ID, Root: rootID, Node: node}, 99)
		require.Equal(t, childagent.ResumeUse, verdict, "the simulated admission must resolve the continuation")
		require.NoError(t, state.ConsumeResumedAnswer(t.Context(), reg, nil, consume, entry,
			childagent.ResumeRef{Owner: owner.ID, Root: rootID, Node: node}))
	}
	readImages := func(ctx context.Context, o, root string) ([]db.BatchParkImageRow, error) {
		return queries.ReadBatchParkImages(ctx, o, root)
	}
	replayRead := func(ctx context.Context, o, c string, r resume.QuestionRef) (db.BatchAnswer, bool, error) {
		q, qerr := queries.GetBatchQuestion(ctx, db.GetBatchQuestionParams{
			RootID: r.RootID, NodeID: r.NodeID, LogicalToken: r.Token, QuestionSeq: r.Sequence,
		})
		if qerr != nil {
			return db.BatchAnswer{}, false, nil // unknown question: no retained receipt
		}
		if q.OwnerSessionID != o || q.ChildSessionID != c {
			return db.BatchAnswer{}, false, nil // foreign owner/child: no disclosure
		}
		ans, aerr := queries.GetBatchAnswer(ctx, db.GetBatchAnswerParams{
			RootID: r.RootID, NodeID: r.NodeID, LogicalToken: r.Token, QuestionSeq: r.Sequence,
		})
		if errors.Is(aerr, sql.ErrNoRows) {
			return db.BatchAnswer{}, false, nil
		}
		if aerr != nil {
			return db.BatchAnswer{}, false, aerr
		}
		return ans, true, nil
	}
	if opts.noReplayRead {
		replayRead = nil
	}
	f.drive = func(addr ExactQuestionAddress) (childagent.ExactDriveProgress, error) {
		return childagent.DriveExactAnswer(t.Context(), childagent.ExactDriveDeps{
			Park: f.port, Registry: reg, ReadImages: readImages,
			ReadAnswer: func(ctx context.Context, r resume.QuestionRef) (db.BatchAnswer, bool, error) {
				return replayRead(ctx, owner.ID, child.ID, r)
			},
		}, childagent.ExactDriveAddress{
			Owner: owner.ID, Ref: addr.Ref, ChildSessionID: addr.ChildSessionID,
			Depth: addr.Depth, RouteRevision: addr.RouteRevision,
		})
	}
	// The successful-Y callback invokes the SAME drive (wrapped park port).
	wrapped := childagent.YCallbackParkPort(park, func() {
		_, _ = f.drive(f.addr) // the successful-Y callback drives the SAME Q
		if f.addr2.Ref.NodeID != "" {
			_, _ = f.drive(f.addr2)
		}
	})
	f.park = park
	f.port = wrapped
	stopProbe := func(ctx context.Context, o, host, root, node string) (bool, error) {
		rows, err := store.PendingControls(ctx, o, host, root)
		if err != nil {
			return false, err
		}
		for _, r := range rows {
			if r.Status == "pending" && r.NodeID == node {
				return true, nil
			}
		}
		return false, nil
	}
	f.createPendingStop = func(t *testing.T, node string) {
		t.Helper()
		_, err := store.CreateControl(t.Context(), owner.ID, "host-reb", rootID, node)
		require.NoError(t, err)
	}
	sink, err := batchlife.NewExactAnswerSink(batchlife.ExactAnswerDeps{
		Accept: func(ctx context.Context, o string, in sessionbatch.BatchAcceptAnswerInput) (resume.Receipt, error) {
			return store.BatchAcceptChildAnswerExact(ctx, o, in)
		},
		Park: wrapped, Registry: reg,
		ReplayRead: replayRead, ReadImages: readImages, StopProbe: stopProbe,
		Host: "host-reb",
	})
	require.NoError(t, err)
	coord := &coordinator{sessions: env.sessions}
	SetCoordinatorBatchHeldAnswerSink(coord, exactProfileSink{ExactAnswerSink: sink})
	t.Cleanup(func() { SetCoordinatorBatchHeldAnswerSink(coord, nil) })
	f.coord = coord
	return f
}

// ackY acknowledges Y THROUGH THE WRAPPED PORT, so the successful-Y
// callback (the same drive) runs exactly as the production wiring does.
func (f *exactAnswerFixture) ackY(ctx context.Context, t *testing.T, node string, seq int64) {
	t.Helper()
	f.park.mu.Lock()
	if f.park.quiesced == nil {
		f.park.quiesced = map[string]bool{}
	}
	f.park.quiesced[node] = true
	f.park.mu.Unlock()
	require.NoError(t, f.port.DeliverParkEvent(ctx, jobbatch.Event{
		Type: jobbatch.EventParkAcknowledged, Node: jobbatch.ID(node), Token: uint64(f.park.token), Seq: uint64(seq),
	}))
}

func (f *exactAnswerFixture) toolRows(t *testing.T) int {
	t.Helper()
	var n int
	require.NoError(t, f.env.conn.QueryRowContext(t.Context(),
		"SELECT count(*) FROM messages WHERE session_id=? AND role='tool'", f.childID).Scan(&n))
	return n
}

func (f *exactAnswerFixture) noticeWake(t *testing.T, node string) int {
	t.Helper()
	var wake int
	require.NoError(t, f.env.conn.QueryRowContext(t.Context(),
		`SELECT wake FROM session_notices WHERE owner = ?1 AND instr(text, ?2) > 0`, f.ownerID, node).Scan(&wake))
	return wake
}

func (f *exactAnswerFixture) answerRowCount(t *testing.T, node string) int {
	t.Helper()
	var n int
	require.NoError(t, f.env.conn.QueryRowContext(t.Context(),
		`SELECT count(*) FROM batch_answers WHERE root_id=? AND node_id=?`, f.rootID, node).Scan(&n))
	return n
}
