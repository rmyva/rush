package resume

// adopt_test.go -- ADOPT-A store helpers (#293) against a REAL SQLite store
// (no fake of the code under test): fresh schema through the production
// pool (db.Connect migrates through the real migrater), create-if-absent
// idempotence, read-back, and FK refusals for missing roots/nodes.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch/park"
	"github.com/PHPCraftdream/rush/internal/store/db"
)

// seedAdoptStore opens a fully migrated store and seeds one owner session,
// a root node and a child node, all FKs satisfied.
func seedAdoptStore(t *testing.T) *sql.DB {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	pooled, err := db.Connect(ctx, dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.ReleaseConn(pooled)) })
	_, err = pooled.ExecContext(ctx, `
		INSERT INTO sessions (id, title, message_count, prompt_tokens, completion_tokens, cost, updated_at, created_at)
			VALUES ('owner', 'owner', 0, 0, 0, 0, 1, 1);
		INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, ordinal, kind, mode,
			tool_call_id, input_hash, state, created_at, updated_at)
			VALUES ('r1', 'r1', 'owner', 'host-old', 0, 'batch', 'parallel', 'call', 'hash', 'running', 1, 1);
		INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, parent_id, ordinal, kind, mode,
			state, root_sequence, created_at, updated_at)
			VALUES ('r1.1', 'r1', 'owner', 'host-old', 'r1', 0, 'batch', 'parallel', 'running', 0, 1, 1);
	`)
	require.NoError(t, err)
	return pooled
}

// TestAdoptionCreateIfAbsentIdempotent: the first create inserts, the
// second create for the same root is a no-op that neither overwrites the
// committed winner nor reports creation, and the read returns the FIRST
// committed epoch/claimant, not the loser's.
func TestAdoptionCreateIfAbsentIdempotent(t *testing.T) {
	conn := seedAdoptStore(t)
	ctx := context.Background()
	first := Adoption{
		RootID: "r1", Epoch: 3, ClaimHostID: "host-a", State: AdoptionClaimed,
		CreatedAt: 10, UpdatedAt: 10,
	}
	created, err := CreateAdoptionIfAbsent(ctx, conn, first)
	require.NoError(t, err)
	require.True(t, created, "the first create must insert")

	loser := Adoption{
		RootID: "r1", Epoch: 9, ClaimHostID: "host-b", State: AdoptionClaimed,
		CreatedAt: 20, UpdatedAt: 20,
	}
	created, err = CreateAdoptionIfAbsent(ctx, conn, loser)
	require.NoError(t, err)
	require.False(t, created, "the second create must not overwrite")

	got, err := GetAdoption(ctx, conn, "r1")
	require.NoError(t, err)
	require.Equal(t, first, got, "read must return the first committed claim, epoch %d claimant %s", first.Epoch, first.ClaimHostID)

	_, err = GetAdoption(ctx, conn, "absent")
	require.True(t, errors.Is(err, ErrUnknownAdoption), "missing root read: err=%v want ErrUnknownAdoption", err)
}

// TestAdoptionValidationAndMissingRootFK: typed validation refusals before
// any write, and a foreign-key refusal for a root that has no batch_nodes
// row (no adoption against a fabricated address).
func TestAdoptionValidationAndMissingRootFK(t *testing.T) {
	conn := seedAdoptStore(t)
	ctx := context.Background()
	for _, bad := range []Adoption{
		{RootID: "", Epoch: 1, ClaimHostID: "h", State: AdoptionClaimed},
		{RootID: "r1", Epoch: 0, ClaimHostID: "h", State: AdoptionClaimed},
		{RootID: "r1", Epoch: 1, ClaimHostID: "", State: AdoptionClaimed},
		{RootID: "r1", Epoch: 1, ClaimHostID: "h", State: "seized"},
		{RootID: "r1", Epoch: 1, ClaimHostID: "h", State: AdoptionClaimed, DispatchEpoch: 2},
	} {
		created, err := CreateAdoptionIfAbsent(ctx, conn, bad)
		require.Error(t, err, "invalid adoption %+v must be refused", bad)
		require.False(t, created)
		require.True(t, errors.Is(err, ErrValidation), "err=%v want ErrValidation", err)
	}
	phantom := Adoption{RootID: "ghost", Epoch: 1, ClaimHostID: "host-a", State: AdoptionClaimed, CreatedAt: 1, UpdatedAt: 1}
	created, err := CreateAdoptionIfAbsent(ctx, conn, phantom)
	require.Error(t, err, "a root with no batch_nodes row must be refused by FK")
	require.False(t, created)
}

// TestParkCursorStoreIdempotentAndFK: the durable park-image step cursor
// stores once, reads back exactly, refuses a second overwrite, is scoped
// per attempt, and FK-refuses a missing node.
func TestParkCursorStoreIdempotentAndFK(t *testing.T) {
	conn := seedAdoptStore(t)
	ctx := context.Background()
	first := ParkCursor{
		RootID: "r1", NodeID: "r1.1", LogicalToken: 1, DispatchID: "disp-1a",
		Cursor: 42, Steps: 50, Epoch: 3, CreatedAt: 10, UpdatedAt: 10,
	}
	created, err := CreateParkCursorIfAbsent(ctx, conn, first)
	require.NoError(t, err)
	require.True(t, created, "first cursor create must insert")

	created, err = CreateParkCursorIfAbsent(ctx, conn, ParkCursor{
		RootID: "r1", NodeID: "r1.1", LogicalToken: 1, DispatchID: "disp-1z",
		Cursor: 99, Steps: 99, Epoch: 9, CreatedAt: 20, UpdatedAt: 20,
	})
	require.NoError(t, err)
	require.False(t, created, "second cursor create must not overwrite")

	got, err := GetParkCursor(ctx, conn, "r1", "r1.1", 1)
	require.NoError(t, err)
	require.Equal(t, first, got, "cursor read must return the first committed dispatch %s", first.DispatchID)

	// A different attempt address is a separate row with its OWN distinct
	// epoch-local dispatch identifier: host+epoch alone cannot distinguish
	// multiple node dispatches in one epoch (R-H fences (epoch, id, node)).
	second := ParkCursor{
		RootID: "r1", NodeID: "r1.1", LogicalToken: 2, DispatchID: "disp-2b",
		Cursor: 7, Steps: 9, Epoch: 3, CreatedAt: 10, UpdatedAt: 10,
	}
	created, err = CreateParkCursorIfAbsent(ctx, conn, second)
	require.NoError(t, err)
	require.True(t, created, "a distinct attempt address creates its own row")
	got2, err := GetParkCursor(ctx, conn, "r1", "r1.1", 2)
	require.NoError(t, err)
	require.Equal(t, second, got2, "second attempt read must round-trip dispatch %s", second.DispatchID)
	require.NotEqual(t, got.DispatchID, got2.DispatchID,
		"dispatch ids must be distinct across logical token attempts in the same epoch")

	_, err = GetParkCursor(ctx, conn, "r1", "r1.1", 3)
	require.True(t, errors.Is(err, ErrUnknownAdoption), "missing attempt read: err=%v want ErrUnknownAdoption", err)

	_, err = CreateParkCursorIfAbsent(ctx, conn, ParkCursor{
		RootID: "r1", NodeID: "ghost", LogicalToken: 1, DispatchID: "disp-x",
		Cursor: 1, Steps: 1, Epoch: 1, CreatedAt: 1, UpdatedAt: 1,
	})
	require.Error(t, err, "a node with no batch_nodes row must be refused by FK")

	_, err = CreateParkCursorIfAbsent(ctx, conn, ParkCursor{
		RootID: "r1", NodeID: "r1.1", LogicalToken: 0, DispatchID: "disp-x",
		Cursor: 1, Steps: 1, Epoch: 1, CreatedAt: 1, UpdatedAt: 1,
	})
	require.True(t, errors.Is(err, ErrValidation), "invalid cursor identity: err=%v want ErrValidation", err)

	_, err = CreateParkCursorIfAbsent(ctx, conn, ParkCursor{
		RootID: "r1", NodeID: "r1.1", LogicalToken: 3, DispatchID: "",
		Cursor: 1, Steps: 1, Epoch: 1, CreatedAt: 1, UpdatedAt: 1,
	})
	require.True(t, errors.Is(err, ErrValidation), "missing dispatch id: err=%v want ErrValidation", err)
}

// TestParkCursorStepsBoundDurable (D2): the committed-step-count bound is
// part of the stored row, the helper enforces cursor <= steps before any
// write, the storage CHECK makes an out-of-bound cursor unrepresentable
// even via a raw UPDATE, and a round trip through the REAL persisted values
// validates as adoptable with the bound -- not Image.Cursor -- as the
// acceptance boundary.
func TestParkCursorStepsBoundDurable(t *testing.T) {
	conn := seedAdoptStore(t)
	ctx := context.Background()
	row := ParkCursor{
		RootID: "r1", NodeID: "r1.1", LogicalToken: 1, DispatchID: "disp-1a",
		Cursor: 42, Steps: 42, Epoch: 3, CreatedAt: 10, UpdatedAt: 10,
	}
	created, err := CreateParkCursorIfAbsent(ctx, conn, row)
	require.NoError(t, err)
	require.True(t, created)

	// Typed refusal BEFORE any write: a cursor past the bound is refused.
	_, err = CreateParkCursorIfAbsent(ctx, conn, ParkCursor{
		RootID: "r1", NodeID: "r1.1", LogicalToken: 2, DispatchID: "disp-2b",
		Cursor: 5, Steps: 4, Epoch: 3, CreatedAt: 10, UpdatedAt: 10,
	})
	require.True(t, errors.Is(err, ErrValidation), "cursor beyond steps: err=%v want ErrValidation", err)

	// Storage-bound refusal: a raw UPDATE moving the cursor past the
	// persisted steps violates the table CHECK (durable, not just typed).
	_, err = conn.ExecContext(ctx,
		"UPDATE batch_adopt_park_cursors SET cursor = steps + 1 WHERE logical_token = 1")
	require.Error(t, err, "the durable CHECK(cursor <= steps) must refuse the mutated cursor")

	// Round trip: read the ACTUAL persisted values and build the pure
	// adoption SavedImage from them; the validator must accept, with the
	// bound -- not Image.Cursor -- as the acceptance boundary.
	got, err := GetParkCursor(ctx, conn, "r1", "r1.1", 1)
	require.NoError(t, err)
	require.EqualValues(t, 42, got.Steps, "the persisted bound must round-trip")
	saved := park.SavedImage{
		Version: park.AdoptImageVersion,
		Image: park.Image{
			RootID: got.RootID, NodeID: got.NodeID,
			Token: 5, QuestionToken: 3, Seq: 1,
			Phase: park.PhaseAnswered, Charged: false, Quiesced: true,
			Cursor: got.Cursor,
		},
		Cursor: got.Cursor, Steps: got.Steps, Epoch: uint64(got.Epoch),
		ClaimHostID: "host-a", DispatchID: got.DispatchID, ProjectionSeq: 50,
	}
	require.NoError(t, park.ValidateSavedImage(saved, park.AdoptFloor{Epoch: 2, Seq: 1, Projection: 40}),
		"a persisted cursor inside its persisted bound must validate as adoptable")
	// The image's own cursor field must NOT tighten the boundary: drop it
	// below the durable bound and acceptance must hold unchanged.
	saved.Image.Cursor = 1
	require.NoError(t, park.ValidateSavedImage(saved, park.AdoptFloor{Epoch: 2, Seq: 1, Projection: 40}),
		"acceptance must follow the durable steps bound, not Image.Cursor")
	// A cursor pushed past the bound is refused with the typed refusal.
	saved.Cursor = saved.Steps + 1
	err = park.ValidateSavedImage(saved, park.AdoptFloor{Epoch: 2, Seq: 1, Projection: 40})
	require.True(t, errors.Is(err, park.ErrCursorOutside), "err=%v want ErrCursorOutside", err)
}

// TestAdoptionTreeAddressCompositeFKs (D1): the composite tree-address
// foreign keys. A CHILD node can never be an adoption root; a cursor whose
// node belongs to a DIFFERENT root than its root_id is refused; the valid
// same-root pair works; and deleting the root's batch_nodes row cascades
// BOTH new rows away.
func TestAdoptionTreeAddressCompositeFKs(t *testing.T) {
	conn := seedAdoptStore(t)
	ctx := context.Background()
	// A second tree so a mismatched root/node pair is a real cross-tree
	// address, not just a missing node.
	_, err := conn.ExecContext(ctx, `
		INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, ordinal, kind, mode,
			tool_call_id, input_hash, state, created_at, updated_at)
			VALUES ('r2', 'r2', 'owner', 'host-old', 0, 'batch', 'parallel', 'call2', 'hash2', 'running', 1, 1);
		INSERT INTO batch_nodes (node_id, root_id, owner_session_id, host_id, parent_id, ordinal, kind, mode,
			state, root_sequence, created_at, updated_at)
			VALUES ('r2.1', 'r2', 'owner', 'host-old', 'r2', 0, 'batch', 'parallel', 'running', 0, 1, 1);
	`)
	require.NoError(t, err)

	// The DATABASE itself (raw SQL, no helper in between): a child node is
	// not an adoption root, and a node that exists under ANOTHER root is not
	// a cursor address. Both rows are refused by the composite FKs alone.
	_, err = conn.ExecContext(ctx, `INSERT INTO batch_adoptions
		(root_id, epoch, claim_host_id, state, created_at, updated_at)
		VALUES ('r1.1', 1, 'h', 'claimed', 1, 1)`)
	require.Error(t, err, "the schema must refuse a child node as an adoption root")
	_, err = conn.ExecContext(ctx, `INSERT INTO batch_adopt_park_cursors
		(root_id, node_id, logical_token, dispatch_id, cursor, steps, epoch, created_at, updated_at)
		VALUES ('r1', 'r2.1', 1, 'd', 0, 0, 1, 1, 1)`)
	require.Error(t, err, "the schema must refuse a node of another tree as a cursor address")

	// A child node id is NOT an adoption root: the helper membership
	// check refuses it with a TYPED error before any insert (the composite
	// (root_id, root_id) FK remains the race-safe authority behind it).
	_, err = CreateAdoptionIfAbsent(ctx, conn, Adoption{
		RootID: "r1.1", Epoch: 1, ClaimHostID: "host-a", State: AdoptionClaimed,
		CreatedAt: 1, UpdatedAt: 1,
	})
	require.Error(t, err, "a child node must be refused as an adoption root")
	require.True(t, errors.Is(err, ErrAddressNotInTree),
		"child-root refusal must be the typed membership refusal: err=%v", err)

	// Mismatched root/node cursor: the node exists, but under ANOTHER root.
	// Refused by the helper with the typed refusal on the conn path ...
	_, err = CreateParkCursorIfAbsent(ctx, conn, ParkCursor{
		RootID: "r1", NodeID: "r2.1", LogicalToken: 1, DispatchID: "disp-x",
		Cursor: 1, Steps: 1, Epoch: 1, CreatedAt: 1, UpdatedAt: 1,
	})
	require.Error(t, err, "a cursor whose node belongs to a different root must be refused")
	require.True(t, errors.Is(err, ErrAddressNotInTree),
		"cross-tree cursor refusal must be the typed membership refusal: err=%v", err)

	// The valid same-root pairs work.
	_, err = CreateAdoptionIfAbsent(ctx, conn, Adoption{
		RootID: "r1", Epoch: 1, ClaimHostID: "host-a", State: AdoptionClaimed,
		CreatedAt: 1, UpdatedAt: 1,
	})
	require.NoError(t, err, "an adoption for the actual root must insert")
	_, err = CreateParkCursorIfAbsent(ctx, conn, ParkCursor{
		RootID: "r1", NodeID: "r1.1", LogicalToken: 1, DispatchID: "disp-x",
		Cursor: 1, Steps: 1, Epoch: 1, CreatedAt: 1, UpdatedAt: 1,
	})
	require.NoError(t, err, "a same-root cursor pair must insert")

	// TRANSACTION path (runs last: the tx pins the pool's single
	// connection): inside a real tx both refusals stay typed and nothing
	// is written.
	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	q := db.New(tx)
	_, err = CreateAdoptionIfAbsentTx(ctx, q, Adoption{
		RootID: "r2.1", Epoch: 1, ClaimHostID: "host-a", State: AdoptionClaimed,
		CreatedAt: 1, UpdatedAt: 1,
	})
	require.True(t, errors.Is(err, ErrAddressNotInTree),
		"tx-path child-root refusal must be typed: err=%v", err)
	_, err = CreateParkCursorIfAbsentTx(ctx, q, ParkCursor{
		RootID: "r2", NodeID: "r1.1", LogicalToken: 1, DispatchID: "disp-x",
		Cursor: 1, Steps: 1, Epoch: 1, CreatedAt: 1, UpdatedAt: 1,
	})
	require.True(t, errors.Is(err, ErrAddressNotInTree),
		"tx-path cross-tree cursor refusal must be typed: err=%v", err)
	var written int64
	require.NoError(t, q.QueryRowContext(ctx,
		"SELECT count(*) FROM batch_adoptions WHERE root_id='r2.1'").Scan(&written))
	require.Zero(t, written, "the tx must have written nothing before the typed refusal")
	require.NoError(t, tx.Rollback())

	// Cascade: deleting the root's batch_nodes row removes the adoption
	// row AND the cursor row of that tree (root retention reclaims them).
	_, err = conn.ExecContext(ctx, "DELETE FROM batch_nodes WHERE node_id = 'r1'")
	require.NoError(t, err)
	for _, q := range []string{
		"SELECT COUNT(*) FROM batch_adoptions WHERE root_id = 'r1'",
		"SELECT COUNT(*) FROM batch_adopt_park_cursors WHERE root_id = 'r1'",
	} {
		var n int64
		require.NoError(t, conn.QueryRowContext(ctx, q).Scan(&n))
		require.Zero(t, n, "adoption rows must cascade away with the root: %s", q)
	}
	// The other tree is untouched.
	var other int64
	require.NoError(t, conn.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM batch_nodes WHERE root_id = 'r2'").Scan(&other))
	require.EqualValues(t, 2, other, "the unrelated tree must survive the r1 cascade")
}

// TestAdoptionRoundTripFromStoredParkImage (D2): the SavedImage is built from
// what the store really holds -- park ledger rows written by
// InsertBatchParkImagesTx and read back by ReadBatchParkImages, plus the
// stored adoption and cursor rows -- never hand-filled. A stored cursor
// pushed past its stored bound (the CHECK bypassed on purpose) is read back
// and refused by the validator.
// Revert: in ValidateSavedImage drop the `in.Cursor > in.Steps` refusal.
func TestAdoptionRoundTripFromStoredParkImage(t *testing.T) {
	conn := seedAdoptStore(t)
	ctx := context.Background()
	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	require.NoError(t, db.New(tx).InsertBatchParkImagesTx(ctx, "owner", "r1", 1000, []db.BatchParkImageRow{
		{NodeID: "r1.1", Token: 5, Seq: 1, Kind: "park_published", State: db.BatchParkImageState{Phase: "waiting_for_answer", QuestionToken: 5, Charged: true}, ProjectionSequence: 10},
		{NodeID: "r1.1", Token: 5, Seq: 1, Kind: "park_acknowledged", State: db.BatchParkImageState{Phase: "waiting_for_answer", QuestionToken: 5, Quiesced: true}, ProjectionSequence: 11},
	}))
	require.NoError(t, tx.Commit())
	_, err = CreateAdoptionIfAbsent(ctx, conn, Adoption{RootID: "r1", Epoch: 3, ClaimHostID: "host-a", State: AdoptionClaimed, CreatedAt: 10, UpdatedAt: 10})
	require.NoError(t, err)
	_, err = CreateParkCursorIfAbsent(ctx, conn, ParkCursor{RootID: "r1", NodeID: "r1.1", LogicalToken: 5, DispatchID: "disp-5", Cursor: 4, Steps: 6, Epoch: 3, CreatedAt: 10, UpdatedAt: 10})
	require.NoError(t, err)

	stored := func() park.SavedImage {
		t.Helper()
		ledger, err := db.New(conn).ReadBatchParkImages(ctx, "owner", "r1")
		require.NoError(t, err)
		require.Len(t, ledger, 2)
		last := ledger[len(ledger)-1]
		adoption, err := GetAdoption(ctx, conn, "r1")
		require.NoError(t, err)
		cursor, err := GetParkCursor(ctx, conn, "r1", last.NodeID, last.Token)
		require.NoError(t, err)
		return park.SavedImage{
			Version: park.AdoptImageVersion,
			Image: park.Image{
				RootID: "r1", NodeID: last.NodeID, Token: uint64(last.Token), QuestionToken: uint64(last.State.QuestionToken),
				Seq: uint64(last.Seq), Phase: park.Phase(last.State.Phase), Charged: last.State.Charged, Quiesced: last.State.Quiesced,
			},
			Cursor: cursor.Cursor, Steps: cursor.Steps, Epoch: uint64(adoption.Epoch), ClaimHostID: adoption.ClaimHostID,
			DispatchID: cursor.DispatchID, ProjectionSeq: uint64(last.ProjectionSequence),
		}
	}
	floor := park.AdoptFloor{Epoch: 2, Seq: 1, Projection: 10}
	require.NoError(t, park.ValidateSavedImage(stored(), floor), "a stored image with a stored in-bound cursor is adoptable")

	_, err = conn.ExecContext(ctx, "PRAGMA ignore_check_constraints = ON")
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "UPDATE batch_adopt_park_cursors SET cursor = steps + 5 WHERE logical_token = 5")
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "PRAGMA ignore_check_constraints = OFF")
	require.NoError(t, err)
	err = park.ValidateSavedImage(stored(), floor)
	require.True(t, errors.Is(err, park.ErrCursorOutside), "a corrupted stored cursor is refused: err=%v", err)
}

// Two joins under distinct assistant messages may share one provider tool
// call id. A receipt is owned by its OWN generation: the receipt tool result
// must be the tool result that follows the generation's assistant message in
// the owner history, so receiptA can never be recorded on join B even when B
// is addressed with its own (correct) generation key.
func TestDelegationReceiptOwnedByItsGeneration(t *testing.T) {
	conn, ctx := effectFixture(t)
	store := EffectRecorder{Conn: conn}
	first := joinFixture()
	_, err := store.RecordJoin(ctx, first)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx,
		`INSERT INTO messages (id, session_id, role, parts, created_at, updated_at)
		 VALUES ('parent-assistant-2', 'owner', 'assistant',
		 '[{"type":"tool_call","data":{"id":"call-child","name":"agent","input":"{}","provider_executed":false,"finished":true}}]', 2, 2);
		 INSERT INTO messages (id, session_id, role, parts, created_at, updated_at)
		 VALUES ('receipt-second', 'owner', 'tool',
		 '[{"type":"tool_result","data":{"tool_call_id":"call-child","name":"agent","content":"done"}}]', 2, 2)`)
	require.NoError(t, err)
	second := first
	second.AssistantMessageID = "parent-assistant-2"
	_, err = store.RecordJoin(ctx, second)
	require.NoError(t, err)

	// The P1: with the destination join's own generation key, receiptA still
	// matches the shared call id and is recorded on join B. It must be
	// refused without recording anything.
	_, err = store.DeliverJoin(ctx, second.JoinKey, "receipt-1", 1, second.JoinKey)
	require.ErrorIs(t, err, ErrJoinBindingMismatch, "join B cannot claim generation A's receipt")
	var receipt sql.NullString
	var rev sql.NullInt64
	require.NoError(t, conn.QueryRowContext(ctx,
		`SELECT delivery_receipt_message_id, delivery_revision
		 FROM batch_delegation_joins WHERE owner_session_id='owner' AND assistant_message_id='parent-assistant-2'
		 AND tool_call_id='call-child' AND call_position=0`).
		Scan(&receipt, &rev))
	require.False(t, receipt.Valid, "a refused cross-claim records nothing on join B")
	require.False(t, rev.Valid, "a refused cross-claim records no revision")

	// Each generation records its own receipt exactly once.
	for _, c := range []struct {
		key      JoinKey
		receipts string
	}{
		{first.JoinKey, "receipt-1"},
		{second.JoinKey, "receipt-second"},
	} {
		delivered, err := store.DeliverJoin(ctx, c.key, c.receipts, 1, c.key)
		require.NoError(t, err)
		require.False(t, delivered)
		var got string
		require.NoError(t, conn.QueryRowContext(ctx,
			`SELECT delivery_receipt_message_id FROM batch_delegation_joins
			 WHERE owner_session_id='owner' AND assistant_message_id=? AND tool_call_id=? AND call_position=?`,
			c.key.AssistantMessageID, c.key.ToolCallID, c.key.CallPosition).Scan(&got))
		require.Equal(t, c.receipts, got, "each join records its own receipt")
		replayed, err := store.DeliverJoin(ctx, c.key, c.receipts, 1, c.key)
		require.NoError(t, err)
		require.True(t, replayed, "the same receipt replays")
	}
}

// insertAdoptMessage seeds one owner-session message with an explicit
// created_at second, controlling the (created_at DESC, rowid DESC) order the
// receipt ownership walk pages through.
func insertAdoptMessage(t *testing.T, conn *sql.DB, session, id, role, parts string, at int64) {
	t.Helper()
	_, err := conn.ExecContext(context.Background(),
		`INSERT INTO messages (id, session_id, role, parts, created_at, updated_at)
		 VALUES (?, ?, ?, ?, ?, ?)`, id, session, role, parts, at, at)
	require.NoError(t, err)
}

const (
	adoptCallParts    = `[{"type":"tool_call","data":{"id":"call-child","name":"agent","input":"{}","provider_executed":false,"finished":true}}]`
	adoptReceiptParts = `[{"type":"tool_result","data":{"tool_call_id":"call-child","name":"agent","content":"done"}}]`
)

func adoptGenKey(assistant string) JoinKey {
	return JoinKey{OwnerSessionID: "owner", AssistantMessageID: assistant, ToolCallID: "call-child", CallPosition: 0}
}

// TestDelegationReceiptOwnedBoundedWalkMultiPage: the owning assistant lies
// more than receiptWalkPageSize rows below the receipt, so the walk must
// continue past the first page to find it.
func TestDelegationReceiptOwnedBoundedWalkMultiPage(t *testing.T) {
	t.Parallel()
	conn := seedAdoptStore(t)
	ctx := context.Background()
	q := db.New(conn)
	insertAdoptMessage(t, conn, "owner", "gen-assistant", "assistant", adoptCallParts, 1)
	for i := 0; i < receiptWalkPageSize+6; i++ {
		insertAdoptMessage(t, conn, "owner", fmt.Sprintf("filler-%d", i), "user", "[]", int64(10+i))
	}
	insertAdoptMessage(t, conn, "owner", "receipt-far", "tool", adoptReceiptParts, 1000)
	require.NoError(t, receiptOwnedByGeneration(ctx, q, "owner", "receipt-far", adoptGenKey("gen-assistant")))
}

// TestDelegationReceiptOwnedBoundedWalkBoundary: the receipt shares its
// created_at second with both a sibling assistant carrying the SAME provider
// call id but inserted AFTER the receipt (never a preceding message), and the
// owning assistant inserted BEFORE the receipt in that same second (found
// without paging to older seconds).
func TestDelegationReceiptOwnedBoundedWalkBoundary(t *testing.T) {
	t.Parallel()
	conn := seedAdoptStore(t)
	ctx := context.Background()
	q := db.New(conn)
	insertAdoptMessage(t, conn, "owner", "gen-assistant-boundary", "assistant", adoptCallParts, 1000)
	insertAdoptMessage(t, conn, "owner", "pre-filler", "user", "[]", 1000)
	insertAdoptMessage(t, conn, "owner", "receipt-boundary", "tool", adoptReceiptParts, 1000)
	insertAdoptMessage(t, conn, "owner", "sibling-assistant", "assistant", adoptCallParts, 1000)
	require.NoError(t, receiptOwnedByGeneration(ctx, q, "owner", "receipt-boundary", adoptGenKey("gen-assistant-boundary")))

	// A LATER receipt in a newer second legitimately sees the same-second
	// sibling as its nearest preceding assistant: refused as a mismatch.
	insertAdoptMessage(t, conn, "owner", "gen-assistant-old", "assistant", adoptCallParts, 1)
	insertAdoptMessage(t, conn, "owner", "receipt-boundary-2", "tool", adoptReceiptParts, 1001)
	require.ErrorIs(t, receiptOwnedByGeneration(ctx, q, "owner", "receipt-boundary-2", adoptGenKey("gen-assistant-old")), ErrJoinBindingMismatch)
}

// TestDelegationReceiptOwnedBoundedWalkSiblingGeneration: the nearest
// preceding assistant carrying the shared call id is a DIFFERENT assistant
// message, so the receipt belongs to the sibling generation and is refused.
func TestDelegationReceiptOwnedBoundedWalkSiblingGeneration(t *testing.T) {
	t.Parallel()
	conn := seedAdoptStore(t)
	ctx := context.Background()
	q := db.New(conn)
	insertAdoptMessage(t, conn, "owner", "gen-assistant-sibling", "assistant", adoptCallParts, 1)
	for i := 0; i < receiptWalkPageSize+6; i++ {
		insertAdoptMessage(t, conn, "owner", fmt.Sprintf("filler-sib-%d", i), "user", "[]", int64(10+i))
	}
	insertAdoptMessage(t, conn, "owner", "other-assistant", "assistant", adoptCallParts, 900)
	insertAdoptMessage(t, conn, "owner", "receipt-sibling", "tool", adoptReceiptParts, 1000)
	err := receiptOwnedByGeneration(ctx, q, "owner", "receipt-sibling", adoptGenKey("gen-assistant-sibling"))
	require.ErrorIs(t, err, ErrJoinBindingMismatch)
}

// TestDelegationReceiptOwnedBoundedWalkRefusals: a receipt outside the owner
// history is ErrValidation, and a receipt with no preceding assistant call is
// refused as a binding mismatch.
func TestDelegationReceiptOwnedBoundedWalkRefusals(t *testing.T) {
	t.Parallel()
	conn := seedAdoptStore(t)
	ctx := context.Background()
	q := db.New(conn)
	insertAdoptMessage(t, conn, "owner", "gen-assistant-refusal", "assistant", adoptCallParts, 1)
	insertAdoptMessage(t, conn, "owner", "receipt-nocall", "tool", adoptReceiptParts, 100)
	nocall := adoptGenKey("gen-assistant-refusal")
	nocall.ToolCallID = "call-none"
	err := receiptOwnedByGeneration(ctx, q, "owner", "receipt-nocall", nocall)
	require.ErrorIs(t, err, ErrJoinBindingMismatch)
	require.ErrorIs(t, receiptOwnedByGeneration(ctx, q, "owner", "receipt-missing", adoptGenKey("gen-assistant-refusal")), ErrValidation)
	require.ErrorIs(t, receiptOwnedByGeneration(ctx, q, "child", "receipt-nocall", nocall), ErrValidation,
		"a receipt read under a different owner session is refused")
}

// TestDelegationReceiptOwnedBoundedWalkPageEdgeInsideSecond: created_at is in
// seconds, so a full page can end inside a second. The owning assistant is the
// OLDEST row of a dense second whose newer rows fill the page, and must still
// be found (the next page starts strictly older and would skip it).
func TestDelegationReceiptOwnedBoundedWalkPageEdgeInsideSecond(t *testing.T) {
	t.Parallel()
	conn := seedAdoptStore(t)
	ctx := context.Background()
	q := db.New(conn)
	insertAdoptMessage(t, conn, "owner", "gen-assistant-edge", "assistant", adoptCallParts, 500)
	for i := 0; i < 39; i++ {
		insertAdoptMessage(t, conn, "owner", fmt.Sprintf("dense-500-%d", i), "user", "[]", 500)
	}
	for i := 0; i < 40; i++ {
		insertAdoptMessage(t, conn, "owner", fmt.Sprintf("dense-600-%d", i), "user", "[]", 600)
	}
	insertAdoptMessage(t, conn, "owner", "receipt-edge", "tool", adoptReceiptParts, 1000)
	require.NoError(t, receiptOwnedByGeneration(ctx, q, "owner", "receipt-edge", adoptGenKey("gen-assistant-edge")))

	// One dense second wider than a whole page: the assistant is its oldest row.
	insertAdoptMessage(t, conn, "owner", "gen-assistant-wide", "assistant", adoptCallParts, 300)
	for i := 0; i < receiptWalkPageSize+10; i++ {
		insertAdoptMessage(t, conn, "owner", fmt.Sprintf("dense-300-%d", i), "user", "[]", 300)
	}
	insertAdoptMessage(t, conn, "owner", "receipt-wide", "tool", adoptReceiptParts, 400)
	require.NoError(t, receiptOwnedByGeneration(ctx, q, "owner", "receipt-wide", adoptGenKey("gen-assistant-wide")))
}
