-- +goose Up
-- ADOPT-A (#293, joint plan row 19 ADOPT, first increment): additive,
-- dormant durable adoption metadata. NO production behavior change: no
-- legacy flow writes these rows, no trigger exists, no claim competition
-- is installed (that is increment B). A continuation re-attaches saved
-- logical nodes, child sessions and joins (Q5); it never reconnects
-- process ids and never resubmits a prompt, so these rows hold only the
-- adoption identity and the step cursor adoption restores, never a pid.
--
-- Tree addressing (D1): batch_nodes keys its self-references on the
-- composite (root_id, node_id) (see the store_v1 initial schema's
-- self-FKs), but publishes no standalone unique key on that pair -- the
-- pair is unique only transitively, because node_id is the PRIMARY KEY.
-- A composite FK needs its own parent unique index, so this migration
-- adds idx_batch_nodes_root_node. It is redundant as a constraint (the
-- PK already makes the pair unique) and exists purely as the FK target;
-- it is dropped again in Down. Every ADOPT foreign key below points at
-- that composite, so an adoption row and a cursor row are bound to one
-- EXACT (root, node) incarnation of the tree, never to "some node with
-- this id under a different root".
--
-- batch_adoptions: one row per root (R-H: one authorized driver can
-- continue, with the same history intact). The row cascades with the
-- root's batch_nodes row, so root retention (DeleteBatchSubtree) and
-- session expiry reclaim adoption state with the tree. The FK is the
-- composite (root_id, root_id) -> (root_id, node_id): it matches a
-- batch_nodes row only when BOTH parent columns equal the adoption's
-- root_id, i.e. only an actual root row (node_id = root_id, a 'batch'
-- kind root with no parent) satisfies it. A child node id is refused:
-- an adoption root must be the tree root, not a subtree member. epoch
-- is monotone per root (RC-H-Epoch); claim_host_id names the claiming
-- host (RecoveryDomains); state is claimed | imported | released.
-- dispatch_host_id / dispatch_epoch are the epoch-scoped PHYSICAL
-- dispatch identity: they may change per adoption attempt while the
-- logical token of every restored node stays stable, so the same
-- numeric tokens survive across origins (R-H). created_at / updated_at
-- are writer-supplied commit timestamps (never now() inside SQL).
--
-- batch_adopt_park_cursors: the durable park-image step cursor the
-- PARK migration deliberately did not persist (its ledger row identity
-- is the delta, so a per-attempt cursor cannot live there and that
-- table is never ALTERed). One row per parked attempt
-- (root, node, logical_token): adoption resumes strictly after this
-- cursor; it never moves back. The FK is the composite
-- (root_id, node_id) -> batch_nodes (root_id, node_id): the stored node
-- must be a node of THE SAME root (a mismatched root/node pair is
-- refused), and the row cascades with exactly that node's deletion --
-- root retention therefore removes every attempt row of the tree.
-- steps is the attempt's committed-step-count bound: the number of
-- committed steps the attempt's saved image actually holds, written by
-- the same helper that writes the cursor (D2). The table-level
-- CHECK (cursor <= steps) makes an out-of-bound cursor unrepresentable
-- in this table at the STORAGE layer, not only at the typed validator:
-- no later write path can move the cursor past the persisted bound.
-- epoch pins the cursor to the adoption epoch that wrote it
-- (RC-H-Epoch); dispatch_id is the EPOCH-LOCAL physical dispatch
-- identifier of the attempt's current dispatch, distinct from the
-- stable logical token: recovery fences callbacks by
-- (epoch, dispatch_id, node), and host+epoch alone cannot distinguish
-- multiple node dispatches within one epoch. It is an identifier only,
-- never a PID.
--
-- Per-column rationale (new columns, D1/D2 audit):
--   batch_nodes composite-index columns: root_id/node_id - the exact
--     parent unique key the composite FKs below require.
--   batch_adoptions.root_id: the tree root this adoption claim belongs
--     to; also the whole primary key (one claim per root).
--   batch_adoptions.epoch: monotone per-root adoption generation
--     (RC-H-Epoch) fencing stale takers.
--   batch_adoptions.claim_host_id: which host reserved the continuation
--     (RecoveryDomains); a domain name, never a pid.
--   batch_adoptions.state: claimed | imported | released lifecycle of
--     the claim; CHECK-pinned to the exact vocabulary the typed lane
--     uses.
--   batch_adoptions.dispatch_host_id: epoch-scoped physical dispatch
--     host ('' with dispatch_epoch 0 when absent); may change per
--     attempt while logical tokens stay stable.
--   batch_adoptions.dispatch_epoch: the dispatch identity's epoch
--     counterpart; 0 iff dispatch_host_id is ''.
--   batch_adoptions.created_at / updated_at: writer-supplied commit
--     timestamps, never now() inside SQL.
--   batch_adopt_park_cursors.root_id / node_id: the composite tree
--     address of the parked attempt; FK-bound to the exact same-root
--     node and cascading with it.
--   batch_adopt_park_cursors.logical_token: the stable logical attempt
--     token (never rewritten across origins, R-H); part of the key.
--   batch_adopt_park_cursors.dispatch_id: the epoch-local physical
--     dispatch identifier fencing callbacks (epoch, dispatch_id, node);
--     an identifier, never a PID.
--   batch_adopt_park_cursors.cursor: the durable step cursor adoption
--     resumes strictly after; CHECK-bounded by steps.
--   batch_adopt_park_cursors.steps: the attempt's committed-step-count
--     bound (D2); makes cursor > steps unrepresentable in storage.
--   batch_adopt_park_cursors.epoch: the adoption epoch that wrote the
--     cursor (RC-H-Epoch).
--   batch_adopt_park_cursors.created_at / updated_at: writer-supplied
--     commit timestamps.
--
-- Nothing is backfilled; both tables start empty on fresh and upgraded
-- stores. The Down section exists per repository convention for a clean
-- teardown of these dormant tables only.

CREATE UNIQUE INDEX idx_batch_nodes_root_node ON batch_nodes (root_id, node_id);

CREATE TABLE batch_adoptions (
    root_id TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK (epoch > 0),
    claim_host_id TEXT NOT NULL CHECK (length(claim_host_id) > 0),
    state TEXT NOT NULL CHECK (state IN ('claimed', 'imported', 'released')),
    dispatch_host_id TEXT NOT NULL DEFAULT '',
    dispatch_epoch INTEGER NOT NULL DEFAULT 0 CHECK (dispatch_epoch >= 0),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (root_id),
    FOREIGN KEY (root_id, root_id)
        REFERENCES batch_nodes (root_id, node_id) ON DELETE CASCADE
);
CREATE INDEX idx_batch_adoptions_host ON batch_adoptions (claim_host_id, state);

CREATE TABLE batch_adopt_park_cursors (
    root_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    logical_token INTEGER NOT NULL CHECK (logical_token > 0),
    dispatch_id TEXT NOT NULL CHECK (length(dispatch_id) > 0),
    cursor INTEGER NOT NULL CHECK (cursor >= 0),
    steps INTEGER NOT NULL CHECK (steps >= 0),
    epoch INTEGER NOT NULL CHECK (epoch > 0),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (root_id, node_id, logical_token),
    CHECK (cursor <= steps),
    FOREIGN KEY (root_id, node_id)
        REFERENCES batch_nodes (root_id, node_id) ON DELETE CASCADE
);
CREATE INDEX idx_batch_adopt_park_cursors_node
    ON batch_adopt_park_cursors (node_id);

-- +goose Down
DROP INDEX IF EXISTS idx_batch_adopt_park_cursors_node;
DROP TABLE IF EXISTS batch_adopt_park_cursors;
DROP INDEX IF EXISTS idx_batch_adoptions_host;
DROP TABLE IF EXISTS batch_adoptions;
DROP INDEX IF EXISTS idx_batch_nodes_root_node;
