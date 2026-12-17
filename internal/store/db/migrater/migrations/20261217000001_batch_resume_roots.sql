-- +goose Up
-- MODE-4: additive, dormant durable resume-root mode table. NO production
-- behavior change: nothing in the legacy flow writes these rows and no
-- reader is installed by this migration.
--
-- batch_resume_roots: one row per tree root. root_id is the whole primary
-- key and FKs to batch_nodes(node_id), so the row cascades with the
-- root's batch_nodes row (root retention and session expiry reclaim the
-- mode state with the tree). mode is the resume-root lifecycle vocabulary
-- 'private' | 'resumable', CHECK-pinned to exactly the set the typed lane
-- accepts. spec_hash pins the mode decision to the spec it was recorded
-- for; created_at is a writer-supplied commit timestamp (never now()
-- inside SQL).
--
-- Per-column rationale:
--   root_id: the tree root; also the whole primary key (one row per root).
--   mode: 'private' | 'resumable'; CHECK-pinned to the typed vocabulary.
--   spec_hash: digest of the spec the mode decision was recorded for.
--   created_at: writer-supplied commit timestamp.
--
-- Nothing is backfilled; the table starts empty on fresh and upgraded
-- stores. Down drops only this table.

CREATE TABLE batch_resume_roots (
    root_id TEXT NOT NULL,
    mode TEXT NOT NULL CHECK (mode IN ('private', 'resumable')),
    spec_hash TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (root_id),
    FOREIGN KEY (root_id) REFERENCES batch_nodes (node_id) ON DELETE CASCADE
);

-- +goose Down
DROP TABLE IF EXISTS batch_resume_roots;
