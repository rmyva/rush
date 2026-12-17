-- +goose Up
-- LOCAL-Q: additive, dormant per-root local question profile table. NO
-- production behavior change: nothing in the legacy flow writes these rows
-- and no reader is installed by this migration.
--
-- batch_local_question_profiles: one row per tree root, extending the
-- MODE-4 batch_resume_roots record. root_id is the whole primary key and
-- FKs to batch_resume_roots(root_id), so the row cascades with the mode
-- row and the root's batch_nodes row. No owner/spec_hash/mode columns:
-- those live on batch_resume_roots and batch_nodes, reachable by JOIN.
-- profile_version is the profile schema vocabulary 'v1', CHECK-pinned to
-- exactly the set the typed lane accepts. endpoint_kind pins the endpoint
-- surface to 'invoking_process'; principal_kind pins the principal source
-- to 'human'. principal_id is the opaque (never secret, never PID) human
-- principal identifier; scope_key keys the profile within the principal.
-- created_at is a writer-supplied commit timestamp (never now() inside
-- SQL).
--
-- Per-column rationale:
--   root_id: the tree root; also the whole primary key (one row per root).
--   profile_version: 'v1'; CHECK-pinned to the typed vocabulary.
--   endpoint_kind: 'invoking_process'; CHECK-pinned endpoint surface.
--   principal_kind: 'human'; CHECK-pinned principal source.
--   principal_id: opaque human principal identifier, non-empty.
--   scope_key: profile scope key, non-empty.
--   created_at: writer-supplied commit timestamp.
--
-- Nothing is backfilled; the table starts empty on fresh and upgraded
-- stores. Down drops only this table.

CREATE TABLE batch_local_question_profiles (
    root_id TEXT NOT NULL,
    profile_version TEXT NOT NULL CHECK (profile_version IN ('v1')),
    endpoint_kind TEXT NOT NULL CHECK (endpoint_kind IN ('invoking_process')),
    principal_kind TEXT NOT NULL CHECK (principal_kind IN ('human')),
    principal_id TEXT NOT NULL CHECK (length(principal_id) > 0),
    scope_key TEXT NOT NULL CHECK (length(scope_key) > 0),
    created_at INTEGER NOT NULL,
    PRIMARY KEY (root_id),
    FOREIGN KEY (root_id) REFERENCES batch_resume_roots (root_id) ON DELETE CASCADE
);

-- +goose Down
DROP TABLE IF EXISTS batch_local_question_profiles;
