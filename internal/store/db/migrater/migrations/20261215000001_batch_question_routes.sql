-- +goose Up
-- ROUTE (#291, R-T part 1): additive, dormant routing and deadline state.
-- Existing questions remain readable and keep their original route revision;
-- no service wake, driver or client surface is installed here.
ALTER TABLE batch_questions ADD COLUMN endpoint_kind TEXT NOT NULL DEFAULT 'parent_batch'
    CHECK (endpoint_kind IN ('parent_batch', 'root_agent', 'invoking_process'));
ALTER TABLE batch_questions ADD COLUMN endpoint_id TEXT NOT NULL DEFAULT '';
ALTER TABLE batch_questions ADD COLUMN hard_deadline INTEGER;
ALTER TABLE batch_questions ADD COLUMN resume_by INTEGER;
ALTER TABLE batch_questions ADD COLUMN time_floor INTEGER NOT NULL DEFAULT 0;
ALTER TABLE batch_questions ADD COLUMN recovery_decision_id TEXT NOT NULL DEFAULT '';
ALTER TABLE batch_answers ADD COLUMN decision_kind TEXT NOT NULL DEFAULT 'answer'
    CHECK (decision_kind IN ('answer', 'defer', 'stop', 'result_reference'));
ALTER TABLE batch_answers ADD COLUMN result_reference TEXT NOT NULL DEFAULT '';
ALTER TABLE batch_question_routes ADD COLUMN assignee_kind TEXT NOT NULL DEFAULT 'session'
    CHECK (assignee_kind IN ('session', 'token', 'human'));
ALTER TABLE batch_question_routes ADD COLUMN assignee_id TEXT NOT NULL DEFAULT '';
ALTER TABLE batch_question_routes ADD COLUMN endpoint_kind TEXT NOT NULL DEFAULT 'parent_batch'
    CHECK (endpoint_kind IN ('parent_batch', 'root_agent', 'invoking_process'));
ALTER TABLE batch_question_routes ADD COLUMN endpoint_id TEXT NOT NULL DEFAULT '';
ALTER TABLE batch_question_routes ADD COLUMN reached_hops_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE batch_question_routes ADD COLUMN assigned_at INTEGER NOT NULL DEFAULT 0;
ALTER TABLE batch_question_routes ADD COLUMN grace_deadline INTEGER NOT NULL DEFAULT 0;
ALTER TABLE batch_question_routes ADD COLUMN time_floor INTEGER NOT NULL DEFAULT 0;
UPDATE batch_question_routes SET assignee_kind = principal_kind, assignee_id = principal_id,
    endpoint_id = principal_id,
    reached_hops_json = json_array(json_object('kind', principal_kind, 'id', principal_id,
      'endpoint_kind', 'parent_batch'));
CREATE INDEX idx_batch_question_routes_assignee
    ON batch_question_routes (assignee_kind, assignee_id, root_id, route_revision);
CREATE UNIQUE INDEX idx_batch_questions_recovery_decision
    ON batch_questions (recovery_decision_id) WHERE recovery_decision_id != '';

ALTER TABLE batch_effect_decisions ADD COLUMN route_revision INTEGER NOT NULL DEFAULT 0;
ALTER TABLE batch_effect_decisions ADD COLUMN assignee_kind TEXT NOT NULL DEFAULT ''
    CHECK (assignee_kind IN ('', 'session', 'token', 'human'));
ALTER TABLE batch_effect_decisions ADD COLUMN assignee_id TEXT NOT NULL DEFAULT '';
ALTER TABLE batch_effect_decisions ADD COLUMN endpoint_kind TEXT NOT NULL DEFAULT ''
    CHECK (endpoint_kind IN ('', 'parent_batch', 'root_agent', 'invoking_process'));
ALTER TABLE batch_effect_decisions ADD COLUMN reached_hops_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE batch_effect_decisions ADD COLUMN deadline INTEGER;
ALTER TABLE batch_effect_decisions ADD COLUMN resume_by INTEGER;
ALTER TABLE batch_effect_decisions ADD COLUMN time_floor INTEGER NOT NULL DEFAULT 0;
ALTER TABLE batch_effect_decisions ADD COLUMN disposition TEXT NOT NULL DEFAULT ''
    CHECK (disposition IN ('', 'defer', 'stop', 'result_reference'));
ALTER TABLE batch_effect_decisions ADD COLUMN result_reference TEXT NOT NULL DEFAULT '';
ALTER TABLE batch_effect_decisions ADD COLUMN disposition_reason TEXT NOT NULL DEFAULT '';
CREATE UNIQUE INDEX idx_batch_effect_decisions_recovery_per_intent
    ON batch_effect_decisions (root_id, node_id, logical_token, step_ordinal, operation_ordinal);

-- The routed receipts add one terminal-but-undeliverable outcome to the
-- existing ordered ledger. Preserve every old revision and uniqueness fence.
ALTER TABLE batch_resume_events RENAME TO batch_resume_events_before_route;
CREATE TABLE batch_resume_events (
    root_id TEXT NOT NULL REFERENCES batch_nodes (node_id) ON DELETE CASCADE,
    owner_session_id TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK (revision > 0),
    kind TEXT NOT NULL CHECK (kind IN ('question_published', 'answer_accepted', 'answer_consumed', 'question_expired', 'question_cancelled', 'answer_aborted', 'resume_unavailable', 'question_forwarded', 'question_stopped', 'question_timed_out')),
    question_ref TEXT NOT NULL DEFAULT '',
    dedupe_key TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (root_id, revision),
    UNIQUE (root_id, dedupe_key)
);
INSERT INTO batch_resume_events
    (root_id, owner_session_id, revision, kind, question_ref, dedupe_key, created_at)
SELECT root_id, owner_session_id, revision, kind, question_ref, dedupe_key, created_at
FROM batch_resume_events_before_route;
DROP TABLE batch_resume_events_before_route;
CREATE INDEX idx_batch_resume_events_root_time
    ON batch_resume_events (root_id, created_at);

-- +goose Down
DROP INDEX IF EXISTS idx_batch_questions_recovery_decision;
DROP INDEX IF EXISTS idx_batch_question_routes_assignee;
DROP INDEX IF EXISTS idx_batch_effect_decisions_recovery_per_intent;
ALTER TABLE batch_effect_decisions DROP COLUMN disposition_reason;
ALTER TABLE batch_effect_decisions DROP COLUMN result_reference;
ALTER TABLE batch_effect_decisions DROP COLUMN disposition;
ALTER TABLE batch_question_routes DROP COLUMN grace_deadline;
ALTER TABLE batch_question_routes DROP COLUMN assigned_at;
ALTER TABLE batch_question_routes DROP COLUMN reached_hops_json;
ALTER TABLE batch_question_routes DROP COLUMN endpoint_id;
ALTER TABLE batch_question_routes DROP COLUMN time_floor;
ALTER TABLE batch_question_routes DROP COLUMN endpoint_kind;
ALTER TABLE batch_question_routes DROP COLUMN assignee_id;
ALTER TABLE batch_question_routes DROP COLUMN assignee_kind;
ALTER TABLE batch_answers DROP COLUMN result_reference;
ALTER TABLE batch_answers DROP COLUMN decision_kind;
ALTER TABLE batch_questions DROP COLUMN endpoint_id;
ALTER TABLE batch_questions DROP COLUMN endpoint_kind;
ALTER TABLE batch_questions DROP COLUMN recovery_decision_id;
ALTER TABLE batch_questions DROP COLUMN time_floor;
ALTER TABLE batch_questions DROP COLUMN resume_by;
ALTER TABLE batch_questions DROP COLUMN hard_deadline;
ALTER TABLE batch_resume_events RENAME TO batch_resume_events_with_route;
CREATE TABLE batch_resume_events (
    root_id TEXT NOT NULL REFERENCES batch_nodes (node_id) ON DELETE CASCADE,
    owner_session_id TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK (revision > 0),
    kind TEXT NOT NULL CHECK (kind IN ('question_published', 'answer_accepted', 'answer_consumed', 'question_expired', 'question_cancelled', 'answer_aborted', 'resume_unavailable', 'question_forwarded', 'question_stopped', 'question_timed_out')),
    question_ref TEXT NOT NULL DEFAULT '',
    dedupe_key TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (root_id, revision),
    UNIQUE (root_id, dedupe_key)
);
INSERT INTO batch_resume_events
    (root_id, owner_session_id, revision, kind, question_ref, dedupe_key, created_at)
SELECT root_id, owner_session_id, revision, kind, question_ref, dedupe_key, created_at
FROM batch_resume_events_with_route WHERE kind != 'resume_unavailable';
DROP TABLE batch_resume_events_with_route;
CREATE INDEX idx_batch_resume_events_root_time
    ON batch_resume_events (root_id, created_at);
