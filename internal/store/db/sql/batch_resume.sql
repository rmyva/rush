-- name: UpsertBatchResumeAttempt :exec
INSERT INTO batch_resume_attempts (
    root_id, node_id, owner_session_id, logical_token, attempt_ordinal,
    bound_child_session_id, hard_deadline_unix, last_question_seq, created_at
) VALUES (
    @root_id, @node_id, @owner_session_id, @logical_token, @attempt_ordinal,
    @bound_child_session_id, @hard_deadline_unix, @last_question_seq, @created_at
) ON CONFLICT DO NOTHING;

-- name: GetBatchResumeAttempt :one
SELECT * FROM batch_resume_attempts
WHERE root_id = @root_id AND node_id = @node_id AND logical_token = @logical_token;

-- name: GetBatchQuestionByCall :one
SELECT * FROM batch_questions
WHERE child_session_id = @child_session_id AND assistant_message_id = @assistant_message_id
  AND tool_call_id = @tool_call_id;

-- name: GetBatchQuestion :one
SELECT * FROM batch_questions
WHERE root_id = @root_id AND node_id = @node_id
  AND logical_token = @logical_token AND question_seq = @question_seq;

-- name: GetOpenBatchQuestionForNode :one
SELECT * FROM batch_questions
WHERE node_id = @node_id AND phase IN ('waiting_for_answer', 'answered')
LIMIT 1;

-- name: InsertBatchQuestion :one
INSERT INTO batch_questions (
    root_id, node_id, owner_session_id, logical_token, question_seq,
    child_session_id, parent_key, assistant_message_id, tool_call_id, call_position,
    question_text, options_json, export_id, route_revision, phase,
    disposition_reason, created_at, expires_at, hard_deadline, resume_by, time_floor,
    recovery_decision_id, endpoint_kind, endpoint_id
) VALUES (
    @root_id, @node_id, @owner_session_id, @logical_token, @question_seq,
    @child_session_id, @parent_key, @assistant_message_id, @tool_call_id, @call_position,
    @question_text, @options_json, @export_id, @route_revision, @phase,
    @disposition_reason, @created_at, @expires_at, @hard_deadline, @resume_by, @time_floor,
    @recovery_decision_id, @endpoint_kind, @endpoint_id
) RETURNING *;

-- name: InsertBatchQuestionRoute :execrows
INSERT INTO batch_question_routes (
    root_id, node_id, logical_token, question_seq, route_revision,
    principal_kind, principal_id, route_reason, assignee_kind, assignee_id,
    endpoint_kind, endpoint_id, reached_hops_json, assigned_at, grace_deadline, time_floor
) VALUES (
    @root_id, @node_id, @logical_token, @question_seq, @route_revision,
    @principal_kind, @principal_id, @route_reason, @assignee_kind, @assignee_id,
    @endpoint_kind, @endpoint_id, @reached_hops_json, @assigned_at, @grace_deadline, @time_floor
);

-- name: GetBatchQuestionRoute :one
SELECT * FROM batch_question_routes
WHERE root_id = @root_id AND node_id = @node_id
  AND logical_token = @logical_token AND question_seq = @question_seq
  AND route_revision = @route_revision;

-- name: UpdateBatchQuestionRoute :execrows
UPDATE batch_question_routes SET principal_kind = @principal_kind,
    principal_id = @principal_id, route_reason = @route_reason,
    assignee_kind = @assignee_kind, assignee_id = @assignee_id,
    endpoint_kind = @endpoint_kind, endpoint_id = @endpoint_id,
    reached_hops_json = @reached_hops_json, assigned_at = @assigned_at,
    grace_deadline = @grace_deadline, time_floor = @time_floor
WHERE root_id = @root_id AND node_id = @node_id
  AND logical_token = @logical_token AND question_seq = @question_seq
  AND route_revision = @route_revision;

-- name: ListBatchQuestionRoutes :many
SELECT * FROM batch_question_routes WHERE root_id = @root_id AND node_id = @node_id
  AND logical_token = @logical_token AND question_seq = @question_seq
ORDER BY route_revision;

-- name: HasConsumeStopFence :one
WITH RECURSIVE ancestors(node_id, parent_id) AS (
    SELECT n.node_id, n.parent_id FROM batch_nodes n
    WHERE n.root_id = @root_id AND n.node_id = @node_id AND n.owner_session_id = @owner_session_id
    UNION
    SELECT p.node_id, p.parent_id FROM batch_nodes p
    JOIN ancestors a ON a.parent_id = p.node_id
    WHERE p.root_id = @root_id AND p.owner_session_id = @owner_session_id
)
SELECT EXISTS (
    SELECT 1 FROM batch_control_requests c
    WHERE c.root_id = @root_id AND c.owner_session_id = @owner_session_id
      AND c.node_id IN (SELECT node_id FROM ancestors)
      AND (c.status = 'pending' OR (c.status = 'answered' AND c.answer_code = 'stopped'))
);

-- name: HasPendingBatchStop :one
WITH RECURSIVE ancestors(node_id, parent_id) AS (
    SELECT n.node_id, n.parent_id FROM batch_nodes n
    WHERE n.root_id = @root_id AND n.node_id = @node_id AND n.owner_session_id = @owner_session_id
    UNION ALL
    SELECT p.node_id, p.parent_id FROM batch_nodes p
    JOIN ancestors a ON a.parent_id = p.node_id
    WHERE p.root_id = @root_id AND p.owner_session_id = @owner_session_id
)
SELECT EXISTS (
    SELECT 1 FROM batch_control_requests c
    WHERE c.root_id = @root_id AND c.owner_session_id = @owner_session_id
      AND c.status = 'pending' AND c.node_id IN (SELECT node_id FROM ancestors)
      AND (@host_id = '' OR c.host_id = @host_id)
);

-- name: UpdateBatchQuestionRevision :execrows
UPDATE batch_questions SET route_revision = @route_revision, time_floor = @time_floor,
    resume_by = @resume_by
WHERE root_id = @root_id AND node_id = @node_id AND logical_token = @logical_token
  AND question_seq = @question_seq AND route_revision = @expected_revision;

-- name: SetBatchQuestionPhase :exec
UPDATE batch_questions SET phase = @phase, disposition_reason = @disposition_reason,
    time_floor = @time_floor, resume_by = @resume_by
WHERE root_id = @root_id AND node_id = @node_id
  AND logical_token = @logical_token AND question_seq = @question_seq;

-- name: TransitionBatchQuestion :execrows
UPDATE batch_questions SET phase = @phase, disposition_reason = @disposition_reason,
    time_floor = @time_floor, resume_by = @resume_by
WHERE root_id = @root_id AND node_id = @node_id AND logical_token = @logical_token
  AND question_seq = @question_seq AND phase = @expected_phase
  AND route_revision = @route_revision AND @route_revision > 0;

-- name: BumpBatchResumeAttemptQuestionSeq :exec
UPDATE batch_resume_attempts SET last_question_seq = @last_question_seq
WHERE root_id = @root_id AND node_id = @node_id AND logical_token = @logical_token;

-- name: InsertBatchAnswer :one
INSERT INTO batch_answers (
    root_id, node_id, logical_token, question_seq, answer_text, text_sha256,
    actor_session_id, actor_kind, accepted_revision, accepted_at,
    consumed_message_id, consumed_revision, decision_kind, result_reference
) VALUES (
    @root_id, @node_id, @logical_token, @question_seq, @answer_text, @text_sha256,
    @actor_session_id, @actor_kind, @accepted_revision, @accepted_at,
    @consumed_message_id, @consumed_revision, @decision_kind, @result_reference
) RETURNING *;

-- name: GetBatchAnswer :one
SELECT root_id, node_id, logical_token, question_seq, answer_text, text_sha256,
    actor_session_id, actor_kind, accepted_revision, accepted_at, consumed_message_id,
    consumed_revision, decision_kind, result_reference FROM batch_answers
WHERE root_id = @root_id AND node_id = @node_id
  AND logical_token = @logical_token AND question_seq = @question_seq;

-- name: ConsumeBatchAnswer :execrows
UPDATE batch_answers SET consumed_message_id = @consumed_message_id, consumed_revision = @consumed_revision
WHERE root_id = @root_id AND node_id = @node_id AND logical_token = @logical_token
  AND question_seq = @question_seq AND consumed_message_id IS NULL;

-- name: InsertBatchResumeEvent :execrows
-- ON CONFLICT (root_id, dedupe_key) DO NOTHING makes a repeated work item a
-- no-op; the caller MUST inspect the affected-row count and, on zero rows,
-- compare the already-recorded event: identical kind+question_ref is
-- idempotent, anything else is a hard conflict (no silent loss).
INSERT INTO batch_resume_events (
    root_id, owner_session_id, revision, kind, question_ref, dedupe_key, created_at
) VALUES (
    @root_id, @owner_session_id, @revision, @kind, @question_ref, @dedupe_key, @created_at
) ON CONFLICT (root_id, dedupe_key) DO NOTHING;

-- name: GetBatchResumeEventByKey :one
SELECT * FROM batch_resume_events
WHERE root_id = @root_id AND dedupe_key = @dedupe_key;

-- name: NextBatchResumeEventRevision :one
SELECT CAST(COALESCE(MAX(revision), 0) AS INTEGER) AS next_revision FROM batch_resume_events WHERE root_id = @root_id;

-- name: ListBatchResumeEvents :many
SELECT * FROM batch_resume_events WHERE root_id = @root_id ORDER BY revision;

-- name: GetBatchResumeRootState :one
-- Retention gate: the root's lifecycle state (node_id = root_id row).
SELECT state FROM batch_nodes
WHERE root_id = @root_id AND node_id = root_id;

-- name: CountBatchQuestionsWithDebt :one
-- Active debt for a whole root: an unresolved ask ('waiting_for_answer' or
-- 'answered') OR an answer row with no consume receipt yet
-- (consumed_message_id IS NULL). The answer side is deliberately
-- phase-independent: an unconsumed answer stays debt even after its
-- question's phase moves to 'aborted'/'cancelled'/'expired'.
SELECT count(*) FROM batch_questions q
WHERE q.root_id = @root_id
  AND (q.phase IN ('waiting_for_answer', 'answered')
    OR EXISTS (SELECT 1 FROM batch_answers a
      WHERE a.root_id = q.root_id AND a.node_id = q.node_id
        AND a.logical_token = q.logical_token AND a.question_seq = q.question_seq
        AND a.consumed_message_id IS NULL));

-- name: CountOpenBatchQuestionsForOwner :one
SELECT count(*) FROM batch_questions q
JOIN batch_question_routes r ON r.root_id=q.root_id AND r.node_id=q.node_id
  AND r.logical_token=q.logical_token AND r.question_seq=q.question_seq
  AND r.route_revision=q.route_revision
WHERE ((r.assignee_kind='session' AND r.assignee_id=@owner_session_id)
    OR q.owner_session_id=@owner_session_id)
  AND q.phase='waiting_for_answer';

-- name: GetBatchStopRoot :one
-- Transactional stop of a parked root (PORT-D1): the root row re-read for
-- EXACTLY the owner inside the stop transaction. Missing root and foreign
-- owner are the same absence to the caller.
SELECT node_id, host_id, runner_id, root_sequence, state FROM batch_nodes
WHERE root_id = @root_id AND batch_nodes.node_id = batch_nodes.root_id
  AND owner_session_id = @owner_session_id;

-- name: CountBatchStopUnparkedLeaves :one
-- Containment proof: live task leaves of the stop subtree whose ONE latest
-- park image (the engine's order: projection_sequence DESC, rowid DESC) is
-- not quiesced=1 and charged=0, or that have none. A never-started leaf
-- (resume.ClassifyLeaf) has nothing to contain and is not counted. Any other
-- such leaf means the subtree is not parked on confirmed questions and the
-- stop refuses.
WITH RECURSIVE stop_subtree(node_id) AS (
    SELECT n2.node_id FROM batch_nodes n2
    WHERE n2.root_id = @root_id AND n2.node_id = @node_id
      AND n2.owner_session_id = @owner_session_id
    UNION ALL
    SELECT c.node_id FROM batch_nodes c
    JOIN stop_subtree s ON c.parent_id = s.node_id
    WHERE c.root_id = @root_id AND c.owner_session_id = @owner_session_id
)
SELECT count(*) FROM batch_nodes n
WHERE n.root_id = @root_id AND n.owner_session_id = @owner_session_id
  AND n.kind = 'task'
  AND n.state IN ('pending', 'starting', 'running', 'cancelling')
  AND n.node_id IN (SELECT node_id FROM stop_subtree)
  AND NOT EXISTS (
    SELECT 1 FROM batch_nodes gc
    WHERE gc.root_id = n.root_id AND gc.parent_id = n.node_id
  )
  AND NOT (n.state = 'pending' AND n.attempts = 0 AND n.token = 0
    AND COALESCE(n.child_session_id, '') = '')
  AND COALESCE((
    SELECT CASE WHEN pi.quiesced = 1 AND pi.charged = 0 THEN 1 ELSE 0 END
    FROM batch_park_images pi
    WHERE pi.root_id = n.root_id AND pi.node_id = n.node_id
      AND pi.owner_session_id = n.owner_session_id
    ORDER BY pi.projection_sequence DESC, pi.rowid DESC LIMIT 1
  ), 0) = 0;

-- name: ListBatchStopSubtreeQuestions :many
-- Open questions (waiting or answered) of the stop subtree, target node
-- included, fenced on root and owner.
WITH RECURSIVE stop_subtree(node_id) AS (
    SELECT n3.node_id FROM batch_nodes n3
    WHERE n3.root_id = @root_id AND n3.node_id = @node_id
      AND n3.owner_session_id = @owner_session_id
    UNION ALL
    SELECT c.node_id FROM batch_nodes c
    JOIN stop_subtree s ON c.parent_id = s.node_id
    WHERE c.root_id = @root_id AND c.owner_session_id = @owner_session_id
)
SELECT q.* FROM batch_questions q
WHERE q.root_id = @root_id AND q.owner_session_id = @owner_session_id
  AND q.node_id IN (SELECT node_id FROM stop_subtree)
  AND q.phase IN ('waiting_for_answer', 'answered')
ORDER BY q.node_id, q.logical_token, q.question_seq;

-- name: ListBatchStopSubtreeNodes :many
-- The node ids of the TARGET'S SUBTREE (target node included), fenced on
-- root and owner.
WITH RECURSIVE stop_subtree(node_id) AS (
    SELECT t.node_id FROM batch_nodes t
    WHERE t.root_id = @root_id AND t.node_id = @node_id
      AND t.owner_session_id = @owner_session_id
    UNION ALL
    SELECT c.node_id FROM batch_nodes c
    JOIN stop_subtree s ON c.parent_id = s.node_id
    WHERE c.root_id = @root_id AND c.owner_session_id = @owner_session_id
)
SELECT node_id FROM stop_subtree;

-- name: UpdateBatchStopIntent :execrows
-- Stop intent on ONE live node of the target's subtree (the caller walks
-- ListBatchStopSubtreeNodes inside the same transaction; sqlc's SQLite
-- analyzer rejects a recursive CTE attached to an UPDATE, so scoping by
-- subtree is done by the caller's id list): cause='stop' unless a cause is
-- already recorded; task leaves (no children) additionally arm the control
-- pair, batch nodes never do.
UPDATE batch_nodes SET
    cause = CASE WHEN cause = '' THEN 'stop' ELSE cause END,
    control_pending = CASE WHEN kind = 'task' AND NOT EXISTS (
        SELECT 1 FROM batch_nodes gc
        WHERE gc.root_id = batch_nodes.root_id
          AND gc.parent_id = batch_nodes.node_id
      ) THEN 1 ELSE control_pending END,
    control_state = CASE WHEN kind = 'task' AND NOT EXISTS (
        SELECT 1 FROM batch_nodes gc
        WHERE gc.root_id = batch_nodes.root_id
          AND gc.parent_id = batch_nodes.node_id
      ) THEN 'pending' ELSE control_state END
WHERE root_id = @root_id AND owner_session_id = @owner_session_id
  AND node_id = @node_id
  AND state IN ('pending', 'starting', 'running', 'cancelling');

-- name: CountBatchQuestionsForRoot :one
SELECT count(*) FROM batch_questions WHERE root_id = @root_id;

-- name: DeleteBatchResumeAttempts :exec
DELETE FROM batch_resume_attempts WHERE root_id = @root_id;

-- name: DeleteBatchResumeEvents :exec
DELETE FROM batch_resume_events WHERE root_id = @root_id;

-- name: BatchResumeRootInsert :exec
INSERT INTO batch_resume_roots (root_id, mode, spec_hash, created_at)
VALUES (@root_id, @mode, @spec_hash, @created_at)
ON CONFLICT (root_id) DO NOTHING;

-- name: BatchResumeRootByRootID :one
SELECT * FROM batch_resume_roots WHERE root_id = @root_id;

-- name: BatchLocalQuestionProfileInsert :exec
INSERT INTO batch_local_question_profiles (root_id, profile_version, endpoint_kind, principal_kind, principal_id, scope_key, created_at)
VALUES (@root_id, @profile_version, @endpoint_kind, @principal_kind, @principal_id, @scope_key, @created_at)
ON CONFLICT (root_id) DO NOTHING;

-- name: BatchLocalQuestionProfileByRootID :one
SELECT * FROM batch_local_question_profiles WHERE root_id = @root_id;

-- name: BatchLocalQuestionProfileDelete :exec
DELETE FROM batch_local_question_profiles WHERE root_id = @root_id;
