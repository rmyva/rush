-- name: BatchRecoveryRoots :many
-- Include terminal ancestors with live descendants and terminal unannounced
-- leaks. ADOPT-D: only a FOREIGN-host active adoption (claimed/imported,
-- claim_host_id <> the root's own host) is fenced out at DISCOVERY; a
-- same-host claim stays a candidate because recovery releases it. The
-- authoritative atomic fence is BatchRecoveryElect's NOT EXISTS predicate.
SELECT r.* FROM batch_nodes r
WHERE r.node_id = r.root_id
  AND NOT EXISTS (SELECT 1 FROM batch_adoptions a WHERE a.root_id = r.root_id
    AND a.state IN ('claimed', 'imported') AND a.claim_host_id <> r.host_id)
  AND ((r.announced = 0 AND r.origin_cli = 0) OR EXISTS (
    SELECT 1 FROM batch_nodes n WHERE n.root_id = r.root_id
      AND n.state IN ('pending', 'starting', 'running', 'cancelling'))
    OR EXISTS (SELECT 1 FROM batch_control_requests c WHERE c.root_id = r.root_id AND c.status = 'pending'))
ORDER BY r.host_id, r.root_id;

-- name: BatchRecoveryElect :one
-- Obtain the writer BEFORE snapshot reads; independent stores serialize here.
-- ADOPT-D: the elect itself is the atomic adoption fence: an ACTIVE
-- (claimed/imported) adoption whose claim_host_id differs from the
-- recovering @host turns the elect into sql.ErrNoRows -- nothing is written.
-- A same-host active claim passes and is released by
-- BatchRecoveryReleaseAdoption in the same transaction.
UPDATE batch_nodes SET root_sequence = root_sequence
WHERE node_id = @root_id AND root_id = @root_id
  AND owner_session_id = @owner AND host_id = @host
  AND NOT EXISTS (SELECT 1 FROM batch_adoptions a WHERE a.root_id = batch_nodes.root_id
    AND a.state IN ('claimed', 'imported') AND a.claim_host_id <> batch_nodes.host_id)
RETURNING *;

-- name: BatchRecoveryReleaseAdoption :execrows
-- ADOPT-D: release the actively claimed/imported adoption of the recovered
-- root INSIDE the same writer-election transaction as every legacy recovery
-- write (including the no-live early-return branch): epoch stays unchanged
-- (a reclaim must observe exactly this epoch), updated_at is the
-- caller-supplied commit timestamp, never SQL now(). The claim host must
-- match the recovering host exactly; a foreign claim is never released here.
UPDATE batch_adoptions SET state = 'released', updated_at = @updated_at
WHERE root_id = @root_id AND claim_host_id = @claim_host
  AND state IN ('claimed', 'imported');

-- name: BatchRecoveryInterrupt :execrows
-- Preserve latched causes, terminal outcomes and all existing outbox columns.
UPDATE batch_nodes SET state = 'interrupted', outcome_state = 'interrupted',
  outcome_code = 'host_lost', outcome_summary = 'Host lost; execution was not resumed',
  control_pending = 0, control_state = CASE WHEN control_pending = 1 THEN 'failed' ELSE control_state END,
  control_error = CASE WHEN control_pending = 1 THEN 'host_lost' ELSE control_error END,
  projection_sequence = @sequence, updated_at = @now
WHERE root_id = @root_id AND owner_session_id = @owner AND host_id = @host
  AND state IN ('pending', 'starting', 'running', 'cancelling');

-- name: BatchRecoveryNotice :execrows
-- No descendant cascade and no replacement of a preselected root notice.
UPDATE batch_nodes SET notice_selected = 1, notice_kind = 'root',
  notice_state = state, notice_cause = cause, notice_sequence = @sequence,
  notice_ordinal = 0, notice_interrupted = (
    SELECT count(*) FROM batch_nodes n WHERE n.root_id = @root_id AND n.state = 'interrupted'),
  delivery = 'pending', wake = 0, updated_at = @now
WHERE batch_nodes.node_id = @root_id AND batch_nodes.root_id = @root_id
  AND batch_nodes.owner_session_id = @owner AND batch_nodes.host_id = @host AND batch_nodes.announced = 1
  AND batch_nodes.notice_selected = 0;

-- name: BatchRecoveryCloseControls :execrows
UPDATE batch_control_requests SET status = 'answered',
  answer_code = CASE WHEN EXISTS (SELECT 1 FROM batch_nodes n
    WHERE n.node_id = batch_control_requests.node_id AND n.outcome_code = 'host_lost')
    THEN 'host_lost' ELSE 'stale' END,
  answer_sequence = @sequence, answered_at = @now
WHERE batch_control_requests.root_id = @root_id AND batch_control_requests.owner_session_id = @owner AND batch_control_requests.host_id = @host
  AND batch_control_requests.status = 'pending';

-- name: BatchRetentionRoots :many
-- Count and purge both consume this exact whole-root predicate. A non-empty
-- only_root_id re-evaluates it for ONE root (the purge re-check under the writer).
SELECT r.* FROM batch_nodes r
WHERE r.node_id = r.root_id AND r.updated_at < @cutoff
  AND (@only_root_id = '' OR r.root_id = @only_root_id)
  AND NOT EXISTS (SELECT 1 FROM batch_control_requests c WHERE c.root_id = r.root_id AND c.status = 'pending')
  -- Resume-debt guard: an unresolved ask ('waiting_for_answer'/'answered')
  -- OR an answer row with no consume receipt yet (consumed_message_id IS
  -- NULL, phase-independent: an aborted question's unconsumed answer is
  -- still debt) keeps the root out of retention (RECEIPTS phase fence).
  AND NOT EXISTS (SELECT 1 FROM batch_questions q WHERE q.root_id = r.root_id
    AND (q.phase IN ('waiting_for_answer', 'answered')
      OR EXISTS (SELECT 1 FROM batch_answers a
        WHERE a.root_id = q.root_id AND a.node_id = q.node_id
          AND a.logical_token = q.logical_token AND a.question_seq = q.question_seq
          AND a.consumed_message_id IS NULL)))
  AND NOT EXISTS (SELECT 1 FROM batch_nodes n WHERE n.root_id = r.root_id
    AND (n.updated_at >= ?1 OR n.state IN ('pending', 'starting', 'running', 'cancelling')
      -- Debt of an unannounced CLI root is inert (every reader requires
      -- announced = 1; only the live CLI settles it), so once the root is old
      -- enough it must not keep the row alive.
      OR (NOT (r.origin_cli = 1 AND r.announced = 0) AND n.notice_selected = 1 AND (n.delivery = 'pending'
        OR (n.delivery != 'void' AND n.wake = 1 AND n.reacted = 0)))))
  AND NOT EXISTS (SELECT 1 FROM batch_nodes delegation
    JOIN batch_nodes child ON child.owner_session_id = delegation.child_session_id
    WHERE delegation.root_id = r.root_id
      AND (child.state IN ('pending', 'starting', 'running', 'cancelling')
        OR (child.notice_selected = 1 AND (child.delivery = 'pending'
          OR (child.delivery != 'void' AND child.wake = 1 AND child.reacted = 0)))))
  AND NOT EXISTS (SELECT 1 FROM batch_nodes delegation
    JOIN session_notices child ON child.owner = delegation.child_session_id
    WHERE delegation.root_id = r.root_id AND child.delivery != 'void'
      AND (child.delivery = 'pending' OR (child.wake = 1 AND child.reacted = 0)))
  -- ADOPT/JOIN/EFFECT retention fence: a root is NOT a retention candidate
  -- while ANY of these holds:
  -- (a) an adoption still active (claimed/imported): the adopter owns the
  --     root's lifecycle until it releases it;
  -- (b) a delegation join with no delivery receipt yet (join/effect debt,
  --     RECEIPTS phase fence);
  -- (c) an effect operation not settled to 'recorded' (prepared, dispatched
  --     or unknown): a durable external effect may still be in flight.
  -- Every term is a correlated EXISTS driven by the root's own keys, so the
  -- planner uses the adoption primary key, the join primary key (owner,
  -- root) and idx_batch_effect_operations_owner.
  AND NOT EXISTS (SELECT 1 FROM batch_adoptions a WHERE a.root_id = r.root_id
    AND a.state IN ('claimed', 'imported'))
  AND NOT EXISTS (SELECT 1 FROM batch_delegation_joins j
    WHERE j.owner_session_id = r.owner_session_id AND j.root_id = r.root_id
      AND j.delivery_receipt_message_id IS NULL)
  AND NOT EXISTS (SELECT 1 FROM batch_nodes n
    JOIN batch_effect_operations e ON e.node_id = n.node_id
    WHERE n.root_id = r.root_id AND e.owner_session_id = r.owner_session_id
      AND e.state IN ('prepared', 'dispatched', 'unknown'))
ORDER BY r.root_id;

-- name: BatchRetentionWriter :exec
-- Acquire write ownership before evaluating retention; no history is deleted.
UPDATE batch_nodes SET root_sequence = root_sequence WHERE 0;

-- name: BatchRecoveryAdoptionFence :one
-- ADOPT-D: the root's adoption state, read INSIDE the per-root writer-election
-- transaction AFTER BatchRecoveryElect. The elect already refuses a FOREIGN
-- active claim (sql.ErrNoRows, nothing written); this read tells
-- batchRecoverRoot whether a SAME-HOST active claim (claimed/imported: the
-- claimant itself died) must be released in this transaction. A released
-- row or no row (sql.ErrNoRows) keeps legacy recovery unchanged.
SELECT state FROM batch_adoptions WHERE root_id = ?1;
