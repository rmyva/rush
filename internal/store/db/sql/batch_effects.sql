-- name: InsertBatchEffectOperation :execrows
INSERT INTO batch_effect_operations (
    root_id, node_id, owner_session_id, logical_token, step_ordinal,
    operation_ordinal, plan_digest, input_digest, adapter_name,
    adapter_version, idempotency_key, state, created_at, updated_at
) VALUES (
    @root_id, @node_id, @owner_session_id, @logical_token, @step_ordinal,
    @operation_ordinal, @plan_digest, @input_digest, @adapter_name,
    @adapter_version, @idempotency_key, 'prepared', @created_at, @updated_at
) ON CONFLICT DO NOTHING;

-- name: GetBatchEffectOperation :one
SELECT * FROM batch_effect_operations
WHERE root_id = @root_id AND node_id = @node_id
  AND logical_token = @logical_token AND step_ordinal = @step_ordinal
  AND operation_ordinal = @operation_ordinal;

-- name: GetBatchEffectOperationResult :one
SELECT state, COALESCE(result_json, '') AS result_json FROM batch_effect_operations
WHERE root_id = @root_id AND node_id = @node_id
  AND logical_token = @logical_token AND step_ordinal = @step_ordinal
  AND operation_ordinal = @operation_ordinal;

-- name: DispatchBatchEffectOperation :execrows
UPDATE batch_effect_operations
SET state = 'dispatched', updated_at = @updated_at
WHERE root_id = @root_id AND node_id = @node_id
  AND logical_token = @logical_token AND step_ordinal = @step_ordinal
  AND operation_ordinal = @operation_ordinal
  AND state = 'prepared'
  AND adapter_name = @adapter_name AND adapter_version = @adapter_version
  AND input_digest = @input_digest AND idempotency_key = @idempotency_key
  AND owner_session_id = @owner_session_id AND plan_digest = @plan_digest;

-- name: RecordBatchEffectOperation :execrows
-- A result is accepted from dispatched, and from unknown ONLY after a durable
-- safe retry/reconciliation intent (retry_count > 0) was committed.
UPDATE batch_effect_operations
SET state = 'recorded', result_json = @result_json, updated_at = @updated_at
WHERE root_id = @root_id AND node_id = @node_id
  AND logical_token = @logical_token AND step_ordinal = @step_ordinal
  AND operation_ordinal = @operation_ordinal
  AND (state = 'dispatched' OR (state = 'unknown' AND retry_count > 0))
  AND adapter_name = @adapter_name AND adapter_version = @adapter_version
  AND input_digest = @input_digest AND idempotency_key = @idempotency_key
  AND owner_session_id = @owner_session_id AND plan_digest = @plan_digest;

-- name: ReconcileBatchEffectOperation :execrows
-- The trusted receiver-lookup result for an operation that may already have
-- run. It records the found bytes directly (dispatched or unknown) WITHOUT
-- consuming the replay retry budget; the caller must have obtained it from
-- the registered adapter's lookup for exactly this key and input digest.
UPDATE batch_effect_operations
SET state = 'recorded', result_json = @result_json, updated_at = @updated_at
WHERE root_id = @root_id AND node_id = @node_id
  AND logical_token = @logical_token AND step_ordinal = @step_ordinal
  AND operation_ordinal = @operation_ordinal
  AND state IN ('dispatched', 'unknown')
  AND adapter_name = @adapter_name AND adapter_version = @adapter_version
  AND input_digest = @input_digest AND idempotency_key = @idempotency_key
  AND owner_session_id = @owner_session_id AND plan_digest = @plan_digest;

-- name: RetryBatchEffectOperation :execrows
-- The ONE durable safe-adapter retry/reconciliation intent for an operation
-- that may already have run. Same key + digests, bounded by @max_retries.
UPDATE batch_effect_operations
SET state = 'dispatched', retry_count = retry_count + 1, updated_at = @updated_at
WHERE root_id = @root_id AND node_id = @node_id
  AND logical_token = @logical_token AND step_ordinal = @step_ordinal
  AND operation_ordinal = @operation_ordinal
  AND state IN ('dispatched', 'unknown')
  AND retry_count < @max_retries
  AND adapter_name = @adapter_name AND adapter_version = @adapter_version
  AND input_digest = @input_digest AND idempotency_key = @idempotency_key
  AND owner_session_id = @owner_session_id AND plan_digest = @plan_digest;

-- name: MarkBatchEffectOperationUnknown :execrows
UPDATE batch_effect_operations
SET state = 'unknown', updated_at = @updated_at
WHERE root_id = @root_id AND node_id = @node_id
  AND logical_token = @logical_token AND step_ordinal = @step_ordinal
  AND operation_ordinal = @operation_ordinal
  AND state = 'dispatched'
  AND adapter_name = @adapter_name AND adapter_version = @adapter_version
  AND input_digest = @input_digest AND idempotency_key = @idempotency_key
  AND owner_session_id = @owner_session_id AND plan_digest = @plan_digest;

-- name: InsertBatchEffectDecision :execrows
INSERT INTO batch_effect_decisions (
    root_id, node_id, logical_token, step_ordinal, operation_ordinal,
    decision_id, decision_kind, adapter_name, adapter_version, created_at
) VALUES (
    @root_id, @node_id, @logical_token, @step_ordinal, @operation_ordinal,
    @decision_id, 'effect_unknown', @adapter_name, @adapter_version, @created_at
) ON CONFLICT DO NOTHING;

-- name: GetBatchEffectDecision :one
SELECT * FROM batch_effect_decisions
WHERE root_id = @root_id AND node_id = @node_id
  AND logical_token = @logical_token AND step_ordinal = @step_ordinal
  AND operation_ordinal = @operation_ordinal;

-- name: GetBatchEffectDecisionByID :one
SELECT * FROM batch_effect_decisions WHERE decision_id = @decision_id;

-- name: UpdateBatchEffectDecisionRoute :execrows
UPDATE batch_effect_decisions SET route_revision = @route_revision,
    assignee_kind = @assignee_kind, assignee_id = @assignee_id,
    endpoint_kind = @endpoint_kind, reached_hops_json = @reached_hops_json,
    deadline = @deadline, time_floor = @time_floor
WHERE decision_id = @decision_id AND route_revision = @expected_revision;

-- name: DecideBatchEffectDisposition :execrows
UPDATE batch_effect_decisions SET disposition = @disposition,
    result_reference = @result_reference, route_revision = @route_revision,
    time_floor = @time_floor
WHERE decision_id = @decision_id AND route_revision = @expected_revision
  AND disposition = '';

-- name: ForwardBatchEffectDecision :execrows
UPDATE batch_effect_decisions SET route_revision = @route_revision,
    assignee_kind = @assignee_kind, assignee_id = @assignee_id,
    endpoint_kind = @endpoint_kind, reached_hops_json = @reached_hops_json,
    time_floor = @time_floor
WHERE decision_id = @decision_id AND route_revision = @expected_revision
  AND disposition = '';

-- name: InsertBatchEffectStep :execrows
INSERT INTO batch_effect_steps (
    root_id, node_id, owner_session_id, logical_token, step_ordinal,
    plan_digest, budget, created_at, updated_at
) VALUES (
    @root_id, @node_id, @owner_session_id, @logical_token, @step_ordinal,
    @plan_digest, @budget, @created_at, @updated_at
) ON CONFLICT DO NOTHING;

-- name: GetBatchEffectStep :one
SELECT * FROM batch_effect_steps
WHERE root_id = @root_id AND node_id = @node_id
  AND logical_token = @logical_token AND step_ordinal = @step_ordinal;

-- name: InsertBatchDelegationJoin :execrows
INSERT INTO batch_delegation_joins (
    owner_session_id, assistant_message_id, tool_call_id, root_id, node_id,
    logical_token, call_position, child_session_id, child_root_id,
    history_cursor, created_at
) VALUES (
    @owner_session_id, @assistant_message_id, @tool_call_id, @root_id, @node_id,
    @logical_token, @call_position, @child_session_id, @child_root_id,
    @history_cursor, @created_at
) ON CONFLICT DO NOTHING;

-- name: GetBatchDelegationJoin :one
SELECT * FROM batch_delegation_joins
WHERE owner_session_id = @owner_session_id
  AND assistant_message_id = @assistant_message_id
  AND tool_call_id = @tool_call_id
  AND call_position = @call_position;

-- name: DeliverBatchDelegationJoin :execrows
UPDATE batch_delegation_joins
SET delivery_receipt_message_id = @delivery_receipt_message_id,
    delivery_revision = @delivery_revision,
    receipt_assistant_message_id = @receipt_assistant_message_id,
    receipt_tool_call_id = @receipt_tool_call_id,
    receipt_call_position = @receipt_call_position
WHERE owner_session_id = @owner_session_id
  AND assistant_message_id = @assistant_message_id
  AND tool_call_id = @tool_call_id
  AND call_position = @call_position
  AND delivery_receipt_message_id IS NULL
  AND @receipt_assistant_message_id = assistant_message_id
  AND @receipt_tool_call_id = tool_call_id
  AND @receipt_call_position = call_position;
