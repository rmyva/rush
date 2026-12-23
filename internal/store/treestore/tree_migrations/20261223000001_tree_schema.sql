-- +goose Up
-- Every tree-scoped table of the shared store; TestTreeSchemaMatchesSharedStore
-- holds the two equal. No rows move here before R3-2.
-- +goose StatementBegin
CREATE TABLE sessions (
    id TEXT PRIMARY KEY,
    parent_session_id TEXT,
    title TEXT NOT NULL,
    message_count INTEGER NOT NULL DEFAULT 0 CHECK (message_count >= 0),
    prompt_tokens INTEGER NOT NULL DEFAULT 0 CHECK (prompt_tokens >= 0),
    completion_tokens INTEGER NOT NULL DEFAULT 0 CHECK (completion_tokens >= 0),
    cost REAL NOT NULL DEFAULT 0.0 CHECK (cost >= 0.0),
    updated_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    summary_message_id TEXT,
    todos TEXT,
    smart_model_provider TEXT,
    smart_model_id TEXT,
    fast_model_provider TEXT,
    fast_model_id TEXT,
    system_prompt TEXT NOT NULL DEFAULT '',
    yolo_enabled INTEGER DEFAULT 0 NOT NULL,
    smart_model_reasoning_effort TEXT DEFAULT 'medium',
    fast_model_reasoning_effort TEXT DEFAULT 'medium',
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    ended_reason TEXT NOT NULL DEFAULT '',
    budget_max_cost REAL NOT NULL DEFAULT 0,
    budget_max_tokens INTEGER NOT NULL DEFAULT 0,
    budget_timeout_sec INTEGER NOT NULL DEFAULT 0,
    deleted_todos TEXT NOT NULL DEFAULT '[]',
    parent_cost_accounted REAL NOT NULL DEFAULT 0,
    worker_model_provider TEXT,
    worker_model_id TEXT,
    worker_model_reasoning_effort TEXT,
    reviewer_model_provider TEXT,
    reviewer_model_id TEXT,
    reviewer_model_reasoning_effort TEXT,
    origin TEXT DEFAULT '' NOT NULL,
    cost_self REAL NOT NULL DEFAULT 0,
    cost_base REAL NOT NULL DEFAULT 0,
    cost_parent_id TEXT NOT NULL DEFAULT '',
    workspace_root TEXT NOT NULL DEFAULT '',
    git_branch TEXT NOT NULL DEFAULT ''
);
CREATE TABLE files (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    path TEXT NOT NULL,
    content TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    FOREIGN KEY (session_id) REFERENCES sessions (id) ON DELETE CASCADE,
    UNIQUE (path, session_id, version)
);
CREATE TABLE messages (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    role TEXT NOT NULL,
    parts TEXT NOT NULL DEFAULT '[]',
    model TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    finished_at INTEGER,
    provider TEXT,
    is_summary_message INTEGER DEFAULT 0 NOT NULL,
    pinned INTEGER DEFAULT 0 NOT NULL,
    hidden INTEGER DEFAULT 0 NOT NULL,
    reasoning_effort TEXT DEFAULT 'medium',
    auto_resumed INTEGER DEFAULT 0 NOT NULL,
    background_job_notice INTEGER DEFAULT 0 NOT NULL,
    input_tokens INTEGER,
    output_tokens INTEGER,
    reasoning_tokens INTEGER,
    cache_creation_tokens INTEGER,
    cache_read_tokens INTEGER,
    total_tokens INTEGER,
    cost_usd REAL,
    usage_provider TEXT,
    usage_model TEXT,
    cache_support TEXT,
    usage_estimated INTEGER,
    checkpoint_generation INTEGER NOT NULL DEFAULT 0,
    origin TEXT DEFAULT '' NOT NULL,
    notice_kind TEXT NOT NULL DEFAULT '',
    FOREIGN KEY (session_id) REFERENCES sessions (id) ON DELETE CASCADE
);
CREATE TABLE read_files (
    session_id TEXT NOT NULL CHECK (session_id != ''),
    path TEXT NOT NULL CHECK (path != ''),
    read_at INTEGER NOT NULL,
    FOREIGN KEY (session_id) REFERENCES sessions (id) ON DELETE CASCADE,
    PRIMARY KEY (path, session_id)
);
CREATE TABLE pending_injects (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions (id) ON DELETE CASCADE,
    message_id TEXT NOT NULL REFERENCES messages (id) ON DELETE CASCADE,
    content TEXT NOT NULL,
    interrupt INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL
);
CREATE TABLE session_run_queue (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions (id) ON DELETE CASCADE,
    call_data TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending','leased','acked')),
    leased_by TEXT, leased_at INTEGER, lease_expires_at INTEGER,
    attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT,
    terminal_failure INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
);
CREATE TABLE orphan_call_outbox (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions (id) ON DELETE CASCADE,
    call_data TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending','processing','done','failed')),
    attempts INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL DEFAULT 5,
    last_error TEXT, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
);
CREATE TABLE session_drivers (
    session_id TEXT PRIMARY KEY REFERENCES sessions(id) ON DELETE CASCADE,
    host_id TEXT NOT NULL,
    pid INTEGER NOT NULL,
    claimed_at INTEGER NOT NULL
);
CREATE TABLE session_notices (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    owner TEXT NOT NULL REFERENCES sessions (id) ON DELETE CASCADE,
    kind TEXT NOT NULL,
    text TEXT NOT NULL,
    wake INTEGER NOT NULL DEFAULT 0,
    delivery TEXT NOT NULL DEFAULT 'pending' CHECK (delivery IN ('none', 'pending', 'done', 'void')),
    notice_message_id TEXT,
    reacted INTEGER NOT NULL DEFAULT 0,
    wake_attempts INTEGER NOT NULL DEFAULT 0,
    reacted_failed INTEGER NOT NULL DEFAULT 0,
    job_tool_call_id TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE TABLE wake_schedules (
    id TEXT PRIMARY KEY,
    owner_session_id TEXT NOT NULL REFERENCES sessions (id) ON DELETE CASCADE,
    kind TEXT NOT NULL CHECK (kind IN ('once', 'loop')),
    message TEXT NOT NULL,
    next_run_at INTEGER NOT NULL,
    every_ms INTEGER NOT NULL DEFAULT 0,
    max_runs INTEGER,
    until_at INTEGER,
    state TEXT NOT NULL CHECK (state IN ('active', 'done', 'cancelled')),
    occurrence INTEGER NOT NULL DEFAULT 0,
    lease_owner TEXT,
    lease_expires_at INTEGER,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE TABLE batch_nodes (
    node_id TEXT PRIMARY KEY,
    root_id TEXT NOT NULL,
    owner_session_id TEXT NOT NULL REFERENCES sessions (id) ON DELETE CASCADE,
    host_id TEXT NOT NULL,
    parent_id TEXT,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    kind TEXT NOT NULL CHECK (kind IN ('task', 'batch')),
    tool_call_id TEXT,
    input_hash TEXT,
    announced INTEGER NOT NULL DEFAULT 0 CHECK (announced IN (0, 1)),
    announce_message_id TEXT,
    origin_cli INTEGER NOT NULL DEFAULT 0 CHECK (origin_cli IN (0, 1)),
    mode TEXT CHECK (mode IN ('parallel', 'sequential')),
    on_fail TEXT CHECK (on_fail IN ('', 'stop', 'continue')),
    notify TEXT CHECK (notify IN ('', 'all', 'each')),
    max_parallel INTEGER NOT NULL DEFAULT 0 CHECK (max_parallel >= 0),
    task_kind TEXT,
    task_group TEXT NOT NULL DEFAULT '',
    task_payload TEXT,
    timeout_ns INTEGER NOT NULL DEFAULT 0 CHECK (timeout_ns >= 0),
    child_session_id TEXT,
    state TEXT NOT NULL CHECK (state IN ('pending', 'starting', 'running', 'cancelling', 'completed', 'failed', 'cancelled', 'timed_out', 'interrupted', 'skipped')),
    cause TEXT NOT NULL DEFAULT '' CHECK (cause IN ('', 'stop', 'timeout', 'host_closing', 'stop_on_fail')),
    token INTEGER NOT NULL DEFAULT 0 CHECK (token >= 0),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    control_state TEXT NOT NULL DEFAULT 'none' CHECK (control_state IN ('none', 'pending', 'acked', 'failed')),
    control_error TEXT NOT NULL DEFAULT '',
    control_pending INTEGER NOT NULL DEFAULT 0 CHECK (control_pending IN (0, 1)),
    outcome_state TEXT NOT NULL DEFAULT '' CHECK (outcome_state IN ('', 'completed', 'failed', 'cancelled', 'timed_out', 'interrupted')),
    outcome_code TEXT NOT NULL DEFAULT '',
    outcome_summary TEXT NOT NULL DEFAULT '',
    response_envelope_ref TEXT,
    root_sequence INTEGER NOT NULL DEFAULT 0 CHECK (root_sequence >= 0),
    projection_sequence INTEGER NOT NULL DEFAULT 0 CHECK (projection_sequence >= 0),
    notice_selected INTEGER NOT NULL DEFAULT 0 CHECK (notice_selected IN (0, 1)),
    notice_kind TEXT CHECK (notice_kind IN ('task', 'batch', 'root')),
    notice_state TEXT CHECK (notice_state IN ('completed', 'failed', 'cancelled', 'timed_out', 'interrupted', 'skipped')),
    notice_cause TEXT CHECK (notice_cause IN ('', 'stop', 'timeout', 'host_closing', 'stop_on_fail')),
    notice_sequence INTEGER,
    notice_ordinal INTEGER,
    notice_pending INTEGER NOT NULL DEFAULT 0 CHECK (notice_pending >= 0),
    notice_active INTEGER NOT NULL DEFAULT 0 CHECK (notice_active >= 0),
    notice_completed INTEGER NOT NULL DEFAULT 0 CHECK (notice_completed >= 0),
    notice_failed INTEGER NOT NULL DEFAULT 0 CHECK (notice_failed >= 0),
    notice_cancelled INTEGER NOT NULL DEFAULT 0 CHECK (notice_cancelled >= 0),
    notice_timed_out INTEGER NOT NULL DEFAULT 0 CHECK (notice_timed_out >= 0),
    notice_interrupted INTEGER NOT NULL DEFAULT 0 CHECK (notice_interrupted >= 0),
    notice_skipped INTEGER NOT NULL DEFAULT 0 CHECK (notice_skipped >= 0),
    delivery TEXT NOT NULL DEFAULT 'none' CHECK (delivery IN ('none', 'pending', 'done', 'void')),
    notice_message_id TEXT,
    wake INTEGER NOT NULL DEFAULT 0 CHECK (wake IN (0, 1)),
    reacted INTEGER NOT NULL DEFAULT 0 CHECK (reacted IN (0, 1)),
    wake_attempts INTEGER NOT NULL DEFAULT 0 CHECK (wake_attempts >= 0),
    reacted_failed INTEGER NOT NULL DEFAULT 0 CHECK (reacted_failed IN (0, 1)),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    runner_id TEXT NOT NULL DEFAULT '',
    response_envelope TEXT,
    UNIQUE (root_id, node_id, owner_session_id, host_id),
    UNIQUE (root_id, parent_id, ordinal),
    FOREIGN KEY (root_id, root_id, owner_session_id, host_id)
        REFERENCES batch_nodes (root_id, node_id, owner_session_id, host_id) ON DELETE CASCADE,
    FOREIGN KEY (root_id, parent_id, owner_session_id, host_id)
        REFERENCES batch_nodes (root_id, node_id, owner_session_id, host_id) ON DELETE CASCADE,
    CHECK ((node_id = root_id AND parent_id IS NULL AND kind = 'batch' AND ordinal = 0
            AND tool_call_id IS NOT NULL AND input_hash IS NOT NULL)
        OR (node_id != root_id AND parent_id IS NOT NULL AND tool_call_id IS NULL
            AND input_hash IS NULL AND announced = 0 AND announce_message_id IS NULL
            AND root_sequence = 0)),
    CHECK ((kind = 'batch' AND mode IS NOT NULL AND task_kind IS NULL)
        OR (kind = 'task' AND task_kind IS NOT NULL AND mode IS NULL AND on_fail IS NULL AND notify IS NULL)),
    CHECK (announced = 0 OR announce_message_id IS NOT NULL),
    CHECK ((notice_selected = 0 AND notice_kind IS NULL AND notice_state IS NULL
            AND notice_cause IS NULL AND notice_sequence IS NULL AND notice_ordinal IS NULL
            AND delivery = 'none' AND wake = 0)
        OR (notice_selected = 1 AND notice_kind IS NOT NULL AND notice_state IS NOT NULL
            AND notice_cause IS NOT NULL AND notice_sequence IS NOT NULL AND notice_sequence > 0
            AND notice_ordinal IS NOT NULL AND notice_ordinal >= 0 AND delivery != 'none'))
);
CREATE TABLE batch_control_requests (
    request_id TEXT PRIMARY KEY,
    owner_session_id TEXT NOT NULL REFERENCES sessions (id) ON DELETE CASCADE,
    root_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    host_id TEXT NOT NULL,
    operation TEXT NOT NULL DEFAULT 'stop' CHECK (operation = 'stop'),
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'answered')),
    answer_code TEXT NOT NULL DEFAULT '',
    answer_sequence INTEGER,
    created_at INTEGER NOT NULL,
    answered_at INTEGER,
    runner_id TEXT NOT NULL DEFAULT '',
    FOREIGN KEY (root_id, node_id, owner_session_id, host_id) REFERENCES batch_nodes (root_id, node_id, owner_session_id, host_id) ON DELETE CASCADE,
    CHECK ((status = 'pending' AND answered_at IS NULL AND answer_sequence IS NULL AND answer_code = '') OR (status = 'answered' AND answered_at IS NOT NULL AND answer_sequence IS NOT NULL AND answer_sequence > 0))
);
CREATE TABLE batch_runner_checkpoints (
    host_id TEXT NOT NULL,
    runner_id TEXT NOT NULL,
    sequence INTEGER NOT NULL CHECK (sequence >= 0),
    event_type TEXT NOT NULL DEFAULT '',
    final INTEGER NOT NULL DEFAULT 0 CHECK (final IN (0, 1)),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (host_id, runner_id)
);
CREATE TABLE batch_timeout_checkins (
    root_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    host_id TEXT NOT NULL,
    token INTEGER NOT NULL CHECK (token >= 0),
    kind TEXT NOT NULL,
    owner_session_id TEXT NOT NULL REFERENCES sessions (id) ON DELETE CASCADE,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (root_id, node_id, host_id, token, kind),
    FOREIGN KEY (root_id, node_id, owner_session_id, host_id) REFERENCES batch_nodes (root_id, node_id, owner_session_id, host_id) ON DELETE CASCADE
);
CREATE TABLE session_agent_depth (
    session_id TEXT PRIMARY KEY NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    remaining_depth INTEGER NOT NULL CHECK (remaining_depth BETWEEN 0 AND 32)
);
CREATE TABLE session_agent_model_role (
    session_id TEXT PRIMARY KEY NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    requested_role TEXT NOT NULL CHECK (requested_role IN ('', 'smart', 'fast', 'worker', 'reviewer'))
);
CREATE TABLE session_agent_finalizations (
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    logical_call_id TEXT NOT NULL CHECK (logical_call_id <> ''),
    generation INTEGER NOT NULL CHECK (generation > 0),
    revision INTEGER NOT NULL DEFAULT 0 CHECK (revision >= 0),
    phase TEXT NOT NULL DEFAULT 'executing' CHECK (phase IN ('executing', 'waiting_work', 'composing', 'accepted', 'failed', 'cancelled', 'interrupted')),
    node_id TEXT NOT NULL DEFAULT '',
    node_token INTEGER NOT NULL DEFAULT 0 CHECK (node_token >= 0),
    candidate_message_id TEXT NOT NULL DEFAULT '',
    candidate_hash TEXT NOT NULL DEFAULT '', candidate_serial INTEGER NOT NULL DEFAULT 0 CHECK (candidate_serial >= 0),
    CHECK ((node_id = '' AND node_token = 0) OR (node_id <> '' AND node_token > 0)),
    PRIMARY KEY (session_id, logical_call_id, generation)
);
CREATE TABLE session_agent_finalization_tickets (
    session_id TEXT NOT NULL,
    logical_call_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    ticket_id TEXT NOT NULL CHECK (ticket_id <> ''),
    released INTEGER NOT NULL DEFAULT 0 CHECK (released IN (0, 1)),
    PRIMARY KEY (session_id, logical_call_id, generation, ticket_id),
    FOREIGN KEY (session_id, logical_call_id, generation)
        REFERENCES session_agent_finalizations(session_id, logical_call_id, generation) ON DELETE CASCADE
);
CREATE TABLE session_role_contracts (
    session_id TEXT PRIMARY KEY NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    contract_json TEXT NOT NULL
);
CREATE TABLE session_root_role_contracts (
    session_id TEXT PRIMARY KEY NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    logical_call_id TEXT NOT NULL,
    contract_json TEXT
);
CREATE TABLE session_agent_finalization_continuations (
    row_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    logical_call_id TEXT NOT NULL CHECK (logical_call_id <> ''),
    payload_hash TEXT NOT NULL CHECK (payload_hash <> ''),
    identities TEXT NOT NULL,
    ancestry TEXT NOT NULL,
    lease_token TEXT NOT NULL DEFAULT '',
    failure_code TEXT NOT NULL DEFAULT '',
    consumed INTEGER NOT NULL DEFAULT 0 CHECK (consumed IN (0, 1))
);
CREATE TABLE mcp_outputs (
    id TEXT PRIMARY KEY NOT NULL,
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    tool_name TEXT NOT NULL,
    tool_call_id TEXT NOT NULL,
    is_error INTEGER NOT NULL CHECK (is_error IN (0, 1)),
    total_bytes INTEGER NOT NULL CHECK (total_bytes >= 0 AND total_bytes <= 8388608)
);
CREATE TABLE mcp_output_chunks (
    output_id TEXT NOT NULL REFERENCES mcp_outputs(id) ON DELETE CASCADE,
    chunk_index INTEGER NOT NULL,
    data BLOB NOT NULL CHECK (length(data) <= 32768),
    PRIMARY KEY (output_id, chunk_index)
);
CREATE TABLE batch_logic_definitions (
    node_id TEXT PRIMARY KEY REFERENCES batch_nodes (node_id) ON DELETE CASCADE,
    root_id TEXT NOT NULL,
    owner_session_id TEXT NOT NULL,
    item_name TEXT NOT NULL DEFAULT '',
    needs_json TEXT NOT NULL,
    if_source TEXT,
    definition_version INTEGER NOT NULL DEFAULT 1 CHECK (definition_version >= 1)
);
CREATE TABLE batch_logic_decisions (
    node_id TEXT PRIMARY KEY REFERENCES batch_nodes (node_id) ON DELETE CASCADE,
    root_id TEXT NOT NULL,
    owner_session_id TEXT NOT NULL,
    outcome_state TEXT NOT NULL CHECK (outcome_state IN ('skipped', 'failed')),
    reason TEXT NOT NULL,
    decision_sequence INTEGER NOT NULL CHECK (decision_sequence > 0)
);
CREATE TABLE batch_logic_add_delta (
    root_id TEXT NOT NULL REFERENCES batch_nodes (node_id) ON DELETE CASCADE,
    owner_session_id TEXT NOT NULL,
    sequence INTEGER NOT NULL CHECK (sequence > 0),
    node_id TEXT NOT NULL REFERENCES batch_nodes (node_id) ON DELETE CASCADE,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    PRIMARY KEY (root_id, sequence, node_id)
);
CREATE TABLE batch_resume_attempts (
    root_id TEXT NOT NULL,
    node_id TEXT NOT NULL REFERENCES batch_nodes (node_id) ON DELETE CASCADE,
    owner_session_id TEXT NOT NULL,
    logical_token INTEGER NOT NULL CHECK (logical_token > 0),
    attempt_ordinal INTEGER NOT NULL CHECK (attempt_ordinal > 0),
    bound_child_session_id TEXT NOT NULL DEFAULT '',
    hard_deadline_unix INTEGER,
    last_question_seq INTEGER NOT NULL DEFAULT 0 CHECK (last_question_seq >= 0),
    created_at INTEGER NOT NULL,
    PRIMARY KEY (root_id, node_id, logical_token)
);
CREATE TABLE batch_questions (
    root_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    owner_session_id TEXT NOT NULL,
    logical_token INTEGER NOT NULL CHECK (logical_token > 0),
    question_seq INTEGER NOT NULL CHECK (question_seq > 0),
    child_session_id TEXT NOT NULL,
    parent_key TEXT NOT NULL,
    assistant_message_id TEXT NOT NULL,
    tool_call_id TEXT NOT NULL,
    call_position INTEGER NOT NULL CHECK (call_position >= 0),
    question_text TEXT NOT NULL,
    options_json TEXT NOT NULL DEFAULT '[]',
    export_id TEXT,
    route_revision INTEGER NOT NULL CHECK (route_revision > 0),
    phase TEXT NOT NULL CHECK (phase IN ('waiting_for_answer', 'answered', 'consumed', 'expired', 'cancelled', 'aborted')),
    disposition_reason TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    expires_at INTEGER, endpoint_kind TEXT NOT NULL DEFAULT 'parent_batch'
    CHECK (endpoint_kind IN ('parent_batch', 'root_agent', 'invoking_process')), endpoint_id TEXT NOT NULL DEFAULT '', hard_deadline INTEGER, resume_by INTEGER, time_floor INTEGER NOT NULL DEFAULT 0, recovery_decision_id TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (root_id, node_id, logical_token, question_seq),
    FOREIGN KEY (root_id, node_id, logical_token)
        REFERENCES batch_resume_attempts (root_id, node_id, logical_token) ON DELETE CASCADE
);
CREATE TABLE batch_question_routes (
    root_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    logical_token INTEGER NOT NULL CHECK (logical_token > 0),
    question_seq INTEGER NOT NULL CHECK (question_seq > 0),
    route_revision INTEGER NOT NULL CHECK (route_revision > 0),
    principal_kind TEXT NOT NULL CHECK (principal_kind IN ('session', 'token', 'human')),
    principal_id TEXT NOT NULL,
    route_reason TEXT NOT NULL DEFAULT '', assignee_kind TEXT NOT NULL DEFAULT 'session'
    CHECK (assignee_kind IN ('session', 'token', 'human')), assignee_id TEXT NOT NULL DEFAULT '', endpoint_kind TEXT NOT NULL DEFAULT 'parent_batch'
    CHECK (endpoint_kind IN ('parent_batch', 'root_agent', 'invoking_process')), endpoint_id TEXT NOT NULL DEFAULT '', reached_hops_json TEXT NOT NULL DEFAULT '[]', assigned_at INTEGER NOT NULL DEFAULT 0, grace_deadline INTEGER NOT NULL DEFAULT 0, time_floor INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (root_id, node_id, logical_token, question_seq, route_revision),
    FOREIGN KEY (root_id, node_id, logical_token, question_seq)
        REFERENCES batch_questions (root_id, node_id, logical_token, question_seq) ON DELETE CASCADE
);
CREATE TABLE batch_answers (
    root_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    logical_token INTEGER NOT NULL CHECK (logical_token > 0),
    question_seq INTEGER NOT NULL CHECK (question_seq > 0),
    answer_text TEXT NOT NULL CHECK (length(answer_text) > 0),
    text_sha256 TEXT NOT NULL CHECK (length(text_sha256) = 64),
    actor_session_id TEXT NOT NULL,
    actor_kind TEXT NOT NULL CHECK (actor_kind IN ('session', 'token', 'human')),
    accepted_revision INTEGER NOT NULL CHECK (accepted_revision > 0),
    accepted_at INTEGER NOT NULL,
    consumed_message_id TEXT REFERENCES messages (id) ON DELETE CASCADE,
    consumed_revision INTEGER CHECK (consumed_revision IS NULL OR consumed_revision > 0), decision_kind TEXT NOT NULL DEFAULT 'answer'
    CHECK (decision_kind IN ('answer', 'defer', 'stop', 'result_reference')), result_reference TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (root_id, node_id, logical_token, question_seq),
    FOREIGN KEY (root_id, node_id, logical_token, question_seq)
        REFERENCES batch_questions (root_id, node_id, logical_token, question_seq) ON DELETE CASCADE,
    CHECK ((consumed_message_id IS NULL) OR (consumed_revision IS NOT NULL)),
    UNIQUE (consumed_message_id)
);
CREATE TABLE batch_park_images (
    root_id TEXT NOT NULL,
    node_id TEXT NOT NULL REFERENCES batch_nodes (node_id) ON DELETE CASCADE,
    owner_session_id TEXT NOT NULL,
    logical_token INTEGER NOT NULL CHECK (logical_token > 0),
    question_seq INTEGER NOT NULL CHECK (question_seq > 0),
    kind TEXT NOT NULL CHECK (kind IN (
        'park_published', 'park_acknowledged', 'answer_accepted',
        'answer_consumed', 'question_expired', 'start_rejected',
        'settled', 'cancel', 'expire', 'exit_confirmed')),
    phase TEXT NOT NULL CHECK (phase IN (
        '', 'waiting_for_answer', 'answered', 'resumed',
        'expired', 'cancelled')),
    question_token INTEGER NOT NULL CHECK (question_token > 0),
    charged INTEGER NOT NULL CHECK (charged IN (0, 1)),
    quiesced INTEGER NOT NULL CHECK (quiesced IN (0, 1)),
    projection_sequence INTEGER NOT NULL CHECK (projection_sequence > 0),
    created_at INTEGER NOT NULL,
    PRIMARY KEY (root_id, node_id, logical_token, question_seq, kind),
    CHECK (charged + quiesced <= 1)
);
CREATE TABLE batch_effect_operations (
    root_id TEXT NOT NULL,
    node_id TEXT NOT NULL REFERENCES batch_nodes (node_id) ON DELETE CASCADE,
    owner_session_id TEXT NOT NULL,
    logical_token INTEGER NOT NULL CHECK (logical_token > 0),
    step_ordinal INTEGER NOT NULL CHECK (step_ordinal > 0),
    operation_ordinal INTEGER NOT NULL CHECK (operation_ordinal > 0),
    plan_digest TEXT NOT NULL CHECK (length(plan_digest) = 64),
    input_digest TEXT NOT NULL CHECK (length(input_digest) = 64),
    adapter_name TEXT NOT NULL CHECK (length(adapter_name) > 0),
    adapter_version TEXT NOT NULL CHECK (length(adapter_version) > 0),
    idempotency_key TEXT NOT NULL DEFAULT '',
    state TEXT NOT NULL CHECK (state IN ('prepared', 'dispatched', 'recorded', 'unknown')),
    retry_count INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    result_json TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (
        root_id, node_id, logical_token, step_ordinal, operation_ordinal
    ),
    CHECK ((state = 'recorded') OR (result_json IS NULL))
);
CREATE TABLE batch_effect_decisions (
    root_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    logical_token INTEGER NOT NULL CHECK (logical_token > 0),
    step_ordinal INTEGER NOT NULL CHECK (step_ordinal > 0),
    operation_ordinal INTEGER NOT NULL CHECK (operation_ordinal > 0),
    decision_id TEXT NOT NULL,
    decision_kind TEXT NOT NULL CHECK (decision_kind = 'effect_unknown'),
    adapter_name TEXT NOT NULL,
    adapter_version TEXT NOT NULL,
    created_at INTEGER NOT NULL, route_revision INTEGER NOT NULL DEFAULT 0, assignee_kind TEXT NOT NULL DEFAULT ''
    CHECK (assignee_kind IN ('', 'session', 'token', 'human')), assignee_id TEXT NOT NULL DEFAULT '', endpoint_kind TEXT NOT NULL DEFAULT ''
    CHECK (endpoint_kind IN ('', 'parent_batch', 'root_agent', 'invoking_process')), reached_hops_json TEXT NOT NULL DEFAULT '[]', deadline INTEGER, resume_by INTEGER, time_floor INTEGER NOT NULL DEFAULT 0, disposition TEXT NOT NULL DEFAULT ''
    CHECK (disposition IN ('', 'defer', 'stop', 'result_reference')), result_reference TEXT NOT NULL DEFAULT '', disposition_reason TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (
        root_id, node_id, logical_token, step_ordinal, operation_ordinal
    ),
    FOREIGN KEY (
        root_id, node_id, logical_token, step_ordinal, operation_ordinal
    ) REFERENCES batch_effect_operations (
        root_id, node_id, logical_token, step_ordinal, operation_ordinal
    ) ON DELETE CASCADE,
    UNIQUE (decision_id)
);
CREATE TABLE batch_delegation_joins (
    owner_session_id TEXT NOT NULL,
    assistant_message_id TEXT NOT NULL,
    tool_call_id TEXT NOT NULL,
    root_id TEXT NOT NULL,
    node_id TEXT NOT NULL REFERENCES batch_nodes (node_id) ON DELETE CASCADE,
    logical_token INTEGER NOT NULL CHECK (logical_token > 0),
    call_position INTEGER NOT NULL CHECK (call_position >= 0),
    child_session_id TEXT NOT NULL CHECK (length(child_session_id) > 0),
    child_root_id TEXT NOT NULL DEFAULT '',
    history_cursor INTEGER NOT NULL CHECK (history_cursor >= 0),
    delivery_receipt_message_id TEXT REFERENCES messages (id) ON DELETE CASCADE,
    delivery_revision INTEGER CHECK (delivery_revision IS NULL OR delivery_revision > 0),
    receipt_assistant_message_id TEXT,
    receipt_tool_call_id TEXT,
    receipt_call_position INTEGER CHECK (receipt_call_position IS NULL OR receipt_call_position >= 0),
    created_at INTEGER NOT NULL,
    PRIMARY KEY (owner_session_id, assistant_message_id, tool_call_id, call_position),
    CHECK (
        (delivery_receipt_message_id IS NULL AND receipt_assistant_message_id IS NULL AND receipt_tool_call_id IS NULL AND receipt_call_position IS NULL)
        OR (delivery_receipt_message_id IS NOT NULL AND delivery_revision IS NOT NULL AND receipt_assistant_message_id IS NOT NULL AND receipt_tool_call_id IS NOT NULL AND receipt_call_position IS NOT NULL)
    )
);
CREATE TABLE batch_effect_steps (
    root_id TEXT NOT NULL,
    node_id TEXT NOT NULL REFERENCES batch_nodes (node_id) ON DELETE CASCADE,
    owner_session_id TEXT NOT NULL,
    logical_token INTEGER NOT NULL CHECK (logical_token > 0),
    step_ordinal INTEGER NOT NULL CHECK (step_ordinal > 0),
    plan_digest TEXT NOT NULL CHECK (length(plan_digest) = 64),
    budget INTEGER NOT NULL CHECK (budget >= 0),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (root_id, node_id, logical_token, step_ordinal)
);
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
CREATE TABLE batch_resume_roots (
    root_id TEXT NOT NULL,
    mode TEXT NOT NULL CHECK (mode IN ('private', 'resumable')),
    spec_hash TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (root_id),
    FOREIGN KEY (root_id) REFERENCES batch_nodes (node_id) ON DELETE CASCADE
);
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
CREATE INDEX idx_sessions_created_at ON sessions (created_at);
CREATE INDEX idx_sessions_cost_parent ON sessions (cost_parent_id);
CREATE INDEX idx_sessions_parent_session_id_updated_at ON sessions (parent_session_id, updated_at);
CREATE INDEX idx_sessions_parent_session_id_created_at ON sessions (parent_session_id, created_at);
CREATE INDEX idx_sessions_updated_at ON sessions (updated_at);
CREATE INDEX idx_sessions_workspace_updated ON sessions (workspace_root, updated_at) WHERE parent_session_id IS NULL;
CREATE INDEX idx_files_created_at ON files (created_at);
CREATE INDEX idx_files_path ON files (path);
CREATE INDEX idx_files_session_id_created_at ON files (session_id, created_at);
CREATE INDEX idx_messages_created_at ON messages (created_at);
CREATE INDEX idx_messages_session_id_created_at ON messages (session_id, created_at);
CREATE INDEX idx_messages_usage_session
ON messages (session_id, usage_model)
WHERE total_tokens IS NOT NULL;
CREATE INDEX idx_messages_unfinished_assistant
ON messages (session_id, created_at)
WHERE role = 'assistant' AND finished_at IS NULL;
CREATE INDEX idx_read_files_session_id ON read_files (session_id);
CREATE INDEX idx_read_files_path ON read_files (path);
CREATE INDEX idx_pending_injects_session_id ON pending_injects (session_id);
CREATE INDEX idx_session_run_queue_status ON session_run_queue (status, created_at);
CREATE INDEX idx_session_run_queue_session_id ON session_run_queue (session_id);
CREATE INDEX idx_session_run_queue_lease_expiry ON session_run_queue (lease_expires_at) WHERE status = 'leased';
CREATE INDEX idx_orphan_call_outbox_status ON orphan_call_outbox (status, created_at);
CREATE INDEX idx_orphan_call_outbox_session_id ON orphan_call_outbox (session_id);
CREATE INDEX idx_session_drivers_host_id ON session_drivers (host_id);
CREATE INDEX idx_session_notices_owner_pending ON session_notices (owner) WHERE delivery = 'pending';
CREATE INDEX idx_session_notices_debt ON session_notices (owner) WHERE wake = 1 AND reacted = 0 AND delivery != 'void';
CREATE INDEX idx_session_notices_retention ON session_notices (updated_at) WHERE delivery IN ('done', 'void');
CREATE INDEX idx_session_notices_owner ON session_notices (owner);
CREATE INDEX idx_wake_schedules_due ON wake_schedules (state, next_run_at);
CREATE UNIQUE INDEX idx_batch_nodes_live_key ON batch_nodes (owner_session_id, tool_call_id)
    WHERE node_id = root_id AND state IN ('pending', 'starting', 'running', 'cancelling');
CREATE INDEX idx_batch_nodes_host_live ON batch_nodes (host_id, root_id)
    WHERE node_id = root_id AND state IN ('pending', 'starting', 'running', 'cancelling');
CREATE INDEX idx_batch_nodes_owner_roots ON batch_nodes (owner_session_id, created_at, root_id)
    WHERE node_id = root_id;
CREATE INDEX idx_batch_nodes_parent ON batch_nodes (root_id, parent_id, ordinal);
CREATE INDEX idx_batch_nodes_pending_notice ON batch_nodes (owner_session_id, root_id, notice_sequence, notice_ordinal)
    WHERE notice_selected = 1 AND delivery = 'pending';
CREATE INDEX idx_batch_nodes_debt ON batch_nodes (owner_session_id, root_id)
    WHERE notice_selected = 1 AND wake = 1 AND reacted = 0 AND delivery != 'void';
CREATE INDEX idx_batch_control_requests_pending ON batch_control_requests (host_id, root_id, created_at, request_id) WHERE status = 'pending';
CREATE UNIQUE INDEX session_agent_finalizations_active_owner
ON session_agent_finalizations(session_id)
WHERE phase IN ('executing', 'waiting_work', 'composing');
CREATE INDEX session_agent_finalization_tickets_open
ON session_agent_finalization_tickets(session_id, logical_call_id, generation)
WHERE released = 0;
CREATE INDEX mcp_outputs_session ON mcp_outputs(session_id);
CREATE INDEX idx_batch_nodes_child_session ON batch_nodes (child_session_id, node_id)
    WHERE child_session_id IS NOT NULL;
CREATE INDEX idx_batch_nodes_live_task ON batch_nodes (created_at, node_id)
    WHERE kind = 'task' AND state IN ('pending','starting','running','cancelling');
CREATE INDEX idx_batch_nodes_owner_active ON batch_nodes (owner_session_id)
    WHERE state IN ('pending', 'starting', 'running', 'cancelling')
        OR (notice_selected = 1 AND (delivery = 'pending'
            OR (delivery != 'void' AND wake = 1 AND reacted = 0)));
CREATE INDEX idx_batch_logic_definitions_root
    ON batch_logic_definitions (owner_session_id, root_id);
CREATE INDEX idx_batch_logic_decisions_root
    ON batch_logic_decisions (owner_session_id, root_id);
CREATE INDEX idx_batch_logic_add_delta_root
    ON batch_logic_add_delta (owner_session_id, root_id);
CREATE UNIQUE INDEX idx_batch_questions_call
    ON batch_questions (child_session_id, assistant_message_id, tool_call_id);
CREATE UNIQUE INDEX idx_batch_questions_open
    ON batch_questions (node_id) WHERE phase IN ('waiting_for_answer', 'answered');
CREATE UNIQUE INDEX idx_batch_questions_export
    ON batch_questions (root_id, parent_key, export_id) WHERE export_id IS NOT NULL;
CREATE INDEX idx_batch_questions_open_owner
    ON batch_questions (owner_session_id, expires_at) WHERE phase = 'waiting_for_answer';
CREATE INDEX idx_batch_park_images_root_order
    ON batch_park_images (root_id, projection_sequence);
CREATE INDEX idx_batch_park_images_node_order
    ON batch_park_images (node_id, projection_sequence);
CREATE INDEX idx_messages_session_freshness
ON messages (session_id, max(created_at, updated_at));
CREATE INDEX idx_messages_session_assistant_created
ON messages (session_id, created_at)
WHERE role = 'assistant';
CREATE INDEX idx_batch_effect_operations_owner
    ON batch_effect_operations (owner_session_id, state);
CREATE UNIQUE INDEX idx_batch_delegation_joins_receipt
    ON batch_delegation_joins (delivery_receipt_message_id)
    WHERE delivery_receipt_message_id IS NOT NULL;
CREATE INDEX idx_batch_delegation_joins_child
    ON batch_delegation_joins (child_session_id);
CREATE INDEX idx_batch_delegation_joins_message
    ON batch_delegation_joins (assistant_message_id);
CREATE INDEX idx_batch_question_routes_assignee
    ON batch_question_routes (assignee_kind, assignee_id, root_id, route_revision);
CREATE UNIQUE INDEX idx_batch_questions_recovery_decision
    ON batch_questions (recovery_decision_id) WHERE recovery_decision_id != '';
CREATE UNIQUE INDEX idx_batch_effect_decisions_recovery_per_intent
    ON batch_effect_decisions (root_id, node_id, logical_token, step_ordinal, operation_ordinal);
CREATE INDEX idx_batch_resume_events_root_time
    ON batch_resume_events (root_id, created_at);
CREATE UNIQUE INDEX idx_batch_nodes_root_node ON batch_nodes (root_id, node_id);
CREATE INDEX idx_batch_adoptions_host ON batch_adoptions (claim_host_id, state);
CREATE INDEX idx_batch_adopt_park_cursors_node
    ON batch_adopt_park_cursors (node_id);
CREATE TRIGGER update_sessions_updated_at AFTER UPDATE ON sessions BEGIN UPDATE sessions SET updated_at = strftime('%s', 'now') WHERE id = new.id; END;
CREATE TRIGGER update_files_updated_at AFTER UPDATE ON files BEGIN UPDATE files SET updated_at = strftime('%s', 'now') WHERE id = new.id; END;
CREATE TRIGGER update_messages_updated_at AFTER UPDATE ON messages BEGIN UPDATE messages SET updated_at = strftime('%s', 'now') WHERE id = new.id; END;
CREATE TRIGGER update_session_message_count_on_insert AFTER INSERT ON messages BEGIN UPDATE sessions SET message_count = message_count + 1 WHERE id = new.session_id; END;
CREATE TRIGGER update_session_message_count_on_delete AFTER DELETE ON messages BEGIN UPDATE sessions SET message_count = message_count - 1 WHERE id = old.session_id; END;
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP TABLE batch_local_question_profiles;
DROP TABLE batch_resume_roots;
DROP TABLE batch_adopt_park_cursors;
DROP TABLE batch_adoptions;
DROP TABLE batch_resume_events;
DROP TABLE batch_effect_steps;
DROP TABLE batch_delegation_joins;
DROP TABLE batch_effect_decisions;
DROP TABLE batch_effect_operations;
DROP TABLE batch_park_images;
DROP TABLE batch_answers;
DROP TABLE batch_question_routes;
DROP TABLE batch_questions;
DROP TABLE batch_resume_attempts;
DROP TABLE batch_logic_add_delta;
DROP TABLE batch_logic_decisions;
DROP TABLE batch_logic_definitions;
DROP TABLE mcp_output_chunks;
DROP TABLE mcp_outputs;
DROP TABLE session_agent_finalization_continuations;
DROP TABLE session_root_role_contracts;
DROP TABLE session_role_contracts;
DROP TABLE session_agent_finalization_tickets;
DROP TABLE session_agent_finalizations;
DROP TABLE session_agent_model_role;
DROP TABLE session_agent_depth;
DROP TABLE batch_timeout_checkins;
DROP TABLE batch_runner_checkpoints;
DROP TABLE batch_control_requests;
DROP TABLE batch_nodes;
DROP TABLE wake_schedules;
DROP TABLE session_notices;
DROP TABLE session_drivers;
DROP TABLE orphan_call_outbox;
DROP TABLE session_run_queue;
DROP TABLE pending_injects;
DROP TABLE read_files;
DROP TABLE messages;
DROP TABLE files;
DROP TABLE sessions;
-- +goose StatementEnd
