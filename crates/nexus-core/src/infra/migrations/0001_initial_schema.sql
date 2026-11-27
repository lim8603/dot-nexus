-- dot-nexus initial schema migration v1 (20 tables)
-- Source of truth: .cowork/03_design_artifacts/data_model.md (v1.9 Approved)

-- 1. schema_migrations
CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY NOT NULL,
    name TEXT NOT NULL,
    applied_at TEXT NOT NULL
);

-- 2. hub_state (singleton)
CREATE TABLE IF NOT EXISTS hub_state (
    id INTEGER PRIMARY KEY NOT NULL CHECK (id = 1),
    global_kill_switch INTEGER NOT NULL DEFAULT 0 CHECK (global_kill_switch IN (0, 1)),
    kill_reason TEXT NULL,
    next_lease_id INTEGER NOT NULL DEFAULT 1 CHECK (next_lease_id >= 1),
    updated_at TEXT NOT NULL
);

INSERT OR IGNORE INTO hub_state (id, global_kill_switch, kill_reason, next_lease_id, updated_at)
VALUES (1, 0, NULL, 1, '1970-01-01T00:00:00Z');

-- 3. humans (single authoritative store for multi-Human RBAC; default admin seeded only when COUNT(*) == 0 at bootstrap)
CREATE TABLE IF NOT EXISTS humans (
    human_id TEXT PRIMARY KEY NOT NULL,
    display_name TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'member' CHECK (role IN ('admin', 'member')),
    token_hash TEXT NULL UNIQUE,
    is_active INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
    created_by_human_id TEXT NULL REFERENCES humans(human_id) ON DELETE SET NULL,
    created_at TEXT NOT NULL,
    revoked_at TEXT NULL,
    updated_at TEXT NOT NULL
);

-- 4. human_sessions
CREATE TABLE IF NOT EXISTS human_sessions (
    session_id TEXT PRIMARY KEY NOT NULL,
    human_id TEXT NOT NULL REFERENCES humans(human_id) ON DELETE CASCADE,
    display_name_override TEXT NULL,
    is_no_auth INTEGER NOT NULL DEFAULT 0 CHECK (is_no_auth IN (0, 1)),
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    last_seen_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_human_sessions_human
    ON human_sessions(human_id);

-- 5. rooms
CREATE TABLE IF NOT EXISTS rooms (
    room_id TEXT PRIMARY KEY NOT NULL,
    name TEXT NOT NULL UNIQUE,
    description TEXT NOT NULL DEFAULT '',
    leader_type TEXT NOT NULL DEFAULT 'none' CHECK (leader_type IN ('none', 'human', 'worker')),
    leader_id TEXT NULL,
    turn_budget INTEGER NOT NULL DEFAULT 6 CHECK (turn_budget BETWEEN 0 AND 50),
    auto_turn_count INTEGER NOT NULL DEFAULT 0 CHECK (auto_turn_count >= 0),
    kill_switch INTEGER NOT NULL DEFAULT 0 CHECK (kill_switch IN (0, 1)),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

INSERT OR IGNORE INTO rooms (
    room_id,
    name,
    description,
    leader_type,
    leader_id,
    turn_budget,
    auto_turn_count,
    kill_switch,
    created_at,
    updated_at
)
VALUES (
    'general',
    'general',
    'Default collaboration room',
    'none',
    NULL,
    6,
    0,
    0,
    '1970-01-01T00:00:00Z',
    '1970-01-01T00:00:00Z'
);

-- 6. workers
CREATE TABLE IF NOT EXISTS workers (
    worker_id TEXT PRIMARY KEY NOT NULL,
    display_name TEXT NOT NULL,
    mode TEXT NOT NULL CHECK (mode IN ('daemon', 'mcp_only')),
    adapter_kind TEXT NOT NULL,
    model_id TEXT NOT NULL DEFAULT 'default',
    supports_readonly_plan INTEGER NOT NULL DEFAULT 0 CHECK (supports_readonly_plan IN (0, 1)),
    host_name TEXT NOT NULL,
    os_arch TEXT NOT NULL,
    worktree_path TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL CHECK (status IN ('idle', 'busy', 'offline')),
    instance_id TEXT NULL,
    connection_id TEXT NULL,
    conn_epoch INTEGER NOT NULL DEFAULT 0 CHECK (conn_epoch >= 0),
    worker_token_hash TEXT NULL,
    active_generation INTEGER NOT NULL DEFAULT 1 CHECK (active_generation >= 1),
    active_session_handle TEXT NULL,
    context_pct INTEGER NOT NULL DEFAULT 0 CHECK (context_pct BETWEEN 0 AND 100),
    context_metric_kind TEXT NOT NULL DEFAULT 'estimated' CHECK (context_metric_kind IN ('exact', 'estimated')),
    turn_count_in_gen INTEGER NOT NULL DEFAULT 0,
    handoff_requested INTEGER NOT NULL DEFAULT 0 CHECK (handoff_requested IN (0, 1)),
    last_heartbeat_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

-- 7. threads
CREATE TABLE IF NOT EXISTS threads (
    thread_id TEXT PRIMARY KEY NOT NULL,
    room_id TEXT NOT NULL REFERENCES rooms(room_id) ON DELETE CASCADE,
    root_message_id TEXT NULL UNIQUE REFERENCES messages(message_id) ON DELETE SET NULL,
    kind TEXT NOT NULL CHECK (kind IN ('chat', 'parallel_ask', 'debate', 'mission')),
    title TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL CHECK (status IN (
        'open',
        'planning',
        'awaiting_approval',
        'executing',
        'summarizing',
        'paused',
        'completed',
        'budget_exhausted',
        'timed_out',
        'cancelled'
    )),
    paused_from_status TEXT NULL CHECK (
        paused_from_status IS NULL OR paused_from_status IN ('planning', 'executing')
    ),
    pause_reason TEXT NULL,
    moderator_type TEXT NOT NULL DEFAULT 'none' CHECK (moderator_type IN ('none', 'human', 'worker')),
    moderator_id TEXT NULL,
    blind_mode INTEGER NOT NULL DEFAULT 0 CHECK (blind_mode IN (0, 1)),
    max_rounds INTEGER NULL CHECK (max_rounds IS NULL OR max_rounds BETWEEN 1 AND 20),
    current_round INTEGER NOT NULL DEFAULT 0,
    max_turns INTEGER NULL,
    used_turns INTEGER NOT NULL DEFAULT 0,
    time_limit_sec INTEGER NULL CHECK (time_limit_sec IS NULL OR time_limit_sec BETWEEN 30 AND 14400),
    remaining_time_sec INTEGER NULL CHECK (remaining_time_sec IS NULL OR remaining_time_sec >= 0),
    deadline_at TEXT NULL,
    completion_criteria TEXT NULL,
    require_plan_approval INTEGER NOT NULL DEFAULT 1 CHECK (require_plan_approval IN (0, 1)),
    plan_version INTEGER NOT NULL DEFAULT 0 CHECK (plan_version >= 0),
    approved_plan_version INTEGER NULL,
    approved_by_human_id TEXT NULL REFERENCES humans(human_id) ON DELETE RESTRICT,
    approved_at TEXT NULL,
    conclusion_message_id TEXT NULL REFERENCES messages(message_id) ON DELETE SET NULL,
    conclusion_fallback INTEGER NOT NULL DEFAULT 0 CHECK (conclusion_fallback IN (0, 1)),
    created_by TEXT NOT NULL REFERENCES humans(human_id) ON DELETE RESTRICT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    CHECK (
        (kind != 'mission' AND max_turns IS NULL)
        OR (kind = 'mission' AND max_turns IS NOT NULL AND max_turns BETWEEN 3 AND 100)
    ),
    CHECK (
        (approved_plan_version IS NULL AND approved_by_human_id IS NULL AND approved_at IS NULL)
        OR (approved_plan_version IS NOT NULL AND approved_by_human_id IS NOT NULL AND approved_at IS NOT NULL)
    )
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_threads_room_thread
    ON threads(room_id, thread_id);

CREATE INDEX IF NOT EXISTS idx_threads_room_status
    ON threads(room_id, status, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_threads_active_deadline
    ON threads(deadline_at)
    WHERE status IN ('planning', 'executing', 'summarizing');

-- 8. messages
CREATE TABLE IF NOT EXISTS messages (
    seq_id INTEGER PRIMARY KEY AUTOINCREMENT,
    message_id TEXT NOT NULL UNIQUE,
    room_id TEXT NOT NULL REFERENCES rooms(room_id) ON DELETE CASCADE,
    thread_id TEXT NULL,
    sender_type TEXT NOT NULL CHECK (sender_type IN ('human', 'worker', 'system')),
    sender_id TEXT NOT NULL,
    kind TEXT NOT NULL DEFAULT 'text' CHECK (kind IN (
        'text',
        'parallel_ask_root',
        'debate_root',
        'mission_root',
        'conclusion',
        'system_event'
    )),
    body_md TEXT NOT NULL,
    mentions_json TEXT NOT NULL DEFAULT '[]',
    auto_fanout_used INTEGER NOT NULL DEFAULT 0 CHECK (auto_fanout_used BETWEEN 0 AND 4),
    created_at TEXT NOT NULL,
    FOREIGN KEY (room_id, thread_id) REFERENCES threads(room_id, thread_id) ON DELETE CASCADE
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_messages_room_msg
    ON messages(room_id, message_id);

CREATE INDEX IF NOT EXISTS idx_messages_room_seq
    ON messages(room_id, seq_id);

CREATE INDEX IF NOT EXISTS idx_messages_thread_seq
    ON messages(thread_id, seq_id)
    WHERE thread_id IS NOT NULL;

-- Same-room / same-thread integrity triggers on threads AND reverse update guards on messages (REQ-014 R3)
CREATE TRIGGER IF NOT EXISTS trg_threads_root_same_room_insert
BEFORE INSERT ON threads
WHEN NEW.root_message_id IS NOT NULL
BEGIN
    SELECT CASE
        WHEN NOT EXISTS (
            SELECT 1 FROM messages
            WHERE message_id = NEW.root_message_id
              AND room_id = NEW.room_id
              AND thread_id IS NULL
        )
        THEN RAISE(ABORT, 'ERR_CROSS_ROOM_REFERENCE')
    END;
END;

CREATE TRIGGER IF NOT EXISTS trg_threads_root_same_room_update
BEFORE UPDATE OF root_message_id, room_id ON threads
WHEN NEW.root_message_id IS NOT NULL
BEGIN
    SELECT CASE
        WHEN NOT EXISTS (
            SELECT 1 FROM messages
            WHERE message_id = NEW.root_message_id
              AND room_id = NEW.room_id
              AND thread_id IS NULL
        )
        THEN RAISE(ABORT, 'ERR_CROSS_ROOM_REFERENCE')
    END;
END;

CREATE TRIGGER IF NOT EXISTS trg_threads_conclusion_same_thread_insert
BEFORE INSERT ON threads
WHEN NEW.conclusion_message_id IS NOT NULL
BEGIN
    SELECT CASE
        WHEN NOT EXISTS (
            SELECT 1 FROM messages
            WHERE message_id = NEW.conclusion_message_id
              AND room_id = NEW.room_id
              AND thread_id = NEW.thread_id
              AND kind = 'conclusion'
        )
        THEN RAISE(ABORT, 'ERR_CROSS_ROOM_REFERENCE')
    END;
END;

CREATE TRIGGER IF NOT EXISTS trg_threads_conclusion_same_thread_update
BEFORE UPDATE OF conclusion_message_id, room_id, thread_id ON threads
WHEN NEW.conclusion_message_id IS NOT NULL
BEGIN
    SELECT CASE
        WHEN NOT EXISTS (
            SELECT 1 FROM messages
            WHERE message_id = NEW.conclusion_message_id
              AND room_id = NEW.room_id
              AND thread_id = NEW.thread_id
              AND kind = 'conclusion'
        )
        THEN RAISE(ABORT, 'ERR_CROSS_ROOM_REFERENCE')
    END;
END;

CREATE TRIGGER IF NOT EXISTS trg_messages_root_integrity_update
BEFORE UPDATE OF message_id, room_id, thread_id ON messages
WHEN EXISTS (SELECT 1 FROM threads WHERE root_message_id = OLD.message_id)
BEGIN
    SELECT CASE
        WHEN NEW.message_id != OLD.message_id
          OR NEW.thread_id IS NOT NULL
          OR EXISTS (
              SELECT 1 FROM threads
              WHERE root_message_id = OLD.message_id
                AND room_id != NEW.room_id
          )
        THEN RAISE(ABORT, 'ERR_CROSS_ROOM_REFERENCE')
    END;
END;

CREATE TRIGGER IF NOT EXISTS trg_messages_conclusion_integrity_update
BEFORE UPDATE OF message_id, room_id, thread_id, kind ON messages
WHEN EXISTS (SELECT 1 FROM threads WHERE conclusion_message_id = OLD.message_id)
BEGIN
    SELECT CASE
        WHEN NEW.message_id != OLD.message_id
          OR NEW.kind != 'conclusion'
          OR NEW.thread_id IS NULL
          OR EXISTS (
              SELECT 1 FROM threads
              WHERE conclusion_message_id = OLD.message_id
                AND (room_id != NEW.room_id OR thread_id != NEW.thread_id)
          )
        THEN RAISE(ABORT, 'ERR_CROSS_ROOM_REFERENCE')
    END;
END;

-- 9. attachments
CREATE TABLE IF NOT EXISTS attachments (
    attachment_id TEXT PRIMARY KEY NOT NULL,
    message_id TEXT NULL,
    room_id TEXT NOT NULL REFERENCES rooms(room_id) ON DELETE CASCADE,
    original_filename TEXT NOT NULL,
    stored_rel_path TEXT NOT NULL UNIQUE,
    mime_type TEXT NOT NULL,
    byte_size INTEGER NOT NULL CHECK (byte_size >= 0),
    sha256 TEXT NOT NULL,
    is_inline_safe INTEGER NOT NULL CHECK (is_inline_safe IN (0, 1)),
    created_at TEXT NOT NULL,
    FOREIGN KEY (room_id, message_id) REFERENCES messages(room_id, message_id) ON DELETE RESTRICT,
    CHECK (stored_rel_path = 'files/' || room_id || '/' || attachment_id)
);

CREATE INDEX IF NOT EXISTS idx_attachments_message
    ON attachments(message_id);

-- 10. thread_participants
CREATE TABLE IF NOT EXISTS thread_participants (
    thread_id TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
    worker_id TEXT NOT NULL REFERENCES workers(worker_id) ON DELETE CASCADE,
    role TEXT NOT NULL CHECK (role IN ('participant', 'moderator')),
    response_status TEXT NOT NULL DEFAULT 'pending' CHECK (response_status IN (
        'pending',
        'responded',
        'failed',
        'cancelled'
    )),
    joined_at TEXT NOT NULL,
    PRIMARY KEY (thread_id, worker_id)
);

-- 11. worker_runs
CREATE TABLE IF NOT EXISTS worker_runs (
    run_id TEXT PRIMARY KEY NOT NULL,
    worker_id TEXT NOT NULL REFERENCES workers(worker_id) ON DELETE CASCADE,
    generation INTEGER NOT NULL CHECK (generation >= 1),
    connection_id TEXT NULL,
    adapter_kind TEXT NOT NULL,
    model_id TEXT NOT NULL,
    room_id TEXT NOT NULL REFERENCES rooms(room_id) ON DELETE RESTRICT,
    thread_id TEXT NULL,
    trigger_message_id TEXT NULL,
    result_message_id TEXT NULL,
    trigger_kind TEXT NOT NULL CHECK (trigger_kind IN (
        'mention',
        'parallel_ask',
        'debate',
        'mission',
        'handoff',
        'ambient'
    )),
    mission_phase TEXT NULL CHECK (
        mission_phase IS NULL OR mission_phase IN ('planning', 'executing', 'summarizing')
    ),
    mission_task_id TEXT NULL,
    mission_task_revision INTEGER NULL CHECK (
        mission_task_revision IS NULL OR mission_task_revision >= 1
    ),
    mission_task_outcome TEXT NULL CHECK (
        mission_task_outcome IS NULL OR mission_task_outcome IN ('done', 'in_progress', 'blocked', 'invalid')
    ),
    origin_actor_type TEXT NOT NULL CHECK (origin_actor_type IN ('human', 'worker', 'orchestrator')),
    status TEXT NOT NULL CHECK (status IN (
        'queued',
        'running',
        'succeeded',
        'failed',
        'cancelled',
        'blocked_budget'
    )),
    suppressed_no_reply INTEGER NOT NULL DEFAULT 0 CHECK (suppressed_no_reply IN (0, 1)),
    prompt_preview TEXT NOT NULL DEFAULT '',
    started_at TEXT NULL,
    finished_at TEXT NULL,
    duration_ms INTEGER NULL,
    input_tokens INTEGER NULL,
    output_tokens INTEGER NULL,
    error_message TEXT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY (room_id, thread_id) REFERENCES threads(room_id, thread_id) ON DELETE RESTRICT,
    CHECK (
        (status = 'succeeded' OR mission_task_outcome IS NULL)
        AND (
            (
                trigger_kind = 'mission'
                AND mission_phase IS NOT NULL
                AND (
                    (mission_task_id IS NULL AND mission_task_revision IS NULL AND mission_task_outcome IS NULL)
                    OR (mission_phase = 'executing' AND mission_task_id IS NOT NULL AND mission_task_revision IS NOT NULL)
                )
            )
            OR (
                trigger_kind != 'mission'
                AND mission_phase IS NULL
                AND mission_task_id IS NULL
                AND mission_task_revision IS NULL
                AND mission_task_outcome IS NULL
            )
        )
    )
);

CREATE INDEX IF NOT EXISTS idx_worker_runs_worker_created
    ON worker_runs(worker_id, created_at DESC);

CREATE UNIQUE INDEX IF NOT EXISTS uq_worker_runs_room_worker_run
    ON worker_runs(room_id, worker_id, run_id);

CREATE UNIQUE INDEX IF NOT EXISTS uq_worker_runs_ambient_dedup
    ON worker_runs(trigger_message_id, worker_id)
    WHERE trigger_kind = 'ambient' AND trigger_message_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_worker_runs_room_status
    ON worker_runs(room_id, status);

CREATE INDEX IF NOT EXISTS idx_worker_runs_thread
    ON worker_runs(thread_id, created_at ASC)
    WHERE thread_id IS NOT NULL;

-- 12. mission_tasks
CREATE TABLE IF NOT EXISTS mission_tasks (
    task_id TEXT PRIMARY KEY NOT NULL,
    thread_id TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
    seq INTEGER NOT NULL,
    task_revision INTEGER NOT NULL DEFAULT 1 CHECK (task_revision >= 1),
    title TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    assignee_worker_id TEXT NULL REFERENCES workers(worker_id) ON DELETE SET NULL,
    status TEXT NOT NULL DEFAULT 'todo' CHECK (status IN (
        'todo',
        'in_progress',
        'done',
        'blocked',
        'cancelled'
    )),
    result_message_id TEXT NULL,
    completed_run_id TEXT NULL REFERENCES worker_runs(run_id) ON DELETE RESTRICT,
    completed_by_worker_id TEXT NULL,
    completed_adapter_kind TEXT NULL,
    completed_model_id TEXT NULL,
    completed_at TEXT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    CHECK (
        (
            status != 'done'
            AND completed_run_id IS NULL
            AND completed_by_worker_id IS NULL
            AND completed_adapter_kind IS NULL
            AND completed_model_id IS NULL
            AND completed_at IS NULL
        )
        OR (
            status = 'done'
            AND completed_at IS NOT NULL
            AND (
                (
                    completed_by_worker_id IS NOT NULL
                    AND completed_adapter_kind IS NOT NULL
                    AND completed_model_id IS NOT NULL
                )
                OR (
                    completed_run_id IS NULL
                    AND completed_by_worker_id IS NULL
                    AND completed_adapter_kind IS NULL
                    AND completed_model_id IS NULL
                )
            )
        )
    )
);

CREATE INDEX IF NOT EXISTS idx_mission_tasks_thread_seq
    ON mission_tasks(thread_id, seq);

CREATE INDEX IF NOT EXISTS idx_mission_tasks_completed
    ON mission_tasks(completed_by_worker_id, completed_model_id, completed_at)
    WHERE status = 'done' AND completed_by_worker_id IS NOT NULL;

-- 13. handoffs
CREATE TABLE IF NOT EXISTS handoffs (
    handoff_id TEXT PRIMARY KEY NOT NULL,
    worker_id TEXT NOT NULL REFERENCES workers(worker_id) ON DELETE CASCADE,
    from_generation INTEGER NOT NULL,
    to_generation INTEGER NOT NULL,
    trigger_kind TEXT NOT NULL CHECK (trigger_kind IN ('boundary', 'threshold', 'manual')),
    status TEXT NOT NULL CHECK (status IN ('pending', 'completed', 'failed')),
    summary_rel_path TEXT NOT NULL,
    cowork_linked INTEGER NOT NULL DEFAULT 0 CHECK (cowork_linked IN (0, 1)),
    announced_at TEXT NULL,
    error_message TEXT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_handoffs_one_pending
    ON handoffs(worker_id)
    WHERE status = 'pending';

CREATE UNIQUE INDEX IF NOT EXISTS uq_handoffs_one_completed_gen
    ON handoffs(worker_id, from_generation)
    WHERE status = 'completed';

-- 14. locks
CREATE TABLE IF NOT EXISTS locks (
    resource_name TEXT PRIMARY KEY NOT NULL,
    lease_id INTEGER NOT NULL,
    owner_worker_id TEXT NOT NULL,
    owner_connection_id TEXT NULL,
    reason TEXT NOT NULL DEFAULT '',
    ttl_sec INTEGER NOT NULL CHECK (ttl_sec BETWEEN 10 AND 3600),
    acquired_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_locks_expires
    ON locks(expires_at);

-- 15. lock_waiters
CREATE TABLE IF NOT EXISTS lock_waiters (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    resource_name TEXT NOT NULL,
    worker_id TEXT NOT NULL,
    connection_id TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    requested_ttl_sec INTEGER NOT NULL CHECK (requested_ttl_sec BETWEEN 10 AND 3600),
    enqueued_at TEXT NOT NULL,
    expires_at TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_lock_waiters_resource_worker
    ON lock_waiters(resource_name, worker_id);

CREATE INDEX IF NOT EXISTS idx_lock_waiters_fifo
    ON lock_waiters(resource_name, seq ASC);

CREATE INDEX IF NOT EXISTS idx_lock_waiters_conn
    ON lock_waiters(connection_id);

-- 16. skills
CREATE TABLE IF NOT EXISTS skills (
    slug TEXT PRIMARY KEY NOT NULL,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    file_rel_path TEXT NOT NULL UNIQUE,
    byte_size INTEGER NOT NULL CHECK (byte_size >= 0 AND byte_size <= 32768),
    sha256 TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

-- 17. worker_skills
CREATE TABLE IF NOT EXISTS worker_skills (
    worker_id TEXT NOT NULL REFERENCES workers(worker_id) ON DELETE CASCADE,
    skill_slug TEXT NOT NULL REFERENCES skills(slug) ON DELETE CASCADE,
    priority INTEGER NOT NULL DEFAULT 100,
    assigned_at TEXT NOT NULL,
    PRIMARY KEY (worker_id, skill_slug)
);

-- 18. worker_evaluations
CREATE TABLE IF NOT EXISTS worker_evaluations (
    eval_id TEXT PRIMARY KEY NOT NULL,
    target_kind TEXT NOT NULL CHECK (target_kind IN ('run', 'thread')),
    worker_id TEXT NOT NULL REFERENCES workers(worker_id) ON DELETE RESTRICT,
    room_id TEXT NOT NULL REFERENCES rooms(room_id) ON DELETE RESTRICT,
    thread_id TEXT NULL,
    run_id TEXT NULL,
    adapter_kind TEXT NOT NULL,
    model_id TEXT NOT NULL,
    score INTEGER NOT NULL CHECK (score BETWEEN 1 AND 5),
    dimensions_json TEXT NULL,
    comment TEXT NOT NULL DEFAULT '',
    evaluator_human_id TEXT NOT NULL REFERENCES humans(human_id) ON DELETE RESTRICT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (room_id, thread_id) REFERENCES threads(room_id, thread_id) ON DELETE RESTRICT,
    FOREIGN KEY (room_id, worker_id, run_id) REFERENCES worker_runs(room_id, worker_id, run_id) ON DELETE RESTRICT,
    CHECK (
        (target_kind = 'run' AND run_id IS NOT NULL AND thread_id IS NULL)
        OR (target_kind = 'thread' AND thread_id IS NOT NULL AND run_id IS NULL)
    )
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_eval_evaluator_run
    ON worker_evaluations(evaluator_human_id, run_id)
    WHERE target_kind = 'run';

CREATE UNIQUE INDEX IF NOT EXISTS uq_eval_evaluator_thread_worker
    ON worker_evaluations(evaluator_human_id, thread_id, worker_id)
    WHERE target_kind = 'thread';

CREATE INDEX IF NOT EXISTS idx_eval_worker_room
    ON worker_evaluations(worker_id, room_id, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_eval_model_room
    ON worker_evaluations(adapter_kind, model_id, room_id, updated_at DESC);

-- 19. room_ambient_workers
CREATE TABLE IF NOT EXISTS room_ambient_workers (
    room_id TEXT NOT NULL REFERENCES rooms(room_id) ON DELETE CASCADE,
    worker_id TEXT NOT NULL REFERENCES workers(worker_id) ON DELETE CASCADE,
    enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    listen_worker_messages INTEGER NOT NULL DEFAULT 0 CHECK (listen_worker_messages IN (0, 1)),
    debounce_ms INTEGER NOT NULL DEFAULT 1500 CHECK (debounce_ms BETWEEN 500 AND 10000),
    cooldown_sec INTEGER NOT NULL DEFAULT 15 CHECK (cooldown_sec BETWEEN 5 AND 300),
    interjection_policy_md TEXT NOT NULL DEFAULT '',
    last_triggered_at TEXT NULL,
    updated_by_human_id TEXT NOT NULL REFERENCES humans(human_id) ON DELETE RESTRICT,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (room_id, worker_id)
);

CREATE INDEX IF NOT EXISTS idx_room_ambient_enabled
    ON room_ambient_workers(room_id)
    WHERE enabled = 1;

-- 20. pending_file_deletions (structured room/attachment deletion outbox + job_id lease + quarantine, REQ-014/015)
CREATE TABLE IF NOT EXISTS pending_file_deletions (
    path_rel TEXT PRIMARY KEY NOT NULL,
    job_id TEXT NOT NULL UNIQUE,
    target_kind TEXT NOT NULL CHECK (target_kind IN ('attachment_file', 'room_dir', 'quarantined')),
    room_id TEXT NOT NULL,
    attachment_id TEXT NULL,
    created_at TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    claim_token TEXT NULL,
    lease_expires_at TEXT NULL,
    last_error TEXT NULL,
    CHECK (
        typeof(path_rel) = 'text'
        AND typeof(job_id) = 'text'
        AND typeof(target_kind) = 'text'
        AND typeof(room_id) = 'text'
        AND (attachment_id IS NULL OR typeof(attachment_id) = 'text')
        AND typeof(created_at) = 'text'
        AND typeof(attempts) = 'integer'
        AND (claim_token IS NULL OR typeof(claim_token) = 'text')
        AND (lease_expires_at IS NULL OR typeof(lease_expires_at) = 'text')
        AND (last_error IS NULL OR typeof(last_error) = 'text')
    ),
    CHECK (
        (claim_token IS NULL AND lease_expires_at IS NULL)
        OR (claim_token IS NOT NULL AND lease_expires_at IS NOT NULL)
    ),
    CHECK (
        (
            target_kind = 'attachment_file'
            AND attachment_id IS NOT NULL
            AND path_rel = 'files/' || room_id || '/' || attachment_id
        )
        OR (
            target_kind = 'room_dir'
            AND attachment_id IS NULL
            AND path_rel = 'files/' || room_id
        )
        OR (
            target_kind = 'quarantined'
            AND last_error IS NOT NULL
        )
    )
);

-- Prevent reusing a room_id or attachment storage path while non-quarantined outbox deletion jobs
-- are still pending/in-flight on disk (REQ-016 R2).
CREATE TRIGGER IF NOT EXISTS trg_rooms_block_pending_deletion_reuse
BEFORE INSERT ON rooms
WHEN EXISTS (
    SELECT 1 FROM pending_file_deletions
    WHERE target_kind != 'quarantined'
      AND room_id = NEW.room_id
)
BEGIN
    SELECT RAISE(ABORT, 'ERR_ROOM_DELETION_PENDING');
END;

CREATE TRIGGER IF NOT EXISTS trg_rooms_block_pending_deletion_reuse_update
BEFORE UPDATE OF room_id ON rooms
WHEN NEW.room_id != OLD.room_id
  AND EXISTS (
      SELECT 1 FROM pending_file_deletions
      WHERE target_kind != 'quarantined'
        AND room_id = NEW.room_id
  )
BEGIN
    SELECT RAISE(ABORT, 'ERR_ROOM_DELETION_PENDING');
END;

CREATE TRIGGER IF NOT EXISTS trg_attachments_block_pending_deletion_reuse
BEFORE INSERT ON attachments
WHEN EXISTS (
    SELECT 1 FROM pending_file_deletions
    WHERE target_kind != 'quarantined'
      AND (
          (target_kind = 'room_dir' AND room_id = NEW.room_id)
          OR path_rel = NEW.stored_rel_path
      )
)
BEGIN
    SELECT RAISE(ABORT, 'ERR_ROOM_DELETION_PENDING');
END;

CREATE TRIGGER IF NOT EXISTS trg_attachments_block_pending_deletion_reuse_update
BEFORE UPDATE OF attachment_id, room_id, stored_rel_path ON attachments
WHEN (
    NEW.attachment_id != OLD.attachment_id
    OR NEW.room_id != OLD.room_id
    OR NEW.stored_rel_path != OLD.stored_rel_path
)
  AND EXISTS (
      SELECT 1 FROM pending_file_deletions
      WHERE target_kind != 'quarantined'
        AND (
            (target_kind = 'room_dir' AND room_id = NEW.room_id)
            OR path_rel = NEW.stored_rel_path
        )
  )
BEGIN
    SELECT RAISE(ABORT, 'ERR_ROOM_DELETION_PENDING');
END;
