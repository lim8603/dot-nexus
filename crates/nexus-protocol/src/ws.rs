//! WebSocket JSON frame contracts for `WS /ws/ui` and `WS /ws/worker` (`interface_contract.md` §3).

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::ErrorBody;
use crate::secret::SecretToken;
use crate::types::{
    AdapterKind, ContextMetricKind, ExecutionMode, HandoffTriggerKind, HumanIdentity,
    HumanPresenceDto, KillSwitchStateDto, LockWaiterDto, MessageDto, MissionPhase, ResourceLockDto,
    RoomSummary, RunTriggerKind, ThreadSummary, TokenUsage, WorkerMode, WorkerRunDto,
    WorkerRunStatus, WorkerStatus, WorkerSummary,
};

/// Server -> Client frames on `WS /ws/ui` (Human-only channel).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload")]
pub enum UiServerFrame {
    /// Initial workspace state snapshot upon WS connection.
    #[serde(rename = "snapshot.init")]
    SnapshotInit(UiSnapshotInit),
    /// Online Human presence changed.
    #[serde(rename = "human.presence_updated")]
    HumanPresenceUpdated {
        /// Active online Human list.
        humans_online: Vec<HumanPresenceDto>,
    },
    /// Room metadata, leader, or turn budget changed.
    #[serde(rename = "room.updated")]
    RoomUpdated(RoomSummary),
    /// Room ambient listener configuration changed.
    #[serde(rename = "ambient.updated")]
    AmbientUpdated {
        /// Room identifier.
        room_id: String,
        /// Number of enabled ambient workers.
        ambient_worker_count: u32,
        /// Enabled ambient workers in `worker_id` order.
        ambient_worker_ids: Vec<String>,
    },
    /// New persisted message committed to SQLite.
    #[serde(rename = "message.created")]
    MessageCreated(MessageDto),
    /// Ephemeral streaming delta (never emitted for ambient runs prior to final verdict).
    #[serde(rename = "message.stream_delta")]
    MessageStreamDelta {
        /// Run identifier producing the delta.
        run_id: String,
        /// Room identifier.
        room_id: String,
        /// Optional thread identifier.
        thread_id: Option<String>,
        /// Worker identifier.
        worker_id: String,
        /// Incremental text chunk.
        delta: String,
    },
    /// New thread created.
    #[serde(rename = "thread.created")]
    ThreadCreated(ThreadSummary),
    /// Thread status, approval metadata, or turn usage changed.
    #[serde(rename = "thread.updated")]
    ThreadUpdated(ThreadSummary),
    /// Mission task list updated.
    #[serde(rename = "mission_tasks.updated")]
    MissionTasksUpdated {
        /// Owning thread identifier.
        thread_id: String,
    },
    /// Worker connectivity, context %, or status changed.
    #[serde(rename = "worker.updated")]
    WorkerUpdated(WorkerSummary),
    /// Worker run status transitioned.
    #[serde(rename = "worker_run.updated")]
    WorkerRunUpdated(WorkerRunDto),
    /// Lock ownership or FIFO waiter queue changed.
    #[serde(rename = "lock.updated")]
    LockUpdated {
        /// All active locks.
        locks: Vec<ResourceLockDto>,
        /// All active FIFO waiters.
        waiters: Vec<LockWaiterDto>,
        /// Monotonic SQLite commit revision (`hub_state.lock_revision`, `REQ-045 R2`).
        #[serde(default)]
        revision: u64,
    },
    /// Global or room Kill Switch changed.
    #[serde(rename = "kill_switch.updated")]
    KillSwitchUpdated(KillSwitchStateDto),
    /// Skills catalog or assignment changed.
    #[serde(rename = "skills.updated")]
    SkillsUpdated {},
    /// Two-phase handoff progressed or completed.
    #[serde(rename = "handoff.updated")]
    HandoffUpdated {
        /// Worker identifier.
        worker_id: String,
        /// Handoff identifier.
        handoff_id: String,
        /// Current status string.
        status: String,
    },
    /// Slow WS consumer lagged behind the hub event bus and missed events; server immediately
    /// follows this frame with WS Close `4002` so the client reconnects (`snapshot.init`) and
    /// replays missed messages via `GET /api/v1/rooms/{room_id}/messages?after_seq=...` (`REQ-026 R4`).
    #[serde(rename = "resync.required")]
    ResyncRequired {
        /// Number of broadcast events dropped for this slow consumer.
        skipped_events: u64,
        /// Machine-readable cause string (e.g., `"event_buffer_lagged"`).
        reason: String,
    },
}

/// Initial workspace snapshot payload for `WS /ws/ui`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UiSnapshotInit {
    /// Authenticated Human identity for this socket.
    pub me: HumanIdentity,
    /// Currently online Human accounts.
    pub humans_online: Vec<HumanPresenceDto>,
    /// Existing rooms.
    pub rooms: Vec<RoomSummary>,
    /// Registered workers.
    pub workers: Vec<WorkerSummary>,
    /// Active shared resource locks.
    pub locks: Vec<ResourceLockDto>,
    /// Active FIFO lock waiters.
    pub waiters: Vec<LockWaiterDto>,
    /// Monotonic SQLite commit revision for `(locks, waiters)` (`hub_state.lock_revision`,
    /// `REQ-045 R2`).
    #[serde(default)]
    pub lock_revision: u64,
    /// Current global and room Kill Switch state.
    pub kill_switch: KillSwitchStateDto,
}

/// Client -> Server frames on `WS /ws/ui`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload")]
pub enum UiClientFrame {
    /// Subscribes the UI connection to updates for a specific room.
    #[serde(rename = "room.subscribe")]
    RoomSubscribe {
        /// Target room identifier.
        room_id: String,
    },
}

/// Client -> Server frames on `WS /ws/worker` (`dot-nexus agent` and `dot-nexus mcp`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload")]
pub enum WorkerClientFrame {
    /// Initial registration and reconnection reconciliation handshake.
    #[serde(rename = "worker.register")]
    Register(WorkerRegisterPayload),
    /// Periodic worker heartbeat and context utilization update.
    #[serde(rename = "worker.heartbeat")]
    Heartbeat(WorkerHeartbeatPayload),
    /// Worker acknowledged dispatch and started adapter invocation.
    #[serde(rename = "run.started")]
    RunStarted {
        /// Run identifier.
        run_id: String,
        /// Connection epoch.
        conn_epoch: u64,
        /// Session generation.
        generation: u64,
    },
    /// Incremental output chunk from an active adapter run.
    #[serde(rename = "run.stream_delta")]
    RunStreamDelta {
        /// Run identifier.
        run_id: String,
        /// Connection epoch.
        conn_epoch: u64,
        /// Session generation.
        generation: u64,
        /// Text delta.
        delta: String,
    },
    /// Successful adapter completion payload.
    #[serde(rename = "run.completed")]
    RunCompleted(RunCompletedPayload),
    /// Failed adapter execution payload.
    #[serde(rename = "run.failed")]
    RunFailed {
        /// Run identifier.
        run_id: String,
        /// Connection epoch.
        conn_epoch: u64,
        /// Session generation.
        generation: u64,
        /// Failure code or summary.
        error_message: String,
    },
    /// Handoff Phase 1 summary persisted to `.nexus/handoffs/`.
    #[serde(rename = "handoff.phase1_saved")]
    HandoffPhase1Saved {
        /// Handoff identifier.
        handoff_id: String,
        /// Connection epoch.
        conn_epoch: u64,
        /// Source generation `#N`.
        from_generation: u64,
        /// Relative summary file path under `.nexus/handoffs/`.
        summary_rel_path: String,
        /// Whether `.cowork/` context was detected and linked.
        cowork_linked: bool,
        /// Optional trigger kind for daemon-initiated threshold handoffs (`ADR-005`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        trigger_kind: Option<HandoffTriggerKind>,
        /// Structured 5-section summary markdown to persist atomically under hub
        /// `.nexus/handoffs/<worker_id>/<handoff_id>.md` (Tier 2 safe, `ADR-005`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary_md: Option<String>,
        /// Optional originating room ID for persisted announcement routing (`REQ-073 R7`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        room_id: Option<String>,
    },
    /// Handoff Phase 2 atomic commit request (`#N -> #N+1`).
    #[serde(rename = "handoff.commit")]
    HandoffCommit {
        /// Handoff identifier.
        handoff_id: String,
        /// Connection epoch.
        conn_epoch: u64,
        /// Source generation `#N`.
        from_generation: u64,
        /// Fresh session handle for generation `#N+1`.
        new_session_handle: Option<String>,
    },
    /// Unrecoverable handoff failure notification prior to commit (`ADR-005`).
    #[serde(rename = "handoff.failed")]
    HandoffFailed {
        /// Handoff identifier.
        handoff_id: String,
        /// Connection epoch.
        conn_epoch: u64,
        /// Source generation `#N`.
        from_generation: u64,
        /// Human-readable failure reason.
        error_message: String,
    },
}

/// Registration payload sent by `dot-nexus agent` or `dot-nexus mcp`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerRegisterPayload {
    /// Fixed worker identifier.
    pub worker_id: String,
    /// Human-readable display name.
    pub display_name: String,
    /// Daemon or MCP-only mode.
    pub mode: WorkerMode,
    /// Adapter implementation kind.
    pub adapter_kind: AdapterKind,
    /// Active model identifier.
    pub model_id: String,
    /// Whether the adapter enforces read-only plan isolation.
    pub supports_readonly_plan: bool,
    /// Hostname of the worker machine.
    pub host_name: String,
    /// OS and architecture descriptor (e.g., `windows/x86_64`).
    pub os_arch: String,
    /// Worktree directory path outside `.nexus/`.
    pub worktree_path: Option<String>,
    /// Ephemeral process instance identifier for graceful reconnect reconciliation.
    pub instance_id: String,
    /// Optional one-time Admin takeover ticket (`dnx_t_...`).
    pub takeover_ticket: Option<SecretToken>,
    /// Run IDs still executing locally upon reconnect.
    #[serde(default)]
    pub active_run_ids: Vec<String>,
}

/// Heartbeat payload sent by a connected worker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkerHeartbeatPayload {
    /// Active connection epoch.
    pub conn_epoch: u64,
    /// Active session generation.
    pub generation: u64,
    /// Current worker status.
    pub status: WorkerStatus,
    /// Context utilization percentage (`0.0..=100.0`).
    pub context_pct: Option<f32>,
    /// Exact vs estimated context metric kind.
    pub context_metric_kind: Option<ContextMetricKind>,
    /// Completed turn count in the current generation.
    pub turn_count_in_gen: u32,
}

/// Adapter run completion payload sent by a worker daemon.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunCompletedPayload {
    /// Run identifier.
    pub run_id: String,
    /// Connection epoch.
    pub conn_epoch: u64,
    /// Session generation bound to this run.
    pub generation: u64,
    /// Final markdown response body (or `[[NO_REPLY]]` for ambient suppression).
    pub final_text: String,
    /// Optional separated reasoning trace (DeepSeek-R1 / Qwen3).
    pub reasoning_text: Option<String>,
    /// Updated backend session handle, if any.
    pub session_handle: Option<String>,
    /// Optional token usage counters.
    pub usage: Option<TokenUsage>,
    /// Updated context percentage.
    pub context_pct: Option<f32>,
    /// Context metric precision kind.
    pub context_metric_kind: Option<ContextMetricKind>,
    /// Requests the hub to atomically reserve a `threshold` handoff (`handoff_requested = 1`) in
    /// the same SQLite transaction as `run.completed` so no queued run can be promoted onto the
    /// retiring generation `#N` before `handoff.trigger` (`REQ-073 R2/R6`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub request_handoff: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// Server -> Client frames on `WS /ws/worker`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload")]
pub enum WorkerServerFrame {
    /// Registration acknowledgement and reconnect reconciliation outcome.
    #[serde(rename = "worker.registered")]
    Registered(WorkerRegisteredPayload),
    /// New execution dispatch queued via `DispatchFence` + `WorkerOutboundGate`.
    #[serde(rename = "dispatch.request")]
    DispatchRequest(DispatchRequestPayload),
    /// Cancellation command for a queued or running execution.
    #[serde(rename = "dispatch.cancel")]
    DispatchCancel(DispatchCancelPayload),
    /// Durable commit acknowledgement for `run.completed` or `run.failed` (`REQ-047 R2`).
    #[serde(rename = "run.acked")]
    RunAcked(RunAckedPayload),
    /// Trigger two-phase context handoff.
    #[serde(rename = "handoff.trigger")]
    HandoffTrigger {
        /// Handoff identifier.
        handoff_id: String,
        /// Trigger reason string.
        trigger_kind: String,
        /// Source generation `#N`.
        from_generation: u64,
        /// Optional Human/leader note.
        note: Option<String>,
        /// Recent room context messages (up to 30, `BlindGuard`-filtered) for Phase 1 fallback
        /// and Phase 2 bootstrap (`ADR-005`, `US-006 AC-3`).
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        recent_context: Vec<Value>,
        /// Previous completed handoff summary markdown for fallback continuity, if any.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        previous_summary_md: Option<String>,
    },
    /// Durable persistence acknowledgement for `handoff.phase1_saved` (`ADR-005`).
    #[serde(rename = "handoff.phase1_acked")]
    HandoffPhase1Acked {
        /// Handoff identifier.
        handoff_id: String,
        /// Source generation `#N`.
        from_generation: u64,
        /// Canonical relative summary file path under `.nexus/handoffs/`.
        summary_rel_path: String,
    },
    /// Idempotent acknowledgement that handoff `#N -> #N+1` committed.
    #[serde(rename = "handoff.committed")]
    HandoffCommitted {
        /// Handoff identifier.
        handoff_id: String,
        /// New active generation `#N+1`.
        active_generation: u64,
    },
    /// Durable acknowledgement that `handoff.failed` closed or reconciled the handoff (`REQ-073 R5`).
    #[serde(rename = "handoff.failed_acked")]
    HandoffFailedAcked {
        /// Handoff identifier.
        handoff_id: String,
    },
    /// Notification that this worker was atomically promoted to lock owner.
    #[serde(rename = "lock.promoted")]
    LockPromoted {
        /// Shared resource name.
        resource_name: String,
        /// Newly granted lock including fresh Fencing Token `lease_id`.
        lock: ResourceLockDto,
    },
    /// Synchronized SHA-256-verified skill payloads assigned to this worker.
    #[serde(rename = "skills.synced")]
    SkillsSynced {
        /// Ordered verified skills.
        skills: Vec<SyncedSkillPayload>,
    },
    /// Protocol or conflict error frame.
    #[serde(rename = "error")]
    Error(ErrorBody),
}

/// Pending handoff descriptor returned during `worker.registered` recovery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingHandoffInfo {
    /// Handoff identifier.
    pub handoff_id: String,
    /// Source generation `#N`.
    pub from_generation: u64,
    /// Persisted Phase 1 summary path under `.nexus/handoffs/`.
    pub summary_rel_path: String,
    /// Persisted Phase 1 summary markdown loaded from `.nexus/handoffs/` so Tier 2 daemons
    /// can safely retry Phase 2 bootstrap without direct hub filesystem access (`ADR-005`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary_md: Option<String>,
}

/// Rebound run entry reconciled upon graceful reconnect (`REQ-003 R6`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReboundRun {
    /// Run identifier rebound to the new `connection_id`.
    pub run_id: String,
    /// Generation bound to the run.
    pub generation: u64,
}

/// Verified skill content synced to a worker daemon.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncedSkillPayload {
    /// Skill slug.
    pub slug: String,
    /// Human-readable skill name.
    pub name: String,
    /// Verified markdown instructions.
    pub content_md: String,
    /// Pinned SHA-256 hex digest.
    pub sha256: String,
}

/// Hub response to `worker.register`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerRegisteredPayload {
    /// Unique connection identifier for this WS session.
    pub connection_id: String,
    /// Monotonic connection epoch.
    pub conn_epoch: u64,
    /// Ephemeral connection-bound REST token (`dnx_c_...`).
    pub conn_token: SecretToken,
    /// Authoritative active session generation.
    pub active_generation: u64,
    /// Authoritative active session handle, if any.
    pub active_session_handle: Option<String>,
    /// Assigned verified skills.
    pub assigned_skills: Vec<SyncedSkillPayload>,
    /// Unfinished Phase 1 handoff requiring Phase 2 recovery, if any.
    pub pending_handoff: Option<PendingHandoffInfo>,
    /// Runs atomically rebound to the new connection.
    pub rebound_runs: Vec<ReboundRun>,
    /// Runs already committed as terminal (`succeeded` or `failed`) prior to reconnect so the
    /// daemon can drop its buffered outcome idempotently without re-submitting (`REQ-047 R2`).
    #[serde(default)]
    pub acknowledged_run_ids: Vec<String>,
    /// Terminal commit status for each run in `acknowledged_run_ids` so the daemon applies
    /// session handles and context metrics ONLY for `succeeded` runs (`REQ-050 R2`).
    #[serde(default)]
    pub acknowledged_runs: Vec<RunAckedPayload>,
    /// Runs cancelled while disconnected (must be killed and tombstoned locally).
    pub cancelled_run_ids: Vec<String>,
    /// Runs unknown to the hub (must be killed locally).
    pub unknown_run_ids: Vec<String>,
    /// Current Kill Switch state.
    pub kill_switch: KillSwitchStateDto,
}

/// Hub commit acknowledgement payload for `run.completed` / `run.failed` (`REQ-047 R2`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunAckedPayload {
    /// Run identifier whose terminal outcome has been committed in SQLite.
    pub run_id: String,
    /// Committed terminal status (`succeeded`, `failed`, or `cancelled`).
    pub status: WorkerRunStatus,
}

/// Hub -> Worker dispatch payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DispatchRequestPayload {
    /// Run identifier (UUID v7).
    pub run_id: String,
    /// Session generation for this execution.
    pub generation: u64,
    /// Normal or enforced `ReadOnlyPlan` execution mode.
    pub execution_mode: ExecutionMode,
    /// Target room identifier.
    pub room_id: String,
    /// Optional thread identifier.
    pub thread_id: Option<String>,
    /// Trigger kind.
    pub trigger_kind: RunTriggerKind,
    /// Mission phase when `trigger_kind == Mission`.
    pub mission_phase: Option<MissionPhase>,
    /// Assigned mission task ID, if executing a specific mission task.
    pub mission_task_id: Option<String>,
    /// Assigned mission task revision (`REQ-008 R1`).
    pub mission_task_revision: Option<u32>,
    /// Prompt markdown instruction.
    pub prompt_md: String,
    /// Room ambient interjection policy, if `trigger_kind == Ambient`.
    pub ambient_policy_md: Option<String>,
    /// Recent context messages already filtered through `BlindGuard`.
    pub recent_context: Vec<Value>,
    /// Verified skill payloads to inject.
    pub assigned_skills: Vec<SyncedSkillPayload>,
    /// Authoritative session handle to resume, if any.
    pub session_handle: Option<String>,
    /// Whether blind isolation applies to this thread.
    pub blind_mode: bool,
}

/// Cancellation cause communicated in `dispatch.cancel`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CancelReason {
    /// Admin triggered room or global Kill Switch.
    KillSwitch,
    /// Absolute thread deadline or execution timeout expired.
    Timeout,
    /// Owning thread was cancelled.
    ThreadCancelled,
}

/// Hub -> Worker cancellation command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DispatchCancelPayload {
    /// Run identifier to cancel and tombstone.
    pub run_id: String,
    /// Cancellation reason.
    pub reason: CancelReason,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        CancelReason, DispatchCancelPayload, UiClientFrame, UiServerFrame, WorkerServerFrame,
    };

    #[test]
    fn ws_frames_use_type_and_payload_envelope() {
        let ui_frame = UiClientFrame::RoomSubscribe {
            room_id: "general".to_owned(),
        };
        let encoded = serde_json::to_value(&ui_frame).expect("encode ui frame");
        assert_eq!(
            encoded,
            json!({
                "type": "room.subscribe",
                "payload": { "room_id": "general" }
            })
        );

        let skills_frame = UiServerFrame::SkillsUpdated {};
        let encoded_skills = serde_json::to_value(&skills_frame).expect("encode skills frame");
        assert_eq!(
            encoded_skills,
            json!({
                "type": "skills.updated",
                "payload": {}
            })
        );
        let decoded_skills: UiServerFrame =
            serde_json::from_value(encoded_skills).expect("decode skills frame");
        assert_eq!(decoded_skills, UiServerFrame::SkillsUpdated {});

        let worker_frame = WorkerServerFrame::DispatchCancel(DispatchCancelPayload {
            run_id: "run-123".to_owned(),
            reason: CancelReason::KillSwitch,
        });
        let encoded_worker = serde_json::to_value(&worker_frame).expect("encode worker frame");
        assert_eq!(
            encoded_worker,
            json!({
                "type": "dispatch.cancel",
                "payload": { "run_id": "run-123", "reason": "kill_switch" }
            })
        );
    }
}
