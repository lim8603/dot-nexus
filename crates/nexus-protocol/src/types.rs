//! Shared domain enums and HTTP/WS DTOs across `dot-nexus` crates.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::secret::SecretToken;

/// Role assigned to a Human account (`FR-019`, `ADR-002`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HumanRole {
    /// Full hub administration and emergency control privileges.
    Admin,
    /// Standard collaborative participant with owner-scoped thread/evaluation controls.
    Member,
}

/// Three-tier runtime authorization scope (`ADR-002`, `BR-007`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActorScope {
    /// Human administrator.
    Admin,
    /// Standard Human member.
    Member,
    /// Authenticated worker connection (`dnx_c_`).
    Worker,
}

/// Message sender classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SenderType {
    /// Message authored by a Human account.
    Human,
    /// Message authored by a registered Worker.
    Worker,
    /// Hub-generated system notification or deterministic fallback report.
    System,
}

/// Dynamic room leader classification (`BR-003`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeaderType {
    /// No active room leader assigned.
    None,
    /// A Human account holds leadership.
    Human,
    /// A Worker holds leadership.
    Worker,
}

/// Worker operational mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerMode {
    /// Full `dot-nexus agent` daemon capable of receiving pushed dispatches.
    Daemon,
    /// `dot-nexus mcp` stdio bridge with background WS heartbeat only.
    McpOnly,
}

/// Live connectivity and execution state of a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerStatus {
    /// Connected and ready for dispatch.
    Idle,
    /// Connected and actively executing a run.
    Busy,
    /// Disconnected from hub.
    Offline,
}

/// Supported CLI/LLM backend adapter kinds (`ADR-003`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdapterKind {
    /// Anthropic Claude Code CLI adapter.
    ClaudeCode,
    /// OpenAI Codex CLI adapter.
    Codex,
    /// Google Gemini CLI adapter.
    Gemini,
    /// Local/LAN OpenAI-compatible HTTP SSE adapter (Ollama, vLLM, etc.).
    OpenAiCompatible,
    /// Generic command-line wrapper adapter.
    GenericCommand,
}

/// Whether context window usage percentage is exact or estimated (`ASM-003`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextMetricKind {
    /// Measured directly from provider token accounting.
    Exact,
    /// Estimated from cumulative byte/turn heuristics.
    Estimated,
}

/// Execution privilege boundary requested for an adapter invocation (`ADR-003`, `BR-008`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionMode {
    /// Normal execution mode permitting workspace actions.
    Normal,
    /// Enforced read-only planning mode for gated mission `Planning`.
    ReadOnlyPlan,
}

/// Collaboration thread archetype (`ADR-006`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThreadKind {
    /// Standard reply thread.
    Chat,
    /// Parallel multi-worker question with optional blind isolation (`FR-014`).
    ParallelAsk,
    /// Moderator-led roundtable debate (`FR-015`).
    Debate,
    /// Autonomous multi-task mission with optional plan approval gate (`FR-015`, `BR-008`).
    Mission,
}

/// Thread orchestration lifecycle state (`domain_model.md` §3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThreadStatus {
    /// Active `chat` or `parallel_ask` thread.
    Open,
    /// Debate initialization or mission plan drafting.
    Planning,
    /// Mission plan frozen pending `Human(Owner|Admin)` CAS approval.
    AwaitingApproval,
    /// Debate rounds or approved mission tasks actively executing.
    Executing,
    /// Execution or planning paused (timer frozen).
    Paused,
    /// Reserved conclusion turn in progress.
    Summarizing,
    /// Thread finished normally (or via deterministic conclusion fallback).
    Completed,
    /// Terminated because autonomous turn budget reached `regular_turn_cap`.
    BudgetExhausted,
    /// Terminated because absolute `deadline_at` was reached.
    TimedOut,
    /// Cancelled by Human owner or Admin Kill Switch.
    Cancelled,
}

impl ThreadStatus {
    /// Returns `true` if the thread is in a terminal state.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::BudgetExhausted | Self::TimedOut | Self::Cancelled
        )
    }
}

/// Mission orchestration phase attached immutably to a `WorkerRun` (`REQ-006 R1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MissionPhase {
    /// Read-only plan drafting phase.
    Planning,
    /// Approved task execution phase.
    Executing,
    /// Final reserved summary phase.
    Summarizing,
}

/// Mission checklist item status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MissionTaskStatus {
    /// Pending execution.
    Todo,
    /// Actively being worked on.
    InProgress,
    /// Completed with verified evidence or Human override.
    Done,
    /// Blocked awaiting intervention or dependency.
    Blocked,
    /// Cancelled before completion.
    Cancelled,
}

/// Structured outcome recorded on `worker_runs.mission_task_outcome` (`REQ-009 R1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MissionTaskOutcome {
    /// Worker reported valid `nexus-task-result` with `outcome = "done"`.
    Done,
    /// Worker reported partial progress.
    InProgress,
    /// Worker reported a blocker.
    Blocked,
    /// Missing, malformed, or mismatched `nexus-task-result` block.
    Invalid,
}

/// Event source that triggered a worker run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunTriggerKind {
    /// Direct `@worker-id` mention.
    Mention,
    /// Parallel Ask thread dispatch.
    ParallelAsk,
    /// Roundtable debate turn.
    Debate,
    /// Autonomous mission turn.
    Mission,
    /// Room-scoped ambient listener interjection (`FR-020`).
    Ambient,
    /// Context handoff summary/bootstrap run (`ADR-005`).
    Handoff,
}

/// Lifecycle state of an individual `WorkerRun`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerRunStatus {
    /// Reserved atomically in SQLite awaiting outbound dispatch.
    Queued,
    /// Dispatched to worker connection and currently executing.
    Running,
    /// Completed successfully.
    Succeeded,
    /// Failed due to adapter, timeout, or transport error.
    Failed,
    /// Cancelled via Kill Switch, timeout, or thread cancellation.
    Cancelled,
    /// Blocked because room autonomous turn budget or fan-out cap was exceeded (`BR-006`, `ADR-006`).
    BlockedBudget,
}

impl WorkerRunStatus {
    /// Returns `true` if the run has reached a terminal state.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Cancelled | Self::BlockedBudget
        )
    }

    /// Returns the canonical snake_case SQL/wire representation of this status.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::BlockedBudget => "blocked_budget",
        }
    }

    /// Parses a canonical snake_case wire/SQL status string.
    #[must_use]
    pub fn parse_str(raw: &str) -> Option<Self> {
        match raw {
            "queued" => Some(Self::Queued),
            "running" => Some(Self::Running),
            "succeeded" => Some(Self::Succeeded),
            "failed" => Some(Self::Failed),
            "cancelled" => Some(Self::Cancelled),
            "blocked_budget" => Some(Self::BlockedBudget),
            _ => None,
        }
    }
}

/// Two-phase context handoff state (`ADR-005`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HandoffStatus {
    /// Phase 1 summary persisted; awaiting Phase 2 session commit.
    Pending,
    /// Atomically committed to `#N+1` generation.
    Completed,
    /// Handoff aborted or failed prior to commit.
    Failed,
}

/// Reason a context handoff was initiated (`ADR-005`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HandoffTriggerKind {
    /// Explicit Human or Room Leader request.
    #[default]
    Manual,
    /// Task or thread boundary reset (lightweight summary permitted).
    Boundary,
    /// Automatic context utilization or turn threshold reached.
    #[serde(alias = "auto")]
    Threshold,
}

impl HandoffTriggerKind {
    /// Returns the canonical SQLite / wire string representation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Manual => "manual",
            Self::Boundary => "boundary",
            Self::Threshold => "threshold",
        }
    }
}

/// Action submitted to `POST /api/v1/threads/:thread_id/approve` (`REQ-007 R3`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalAction {
    /// Approve the frozen plan and enter `Executing`.
    Approve,
    /// Return to `Planning` with optional revision note.
    Revise,
    /// Cancel the mission thread without executing.
    Cancel,
}

/// Scope for Kill Switch and Resume operations (`BR-006`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KillSwitchScope {
    /// Applies to a single room.
    Room,
    /// Applies across the entire hub.
    Global,
}

/// Target granularity for a Human evaluation (`FR-018`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvalTargetKind {
    /// Evaluates a single terminal `WorkerRun`.
    Run,
    /// Evaluates a participant worker in a terminal `Thread`.
    Thread,
}

/// Token consumption accounting returned by an adapter invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct TokenUsage {
    /// Prompt / input tokens processed.
    pub input_tokens: u64,
    /// Generated / output tokens produced.
    pub output_tokens: u64,
    /// Prompt cache creation tokens, if reported.
    pub cache_creation_input_tokens: u64,
    /// Prompt cache read tokens, if reported.
    pub cache_read_input_tokens: u64,
}

/// Context window utilization reported by an adapter (`ADR-005`).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ContextMetric {
    /// Exact percentage derived from provider token counters.
    Exact {
        /// Percentage of context window consumed (`0.0..=100.0`).
        pct: f32,
    },
    /// Heuristic percentage derived from cumulative bytes and turn count.
    Estimated {
        /// Estimated percentage consumed (`0.0..=100.0`).
        pct: f32,
        /// Completed turns in the current generation.
        turns: u32,
    },
}

/// Response body for `GET /api/v1/health`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthResponse {
    /// Always `"ok"` when the hub HTTP server is responsive.
    pub status: String,
    /// Hub crate version.
    pub version: String,
    /// Numeric wire protocol version.
    pub protocol_version: u32,
    /// Whether TLS (HTTPS/WSS) is active on the listener.
    pub tls_enabled: bool,
    /// Current server timestamp in UTC.
    pub timestamp_utc: DateTime<Utc>,
}

/// Response body for `GET /api/v1/auth/mode`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthModeResponse {
    /// Whether token/session authentication is enforced (`false` only under `--no-auth`).
    pub auth_enabled: bool,
    /// Whether TLS (HTTPS/WSS) is enabled.
    pub tls_enabled: bool,
    /// Whether the hub was started via `dot-nexus up` (Tier 1 same-OS-user isolation notice, `SCR-001`).
    #[serde(default)]
    pub is_up_mode: bool,
}

/// Authenticated Human identity payload (`FR-019`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HumanIdentity {
    /// Stable human account identifier (e.g., `admin`, `alice`).
    pub human_id: String,
    /// Human-readable display name.
    pub display_name: String,
    /// Role within the hub (`admin` or `member`).
    pub role: HumanRole,
}

/// Online Human presence record broadcast over `WS /ws/ui` (`FR-019`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HumanPresenceDto {
    /// Human account identifier.
    pub human_id: String,
    /// Display name.
    pub display_name: String,
    /// Role.
    pub role: HumanRole,
    /// Currently subscribed room identifier, if any.
    pub active_room_id: Option<String>,
    /// Connection establishment timestamp.
    pub connected_at: DateTime<Utc>,
}

/// Room summary returned by `GET /api/v1/rooms` and `snapshot.init`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomSummary {
    /// Unique room identifier (`general` or UUID v7).
    pub room_id: String,
    /// Lowercase room slug.
    pub name: String,
    /// Room description.
    pub description: String,
    /// Current dynamic leader type.
    pub leader_type: LeaderType,
    /// Current dynamic leader identifier, if assigned.
    pub leader_id: Option<String>,
    /// Room autonomous turn budget ceiling (`0..=50`).
    pub turn_budget: u32,
    /// Autonomous dispatches consumed since last Human message.
    pub auto_turn_count: u32,
    /// Whether room-level Kill Switch is active.
    pub kill_switch: bool,
    /// Number of enabled ambient listener workers in this room (`0..=3`).
    pub ambient_worker_count: u32,
    /// Enabled ambient listener workers in `worker_id` order.
    #[serde(default)]
    pub ambient_worker_ids: Vec<String>,
}

/// Ambient listener settings of one worker in one room (`FR-020`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AmbientWorkerDto {
    /// Listened room.
    pub room_id: String,
    /// Listening worker.
    pub worker_id: String,
    /// Worker display name.
    pub display_name: String,
    /// Whether the worker currently listens (at most 3 enabled per room).
    pub enabled: bool,
    /// Whether messages from other workers also trigger it, spending the room turn budget.
    pub listen_worker_messages: bool,
    /// Quiet time after the last message before the worker is asked (`500..=10000`).
    pub debounce_ms: u32,
    /// Minimum time between two posted interjections (`5..=300`).
    pub cooldown_sec: u32,
    /// When to interject, as instructions to the worker. Empty means the built-in policy.
    pub interjection_policy_md: String,
    /// When the worker last posted an interjection. Silent runs do not count.
    pub last_triggered_at: Option<DateTime<Utc>>,
    /// Admin who last changed the settings.
    pub updated_by_human_id: String,
    /// Time of the last change.
    pub updated_at: DateTime<Utc>,
}

/// Response of `GET | PUT | DELETE /api/v1/admin/rooms/{room_id}/ambient-workers`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AmbientWorkersResponse {
    /// Listened room.
    pub room_id: String,
    /// All listeners of the room, enabled or not, in `worker_id` order.
    pub workers: Vec<AmbientWorkerDto>,
}

/// Request body for `PUT /api/v1/admin/rooms/{room_id}/ambient-workers`.
///
/// Omitted settings keep their stored value, or take the default for a new listener.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SetAmbientWorkerRequest {
    /// Worker to add or change.
    pub worker_id: String,
    /// See [`AmbientWorkerDto::enabled`] (default `true`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    /// See [`AmbientWorkerDto::listen_worker_messages`] (default `false`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listen_worker_messages: Option<bool>,
    /// See [`AmbientWorkerDto::debounce_ms`] (default `1500`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub debounce_ms: Option<u32>,
    /// See [`AmbientWorkerDto::cooldown_sec`] (default `15`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cooldown_sec: Option<u32>,
    /// See [`AmbientWorkerDto::interjection_policy_md`] (default empty, at most 8 KiB).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interjection_policy_md: Option<String>,
}

/// Message DTO shared across REST and WebSocket payloads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageDto {
    /// Message identifier (UUID v7).
    pub message_id: String,
    /// Owning room identifier.
    pub room_id: String,
    /// Optional thread identifier (`None` for main timeline).
    pub thread_id: Option<String>,
    /// Monotonic per-room sequence number (`BR-001`).
    pub seq_id: i64,
    /// Sender classification.
    pub sender_type: SenderType,
    /// Sender identifier (`human_id`, `@worker-id`, or `system`).
    pub sender_id: String,
    /// Resolved sender display name.
    pub sender_display_name: String,
    /// Markdown body.
    pub body_md: String,
    /// Linked file/media attachments committed with this message.
    #[serde(default)]
    pub attachments: Vec<AttachmentDto>,
    /// Creation timestamp.
    pub created_at: DateTime<Utc>,
    /// Whether an ambient listener posted this without being addressed (`FR-020`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub is_interjection: bool,
}

/// Attachment metadata DTO.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttachmentDto {
    /// Attachment identifier (UUID v7).
    pub attachment_id: String,
    /// Owning room identifier.
    pub room_id: String,
    /// Original sanitized filename.
    pub filename: String,
    /// Detected MIME type.
    pub mime_type: String,
    /// File size in bytes.
    pub byte_size: u64,
    /// SHA-256 hex digest.
    pub sha256: String,
    /// Whether inline rendering is safe (`false` forces download + CSP sandbox).
    pub is_inline_safe: bool,
}

/// Thread summary DTO.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadSummary {
    /// Thread identifier (UUID v7).
    pub thread_id: String,
    /// Owning room identifier.
    pub room_id: String,
    /// Thread archetype.
    pub kind: ThreadKind,
    /// Current orchestration state.
    pub status: ThreadStatus,
    /// Phase a paused thread returns to (`planning` or `executing`).
    pub paused_from_status: Option<ThreadStatus>,
    /// Machine-readable cause of the current pause.
    pub pause_reason: Option<String>,
    /// Creator human identifier.
    pub created_by: String,
    /// Optional moderator worker identifier.
    pub moderator_id: Option<String>,
    /// Debate progress and the pinned conclusion, absent for other thread kinds.
    #[serde(flatten)]
    pub debate: Option<Box<DebateProgress>>,
    /// Current plan version counter.
    pub plan_version: u32,
    /// Approved plan version counter, if approved.
    pub approved_plan_version: Option<u32>,
    /// Human identifier who approved the active plan (`REQ-006 R2`).
    pub approved_by_human_id: Option<String>,
    /// Display name of the approver.
    pub approved_by_display_name: Option<String>,
    /// Approval timestamp.
    pub approved_at: Option<DateTime<Utc>>,
    /// Configured maximum turns (`3..=100` for missions).
    pub max_turns: u32,
    /// Consumed turns so far.
    pub used_turns: u32,
}

/// Response progress for a worker participating in a Parallel Ask.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThreadResponseStatus {
    /// The worker has not reached a terminal outcome.
    Pending,
    /// The worker submitted an answer.
    Responded,
    /// The worker could not complete its run.
    Failed,
    /// The run was cancelled.
    Cancelled,
}

/// Worker progress as seen by a thread viewer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadParticipantDto {
    /// Stable worker identifier.
    pub worker_id: String,
    /// Current display name.
    pub display_name: String,
    /// The worker's answer state.
    pub response_status: ThreadResponseStatus,
    /// Failure or cancellation reason, when visible to the viewer.
    pub error_message: Option<String>,
}

/// Thread metadata and visible participant progress.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadDto {
    /// Shared thread summary.
    #[serde(flatten)]
    pub summary: ThreadSummary,
    /// Question card on the main timeline.
    pub root_message_id: Option<String>,
    /// Whether peer answers are hidden from workers while the thread is open.
    pub blind_mode: bool,
    /// Participants visible to the requesting actor.
    pub participants: Vec<ThreadParticipantDto>,
}

/// Input for creating a room thread.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DebateProgress {
    /// Human or worker chair.
    pub moderator_type: String,
    /// Current regular round, starting at one. Absent for missions, which have no rounds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_round: Option<u32>,
    /// Maximum regular rounds, excluding the conclusion. Absent for missions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rounds: Option<u32>,
    /// Total time budget.
    pub time_limit_sec: u32,
    /// Absolute UTC deadline while active.
    pub deadline_at: Option<String>,
    /// Effective deadline of the reserved conclusion slot.
    pub summary_deadline_at: Option<String>,
    /// Optional instructions for the chair.
    pub completion_criteria: Option<String>,
    /// Pinned message in this thread.
    pub conclusion_message_id: Option<String>,
    /// Whether the hub supplied the conclusion.
    pub conclusion_fallback: bool,
}

/// Debate options supplied alongside the common thread request fields.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DebateOptions {
    /// Moderator identity, defaulting to the creator.
    pub moderator_id: Option<String>,
    /// Disambiguates overlapping human and worker IDs.
    pub moderator_type: Option<String>,
    /// Defaults to three.
    pub max_rounds: Option<u32>,
    /// Defaults to five minutes.
    pub time_limit_sec: Option<u32>,
    /// Optional completion criteria.
    pub completion_criteria: Option<String>,
}

/// Creates a structured thread in a room.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateThreadRequest {
    /// Additional roundtable parameters.
    #[serde(flatten)]
    pub debate: DebateOptions,
    /// Thread workflow.
    pub kind: ThreadKind,
    /// Shared question in Markdown.
    pub prompt_md: String,
    /// Selected workers. Omit to target all active workers.
    #[serde(default)]
    pub participant_worker_ids: Option<Vec<String>>,
    /// Defaults to true for Parallel Ask.
    #[serde(default)]
    pub blind_mode: Option<bool>,
    /// Shared turn budget for mission planning, execution and conclusion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_turns: Option<u32>,
    /// Whether the mission requires a Human to approve its plan before execution.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub require_plan_approval: Option<bool>,
}

/// Result of creating a thread and its question card.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateThreadResponse {
    /// Created thread.
    pub thread: ThreadDto,
    /// Root message displayed on the main timeline.
    pub root_message: MessageDto,
}

/// Room thread list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadListResponse {
    /// Threads matching the requested status.
    pub threads: Vec<ThreadDto>,
}

/// Thread details as visible to the requesting actor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadDetailResponse {
    /// Thread metadata and visible progress.
    pub thread: ThreadDto,
    /// Regular round reply IDs, grouped by round in dispatch order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub debate_rounds: Vec<Vec<String>>,
    /// Mission checklist, empty for Parallel Ask.
    pub tasks: Vec<MissionTaskDto>,
    /// Shared question, if present.
    pub root_message: Option<MessageDto>,
    /// Visible replies ordered by sequence.
    pub messages: Vec<MessageDto>,
}

/// Autonomous mission checklist task DTO.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MissionTaskDto {
    /// Task identifier (UUID v7).
    pub task_id: String,
    /// Owning thread identifier.
    pub thread_id: String,
    /// Display sequence order.
    pub seq: u32,
    /// Immutable scope revision incremented on reopen or scope edits (`REQ-008 R1`).
    pub task_revision: u32,
    /// Task title.
    pub title: String,
    /// Task description.
    pub description: String,
    /// Assigned worker identifier, if any.
    pub assignee_worker_id: Option<String>,
    /// Current status.
    pub status: MissionTaskStatus,
    /// Linked result message identifier, if any.
    pub result_message_id: Option<String>,
    /// Verified run identifier that completed this task, if any.
    pub completed_run_id: Option<String>,
    /// Worker whose run completed the task. Absent for Human completions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_by_worker_id: Option<String>,
    /// Adapter the completing run was dispatched with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_adapter_kind: Option<AdapterKind>,
    /// Model the completing run was dispatched with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_model_id: Option<String>,
}

/// Adds one task to a mutable mission plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateMissionTaskRequest {
    /// Task title.
    pub title: String,
    /// Task description.
    #[serde(default)]
    pub description: String,
    /// Assigned mission participant, if known.
    pub assignee_worker_id: Option<String>,
    /// Display sequence, appended to the checklist by default.
    pub seq: Option<u32>,
}

/// Edits a mission task subject to the current plan or execution phase.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateMissionTaskRequest {
    /// Task to edit.
    pub task_id: String,
    /// Replacement title.
    pub title: Option<String>,
    /// Replacement description.
    pub description: Option<String>,
    /// Replacement assignee. An explicitly null field removes the assignment.
    #[serde(
        default,
        deserialize_with = "deserialize_present_option",
        skip_serializing_if = "Option::is_none"
    )]
    pub assignee_worker_id: Option<Option<String>>,
    /// Replacement display sequence.
    pub seq: Option<u32>,
    /// Execution status. Plan edits cannot set a status.
    pub status: Option<MissionTaskStatus>,
    /// Result message in the same mission. An explicit null removes the link.
    #[serde(
        default,
        deserialize_with = "deserialize_present_option",
        skip_serializing_if = "Option::is_none"
    )]
    pub result_message_id: Option<Option<String>>,
    /// Successful run evidence required for a worker to mark a task done.
    pub completed_run_id: Option<String>,
}

fn deserialize_present_option<'de, D, T>(input: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(input).map(Some)
}

/// Identifies a task to remove from a mutable mission plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeleteMissionTaskRequest {
    /// Task to remove.
    pub task_id: String,
}

/// Version and task returned after a checklist mutation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MissionTaskMutationResponse {
    /// New checklist version.
    pub plan_version: u32,
    /// Created or updated task, omitted on deletion.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task: Option<MissionTaskDto>,
}

/// Identifies the manually corrected plan version to freeze.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadyForMissionApprovalRequest {
    /// Checklist version reviewed by the caller.
    pub expected_plan_version: u32,
}

/// Decides what to do with a frozen mission plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecideMissionPlanRequest {
    /// Checklist version reviewed by the caller.
    pub expected_plan_version: u32,
    /// Approval decision.
    pub action: ApprovalAction,
    /// Optional instructions for the next planning attempt.
    pub note: Option<String>,
}

/// Replaces the lead of a paused mission and optionally retries the planning run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplaceMissionModeratorRequest {
    /// New moderator worker identifier.
    pub moderator_id: String,
    /// Whether to retry the paused planning run immediately.
    #[serde(default)]
    pub resume: bool,
}

/// Mission thread after an approval or recovery transition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MissionThreadResponse {
    /// Current thread metadata and participants.
    pub thread: ThreadDto,
}

/// Worker summary DTO.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkerSummary {
    /// Stable worker identifier (`@worker-id` without leading `@`).
    pub worker_id: String,
    /// Display name.
    pub display_name: String,
    /// Operational mode.
    pub mode: WorkerMode,
    /// Configured adapter kind.
    pub adapter_kind: AdapterKind,
    /// Current model identifier.
    pub model_id: String,
    /// Whether the adapter enforces read-only plan isolation (`REQ-003 R1`).
    pub supports_readonly_plan: bool,
    /// Current connectivity state.
    pub status: WorkerStatus,
    /// Authoritative session generation counter.
    pub active_generation: u64,
    /// Current context window percentage (`0.0..=100.0`).
    pub context_pct: Option<f32>,
    /// Context metric precision kind.
    pub context_metric_kind: Option<ContextMetricKind>,
    /// Hostname where the worker runs.
    pub host_name: String,
    /// Assigned skill slugs.
    pub skills: Vec<String>,
    /// Whether a two-phase context handoff is scheduled or currently in progress (`ADR-005`).
    #[serde(default)]
    pub handoff_requested: bool,
    /// Active scheduled or pending handoff identifier when `handoff_requested` is `true`
    /// (`REQ-075 R4`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff_requested_id: Option<String>,
}

fn default_origin_actor_type() -> String {
    "human".to_owned()
}

fn default_unix_epoch() -> DateTime<Utc> {
    DateTime::UNIX_EPOCH
}

/// Worker run history record DTO (`FR-016`, `data_model.md` §1.10).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerRunDto {
    /// Run identifier (UUID v7).
    pub run_id: String,
    /// Worker identifier.
    pub worker_id: String,
    /// Session generation bound to this run (`ADR-005`).
    pub generation: u64,
    /// Owning room identifier.
    pub room_id: String,
    /// Optional thread identifier.
    pub thread_id: Option<String>,
    /// Triggering message identifier, when originating from a room/thread message.
    #[serde(default)]
    pub trigger_message_id: Option<String>,
    /// Sequence ID of the triggering message within the room, when still present.
    #[serde(default)]
    pub trigger_message_seq_id: Option<i64>,
    /// Result reply message identifier, when a reply message was posted.
    #[serde(default)]
    pub result_message_id: Option<String>,
    /// Sequence ID of the result message within the room, when still present.
    #[serde(default)]
    pub result_message_seq_id: Option<i64>,
    /// Trigger kind.
    pub trigger_kind: RunTriggerKind,
    /// Immutable mission phase snapshot, if part of a mission.
    pub mission_phase: Option<MissionPhase>,
    /// Immutable assigned mission task ID, if applicable.
    pub mission_task_id: Option<String>,
    /// Immutable assigned mission task revision, if applicable.
    pub mission_task_revision: Option<u32>,
    /// Persisted structured outcome for mission task execution (`REQ-009 R1`).
    pub mission_task_outcome: Option<MissionTaskOutcome>,
    /// Actor category that initiated the run (`human`, `worker`, `orchestrator`).
    #[serde(default = "default_origin_actor_type")]
    pub origin_actor_type: String,
    /// Whether an ambient run resolved to `[[NO_REPLY]]` and was suppressed (`FR-020`).
    pub suppressed_no_reply: bool,
    /// Current run status.
    pub status: WorkerRunStatus,
    /// Adapter kind snapshot at run start.
    pub adapter_kind: AdapterKind,
    /// Model identifier snapshot at run start.
    pub model_id: String,
    /// Truncated instruction preview (up to 240 chars) for run history timelines.
    #[serde(default)]
    pub prompt_preview: String,
    /// Execution start timestamp, once dispatched.
    #[serde(default)]
    pub started_at: Option<DateTime<Utc>>,
    /// Terminal completion/failure/cancellation timestamp.
    #[serde(default)]
    pub finished_at: Option<DateTime<Utc>>,
    /// Elapsed execution duration in milliseconds.
    #[serde(default)]
    pub duration_ms: Option<u64>,
    /// Reported input token count.
    #[serde(default)]
    pub input_tokens: Option<u64>,
    /// Reported output token count.
    #[serde(default)]
    pub output_tokens: Option<u64>,
    /// Failure or cancellation reason summary, if any.
    #[serde(default)]
    pub error_message: Option<String>,
    /// Enqueue timestamp (RFC 3339 UTC).
    #[serde(default = "default_unix_epoch")]
    pub created_at: DateTime<Utc>,
}

/// Active shared resource lock DTO (`ADR-004`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceLockDto {
    /// Shared resource name (e.g., `docker`).
    pub resource_name: String,
    /// Current lock owner worker identifier.
    pub owner_worker_id: String,
    /// Monotonic Fencing Token (`lease_id`).
    pub lease_id: u64,
    /// Human-readable reason for holding the lock.
    pub reason: String,
    /// Acquisition timestamp.
    pub acquired_at: DateTime<Utc>,
    /// Expiration timestamp.
    pub expires_at: DateTime<Utc>,
}

/// FIFO lock waiter entry DTO (`ADR-004`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LockWaiterDto {
    /// Shared resource name.
    pub resource_name: String,
    /// Monotonic FIFO queue sequence number.
    pub seq: i64,
    /// Waiting worker identifier.
    pub worker_id: String,
    /// Queue entry expiration timestamp.
    pub expires_at: DateTime<Utc>,
}

/// Response body for `GET /api/v1/locks` (`interface_contract.md` §2.4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LockListResponse {
    /// Active shared resource locks ordered by resource name.
    pub locks: Vec<ResourceLockDto>,
    /// Active FIFO queue waiters ordered by resource name and sequence number.
    pub waiters: Vec<LockWaiterDto>,
    /// Monotonic SQLite commit revision (`hub_state.lock_revision`) shared by REST and WS lock
    /// snapshots so delayed frames never revert newer lock ownership (`REQ-045 R2`).
    #[serde(default)]
    pub revision: u64,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// Request body for `POST /api/v1/locks/{resource}/acquire` (`interface_contract.md` §2.4).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct AcquireLockRequest {
    /// Optional human-readable reason for acquiring the lock.
    #[serde(default)]
    pub reason: Option<String>,
    /// Desired lock lease TTL in seconds (`10..=3600`, default `300`).
    #[serde(default)]
    pub ttl_sec: Option<u64>,
    /// Bounded wait timeout in seconds when queued (`0..=120`, default `30`).
    #[serde(default)]
    pub wait_timeout_sec: Option<u64>,
    /// Maximum FIFO queue residency timeout in seconds (`10..=3600`, default `600`).
    #[serde(default)]
    pub queue_timeout_sec: Option<u64>,
    /// Optional caller-generated per-request identifier (`<= 128` bytes, no whitespace/control)
    /// attributing any newly created wait entry or newly acquired/promoted lease to this call
    /// so per-call cancellation never disturbs earlier queued turns or prior lock ownership.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    /// When `true`, newly acquired or promoted leases remain marked `delivery_confirmed = false`
    /// until the caller confirms delivery via `POST /api/v1/locks/{resource}/confirm` (or renews
    /// the lease), allowing hub WS disconnect cleanup to release undelivered leases even if an
    /// explicit rollback REST call fails or times out (`REQ-058 R1/R3`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub require_delivery_ack: bool,
}

/// Response body for `POST /api/v1/locks/{resource}/acquire` (`interface_contract.md` §2.4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum AcquireLockResponse {
    /// Lock was acquired immediately, renewed idempotently, or promoted during bounded wait.
    Acquired {
        /// Active lock lease including its monotonic Fencing Token (`lease_id`).
        lock: ResourceLockDto,
    },
    /// Resource is currently held by another worker; caller remains queued in FIFO order.
    Queued {
        /// 1-based FIFO queue position for this worker on the resource.
        position: usize,
        /// Current active lock owner snapshot.
        owner: ResourceLockDto,
        /// Queue entry expiration timestamp (UTC).
        expires_at: DateTime<Utc>,
    },
}

/// Request body for `POST /api/v1/locks/{resource}/renew` (`interface_contract.md` §2.4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenewLockRequest {
    /// Fencing Token (`lease_id`) of the caller's active lock lease (`R3`).
    pub lease_id: u64,
    /// Optional updated TTL in seconds (`10..=3600`, default `300`).
    #[serde(default)]
    pub ttl_sec: Option<u64>,
}

/// Request body for `POST /api/v1/locks/{resource}/release` (`interface_contract.md` §2.4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReleaseLockRequest {
    /// Fencing Token (`lease_id`) of the caller's active lock lease (`R3`).
    pub lease_id: u64,
}

/// Response body for `POST /api/v1/locks/{resource}/release` and
/// `POST /api/v1/admin/locks/{resource}/force-release` (`interface_contract.md` §2.4, §2.6).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReleaseLockResponse {
    /// Always `true` when the lock was released.
    pub released: bool,
    /// Next FIFO waiter atomically promoted to owner, if any.
    pub promoted_worker_id: Option<String>,
    /// Fresh Fencing Token (`lease_id`) issued to the promoted owner, if any.
    pub promoted_lease_id: Option<u64>,
}

/// Response body for `DELETE /api/v1/locks/{resource}/wait` and
/// `DELETE /api/v1/admin/locks/{resource}/waiters/{worker_id}` (`interface_contract.md` §2.4, §2.6).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelLockWaitResponse {
    /// `true` if a waiting FIFO queue entry was removed, `false` if none was queued.
    pub cancelled: bool,
}

/// Publication stage for `POST /api/v1/locks/{resource}/confirm` (`REQ-061 R1/R2`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfirmLockStage {
    /// Pre-publish confirmation (`delivery_state = 1`) before writing the response to stdout.
    /// Bounded by hub `lock_publishing_grace_sec` so abandoned/killed publishers auto-reclaim.
    Publishing,
    /// Post-newline publication confirmation (`delivery_state = 2`). Permanently preserved
    /// across WS disconnects and restarts until TTL expiry or explicit release (`ADR-004`).
    #[default]
    Published,
}

/// Request body for `POST /api/v1/locks/{resource}/confirm` (`REQ-058 R1/R3`, `REQ-060 R1/R2`,
/// `REQ-061 R1/R2`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfirmLockDeliveryRequest {
    /// Fencing Token (`lease_id`) whose response is being confirmed for host publication.
    pub lease_id: u64,
    /// Optional caller `request_id` retained in `lock_request_refs` while `delivery_state < 2`
    /// so concurrent re-acquisitions remain coordinated in hub SQLite (`REQ-061 R1`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    /// Confirmation stage (`publishing` before stdout write; `published` after newline visibility).
    /// Defaults to `published` for backward compatibility with single-step REST callers.
    #[serde(default)]
    pub stage: ConfirmLockStage,
}

/// Response body for `POST /api/v1/locks/{resource}/confirm` (`REQ-058 R1/R3`, `REQ-064 R2`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfirmLockDeliveryResponse {
    /// `true` if the active owner lease matched `lease_id` and is now confirmed delivered.
    pub confirmed: bool,
    /// Authoritative remaining lease TTL in milliseconds computed on the hub clock at
    /// confirmation time (`REQ-064 R2`), enabling MCP clients on skewed wall clocks to bound
    /// publication and finalization deadlines with a local monotonic clock.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remaining_ttl_ms: Option<u64>,
}

/// Pinned skill metadata DTO (`FR-017`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkillMetadataDto {
    /// Unique lowercase slug matching `.nexus/skills/<slug>/SKILL.md`.
    pub slug: String,
    /// Human-readable skill name.
    pub name: String,
    /// Brief description.
    pub description: String,
    /// File byte size (`<= 32 KiB`).
    pub byte_size: u64,
    /// Pinned SHA-256 hex digest in SQLite.
    pub sha256: String,
}

/// Kill Switch state snapshot (`BR-006`, `REQ-044 R2`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct KillSwitchStateDto {
    /// Whether the global hub Kill Switch is active.
    pub global: bool,
    /// Room IDs currently under a room-scoped Kill Switch.
    pub rooms: Vec<String>,
    /// Monotonic server-authoritative SQLite commit revision incremented on every room or global
    /// Kill Switch / Resume transition so UI clients reject older REST or WS frames (`REQ-044 R2`).
    #[serde(default)]
    pub revision: u64,
}

/// Request body for `POST /api/v1/auth/login` (`interface_contract.md` §2.1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoginRequest {
    /// Individual Human credential (`dnx_h_<human_id>_...`).
    pub token: SecretToken,
}

/// Optional request body for `POST /api/v1/auth/no-auth-session` (`ADR-002` §5).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct NoAuthSessionRequest {
    /// Optional browser display name override in `--no-auth` mode.
    pub display_name: Option<String>,
}

/// Response body for `POST /api/v1/auth/logout`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogoutResponse {
    /// Always `true` once the session cookie has been revoked/cleared.
    pub logged_out: bool,
}

/// Response body for `GET /api/v1/humans/presence` (`FR-019`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HumansPresenceResponse {
    /// Currently connected Human accounts.
    pub humans_online: Vec<HumanPresenceDto>,
}

/// Administrative view of a persisted Human account (never exposes `token_hash`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HumanAccountDto {
    /// Stable lowercase slug identifier.
    pub human_id: String,
    /// Human-readable display name.
    pub display_name: String,
    /// Assigned role (`admin` or `member`).
    pub role: HumanRole,
    /// Whether the account is active (`false` once revoked).
    pub is_active: bool,
    /// Whether a persistent token hash is stored in SQLite (`false` for `up` memory-only `admin`).
    pub has_persistent_token: bool,
    /// Admin account that created this account, if recorded.
    pub created_by_human_id: Option<String>,
    /// Creation timestamp (UTC).
    pub created_at: DateTime<Utc>,
    /// Revocation timestamp (UTC), if revoked.
    pub revoked_at: Option<DateTime<Utc>>,
    /// Last update timestamp (UTC).
    pub updated_at: DateTime<Utc>,
}

/// Response body for `GET /api/v1/admin/humans`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HumanListResponse {
    /// Persisted Human accounts (active and revoked).
    pub humans: Vec<HumanAccountDto>,
}

/// Request body for `POST /api/v1/admin/humans` (`FR-019`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateHumanRequest {
    /// Normalized slug identifier (`^[a-z0-9][a-z0-9_-]{0,31}$`).
    pub human_id: String,
    /// UI display name.
    pub display_name: String,
    /// Role to assign (`admin` or `member`).
    pub role: HumanRole,
}

/// Response body for `POST /api/v1/admin/humans` and `POST /api/v1/admin/humans/:human_id/rotate-token`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HumanWithTokenResponse {
    /// Created or updated Human account metadata.
    pub human: HumanAccountDto,
    /// Newly issued raw token shown exactly once (redacted in `Debug`).
    pub token: SecretToken,
}

/// Request body for `PATCH /api/v1/admin/humans/:human_id`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct UpdateHumanRequest {
    /// Optional updated display name.
    pub display_name: Option<String>,
    /// Optional updated role (`admin` or `member`).
    pub role: Option<HumanRole>,
}

/// Response body for `POST /api/v1/admin/humans/:human_id/revoke`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RevokeHumanResponse {
    /// Revoked Human account metadata.
    pub human: HumanAccountDto,
}

/// Response body for `POST /api/v1/admin/workers/:worker_id/token` (`ADR-002` §1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerTokenResponse {
    /// Target worker identifier.
    pub worker_id: String,
    /// Newly issued worker-specific registration token (`dnx_w_<worker_id>_...`).
    pub token: SecretToken,
    /// Incremented connection epoch invalidating prior sessions.
    pub conn_epoch: u64,
}

/// Response body for `POST /api/v1/admin/workers/:worker_id/kick`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerKickResponse {
    /// Target worker identifier.
    pub worker_id: String,
    /// Incremented connection epoch invalidating prior sessions.
    pub conn_epoch: u64,
    /// Always `true`.
    pub kicked: bool,
}

/// Response body for `POST /api/v1/admin/workers/:worker_id/takeover-ticket`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TakeoverTicketResponse {
    /// Target worker identifier.
    pub worker_id: String,
    /// Single-use takeover ticket (`dnx_t_...`, valid 60 seconds).
    pub ticket: SecretToken,
    /// Ticket expiration timestamp (UTC).
    pub expires_at: DateTime<Utc>,
}

/// Response body for `GET /api/v1/rooms`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomListResponse {
    /// Rooms available on the hub (including `#general`).
    pub rooms: Vec<RoomSummary>,
}

/// Response body for `GET /api/v1/workers` (`interface_contract.md` §2.5).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkerListResponse {
    /// Registered workers (idle, busy, and offline) ordered by `worker_id`.
    pub workers: Vec<WorkerSummary>,
}

/// Response body for `GET /api/v1/workers/{worker_id}/runs` (`interface_contract.md` §2.5, `FR-016`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerRunListResponse {
    /// Matching worker runs ordered newest-first (`created_at DESC, run_id DESC`).
    pub runs: Vec<WorkerRunDto>,
    /// Whether older runs exist beyond the returned page.
    pub has_more: bool,
    /// Keyset pagination cursor (`run_id` of the last returned item) when `has_more` is `true`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_before_run_id: Option<String>,
}

/// Request body for `POST /api/v1/rooms` (`interface_contract.md` §2.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateRoomRequest {
    /// Unique lowercase room slug (e.g., `dot-probe`).
    pub name: String,
    /// Optional human-readable room description.
    #[serde(default)]
    pub description: Option<String>,
    /// Optional autonomous turn budget (`0..=50`, default `6`).
    #[serde(default)]
    pub turn_budget: Option<u32>,
}

/// Request body for `POST /api/v1/rooms/{room_id}/messages` (`interface_contract.md` §2.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PostMessageRequest {
    /// Markdown message body (`<= 256 KiB`; may be empty only when `attachment_ids` is non-empty).
    #[serde(default)]
    pub body_md: String,
    /// Optional thread identifier belonging to the same room (`None` for main room timeline).
    #[serde(default)]
    pub thread_id: Option<String>,
    /// Optional uploaded attachment IDs belonging to the same room to link atomically.
    #[serde(default)]
    pub attachment_ids: Vec<String>,
}

/// Response body for `GET /api/v1/rooms/{room_id}/messages` (`interface_contract.md` §2.2).
///
/// Messages are always returned in ascending `seq_id` order. Cursor direction follows the query
/// (`REQ-026 R3`):
/// - Forward (`after_seq` set): `next_seq` is the largest returned `seq_id` (pass to `?after_seq=`).
/// - Backward / initial (`before_seq` set or neither set): `next_seq` is the smallest returned
///   `seq_id` when older messages remain (`has_more == true`), or `None` once the oldest message
///   has been reached (pass to `?before_seq=`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageListResponse {
    /// Ordered messages (`seq_id ASC`), filtered through `BlindGuard` before SQL `LIMIT`.
    pub messages: Vec<MessageDto>,
    /// Directional pagination cursor for the next page in the requested direction, if any.
    pub next_seq: Option<i64>,
    /// Whether additional messages exist beyond this page in the requested direction.
    #[serde(default)]
    pub has_more: bool,
}

/// Request body for `PUT /api/v1/admin/rooms/{room_id}/leader` (`interface_contract.md` §2.6).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetRoomLeaderRequest {
    /// Target dynamic leader classification (`none`, `human`, or `worker`).
    pub leader_type: LeaderType,
    /// Target `human_id` or `worker_id` (`None` when `leader_type == LeaderType::None`).
    #[serde(default)]
    pub leader_id: Option<String>,
    /// Optional human-readable reason recorded in the room system event.
    #[serde(default)]
    pub reason: Option<String>,
}

/// Request body for `POST /api/v1/rooms/{room_id}/leader/transfer` (`interface_contract.md` §2.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferLeaderRequest {
    /// Target leader classification (`human` or `worker`).
    pub target_type: LeaderType,
    /// Target `human_id` or `worker_id`.
    pub target_id: String,
    /// Optional human-readable reason recorded in the room system event.
    #[serde(default)]
    pub reason: Option<String>,
}

/// Request body for `PUT /api/v1/admin/rooms/{room_id}/budget` (`interface_contract.md` §2.6).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetRoomBudgetRequest {
    /// Room autonomous turn budget ceiling (`0..=50`).
    pub turn_budget: u32,
}

/// Request body for `POST /api/v1/admin/kill-switch` (`interface_contract.md` §2.6).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KillSwitchRequest {
    /// Kill Switch scope (`room` or `global`).
    pub scope: KillSwitchScope,
    /// Target room identifier (required when `scope == Room`, must be `None` when `scope == Global`).
    #[serde(default)]
    pub room_id: Option<String>,
    /// Optional human-readable reason note.
    #[serde(default)]
    pub reason: Option<String>,
}

/// Response body for `POST /api/v1/admin/kill-switch` (`interface_contract.md` §2.6).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KillSwitchResponse {
    /// Updated hub Kill Switch snapshot.
    pub state: KillSwitchStateDto,
    /// Number of queued or running `worker_runs` transitioned to `cancelled`.
    pub cancelled_runs: usize,
    /// Number of active `threads` transitioned to `cancelled`.
    pub cancelled_threads: usize,
}

/// Request body for `POST /api/v1/admin/resume` (`interface_contract.md` §2.6).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeKillSwitchRequest {
    /// Resume scope (`room` or `global`).
    pub scope: KillSwitchScope,
    /// Target room identifier (required when `scope == Room`, must be `None` when `scope == Global`).
    #[serde(default)]
    pub room_id: Option<String>,
}

/// Request body for `POST /api/v1/workers/{worker_id}/handoff` (`interface_contract.md` §2.5, `ADR-005`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct TriggerHandoffRequest {
    /// Reason for triggering the handoff (`manual`, `boundary`, or `threshold`; defaults to `manual`).
    #[serde(default)]
    pub trigger_kind: HandoffTriggerKind,
    /// Optional Human or Room Leader note injected into the handoff summary/bootstrap prompt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Optional target room identifier for completion announcement and Room Leader authorization
    /// (defaults to `#general` when omitted).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub room_id: Option<String>,
}

/// Response body (`202 Accepted`) for `POST /api/v1/workers/{worker_id}/handoff` (`interface_contract.md` §2.5).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TriggerHandoffResponse {
    /// Unique handoff identifier (UUID v7).
    pub handoff_id: String,
    /// `"scheduled"` when the worker is currently `Busy` (runs after current turn), or
    /// `"pending"` when triggered immediately on an `Idle` worker.
    pub status: String,
    /// Authoritative source generation `#N` at trigger time.
    pub from_generation: u64,
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone, Utc};
    use serde_json::json;

    use super::{
        AcquireLockRequest, AcquireLockResponse, KillSwitchRequest, KillSwitchScope, LeaderType,
        ResourceLockDto, SetRoomLeaderRequest, TransferLeaderRequest, WorkerRunStatus,
    };

    #[test]
    fn leader_budget_killswitch_dtos_serialize_canonically() {
        assert!(WorkerRunStatus::BlockedBudget.is_terminal());
        assert_eq!(
            serde_json::to_value(WorkerRunStatus::BlockedBudget).expect("encode blocked_budget"),
            json!("blocked_budget")
        );

        let set_leader: SetRoomLeaderRequest = serde_json::from_value(json!({
            "leader_type": "worker",
            "leader_id": "claude-desk"
        }))
        .expect("decode set leader");
        assert_eq!(set_leader.leader_type, LeaderType::Worker);
        assert_eq!(set_leader.leader_id.as_deref(), Some("claude-desk"));
        assert!(set_leader.reason.is_none());

        let transfer: TransferLeaderRequest = serde_json::from_value(json!({
            "target_type": "human",
            "target_id": "alice",
            "reason": "handoff review"
        }))
        .expect("decode transfer");
        assert_eq!(transfer.target_type, LeaderType::Human);
        assert_eq!(transfer.target_id, "alice");

        let ks: KillSwitchRequest = serde_json::from_value(json!({
            "scope": "room",
            "room_id": "general",
            "reason": "stop loop"
        }))
        .expect("decode kill switch");
        assert_eq!(ks.scope, KillSwitchScope::Room);
        assert_eq!(ks.room_id.as_deref(), Some("general"));
    }

    #[test]
    fn lock_acquire_response_serializes_with_canonical_status_tag() {
        let now = Utc.with_ymd_and_hms(2026, 12, 2, 10, 0, 0).unwrap();
        let lock = ResourceLockDto {
            resource_name: "docker".to_owned(),
            owner_worker_id: "claude-desk".to_owned(),
            lease_id: 42,
            reason: "build".to_owned(),
            acquired_at: now,
            expires_at: now,
        };

        let acquired = AcquireLockResponse::Acquired { lock: lock.clone() };
        let encoded_acq = serde_json::to_value(&acquired).expect("encode acquired");
        assert_eq!(encoded_acq["status"], json!("acquired"));
        assert_eq!(encoded_acq["lock"]["lease_id"], json!(42));
        let decoded_acq: AcquireLockResponse =
            serde_json::from_value(encoded_acq).expect("decode acquired");
        assert_eq!(decoded_acq, acquired);

        let queued = AcquireLockResponse::Queued {
            position: 2,
            owner: lock,
            expires_at: now,
        };
        let encoded_q = serde_json::to_value(&queued).expect("encode queued");
        assert_eq!(encoded_q["status"], json!("queued"));
        assert_eq!(encoded_q["position"], json!(2));
        let decoded_q: AcquireLockResponse =
            serde_json::from_value(encoded_q).expect("decode queued");
        assert_eq!(decoded_q, queued);

        let empty_req: AcquireLockRequest =
            serde_json::from_value(json!({})).expect("decode empty acquire request");
        assert_eq!(empty_req, AcquireLockRequest::default());
    }
}
