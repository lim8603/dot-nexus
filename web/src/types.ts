/**
 * TypeScript wire contracts mirroring `nexus-protocol` (`interface_contract.md` §2–§3).
 */

export type HumanRole = "admin" | "member";
export type SenderType = "human" | "worker" | "system";
export type LeaderType = "none" | "human" | "worker";
export type WorkerMode = "daemon" | "mcp_only";
export type WorkerStatus = "idle" | "busy" | "offline";
export type AdapterKind =
  | "claude_code"
  | "codex"
  | "gemini"
  | "open_ai_compatible"
  | "generic_command";
export type ContextMetricKind = "exact" | "estimated";

export interface ErrorEnvelope {
  error: {
    code: string;
    message: string;
    details?: unknown;
  };
}

export interface AuthModeResponse {
  auth_enabled: boolean;
  tls_enabled: boolean;
  is_up_mode?: boolean;
}

export interface HumanIdentity {
  human_id: string;
  display_name: string;
  role: HumanRole;
}

export interface HumanPresenceDto {
  human_id: string;
  display_name: string;
  role: HumanRole;
  active_room_id: string | null;
  connected_at: string;
}

export interface HumanAccountDto {
  human_id: string;
  display_name: string;
  role: HumanRole;
  is_active: boolean;
  has_persistent_token: boolean;
  created_by_human_id: string | null;
  created_at: string;
  revoked_at: string | null;
  updated_at: string;
}

export interface HumanListResponse {
  humans: HumanAccountDto[];
}

export interface CreateHumanRequest {
  human_id: string;
  display_name: string;
  role: HumanRole;
}

export interface UpdateHumanRequest {
  display_name?: string;
  role?: HumanRole;
}

export interface HumanWithTokenResponse {
  human: HumanAccountDto;
  token: string;
}

export interface RevokeHumanResponse {
  human: HumanAccountDto;
}

export interface RoomSummary {
  room_id: string;
  name: string;
  description: string;
  leader_type: LeaderType;
  leader_id: string | null;
  turn_budget: number;
  auto_turn_count: number;
  kill_switch: boolean;
  ambient_worker_count: number;
  /** Enabled ambient listeners, sorted by worker id. */
  ambient_worker_ids: string[];
}

export interface AmbientWorkerDto {
  room_id: string;
  worker_id: string;
  display_name: string;
  enabled: boolean;
  listen_worker_messages: boolean;
  debounce_ms: number;
  cooldown_sec: number;
  interjection_policy_md: string;
  last_triggered_at: string | null;
  updated_by_human_id: string;
  updated_at: string;
}

export interface AmbientWorkersResponse {
  room_id: string;
  workers: AmbientWorkerDto[];
}

/** Omitted fields keep the stored value, or take the default for a new binding. */
export interface PutAmbientWorkerRequest {
  worker_id: string;
  enabled?: boolean;
  listen_worker_messages?: boolean;
  debounce_ms?: number;
  cooldown_sec?: number;
  interjection_policy_md?: string;
}

export interface AmbientUpdatedPayload {
  room_id: string;
  ambient_worker_count: number;
  ambient_worker_ids: string[];
}

export interface RoomListResponse {
  rooms: RoomSummary[];
}

export interface CreateRoomRequest {
  name: string;
  description?: string;
  turn_budget?: number;
}

export interface AttachmentDto {
  attachment_id: string;
  room_id: string;
  filename: string;
  mime_type: string;
  byte_size: number;
  sha256: string;
  is_inline_safe: boolean;
}

export interface MessageDto {
  message_id: string;
  room_id: string;
  thread_id: string | null;
  seq_id: number;
  sender_type: SenderType;
  sender_id: string;
  sender_display_name: string;
  body_md: string;
  attachments: AttachmentDto[];
  created_at: string;
  /** Set when an ambient listener posted this without being addressed. */
  is_interjection?: boolean;
}

export interface PostMessageRequest {
  body_md: string;
  thread_id?: string | null;
  attachment_ids?: string[];
}

export interface MessageListResponse {
  messages: MessageDto[];
  next_seq: number | null;
  has_more: boolean;
}

export type ThreadStatus =
  | "open"
  | "planning"
  | "awaiting_approval"
  | "executing"
  | "paused"
  | "summarizing"
  | "completed"
  | "budget_exhausted"
  | "timed_out"
  | "cancelled";

export interface ThreadSummary {
  thread_id: string;
  room_id: string;
  kind: "parallel_ask" | "debate" | "mission";
  status: ThreadStatus;
  paused_from_status: ThreadStatus | null;
  pause_reason: string | null;
  plan_version: number;
  approved_plan_version: number | null;
  approved_by_human_id: string | null;
  approved_by_display_name: string | null;
  approved_at: string | null;
  max_turns: number;
  used_turns: number;
  completion_criteria?: string | null;
  moderator_id?: string | null;
  moderator_type?: "worker" | "human";
  current_round?: number;
  max_rounds?: number;
  deadline_at?: string | null;
  summary_deadline_at?: string | null;
  conclusion_message_id?: string | null;
  conclusion_fallback?: boolean;
  created_by: string;
}

export interface ThreadParticipant {
  worker_id: string;
  display_name: string;
  response_status: "pending" | "responded" | "failed" | "cancelled";
  error_message: string | null;
}

export interface ThreadDto extends ThreadSummary {
  root_message_id: string | null;
  blind_mode: boolean;
  participants: ThreadParticipant[];
}

export type MissionTaskStatus = "todo" | "in_progress" | "done" | "blocked" | "cancelled";

export interface MissionTaskDto {
  task_id: string;
  thread_id: string;
  seq: number;
  task_revision: number;
  title: string;
  description: string;
  assignee_worker_id: string | null;
  status: MissionTaskStatus;
  result_message_id: string | null;
  completed_run_id: string | null;
  completed_by_worker_id?: string;
  completed_adapter_kind?: AdapterKind;
  completed_model_id?: string;
}

/** Human commands on a mission thread, one per REST operation. */
export type MissionCommand =
  | { kind: "ready"; expected_plan_version: number }
  | { kind: "decide"; expected_plan_version: number; action: "approve" | "revise" | "cancel"; note?: string }
  | { kind: "resume" }
  | { kind: "moderator"; moderator_id: string; resume: boolean }
  | { kind: "add_task"; title: string; description: string; assignee_worker_id: string | null }
  | { kind: "update_task"; task_id: string; title?: string; description?: string; assignee_worker_id?: string | null }
  | { kind: "delete_task"; task_id: string };

export interface ThreadDetail {
  debate_rounds?: string[][];
  tasks: MissionTaskDto[];
  thread: ThreadDto;
  root_message: MessageDto | null;
  messages: MessageDto[];
}

export interface DebateOptions {
  moderator_id?: string;
  moderator_type: "worker" | "human";
  max_rounds: number;
  time_limit_sec: number;
  completion_criteria?: string;
}

export interface MissionOptions {
  /** Omitted to let the hub pick a connected planner. */
  moderator_id?: string;
  max_turns: number;
  time_limit_sec: number;
  completion_criteria?: string;
  require_plan_approval: boolean;
}

export interface DebateConclusion {
  summary_md: string;
  consensus_md?: string;
  conclusion_md: string;
}

export interface ParallelAskRequest extends Partial<DebateOptions> {
  kind: "parallel_ask" | "debate" | "mission";
  max_turns?: number;
  require_plan_approval?: boolean;
  prompt_md: string;
  participant_worker_ids?: string[];
  blind_mode: boolean;
}

export interface ParallelAskResponse {
  thread: ThreadDto;
  root_message: MessageDto;
}

export interface ThreadStreamDelta {
  run_id: string;
  thread_id: string | null;
  worker_id: string;
  delta: string;
}

export type RunTriggerKind =
  | "mention"
  | "parallel_ask"
  | "debate"
  | "mission"
  | "ambient"
  | "handoff";

export type WorkerRunStatus =
  | "queued"
  | "running"
  | "succeeded"
  | "failed"
  | "cancelled"
  | "blocked_budget";

export type MissionPhase = "planning" | "executing" | "summarizing";
export type MissionTaskOutcome = "done" | "in_progress" | "blocked" | "invalid";

export interface WorkerRunDto {
  run_id: string;
  worker_id: string;
  generation: number;
  room_id: string;
  thread_id: string | null;
  trigger_message_id: string | null;
  trigger_message_seq_id: number | null;
  result_message_id: string | null;
  result_message_seq_id: number | null;
  trigger_kind: RunTriggerKind;
  mission_phase: MissionPhase | null;
  mission_task_id: string | null;
  mission_task_revision: number | null;
  mission_task_outcome: MissionTaskOutcome | null;
  origin_actor_type: string;
  suppressed_no_reply: boolean;
  status: WorkerRunStatus;
  adapter_kind: AdapterKind;
  model_id: string;
  prompt_preview: string;
  started_at: string | null;
  finished_at: string | null;
  duration_ms: number | null;
  input_tokens: number | null;
  output_tokens: number | null;
  error_message: string | null;
  created_at: string;
}

export interface WorkerRunListResponse {
  runs: WorkerRunDto[];
  has_more: boolean;
  next_before_run_id?: string | null;
}

export interface ThreadRunUpdate {
  run_id: string;
  thread_id: string | null;
  trigger_kind: string;
  status: string;
}

export interface WorkerSummary {
  worker_id: string;
  display_name: string;
  mode: WorkerMode;
  adapter_kind: AdapterKind;
  model_id: string;
  supports_readonly_plan: boolean;
  status: WorkerStatus;
  active_generation: number;
  context_pct: number | null;
  context_metric_kind: ContextMetricKind | null;
  host_name: string;
  skills: string[];
  handoff_requested?: boolean;
  handoff_requested_id?: string | null;
}

export type HandoffTriggerKind = "manual" | "boundary" | "threshold";

export interface TriggerHandoffRequest {
  trigger_kind?: HandoffTriggerKind;
  note?: string;
  room_id?: string;
}

export interface TriggerHandoffResponse {
  handoff_id: string;
  status: "scheduled" | "pending" | string;
  from_generation: number;
}

export interface ResourceLockDto {
  resource_name: string;
  owner_worker_id: string;
  lease_id: number;
  reason: string;
  acquired_at: string;
  expires_at: string;
}

export interface LockWaiterDto {
  resource_name: string;
  seq: number;
  worker_id: string;
  expires_at: string;
}

export type KillSwitchScope = "room" | "global";

export interface KillSwitchStateDto {
  global: boolean;
  rooms: string[];
  revision?: number;
}

export interface LockListResponse {
  locks: ResourceLockDto[];
  waiters: LockWaiterDto[];
  revision?: number;
}

export interface ReleaseLockResponse {
  released: boolean;
  promoted_worker_id: string | null;
  promoted_lease_id: number | null;
}

export interface CancelLockWaitResponse {
  cancelled: boolean;
}

export interface SetRoomLeaderRequest {
  leader_type: LeaderType;
  leader_id: string | null;
  reason?: string;
}

export interface TransferLeaderRequest {
  target_type: Exclude<LeaderType, "none">;
  target_id: string;
  reason?: string;
}

export interface SetRoomBudgetRequest {
  turn_budget: number;
}

export interface KillSwitchRequest {
  scope: KillSwitchScope;
  room_id?: string | null;
  reason?: string;
}

export interface KillSwitchResponse {
  state: KillSwitchStateDto;
  cancelled_runs: number;
  cancelled_threads: number;
}

export interface ResumeKillSwitchRequest {
  scope: KillSwitchScope;
  room_id?: string | null;
}

export interface WorkerKickResponse {
  worker_id: string;
  conn_epoch: number;
  kicked: boolean;
}

export interface UiSnapshotInit {
  me: HumanIdentity;
  humans_online: HumanPresenceDto[];
  rooms: RoomSummary[];
  workers: WorkerSummary[];
  locks: ResourceLockDto[];
  waiters: LockWaiterDto[];
  kill_switch: KillSwitchStateDto;
}

export type UiServerFrame =
  | { type: "snapshot.init"; payload: UiSnapshotInit }
  | { type: "human.presence_updated"; payload: { humans_online: HumanPresenceDto[] } }
  | { type: "room.updated"; payload: RoomSummary }
  | { type: "ambient.updated"; payload: AmbientUpdatedPayload }
  | { type: "message.created"; payload: MessageDto }
  | { type: "worker.updated"; payload: WorkerSummary }
  | { type: "worker_run.updated"; payload: WorkerRunDto }
  | {
      type: "lock.updated";
      payload: { locks: ResourceLockDto[]; waiters: LockWaiterDto[] };
    }
  | { type: "kill_switch.updated"; payload: KillSwitchStateDto }
  | {
      type: "handoff.updated";
      payload: { worker_id: string; handoff_id: string; status: string };
    }
  | {
      type: "resync.required";
      payload: { skipped_events: number; reason: string };
    }
  | { type: string; payload: unknown };

export type UiClientFrame = {
  type: "room.subscribe";
  payload: { room_id: string };
};
export interface LocalLlmSelection {
  base_url: string;
  model_id: string;
  api_key?: string;
  context_window_tokens?: number;
}

export interface LocalLlmProfile {
  worker_id: string;
  display_name: string;
  base_url: string;
  model_id: string;
  context_window_tokens: number;
  requires_api_key: boolean;
  verified_at: string;
  error_message?: string;
  status: "working" | "connecting" | "registered" | "failed" | "stopped";
}
