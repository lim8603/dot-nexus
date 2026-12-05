//! `v0.1` base 10 MCP tool definitions, input validation, and Hub REST dispatch
//! (`interface_contract.md` §4, `ADR-004`, `BR-007`, `TASK-011`).

use std::time::Duration;

use nexus_protocol::mcp::{McpMilestoneGate, McpToolDefinition};
use nexus_protocol::{
    AcquireLockRequest, AcquireLockResponse, CancelLockWaitResponse, DomainError, LeaderType,
    LockListResponse, MessageDto, MessageListResponse, PostMessageRequest, ReleaseLockRequest,
    ReleaseLockResponse, RenewLockRequest, ResourceLockDto, RoomListResponse, RoomSummary,
    SecretToken, TransferLeaderRequest, WorkerListResponse,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::McpToolRegistry;
use crate::client::{
    BOUNDED_WAIT_TIMEOUT_MARGIN, DEFAULT_REST_TIMEOUT, HubRestClient, validate_path_segment,
};

const MAX_POST_BODY_BYTES: usize = 256 * 1024;
const MIN_LOCK_TTL_SEC: u64 = 10;
const MAX_LOCK_TTL_SEC: u64 = 3_600;
const DEFAULT_WAIT_TIMEOUT_SEC: u64 = 30;
const MAX_WAIT_TIMEOUT_SEC: u64 = 120;
const MIN_QUEUE_TIMEOUT_SEC: u64 = 10;
const MAX_QUEUE_TIMEOUT_SEC: u64 = 3_600;
const MAX_INBOX_LIMIT: usize = 200;

/// Outcome classification for executing a registered MCP tool.
#[derive(Debug)]
pub(crate) enum ToolExecError {
    /// Caller supplied malformed or out-of-range tool arguments (`JSON-RPC -32602`).
    InvalidParams(String),
    /// Hub returned a domain/authorization/state error (`CallToolResult { isError: true }`).
    HubError(DomainError),
}

/// Builds the authoritative `v0.1` base (`McpMilestoneGate::V0_1Base`) registry containing
/// exactly the 10 approved collaboration and lock tools from `interface_contract.md` §4.
///
/// Future-milestone tools (`list_threads`, `read_thread`, `upsert_mission_task`,
/// `conclude_thread`, `list_skills`) and all Human/Admin controls (`BR-007`) are strictly absent.
pub fn build_v0_1_base_registry() -> Result<McpToolRegistry, DomainError> {
    let mut registry = McpToolRegistry::new(McpMilestoneGate::V0_1Base);
    for def in v0_1_base_tool_definitions() {
        registry.register(def)?;
    }
    Ok(registry)
}

/// Canonical JSON Schemas for the 10 `v0.1` `MS-3` (`TASK-011`) MCP tools.
#[must_use]
pub fn v0_1_base_tool_definitions() -> Vec<McpToolDefinition> {
    vec![
        McpToolDefinition {
            name: "post".to_owned(),
            description: "Post a Markdown message to a hub room or thread (subject to same-room validation)."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "room_id": { "type": "string", "description": "Target room slug (e.g. 'general')." },
                    "body_md": { "type": "string", "description": "Markdown message body (<= 256 KiB)." },
                    "thread_id": { "type": "string", "description": "Optional thread ID within the same room." }
                },
                "required": ["room_id", "body_md"],
                "additionalProperties": false
            }),
        },
        McpToolDefinition {
            name: "read_inbox".to_owned(),
            description: "Read ordered messages from a hub room or thread (BlindGuard applied for workers)."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "room_id": { "type": "string", "description": "Target room slug." },
                    "after_seq": { "type": "integer", "minimum": 0, "description": "Return messages strictly after this sequence ID." },
                    "thread_id": { "type": "string", "description": "Optional thread ID within the same room." },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 200, "description": "Maximum number of messages (1..=200)." }
                },
                "required": ["room_id"],
                "additionalProperties": false
            }),
        },
        McpToolDefinition {
            name: "list_rooms".to_owned(),
            description: "List available hub rooms including active leader, turn budget, and Kill Switch status."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {},
                "additionalProperties": false
            }),
        },
        McpToolDefinition {
            name: "acquire_lock".to_owned(),
            description: "Acquire a shared resource lock atomically or wait in the server FIFO queue with Bounded Wait and Fencing Token (lease_id)."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "resource": { "type": "string", "description": "Shared resource slug (e.g. 'docker', 'build')." },
                    "reason": { "type": "string", "description": "Optional human-readable reason for holding the lock." },
                    "ttl_sec": { "type": "integer", "minimum": 10, "maximum": 3600, "description": "Lock TTL in seconds (default 300)." },
                    "wait_timeout_sec": { "type": "integer", "minimum": 0, "maximum": 120, "description": "Bounded wait duration in seconds when queued (default 30)." },
                    "queue_timeout_sec": { "type": "integer", "minimum": 10, "maximum": 3600, "description": "FIFO queue residency timeout in seconds (default 600)." }
                },
                "required": ["resource"],
                "additionalProperties": false
            }),
        },
        McpToolDefinition {
            name: "cancel_lock_wait".to_owned(),
            description: "Voluntarily cancel this worker's pending FIFO wait entry for a shared resource."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "resource": { "type": "string", "description": "Shared resource slug." }
                },
                "required": ["resource"],
                "additionalProperties": false
            }),
        },
        McpToolDefinition {
            name: "renew_lock".to_owned(),
            description: "Extend the TTL of a currently owned lock, verified by owner and Fencing Token (lease_id)."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "resource": { "type": "string", "description": "Shared resource slug." },
                    "lease_id": { "type": "integer", "minimum": 1, "description": "Monotonic Fencing Token returned by acquire_lock." },
                    "ttl_sec": { "type": "integer", "minimum": 10, "maximum": 3600, "description": "Updated TTL in seconds (default 300)." }
                },
                "required": ["resource", "lease_id"],
                "additionalProperties": false
            }),
        },
        McpToolDefinition {
            name: "release_lock".to_owned(),
            description: "Release a currently owned lock using its Fencing Token (lease_id), atomically promoting the next FIFO waiter."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "resource": { "type": "string", "description": "Shared resource slug." },
                    "lease_id": { "type": "integer", "minimum": 1, "description": "Monotonic Fencing Token returned by acquire_lock." }
                },
                "required": ["resource", "lease_id"],
                "additionalProperties": false
            }),
        },
        McpToolDefinition {
            name: "list_locks".to_owned(),
            description: "List all active shared resource locks, FIFO waiters, and monotonic lock revision."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {},
                "additionalProperties": false
            }),
        },
        McpToolDefinition {
            name: "transfer_leader".to_owned(),
            description: "Transfer dynamic room leadership to another worker or human (allowed only for the current room leader)."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "room_id": { "type": "string", "description": "Target room slug." },
                    "target_type": { "type": "string", "enum": ["worker", "human"], "description": "Leader target kind ('worker' or 'human')." },
                    "target_id": { "type": "string", "description": "Target worker_id or human_id." },
                    "reason": { "type": "string", "description": "Optional handoff reason." }
                },
                "required": ["room_id", "target_type", "target_id"],
                "additionalProperties": false
            }),
        },
        McpToolDefinition {
            name: "list_workers".to_owned(),
            description: "List registered workers with status, adapter kind, model, and context usage metrics."
                .to_owned(),
            input_schema: json!({
                "type": "object",
                "properties": {},
                "additionalProperties": false
            }),
        },
    ]
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct EmptyArgs {}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PostArgs {
    room_id: String,
    body_md: String,
    #[serde(default)]
    thread_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReadInboxArgs {
    room_id: String,
    #[serde(default)]
    after_seq: Option<i64>,
    #[serde(default)]
    thread_id: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AcquireLockArgs {
    resource: String,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    ttl_sec: Option<u64>,
    #[serde(default)]
    wait_timeout_sec: Option<u64>,
    #[serde(default)]
    queue_timeout_sec: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CancelLockWaitArgs {
    resource: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RenewLockArgs {
    resource: String,
    lease_id: u64,
    #[serde(default)]
    ttl_sec: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReleaseLockArgs {
    resource: String,
    lease_id: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TransferLeaderArgs {
    room_id: String,
    target_type: LeaderType,
    target_id: String,
    #[serde(default)]
    reason: Option<String>,
}

fn parse_args<T: for<'de> Deserialize<'de>>(raw: Value) -> Result<T, ToolExecError> {
    serde_json::from_value::<T>(raw)
        .map_err(|err| ToolExecError::InvalidParams(format!("Invalid tool arguments: {err}")))
}

fn validate_segment_param(name: &str, value: &str) -> Result<(), ToolExecError> {
    validate_path_segment(value)
        .map_err(|err| ToolExecError::InvalidParams(format!("Invalid '{name}': {}", err.message)))
}

/// Validates arguments for one of the 10 `v0.1` base tools BEFORE waiting for the WS session
/// (so malformed requests fail fast with JSON-RPC `-32602` even while connecting).
pub(crate) fn parse_and_validate_tool_call(
    tool_name: &str,
    raw_args: Value,
) -> Result<ValidatedToolCall, ToolExecError> {
    match tool_name {
        "post" => {
            let args: PostArgs = parse_args(raw_args)?;
            validate_segment_param("room_id", &args.room_id)?;
            if args.body_md.trim().is_empty() {
                return Err(ToolExecError::InvalidParams(
                    "'body_md' must not be empty.".to_owned(),
                ));
            }
            if args.body_md.len() > MAX_POST_BODY_BYTES {
                return Err(ToolExecError::InvalidParams(format!(
                    "'body_md' exceeds maximum length of {MAX_POST_BODY_BYTES} bytes."
                )));
            }
            if let Some(tid) = args.thread_id.as_deref() {
                if tid.trim().is_empty() {
                    return Err(ToolExecError::InvalidParams(
                        "'thread_id' must not be blank when provided.".to_owned(),
                    ));
                }
            }
            Ok(ValidatedToolCall::Post(args))
        }
        "read_inbox" => {
            let args: ReadInboxArgs = parse_args(raw_args)?;
            validate_segment_param("room_id", &args.room_id)?;
            if let Some(after) = args.after_seq {
                if after < 0 {
                    return Err(ToolExecError::InvalidParams(
                        "'after_seq' must be >= 0.".to_owned(),
                    ));
                }
            }
            if let Some(limit) = args.limit {
                if limit == 0 || limit > MAX_INBOX_LIMIT {
                    return Err(ToolExecError::InvalidParams(format!(
                        "'limit' must be between 1 and {MAX_INBOX_LIMIT}."
                    )));
                }
            }
            if let Some(tid) = args.thread_id.as_deref() {
                if tid.trim().is_empty() {
                    return Err(ToolExecError::InvalidParams(
                        "'thread_id' must not be blank when provided.".to_owned(),
                    ));
                }
            }
            Ok(ValidatedToolCall::ReadInbox(args))
        }
        "list_rooms" => {
            let _: EmptyArgs = parse_args(raw_args)?;
            Ok(ValidatedToolCall::ListRooms)
        }
        "acquire_lock" => {
            let args: AcquireLockArgs = parse_args(raw_args)?;
            validate_segment_param("resource", &args.resource)?;
            if let Some(ttl) = args.ttl_sec {
                if !(MIN_LOCK_TTL_SEC..=MAX_LOCK_TTL_SEC).contains(&ttl) {
                    return Err(ToolExecError::InvalidParams(format!(
                        "'ttl_sec' must be between {MIN_LOCK_TTL_SEC} and {MAX_LOCK_TTL_SEC}."
                    )));
                }
            }
            if let Some(wait) = args.wait_timeout_sec {
                if wait > MAX_WAIT_TIMEOUT_SEC {
                    return Err(ToolExecError::InvalidParams(format!(
                        "'wait_timeout_sec' must be between 0 and {MAX_WAIT_TIMEOUT_SEC}."
                    )));
                }
            }
            if let Some(q) = args.queue_timeout_sec {
                if !(MIN_QUEUE_TIMEOUT_SEC..=MAX_QUEUE_TIMEOUT_SEC).contains(&q) {
                    return Err(ToolExecError::InvalidParams(format!(
                        "'queue_timeout_sec' must be between {MIN_QUEUE_TIMEOUT_SEC} and {MAX_QUEUE_TIMEOUT_SEC}."
                    )));
                }
            }
            Ok(ValidatedToolCall::AcquireLock(args))
        }
        "cancel_lock_wait" => {
            let args: CancelLockWaitArgs = parse_args(raw_args)?;
            validate_segment_param("resource", &args.resource)?;
            Ok(ValidatedToolCall::CancelLockWait(args))
        }
        "renew_lock" => {
            let args: RenewLockArgs = parse_args(raw_args)?;
            validate_segment_param("resource", &args.resource)?;
            if args.lease_id == 0 {
                return Err(ToolExecError::InvalidParams(
                    "'lease_id' must be >= 1.".to_owned(),
                ));
            }
            if let Some(ttl) = args.ttl_sec {
                if !(MIN_LOCK_TTL_SEC..=MAX_LOCK_TTL_SEC).contains(&ttl) {
                    return Err(ToolExecError::InvalidParams(format!(
                        "'ttl_sec' must be between {MIN_LOCK_TTL_SEC} and {MAX_LOCK_TTL_SEC}."
                    )));
                }
            }
            Ok(ValidatedToolCall::RenewLock(args))
        }
        "release_lock" => {
            let args: ReleaseLockArgs = parse_args(raw_args)?;
            validate_segment_param("resource", &args.resource)?;
            if args.lease_id == 0 {
                return Err(ToolExecError::InvalidParams(
                    "'lease_id' must be >= 1.".to_owned(),
                ));
            }
            Ok(ValidatedToolCall::ReleaseLock(args))
        }
        "list_locks" => {
            let _: EmptyArgs = parse_args(raw_args)?;
            Ok(ValidatedToolCall::ListLocks)
        }
        "transfer_leader" => {
            let args: TransferLeaderArgs = parse_args(raw_args)?;
            validate_segment_param("room_id", &args.room_id)?;
            if args.target_type == LeaderType::None {
                return Err(ToolExecError::InvalidParams(
                    "'target_type' must be 'worker' or 'human'.".to_owned(),
                ));
            }
            if args.target_id.trim().is_empty() {
                return Err(ToolExecError::InvalidParams(
                    "'target_id' must not be empty.".to_owned(),
                ));
            }
            Ok(ValidatedToolCall::TransferLeader(args))
        }
        "list_workers" => {
            let _: EmptyArgs = parse_args(raw_args)?;
            Ok(ValidatedToolCall::ListWorkers)
        }
        other => Err(ToolExecError::InvalidParams(format!(
            "Unsupported v0.1 base tool '{other}'."
        ))),
    }
}

/// Typed validated invocation for one of the 10 `v0.1` base MCP tools.
#[derive(Debug)]
pub(crate) enum ValidatedToolCall {
    Post(PostArgs),
    ReadInbox(ReadInboxArgs),
    ListRooms,
    AcquireLock(AcquireLockArgs),
    CancelLockWait(CancelLockWaitArgs),
    RenewLock(RenewLockArgs),
    ReleaseLock(ReleaseLockArgs),
    ListLocks,
    TransferLeader(TransferLeaderArgs),
    ListWorkers,
}

/// Executes a pre-validated MCP tool call against the hub REST API using ONLY `conn_token` (`dnx_c_`).
pub(crate) async fn execute_validated_tool_call(
    call: ValidatedToolCall,
    rest: &HubRestClient,
    conn_token: &SecretToken,
    cancel: &CancellationToken,
) -> Result<Value, ToolExecError> {
    match call {
        ValidatedToolCall::Post(args) => {
            let req = PostMessageRequest {
                body_md: args.body_md,
                thread_id: args.thread_id,
                attachment_ids: Vec::new(),
            };
            let msg: MessageDto = rest
                .post_json(
                    &["api", "v1", "rooms", &args.room_id, "messages"],
                    &req,
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    cancel,
                )
                .await
                .map_err(ToolExecError::HubError)?;
            Ok(json!({
                "message_id": msg.message_id,
                "seq_id": msg.seq_id,
                "room_id": msg.room_id,
                "thread_id": msg.thread_id,
                "created_at": msg.created_at,
            }))
        }
        ValidatedToolCall::ReadInbox(args) => {
            let mut query: Vec<(&str, String)> = Vec::new();
            if let Some(after) = args.after_seq {
                query.push(("after_seq", after.to_string()));
            }
            if let Some(tid) = args.thread_id {
                query.push(("thread_id", tid));
            }
            if let Some(limit) = args.limit {
                query.push(("limit", limit.to_string()));
            }
            let resp: MessageListResponse = rest
                .get_json(
                    &["api", "v1", "rooms", &args.room_id, "messages"],
                    &query,
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    cancel,
                )
                .await
                .map_err(ToolExecError::HubError)?;
            let latest_seq = resp
                .messages
                .last()
                .map(|m| m.seq_id)
                .or(args.after_seq)
                .unwrap_or(0);
            Ok(json!({
                "messages": resp.messages,
                "latest_seq": latest_seq,
                "next_seq": resp.next_seq,
                "has_more": resp.has_more,
            }))
        }
        ValidatedToolCall::ListRooms => {
            let resp: RoomListResponse = rest
                .get_json(
                    &["api", "v1", "rooms"],
                    &[],
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    cancel,
                )
                .await
                .map_err(ToolExecError::HubError)?;
            serde_json::to_value(resp).map_err(|err| {
                ToolExecError::HubError(DomainError::new(
                    nexus_protocol::ErrorCode::ErrInternal,
                    format!("Failed to serialize list_rooms response: {err}"),
                ))
            })
        }
        ValidatedToolCall::AcquireLock(args) => {
            let wait_sec = args.wait_timeout_sec.unwrap_or(DEFAULT_WAIT_TIMEOUT_SEC);
            let http_timeout = Duration::from_secs(wait_sec) + BOUNDED_WAIT_TIMEOUT_MARGIN;
            let req = AcquireLockRequest {
                reason: args.reason,
                ttl_sec: args.ttl_sec,
                wait_timeout_sec: args.wait_timeout_sec,
                queue_timeout_sec: args.queue_timeout_sec,
            };
            let resp: AcquireLockResponse = rest
                .post_json(
                    &["api", "v1", "locks", &args.resource, "acquire"],
                    &req,
                    conn_token,
                    http_timeout,
                    cancel,
                )
                .await
                .map_err(ToolExecError::HubError)?;
            serde_json::to_value(resp).map_err(|err| {
                ToolExecError::HubError(DomainError::new(
                    nexus_protocol::ErrorCode::ErrInternal,
                    format!("Failed to serialize acquire_lock response: {err}"),
                ))
            })
        }
        ValidatedToolCall::CancelLockWait(args) => {
            let resp: CancelLockWaitResponse = rest
                .delete_json(
                    &["api", "v1", "locks", &args.resource, "wait"],
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    cancel,
                )
                .await
                .map_err(ToolExecError::HubError)?;
            serde_json::to_value(resp).map_err(|err| {
                ToolExecError::HubError(DomainError::new(
                    nexus_protocol::ErrorCode::ErrInternal,
                    format!("Failed to serialize cancel_lock_wait response: {err}"),
                ))
            })
        }
        ValidatedToolCall::RenewLock(args) => {
            let req = RenewLockRequest {
                lease_id: args.lease_id,
                ttl_sec: args.ttl_sec,
            };
            let lock: ResourceLockDto = rest
                .post_json(
                    &["api", "v1", "locks", &args.resource, "renew"],
                    &req,
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    cancel,
                )
                .await
                .map_err(ToolExecError::HubError)?;
            Ok(json!({ "lock": lock }))
        }
        ValidatedToolCall::ReleaseLock(args) => {
            let req = ReleaseLockRequest {
                lease_id: args.lease_id,
            };
            let resp: ReleaseLockResponse = rest
                .post_json(
                    &["api", "v1", "locks", &args.resource, "release"],
                    &req,
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    cancel,
                )
                .await
                .map_err(ToolExecError::HubError)?;
            serde_json::to_value(resp).map_err(|err| {
                ToolExecError::HubError(DomainError::new(
                    nexus_protocol::ErrorCode::ErrInternal,
                    format!("Failed to serialize release_lock response: {err}"),
                ))
            })
        }
        ValidatedToolCall::ListLocks => {
            let resp: LockListResponse = rest
                .get_json(
                    &["api", "v1", "locks"],
                    &[],
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    cancel,
                )
                .await
                .map_err(ToolExecError::HubError)?;
            serde_json::to_value(resp).map_err(|err| {
                ToolExecError::HubError(DomainError::new(
                    nexus_protocol::ErrorCode::ErrInternal,
                    format!("Failed to serialize list_locks response: {err}"),
                ))
            })
        }
        ValidatedToolCall::TransferLeader(args) => {
            let req = TransferLeaderRequest {
                target_type: args.target_type,
                target_id: args.target_id,
                reason: args.reason,
            };
            let room: RoomSummary = rest
                .post_json(
                    &["api", "v1", "rooms", &args.room_id, "leader", "transfer"],
                    &req,
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    cancel,
                )
                .await
                .map_err(ToolExecError::HubError)?;
            Ok(json!({ "room": room }))
        }
        ValidatedToolCall::ListWorkers => {
            let resp: WorkerListResponse = rest
                .get_json(
                    &["api", "v1", "workers"],
                    &[],
                    conn_token,
                    DEFAULT_REST_TIMEOUT,
                    cancel,
                )
                .await
                .map_err(ToolExecError::HubError)?;
            serde_json::to_value(resp).map_err(|err| {
                ToolExecError::HubError(DomainError::new(
                    nexus_protocol::ErrorCode::ErrInternal,
                    format!("Failed to serialize list_workers response: {err}"),
                ))
            })
        }
    }
}
