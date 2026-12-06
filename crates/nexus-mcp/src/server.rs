//! MCP `2025-03-26` JSON-RPC 2.0 over stdio server runtime (`interface_contract.md` §4,
//! `ADR-004`, `BR-007`, `REQ-013 R1`, `REQ-056 R1~R6`, `TASK-011`).

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus_agent::daemon::validate_worker_id;
use nexus_agent::tls::build_worker_ws_url;
use nexus_protocol::mcp::{
    JSONRPC_ERR_INVALID_PARAMS, JSONRPC_ERR_INVALID_REQUEST, JSONRPC_ERR_METHOD_NOT_FOUND,
    JSONRPC_ERR_PARSE, JSONRPC_VERSION, JsonRpcId, JsonRpcRequest, JsonRpcResponse,
    McpMilestoneGate, lookup_approved_mcp_tool,
};
use nexus_protocol::{DomainError, ErrorCode, MCP_PROTOCOL_VERSION, SecretToken};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::McpToolRegistry;
use crate::client::HubRestClient;
use crate::session::{
    DEFAULT_HEARTBEAT_INTERVAL, DEFAULT_SESSION_READY_TIMEOUT, DEFAULT_WS_PING_INTERVAL,
    DEFAULT_WS_PONG_TIMEOUT, McpSessionConfig, McpSessionHandle, McpSessionState,
};
use crate::tools::{
    BatchConfirmOutcome, ConfirmOutcome, LockDeliveryLedger, PendingLockAcquisition,
    PublishFinalizerPool, ToolExecError, build_v0_1_base_registry,
    confirm_delivered_lock_acquisition, confirm_many_locks_strict, execute_validated_tool_call,
    parse_and_validate_tool_call, rollback_many_pending_locks, rollback_pending_lock_acquisition,
};

/// Default maximum accepted single NDJSON request line over stdio (`2 MiB`).
const MAX_STDIO_LINE_BYTES: usize = 2 * 1024 * 1024;
/// Default maximum JSON-RPC items allowed in a single MCP `2025-03-26` batch (`64`).
pub const MAX_JSONRPC_BATCH_SIZE: usize = 64;
/// Default maximum concurrent in-flight `tools/call` executions per stdio bridge (`64`).
pub const DEFAULT_MAX_CONCURRENT_TOOL_CALLS: usize = 64;
/// JSON-RPC 2.0 server error returned when `max_concurrent_tool_calls` is saturated (`REQ-056 R3`).
pub const JSONRPC_ERR_SERVER_OVERLOADED: i32 = -32000;
/// Bounded queue capacity for serialized stdout JSON-RPC response lines.
const STDOUT_QUEUE_CAPACITY: usize = 256;
/// Maximum time tool-call tasks wait to enqueue and flush a response line before treating stdout
/// as stalled/broken (`REQ-057 R2`, `REQ-058 R2`, `REQ-060 R3`).
const STDOUT_DELIVER_TIMEOUT: Duration = Duration::from_millis(500);
/// Maximum time shutdown waits for the stdout writer to drain already-queued lines on clean EOF
/// (`REQ-056 R4`). On error/stall shutdowns remaining frames are aborted without draining (`REQ-058 R2`).
const STDOUT_SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_millis(250);
/// Maximum time shutdown waits for cancelled in-flight tasks (and retried lock rollbacks/confirms)
/// to unwind BEFORE closing the hub WS session (`REQ-057 R2`, `REQ-058 R3`).
const IN_FLIGHT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
/// Maximum time shutdown waits for pending background `stage = published` finalizations of
/// already-emitted leases BEFORE closing the hub WS session (`REQ-063 R1`).
const PUBLISH_FINALIZE_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);
/// Minimum remaining lock TTL required right before publishing an `acquired` response to stdout
/// (`REQ-063 R2`): leases expiring within this window fail closed with `ERR_STALE_LEASE`.
const PUBLISH_MIN_REMAINING_TTL: Duration = Duration::from_millis(500);
/// Safety cutoff subtracted from `min_lock_deadline` for the stdout write loop (`REQ-065 R1`):
/// aborting stalled writes at least `200ms` before hub expiry ensures the MCP process finishes
/// rollback/WS teardown and exits before the hub expires the lease and promotes the head waiter.
const PUBLISH_WRITE_CUTOFF_BEFORE_EXPIRY: Duration = Duration::from_millis(200);
/// Freshness window for pre-publish confirmation inside multi-item batches (`REQ-062 R2`,
/// `REQ-063 R2`): if another batch element's cancellation/rollback/retry delays publication beyond
/// this window, stale leases are re-verified on the hub right before enqueuing to `writer_task`.
const BATCH_CONFIRM_FRESHNESS_WINDOW: Duration = Duration::from_millis(250);
/// Upper bound on batch re-confirmation rounds; leases still stale at this cap fail closed with
/// `ERR_STALE_LEASE` rather than publishing an unverified lease (`REQ-063 R2`).
const MAX_BATCH_RECONFIRM_ROUNDS: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FrameState {
    /// Queued in `out_tx`, not yet claimed for writing by `writer_task`.
    Queued,
    /// Atomically claimed by `writer_task`; writing frame bytes + `\n` + `flush` to stdout.
    Writing,
    /// Authoritatively finished (outcome delivered via `done_tx`).
    Finished,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FrameFinish {
    /// Written (including `\n`) AND flushed cleanly to stdout.
    Written,
    /// Written INCLUDING `\n` (visible to host!), then `flush()` failed or timed out ->
    /// MUST NOT release/roll back locks; terminate session (`REQ-059 R2`).
    VisibleFlushFailed,
    /// Body was written and the terminating `\n` 1-byte OS write stalled past deadline (`REQ-065 R1`):
    /// visibility is ambiguous, so do NOT roll back and do NOT promote to `Published (2)` — keep
    /// `Publishing (1)` and terminate immediately so hub grace/expiry cleans up if unread.
    AmbiguousNewlineStalled,
    /// Dropped BEFORE writing any byte because an acquired lease's TTL expired while queued
    /// (`REQ-063 R2`); session remains alive and caller emits `ERR_STALE_LEASE`.
    ExpiredBeforeWrite,
    /// Cancelled/failed BEFORE `\n` reached stdout (never visible to host).
    NotVisible,
}

/// Shared single-authority delivery state between a request task and `writer_task`
/// (`REQ-058 R2`, `REQ-059 R2`, `REQ-060 R3`).
struct FrameDeliverySlot {
    state: Mutex<FrameState>,
    finish_outcome: Mutex<Option<FrameFinish>>,
    done_tx: Mutex<Option<oneshot::Sender<FrameFinish>>>,
}

impl FrameDeliverySlot {
    fn new() -> (Arc<Self>, oneshot::Receiver<FrameFinish>) {
        let (tx, rx) = oneshot::channel();
        (
            Arc::new(Self {
                state: Mutex::new(FrameState::Queued),
                finish_outcome: Mutex::new(None),
                done_tx: Mutex::new(Some(tx)),
            }),
            rx,
        )
    }

    /// Atomically transitions `Queued -> Finished(NotVisible)` if `writer_task` has not yet
    /// claimed the frame.
    fn try_abort_if_queued(&self) -> (FrameState, Option<FrameFinish>) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if *guard == FrameState::Queued {
            *guard = FrameState::Finished;
            *self
                .finish_outcome
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(FrameFinish::NotVisible);
            drop(guard);
            if let Some(tx) = self
                .done_tx
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .take()
            {
                let _ = tx.send(FrameFinish::NotVisible);
            }
            (FrameState::Finished, Some(FrameFinish::NotVisible))
        } else {
            let existing = *self
                .finish_outcome
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            (*guard, existing)
        }
    }

    fn finish(&self, outcome: FrameFinish) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = FrameState::Finished;
        *self
            .finish_outcome
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(outcome);
        drop(guard);
        if let Some(tx) = self
            .done_tx
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
        {
            let _ = tx.send(outcome);
        }
    }
}

struct OutMessage {
    line: String,
    slot: Option<Arc<FrameDeliverySlot>>,
    in_flight_entries: Vec<(JsonRpcId, CancellationToken)>,
    acquired_locks: Vec<(String, u64)>,
    min_lock_deadline: Option<tokio::time::Instant>,
}

impl OutMessage {
    fn control(line: String) -> Self {
        Self {
            line,
            slot: None,
            in_flight_entries: Vec::new(),
            acquired_locks: Vec::new(),
            min_lock_deadline: None,
        }
    }

    /// Atomically checks cancellation of all associated `in_flight_entries`, sufficient remaining
    /// lease TTL (`REQ-063 R2`, `REQ-064 R2/R3`), unregisters them, and transitions `slot` from
    /// `Queued -> Writing`. Returns `false` if already aborted, cancelled, or below the publish
    /// TTL margin prior to write start (`REQ-058 R2`, `REQ-060 R3`, `REQ-063 R2`, `REQ-064 R3`).
    fn claim_for_writing(
        &self,
        in_flight: &Arc<Mutex<HashMap<JsonRpcId, CancellationToken>>>,
    ) -> bool {
        let lease_expired = self.min_lock_deadline.is_some_and(|dl| {
            dl.saturating_duration_since(tokio::time::Instant::now()) <= PUBLISH_MIN_REMAINING_TTL
        });
        if !self.in_flight_entries.is_empty() {
            let mut map = in_flight
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let any_cancelled = self
                .in_flight_entries
                .iter()
                .any(|(_, tok)| tok.is_cancelled());
            if any_cancelled {
                for (id, tok) in &self.in_flight_entries {
                    if tok.is_cancelled() {
                        map.remove(id);
                    }
                }
                if let Some(slot) = &self.slot {
                    slot.finish(FrameFinish::NotVisible);
                }
                return false;
            }
            if lease_expired {
                if let Some(slot) = &self.slot {
                    slot.finish(FrameFinish::ExpiredBeforeWrite);
                }
                return false;
            }
            if let Some(slot) = &self.slot {
                let mut state = slot
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if *state != FrameState::Queued {
                    return false;
                }
                *state = FrameState::Writing;
            }
            for (id, _) in &self.in_flight_entries {
                map.remove(id);
            }
            return true;
        }

        if lease_expired {
            if let Some(slot) = &self.slot {
                slot.finish(FrameFinish::ExpiredBeforeWrite);
            }
            return false;
        }
        if let Some(slot) = &self.slot {
            let mut state = slot
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if *state != FrameState::Queued {
                return false;
            }
            *state = FrameState::Writing;
        }
        true
    }

    fn abort_from_writer(&self) {
        if let Some(slot) = &self.slot {
            slot.finish(FrameFinish::NotVisible);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeliveryDecision {
    /// Written (including `\n`) AND flushed cleanly to stdout.
    Written,
    /// Written INCLUDING `\n` (visible to host!), then `flush()` failed or timed out ->
    /// preserve locks (do NOT roll back) and terminate session (`REQ-059 R2`).
    VisibleFlushFailed,
    /// Body was written and the terminating `\n` 1-byte OS write stalled past deadline (`REQ-065 R1`):
    /// keep `Publishing (1)` (neither roll back nor promote to `Published (2)`) and terminate
    /// immediately before hub expiry.
    AmbiguousNewlineStalled,
    /// Dropped before write start because an acquired lease expired while queued (`REQ-063 R2`).
    ExpiredBeforeWrite,
    /// Cancelled before `writer_task` claimed the frame; 0 bytes written; session stays alive.
    CancelledBeforeWrite,
    /// Failed/timed out BEFORE `\n` reached stdout; roll back unpublished leases via `request_id`
    /// (`rollback_confirmed = true`) and terminate session (`REQ-060 R1/R2`).
    Aborted,
}

/// Parsed top-level JSON-RPC 2.0 NDJSON line (either a single object or an MCP `2025-03-26` batch).
#[derive(Debug, Clone, PartialEq)]
pub enum ParsedJsonRpcMessage {
    /// Single JSON-RPC 2.0 request or notification.
    Single(JsonRpcRequest),
    /// Non-empty JSON-RPC 2.0 batch whose elements were individually validated (`REQ-056 R1`).
    Batch(Vec<Result<JsonRpcRequest, JsonRpcResponse>>),
}

/// Configuration for `dot-nexus mcp` (`interface_contract.md` §4 & §6, `TASK-011`).
#[derive(Debug, Clone)]
pub struct McpServerConfig {
    /// Target hub base URL (`http://`, `https://`, `ws://`, or `wss://`).
    pub hub_url: String,
    /// Worker identifier (`@worker-id` without leading `@`).
    pub worker_id: String,
    /// Optional display name reported on `worker.register` (defaults to `worker_id`).
    pub display_name: Option<String>,
    /// Long-lived worker authentication token (`dnx_w_...`) used ONLY for `WS /ws/worker`.
    pub worker_token: Option<SecretToken>,
    /// Optional custom CA PEM file path for HTTPS/WSS verification (`R11`).
    pub tls_ca: Option<PathBuf>,
    /// Optional SHA-256 certificate pin for HTTPS/WSS verification (`R11`).
    pub tls_pin: Option<String>,
    /// Explicitly allow plaintext HTTP/WS to non-loopback hub hosts.
    pub allow_insecure_http: bool,
    /// Active milestone feature gate (`REQ-002 R10`, defaults to `V0_1Base`).
    pub active_gate: McpMilestoneGate,
    /// WS Ping interval (defaults to `5s`).
    pub ws_ping_interval: Duration,
    /// WS Pong timeout (defaults to `15s`).
    pub ws_pong_timeout: Duration,
    /// `worker.heartbeat` interval (defaults to `30s`).
    pub heartbeat_interval: Duration,
    /// Maximum time a tool call waits for initial/reconnecting `dnx_c_` token (defaults to `10s`).
    pub session_ready_timeout: Duration,
    /// Maximum concurrent in-flight `tools/call` executions (`>= 1`, defaults to `64`, `REQ-056 R3`).
    pub max_concurrent_tool_calls: usize,
}

impl McpServerConfig {
    /// Constructs a configuration with standard contract defaults (`V0_1Base`, `5s`/`15s`/`30s`).
    #[must_use]
    pub fn with_defaults(hub_url: impl Into<String>, worker_id: impl Into<String>) -> Self {
        Self {
            hub_url: hub_url.into(),
            worker_id: worker_id.into(),
            display_name: None,
            worker_token: None,
            tls_ca: None,
            tls_pin: None,
            allow_insecure_http: false,
            active_gate: McpMilestoneGate::V0_1Base,
            ws_ping_interval: DEFAULT_WS_PING_INTERVAL,
            ws_pong_timeout: DEFAULT_WS_PONG_TIMEOUT,
            heartbeat_interval: DEFAULT_HEARTBEAT_INTERVAL,
            session_ready_timeout: DEFAULT_SESSION_READY_TIMEOUT,
            max_concurrent_tool_calls: DEFAULT_MAX_CONCURRENT_TOOL_CALLS,
        }
    }
}

/// Validated `dot-nexus mcp` server bridging stdio JSON-RPC 2.0 to the hub REST & WS APIs.
#[derive(Debug)]
pub struct McpServer {
    config: McpServerConfig,
    ws_url: String,
    rest: Arc<HubRestClient>,
    registry: Arc<McpToolRegistry>,
}

impl McpServer {
    /// Validates worker ID, hub URL/TLS policy, CA/pin material, and builds the staged tool
    /// registry (`V0_1Base`: 10 tools).
    pub fn try_new(config: McpServerConfig) -> Result<Self, DomainError> {
        validate_worker_id(&config.worker_id)?;
        if config.max_concurrent_tool_calls == 0 {
            return Err(DomainError::validation(
                "max_concurrent_tool_calls must be at least 1.",
            ));
        }
        let (ws_url, _is_tls) = build_worker_ws_url(&config.hub_url, config.allow_insecure_http)?;
        let rest = HubRestClient::try_new(
            &config.hub_url,
            config.allow_insecure_http,
            config.tls_ca.as_deref(),
            config.tls_pin.as_deref(),
        )?;
        let registry = match config.active_gate {
            McpMilestoneGate::V0_1Base => build_v0_1_base_registry()?,
            other => {
                // Future milestone tools are registered in TASK-013/017/019; until implemented,
                // keep the active toolset strictly pinned to the implemented `V0_1Base` 10 tools.
                let mut reg = McpToolRegistry::new(other);
                for def in crate::tools::v0_1_base_tool_definitions() {
                    reg.register(def)?;
                }
                reg
            }
        };

        Ok(Self {
            config,
            ws_url,
            rest: Arc::new(rest),
            registry: Arc::new(registry),
        })
    }

    /// Returns a reference to the active staged tool registry.
    #[must_use]
    pub fn registry(&self) -> &McpToolRegistry {
        &self.registry
    }

    /// Runs the MCP server on process `stdin` / `stdout` until EOF or `shutdown` cancellation.
    ///
    /// Uses [`SyncStdoutWriter`] instead of `tokio::io::stdout()` so `poll_write` only reports
    /// completion after the underlying OS pipe write actually finishes and a stalled stdout pipe
    /// never holds Tokio's blocking pool open at process exit (`REQ-065 R1`).
    pub async fn run_stdio(&self, shutdown: CancellationToken) -> Result<(), DomainError> {
        let stdout = SyncStdoutWriter::spawn()?;
        self.serve_io(tokio::io::stdin(), stdout, shutdown, None)
            .await
    }

    /// Runs the MCP server over arbitrary async `reader` / `writer` streams (used by both
    /// `run_stdio` and deterministic in-memory E2E tests).
    ///
    /// If `session_observer` is provided, sends a watch receiver for observing background WS
    /// session transitions (`Connecting` / `Connected` / `Fatal` / `Stopped`).
    pub async fn serve_io<R, W>(
        &self,
        reader: R,
        mut writer: W,
        shutdown: CancellationToken,
        session_observer: Option<
            tokio::sync::oneshot::Sender<tokio::sync::watch::Receiver<McpSessionState>>,
        >,
    ) -> Result<(), DomainError>
    where
        R: AsyncRead + Unpin + Send,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let internal_shutdown = shutdown.child_token();
        // Keep the background WS session alive slightly longer than `internal_shutdown` so any
        // undelivered `acquire_lock` rollback REST call still has a live `dnx_c_` token until all
        // in-flight tasks finish unwinding (`REQ-057 R2`).
        let session_shutdown = CancellationToken::new();
        let display_name = self
            .config
            .display_name
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| self.config.worker_id.clone());

        let session = Arc::new(McpSessionHandle::spawn(
            McpSessionConfig {
                ws_url: self.ws_url.clone(),
                worker_id: self.config.worker_id.clone(),
                display_name,
                worker_token: self.config.worker_token.clone(),
                tls_ca: self.config.tls_ca.clone(),
                tls_pin: self.config.tls_pin.clone(),
                ws_ping_interval: self.config.ws_ping_interval,
                ws_pong_timeout: self.config.ws_pong_timeout,
                heartbeat_interval: self.config.heartbeat_interval,
            },
            session_shutdown.clone(),
        )?);

        if let Some(obs_tx) = session_observer {
            let _ = obs_tx.send(session.subscribe());
        }

        let in_flight: Arc<Mutex<HashMap<JsonRpcId, CancellationToken>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let ledger = Arc::new(LockDeliveryLedger::default());
        let finalizers = Arc::new(PublishFinalizerPool::default());

        let (out_tx, mut out_rx) = mpsc::channel::<OutMessage>(STDOUT_QUEUE_CAPACITY);
        let writer_force_stop = CancellationToken::new();
        let writer_stop_clone = writer_force_stop.clone();
        let writer_shutdown = internal_shutdown.clone();
        let writer_in_flight = Arc::clone(&in_flight);
        let writer_ledger = Arc::clone(&ledger);
        let stalled_newline_abort = CancellationToken::new();
        let writer_stalled_newline = stalled_newline_abort.clone();
        // Pure stdout writer: performs ZERO hub network I/O so slow/retrying `/confirm` RPCs in
        // one tool task never block stdout publication for unrelated calls (`REQ-060 R3`).
        let writer_task = tokio::spawn(async move {
            let mut failed_or_stopped = false;
            while let Some(msg) = out_rx.recv().await {
                if writer_stop_clone.is_cancelled() {
                    msg.abort_from_writer();
                    failed_or_stopped = true;
                    break;
                }
                if !msg.claim_for_writing(&writer_in_flight) {
                    continue;
                }

                let write_deadline = msg.min_lock_deadline.map(|dl| {
                    dl.checked_sub(PUBLISH_WRITE_CUTOFF_BEFORE_EXPIRY)
                        .unwrap_or_else(tokio::time::Instant::now)
                });
                match write_ndjson_line_staged(
                    &mut writer,
                    &msg.line,
                    write_deadline,
                    &writer_stop_clone,
                )
                .await
                {
                    StagedWriteOutcome::Flushed => {
                        for (resource, lease_id) in &msg.acquired_locks {
                            writer_ledger.mark_delivered(resource, *lease_id);
                        }
                        if let Some(slot) = &msg.slot {
                            slot.finish(FrameFinish::Written);
                        }
                    }
                    StagedWriteOutcome::VisibleButFlushFailed => {
                        // Complete NDJSON line (including `\n`) was already written to OS stdout
                        // and pre-confirmed on the hub (`delivery_confirmed = 1`): mark delivered
                        // so the lease is NEVER rolled back, then terminate the broken stdout
                        // session (`REQ-059 R2`).
                        for (resource, lease_id) in &msg.acquired_locks {
                            writer_ledger.mark_delivered(resource, *lease_id);
                        }
                        if let Some(slot) = &msg.slot {
                            slot.finish(FrameFinish::VisibleFlushFailed);
                        }
                        writer_stop_clone.cancel();
                        writer_shutdown.cancel();
                        failed_or_stopped = true;
                        break;
                    }
                    StagedWriteOutcome::NewlineWriteStalled => {
                        // Emergency pre-expiry teardown applies ONLY to lock-carrying frames with
                        // a bounded `min_lock_deadline` (`REQ-066 R1`, `REQ-067 R1/R2`): a plain
                        // non-lock response whose newline stalls MUST NOT bypass the 3-second
                        // finalization drain for previously published locks!
                        if !msg.acquired_locks.is_empty() || msg.min_lock_deadline.is_some() {
                            writer_stalled_newline.cancel();
                        }
                        for (resource, lease_id) in &msg.acquired_locks {
                            writer_ledger.mark_delivered(resource, *lease_id);
                        }
                        if let Some(slot) = &msg.slot {
                            slot.finish(FrameFinish::AmbiguousNewlineStalled);
                        }
                        writer_stop_clone.cancel();
                        writer_shutdown.cancel();
                        failed_or_stopped = true;
                        break;
                    }
                    StagedWriteOutcome::NotVisible => {
                        if let Some(slot) = &msg.slot {
                            slot.finish(FrameFinish::NotVisible);
                        }
                        writer_stop_clone.cancel();
                        writer_shutdown.cancel();
                        failed_or_stopped = true;
                        break;
                    }
                }
            }
            if failed_or_stopped {
                // Never drain subsequent queued frames after a write failure or forced stop (`REQ-058 R2`).
                while let Ok(rem) = out_rx.try_recv() {
                    rem.abort_from_writer();
                }
            } else {
                let _ = tokio::select! {
                    biased;
                    () = writer_stop_clone.cancelled() => Ok(()),
                    res = writer.flush() => res,
                };
            }
        });

        let max_tools = self.config.max_concurrent_tool_calls;
        let tool_semaphore = Arc::new(Semaphore::new(max_tools));
        let mut request_tasks: JoinSet<()> = JoinSet::new();
        let mut buf_reader = BufReader::new(reader);

        loop {
            // Reap already-completed request tasks without blocking stdin reads.
            while request_tasks.try_join_next().is_some() {}

            let read_res = tokio::select! {
                biased;
                () = internal_shutdown.cancelled() => break,
                res = read_bounded_line(&mut buf_reader, MAX_STDIO_LINE_BYTES) => res,
            };

            match read_res {
                Ok(ReadLineOutcome::Eof) => {
                    tracing::info!(
                        worker_id = %self.config.worker_id,
                        "MCP stdio EOF received; shutting down background WS session"
                    );
                    break;
                }
                Ok(ReadLineOutcome::LineTooLong) => {
                    let resp = JsonRpcResponse::err(
                        None,
                        JSONRPC_ERR_INVALID_REQUEST,
                        format!(
                            "Invalid Request: JSON-RPC line exceeded maximum length of {MAX_STDIO_LINE_BYTES} bytes."
                        ),
                        None,
                    );
                    if !try_send_control_response(
                        &out_tx,
                        &resp,
                        &writer_force_stop,
                        &internal_shutdown,
                    ) {
                        break;
                    }
                }
                Ok(ReadLineOutcome::Line(raw_line)) => {
                    let trimmed = raw_line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }

                    match parse_jsonrpc_message(trimmed) {
                        Err(err_resp) => {
                            if !try_send_control_response(
                                &out_tx,
                                &err_resp,
                                &writer_force_stop,
                                &internal_shutdown,
                            ) {
                                break;
                            }
                        }
                        Ok(ParsedJsonRpcMessage::Single(req)) => {
                            if req.is_notification() {
                                handle_notification(&req, &in_flight);
                                continue;
                            }

                            // Control/metadata methods (`initialize`, `ping`, `tools/list`, unknown
                            // methods) NEVER consume tool execution permits and NEVER block stdin
                            // (`REQ-056 R3`, `REQ-057 R2`).
                            if req.method != "tools/call" {
                                let resp = dispatch_control_request(req, &self.registry);
                                if !try_send_control_response(
                                    &out_tx,
                                    &resp,
                                    &writer_force_stop,
                                    &internal_shutdown,
                                ) {
                                    break;
                                }
                                continue;
                            }

                            let Some(req_id) = req.id.clone() else {
                                continue;
                            };

                            // Acquire a tool execution permit WITHOUT blocking the stdin loop so
                            // `ping`, `notifications/cancelled`, and EOF always stay responsive
                            // even under saturation (`REQ-056 R3`).
                            let permit = match Arc::clone(&tool_semaphore).try_acquire_owned() {
                                Ok(p) => p,
                                Err(_) => {
                                    let resp = overloaded_response(req.id, max_tools);
                                    if !try_send_control_response(
                                        &out_tx,
                                        &resp,
                                        &writer_force_stop,
                                        &internal_shutdown,
                                    ) {
                                        break;
                                    }
                                    continue;
                                }
                            };

                            let req_cancel = internal_shutdown.child_token();
                            register_in_flight(&in_flight, req_id.clone(), req_cancel.clone());

                            let ctx = ToolDispatchContext {
                                registry: Arc::clone(&self.registry),
                                rest: Arc::clone(&self.rest),
                                session: Arc::clone(&session),
                                ledger: Arc::clone(&ledger),
                                finalizers: Arc::clone(&finalizers),
                                ready_timeout: self.config.session_ready_timeout,
                                server_shutdown: internal_shutdown.clone(),
                                session_shutdown: session_shutdown.clone(),
                                writer_force_stop: writer_force_stop.clone(),
                            };
                            let out_tx_clone = out_tx.clone();
                            let in_flight_clone = Arc::clone(&in_flight);

                            request_tasks.spawn(async move {
                                let _permit = permit;
                                let (resp, mut pending_lock) =
                                    handle_tools_call(req, &ctx, &req_cancel).await;

                                if req_cancel.is_cancelled() {
                                    unregister_in_flight(&in_flight_clone, &req_id);
                                    if let Some(pending) = pending_lock {
                                        let confirmed = rollback_pending_lock_acquisition(
                                            &ctx.rest,
                                            &ctx.ledger,
                                            &pending,
                                            true,
                                        )
                                        .await;
                                        if !confirmed {
                                            ctx.server_shutdown.cancel();
                                        }
                                    }
                                    return;
                                }

                                // Pre-publish hub confirmation OUTSIDE `writer_task` (`REQ-059 R3`,
                                // `REQ-060 R1/R2/R3`, `REQ-064 R2`): confirms `delivery_confirmed = 1`
                                // with `request_id` attribution and captures the hub-authoritative
                                // monotonic `lease_deadline` without stalling stdout for other calls.
                                let mut confirm_attempted = false;
                                if let Some(pending) = pending_lock.as_mut() {
                                    if pending.acquired_lease_id.is_some() {
                                        confirm_attempted = true;
                                        match confirm_delivered_lock_acquisition(
                                            &ctx.rest,
                                            pending,
                                            &req_cancel,
                                        )
                                        .await
                                        {
                                            ConfirmOutcome::Confirmed { lease_deadline } => {
                                                pending.lease_deadline = lease_deadline;
                                                if req_cancel.is_cancelled() {
                                                    unregister_in_flight(&in_flight_clone, &req_id);
                                                    let confirmed =
                                                        rollback_pending_lock_acquisition(
                                                            &ctx.rest,
                                                            &ctx.ledger,
                                                            pending,
                                                            true,
                                                        )
                                                        .await;
                                                    if !confirmed {
                                                        ctx.server_shutdown.cancel();
                                                    }
                                                    return;
                                                }
                                            }
                                            ConfirmOutcome::Cancelled => {
                                                unregister_in_flight(&in_flight_clone, &req_id);
                                                let confirmed = rollback_pending_lock_acquisition(
                                                    &ctx.rest,
                                                    &ctx.ledger,
                                                    pending,
                                                    true,
                                                )
                                                .await;
                                                if !confirmed {
                                                    ctx.server_shutdown.cancel();
                                                }
                                                return;
                                            }
                                            ConfirmOutcome::Rejected => {
                                                unregister_in_flight(&in_flight_clone, &req_id);
                                                let _ = rollback_pending_lock_acquisition(
                                                    &ctx.rest,
                                                    &ctx.ledger,
                                                    pending,
                                                    false,
                                                )
                                                .await;
                                                let err_resp = JsonRpcResponse::ok(
                                                    Some(req_id.clone()),
                                                    format_tool_error_result(&DomainError::new(
                                                        ErrorCode::ErrStaleLease,
                                                        "Lock lease could not be confirmed before stdout publication.",
                                                    )),
                                                );
                                                if let Ok(err_encoded) =
                                                    serde_json::to_string(&err_resp)
                                                {
                                                    let _ = deliver_frame_authoritative(
                                                        &out_tx_clone,
                                                        err_encoded,
                                                        Vec::new(),
                                                        Vec::new(),
                                                        None,
                                                        &[],
                                                        &ctx.writer_force_stop,
                                                        &ctx.server_shutdown,
                                                    )
                                                    .await;
                                                }
                                                return;
                                            }
                                            ConfirmOutcome::TransportError => {
                                                // Hub may have committed `delivery_confirmed = 1`
                                                // before the HTTP response was lost (`REQ-060 R1`):
                                                // roll back with `rollback_confirmed = true` and
                                                // emit 0 bytes of success.
                                                unregister_in_flight(&in_flight_clone, &req_id);
                                                let _ = rollback_pending_lock_acquisition(
                                                    &ctx.rest,
                                                    &ctx.ledger,
                                                    pending,
                                                    true,
                                                )
                                                .await;
                                                ctx.writer_force_stop.cancel();
                                                ctx.server_shutdown.cancel();
                                                return;
                                            }
                                        }

                                        // Fail closed if the lease's TTL already expired or is
                                        // within the minimum publish margin (`REQ-063 R2`).
                                        if lock_ttl_insufficient(pending) {
                                            unregister_in_flight(&in_flight_clone, &req_id);
                                            let _ = rollback_pending_lock_acquisition(
                                                &ctx.rest,
                                                &ctx.ledger,
                                                pending,
                                                true,
                                            )
                                            .await;
                                            let err_resp = JsonRpcResponse::ok(
                                                Some(req_id.clone()),
                                                format_tool_error_result(&DomainError::new(
                                                    ErrorCode::ErrStaleLease,
                                                    "Lock lease expired before stdout publication.",
                                                )),
                                            );
                                            if let Ok(err_encoded) =
                                                serde_json::to_string(&err_resp)
                                            {
                                                let _ = deliver_frame_authoritative(
                                                    &out_tx_clone,
                                                    err_encoded,
                                                    Vec::new(),
                                                    Vec::new(),
                                                    None,
                                                    &[],
                                                    &ctx.writer_force_stop,
                                                    &ctx.server_shutdown,
                                                )
                                                .await;
                                            }
                                            return;
                                        }
                                    }
                                }

                                let Ok(encoded) = serde_json::to_string(&resp) else {
                                    unregister_in_flight(&in_flight_clone, &req_id);
                                    if let Some(pending) = pending_lock {
                                        let _ = rollback_pending_lock_acquisition(
                                            &ctx.rest,
                                            &ctx.ledger,
                                            &pending,
                                            confirm_attempted,
                                        )
                                        .await;
                                    }
                                    ctx.writer_force_stop.cancel();
                                    ctx.server_shutdown.cancel();
                                    return;
                                };

                                let acquired_locks: Vec<(String, u64)> = pending_lock
                                    .as_ref()
                                    .and_then(|p| {
                                        p.acquired_lease_id.map(|lid| (p.resource.clone(), lid))
                                    })
                                    .into_iter()
                                    .collect();
                                let min_lock_deadline =
                                    pending_lock.as_ref().and_then(|p| p.lease_deadline);

                                let decision = deliver_frame_authoritative(
                                    &out_tx_clone,
                                    encoded,
                                    vec![(req_id.clone(), req_cancel.clone())],
                                    acquired_locks,
                                    min_lock_deadline,
                                    std::slice::from_ref(&req_cancel),
                                    &ctx.writer_force_stop,
                                    &ctx.server_shutdown,
                                )
                                .await;

                                match decision {
                                    DeliveryDecision::Written => {
                                        // Promote `Publishing (1) -> Published (2)` through the
                                        // unified `PublishFinalizerPool` from the very first attempt
                                        // (`REQ-061 R1/R2`, `REQ-062 R1`, `REQ-063 R1/R3`,
                                        // `REQ-064 R1/R4`).
                                        if let Some(pending) = pending_lock {
                                            if pending.acquired_lease_id.is_some() {
                                                ctx.finalizers.submit(
                                                    Arc::clone(&ctx.rest),
                                                    Arc::clone(&ctx.session),
                                                    ctx.ready_timeout,
                                                    pending,
                                                    ctx.session_shutdown.clone(),
                                                );
                                            }
                                        }
                                    }
                                    DeliveryDecision::VisibleFlushFailed => {
                                        // Complete NDJSON line (including `\n`) is already visible
                                        // to host: submit to `PublishFinalizerPool` so shutdown
                                        // drains `Published (2)` before WS teardown (`REQ-063 R1`,
                                        // `REQ-064 R1/R4`), NEVER roll back (`REQ-059 R2`).
                                        if let Some(pending) = pending_lock {
                                            if pending.acquired_lease_id.is_some() {
                                                ctx.finalizers.submit(
                                                    Arc::clone(&ctx.rest),
                                                    Arc::clone(&ctx.session),
                                                    ctx.ready_timeout,
                                                    pending,
                                                    ctx.session_shutdown.clone(),
                                                );
                                            }
                                        }
                                        ctx.writer_force_stop.cancel();
                                        ctx.server_shutdown.cancel();
                                    }
                                    DeliveryDecision::AmbiguousNewlineStalled => {
                                        // Terminating `\n` OS write stalled past deadline
                                        // (`REQ-065 R1`): leave lease in `Publishing (1)` (neither
                                        // roll back nor promote to `Published (2)`) and terminate
                                        // immediately before hub expiry.
                                        ctx.writer_force_stop.cancel();
                                        ctx.server_shutdown.cancel();
                                    }
                                    DeliveryDecision::ExpiredBeforeWrite => {
                                        unregister_in_flight(&in_flight_clone, &req_id);
                                        if let Some(pending) = pending_lock {
                                            let _ = rollback_pending_lock_acquisition(
                                                &ctx.rest,
                                                &ctx.ledger,
                                                &pending,
                                                confirm_attempted,
                                            )
                                            .await;
                                        }
                                        let err_resp = JsonRpcResponse::ok(
                                            Some(req_id.clone()),
                                            format_tool_error_result(&DomainError::new(
                                                ErrorCode::ErrStaleLease,
                                                "Lock lease expired while queued for stdout publication.",
                                            )),
                                        );
                                        if let Ok(err_encoded) = serde_json::to_string(&err_resp) {
                                            let _ = deliver_frame_authoritative(
                                                &out_tx_clone,
                                                err_encoded,
                                                Vec::new(),
                                                Vec::new(),
                                                None,
                                                &[],
                                                &ctx.writer_force_stop,
                                                &ctx.server_shutdown,
                                            )
                                            .await;
                                        }
                                    }
                                    DeliveryDecision::CancelledBeforeWrite => {
                                        unregister_in_flight(&in_flight_clone, &req_id);
                                        if let Some(pending) = pending_lock {
                                            let confirmed = rollback_pending_lock_acquisition(
                                                &ctx.rest,
                                                &ctx.ledger,
                                                &pending,
                                                confirm_attempted,
                                            )
                                            .await;
                                            if !confirmed {
                                                ctx.server_shutdown.cancel();
                                            }
                                        }
                                    }
                                    DeliveryDecision::Aborted => {
                                        // Frame never became visible (`\n` not written): roll back
                                        // ONLY leases attributed to this request via
                                        // `rollback_confirmed = true` (`REQ-060 R1/R2`), preserving
                                        // any prior confirmed lease owned by an earlier session.
                                        unregister_in_flight(&in_flight_clone, &req_id);
                                        if let Some(pending) = pending_lock {
                                            let _ = rollback_pending_lock_acquisition(
                                                &ctx.rest,
                                                &ctx.ledger,
                                                &pending,
                                                confirm_attempted,
                                            )
                                            .await;
                                        }
                                        ctx.writer_force_stop.cancel();
                                        ctx.server_shutdown.cancel();
                                    }
                                }
                            });
                        }
                        Ok(ParsedJsonRpcMessage::Batch(items)) => {
                            // Process notifications inside the batch immediately on the stdin loop
                            // (e.g., `notifications/cancelled`), then run the remaining batch items
                            // asynchronously without blocking stdin (`REQ-056 R1/R3`).
                            let mut batch_plan: Vec<BatchItemPlan> =
                                Vec::with_capacity(items.len());
                            for item in items {
                                match item {
                                    Err(err_resp) => {
                                        batch_plan.push(BatchItemPlan::ImmediateResponse(err_resp));
                                    }
                                    Ok(req) => {
                                        if req.is_notification() {
                                            handle_notification(&req, &in_flight);
                                            continue;
                                        }
                                        if req.method == "initialize" {
                                            batch_plan.push(BatchItemPlan::ImmediateResponse(
                                                JsonRpcResponse::err(
                                                    req.id,
                                                    JSONRPC_ERR_INVALID_REQUEST,
                                                    "Invalid Request: 'initialize' must be sent as a single request, not inside a batch.",
                                                    None,
                                                ),
                                            ));
                                            continue;
                                        }
                                        if req.method != "tools/call" {
                                            batch_plan.push(BatchItemPlan::ImmediateResponse(
                                                dispatch_control_request(req, &self.registry),
                                            ));
                                            continue;
                                        }
                                        let Some(req_id) = req.id.clone() else {
                                            continue;
                                        };
                                        match Arc::clone(&tool_semaphore).try_acquire_owned() {
                                            Ok(permit) => {
                                                let req_cancel = internal_shutdown.child_token();
                                                register_in_flight(
                                                    &in_flight,
                                                    req_id.clone(),
                                                    req_cancel.clone(),
                                                );
                                                batch_plan.push(BatchItemPlan::ToolCall {
                                                    req,
                                                    req_id,
                                                    req_cancel,
                                                    permit,
                                                });
                                            }
                                            Err(_) => {
                                                batch_plan.push(BatchItemPlan::ImmediateResponse(
                                                    overloaded_response(req.id, max_tools),
                                                ));
                                            }
                                        }
                                    }
                                }
                            }

                            // Notification-only batch MUST emit NO response line (`REQ-056 R1`).
                            if batch_plan.is_empty() {
                                continue;
                            }

                            let ctx = Arc::new(ToolDispatchContext {
                                registry: Arc::clone(&self.registry),
                                rest: Arc::clone(&self.rest),
                                session: Arc::clone(&session),
                                ledger: Arc::clone(&ledger),
                                finalizers: Arc::clone(&finalizers),
                                ready_timeout: self.config.session_ready_timeout,
                                server_shutdown: internal_shutdown.clone(),
                                session_shutdown: session_shutdown.clone(),
                                writer_force_stop: writer_force_stop.clone(),
                            });
                            let out_tx_clone = out_tx.clone();
                            let in_flight_clone = Arc::clone(&in_flight);

                            request_tasks.spawn(async move {
                                struct BatchToolOutcome {
                                    idx: usize,
                                    req_id: JsonRpcId,
                                    req_cancel: CancellationToken,
                                    resp: JsonRpcResponse,
                                    pending_lock: Option<PendingLockAcquisition>,
                                    confirmed_at: Option<tokio::time::Instant>,
                                }

                                let mut sub_tasks: JoinSet<BatchToolOutcome> = JoinSet::new();
                                let mut immediate_responses: Vec<Option<JsonRpcResponse>> =
                                    vec![None; batch_plan.len()];
                                let mut active_tools: Vec<BatchToolOutcome> = Vec::new();

                                for (idx, step) in batch_plan.into_iter().enumerate() {
                                    match step {
                                        BatchItemPlan::ImmediateResponse(resp) => {
                                            immediate_responses[idx] = Some(resp);
                                        }
                                        BatchItemPlan::ToolCall {
                                            req,
                                            req_id,
                                            req_cancel,
                                            permit,
                                        } => {
                                            let ctx_i = Arc::clone(&ctx);
                                            sub_tasks.spawn(async move {
                                                let _permit = permit;
                                                let (resp, pending_lock) =
                                                    handle_tools_call(req, &ctx_i, &req_cancel)
                                                        .await;
                                                // Keep `req_id` registered in `in_flight` until
                                                // `writer_task` claims this batch frame for writing
                                                // (`REQ-057 R2`, `REQ-058 R2`).
                                                BatchToolOutcome {
                                                    idx,
                                                    req_id,
                                                    req_cancel,
                                                    resp,
                                                    pending_lock,
                                                    confirmed_at: None,
                                                }
                                            });
                                        }
                                    }
                                }

                                while let Some(joined) = sub_tasks.join_next().await {
                                    if let Ok(outcome) = joined {
                                        active_tools.push(outcome);
                                    }
                                }

                                // Loop so pre-publish hub confirmation runs OUTSIDE `writer_task`
                                // (`REQ-060 R3`), rejected items downgrade to `ERR_STALE_LEASE`,
                                // cancelled items roll back cleanly, and surviving leases are
                                // freshly re-verified on the hub right before writing stdout so
                                // leases expired/reclaimed during sibling cleanup are never
                                // emitted as successes (`REQ-058 R2`, `REQ-060 R1/R2`, `REQ-062 R2`).
                                let mut reconfirm_rounds: usize = 0;
                                loop {
                                    let mut still_active = Vec::with_capacity(active_tools.len());
                                    let mut cancelled_locks: Vec<PendingLockAcquisition> =
                                        Vec::new();
                                    {
                                        let mut map = in_flight_clone
                                            .lock()
                                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                                        for item in active_tools {
                                            if item.req_cancel.is_cancelled() {
                                                map.remove(&item.req_id);
                                                if let Some(pending) = item.pending_lock {
                                                    cancelled_locks.push(pending);
                                                }
                                            } else {
                                                still_active.push(item);
                                            }
                                        }
                                    }
                                    active_tools = still_active;

                                    if !cancelled_locks.is_empty() {
                                        let confirmed = rollback_many_pending_locks(
                                            &ctx.rest,
                                            &ctx.ledger,
                                            cancelled_locks,
                                            true,
                                        )
                                        .await;
                                        if !confirmed {
                                            ctx.server_shutdown.cancel();
                                        }
                                        // Force fresh hub re-verification of all surviving leases
                                        // after sibling rollback completed (`REQ-062 R2`).
                                        for item in &mut active_tools {
                                            item.confirmed_at = None;
                                        }
                                    }

                                    let mut ordered: Vec<Option<JsonRpcResponse>> =
                                        immediate_responses.clone();
                                    for item in &active_tools {
                                        ordered[item.idx] = Some(item.resp.clone());
                                    }
                                    let responses: Vec<JsonRpcResponse> =
                                        ordered.into_iter().flatten().collect();
                                    if responses.is_empty() {
                                        break;
                                    }

                                    if ctx.server_shutdown.is_cancelled() {
                                        let remaining_locks: Vec<PendingLockAcquisition> =
                                            active_tools
                                                .into_iter()
                                                .filter_map(|t| {
                                                    unregister_in_flight(
                                                        &in_flight_clone,
                                                        &t.req_id,
                                                    );
                                                    t.pending_lock
                                                })
                                                .collect();
                                        let _ = rollback_many_pending_locks(
                                            &ctx.rest,
                                            &ctx.ledger,
                                            remaining_locks,
                                            true,
                                        )
                                        .await;
                                        break;
                                    }

                                    // First downgrade any acquired lease whose remaining TTL is
                                    // already below the publish safety margin (`REQ-063 R2`).
                                    let mut expired_locks = Vec::new();
                                    for item in &mut active_tools {
                                        if item
                                            .pending_lock
                                            .as_ref()
                                            .is_some_and(lock_ttl_insufficient)
                                        {
                                            if let Some(p) = item.pending_lock.take() {
                                                expired_locks.push(p);
                                            }
                                            item.confirmed_at = None;
                                            item.resp = JsonRpcResponse::ok(
                                                Some(item.req_id.clone()),
                                                format_tool_error_result(&DomainError::new(
                                                    ErrorCode::ErrStaleLease,
                                                    "Lock lease expired before stdout publication.",
                                                )),
                                            );
                                        }
                                    }
                                    if !expired_locks.is_empty() {
                                        let _ = rollback_many_pending_locks(
                                            &ctx.rest,
                                            &ctx.ledger,
                                            expired_locks,
                                            true,
                                        )
                                        .await;
                                        continue;
                                    }

                                    // Confirm only leases lacking a fresh confirmation timestamp
                                    // inside this batch task (never inside `writer_task`,
                                    // `REQ-060 R3`, `REQ-062 R2`, `REQ-063 R2`).
                                    let to_confirm: Vec<(PendingLockAcquisition, CancellationToken)> =
                                        active_tools
                                            .iter()
                                            .filter(|t| {
                                                t.confirmed_at.is_none_or(|ts| {
                                                    ts.elapsed() >= BATCH_CONFIRM_FRESHNESS_WINDOW
                                                })
                                            })
                                            .filter_map(|t| {
                                                let p = t.pending_lock.as_ref()?;
                                                p.acquired_lease_id?;
                                                Some((p.clone(), t.req_cancel.clone()))
                                            })
                                            .collect();

                                    if !to_confirm.is_empty() {
                                        match confirm_many_locks_strict(&ctx.rest, &to_confirm)
                                            .await
                                        {
                                            BatchConfirmOutcome::AllConfirmed(stamps) => {
                                                for item in &mut active_tools {
                                                    if let Some(pending) =
                                                        item.pending_lock.as_mut()
                                                    {
                                                        if let Some(stamp) =
                                                            stamps.get(&pending.request_id)
                                                        {
                                                            item.confirmed_at =
                                                                Some(stamp.confirmed_at);
                                                            pending.lease_deadline =
                                                                stamp.lease_deadline;
                                                        }
                                                    }
                                                }
                                                if active_tools
                                                    .iter()
                                                    .any(|t| t.req_cancel.is_cancelled())
                                                {
                                                    for item in &mut active_tools {
                                                        item.confirmed_at = None;
                                                    }
                                                    continue;
                                                }
                                                // Re-check per-item TTL and actual per-item
                                                // confirmation freshness AFTER the round completes
                                                // (`REQ-063 R2`): never allow a lease confirmed at
                                                // the start of a slow round to slip through stale!
                                                let any_ttl_expired = active_tools.iter().any(|t| {
                                                    t.pending_lock
                                                        .as_ref()
                                                        .is_some_and(lock_ttl_insufficient)
                                                });
                                                if any_ttl_expired {
                                                    continue;
                                                }
                                                let any_stale = active_tools.iter().any(|t| {
                                                    t.pending_lock
                                                        .as_ref()
                                                        .is_some_and(|p| p.acquired_lease_id.is_some())
                                                        && t.confirmed_at.is_none_or(|ts| {
                                                            ts.elapsed()
                                                                >= BATCH_CONFIRM_FRESHNESS_WINDOW
                                                        })
                                                });
                                                if any_stale {
                                                    if reconfirm_rounds < MAX_BATCH_RECONFIRM_ROUNDS {
                                                        reconfirm_rounds += 1;
                                                        // Keep fresh items' timestamps and re-verify
                                                        // ONLY stale items on the next loop pass!
                                                        continue;
                                                    }
                                                    // Exhausted re-confirm cap: FAIL CLOSED by
                                                    // downgrading every still-stale lease to
                                                    // `ERR_STALE_LEASE` and rolling it back
                                                    // (`REQ-063 R2`).
                                                    let mut stale_locks = Vec::new();
                                                    for item in &mut active_tools {
                                                        let is_stale = item
                                                            .pending_lock
                                                            .as_ref()
                                                            .is_some_and(|p| {
                                                                p.acquired_lease_id.is_some()
                                                            })
                                                            && item.confirmed_at.is_none_or(|ts| {
                                                                ts.elapsed()
                                                                    >= BATCH_CONFIRM_FRESHNESS_WINDOW
                                                            });
                                                        if is_stale {
                                                            if let Some(p) =
                                                                item.pending_lock.take()
                                                            {
                                                                stale_locks.push(p);
                                                            }
                                                            item.confirmed_at = None;
                                                            item.resp = JsonRpcResponse::ok(
                                                                Some(item.req_id.clone()),
                                                                format_tool_error_result(
                                                                    &DomainError::new(
                                                                        ErrorCode::ErrStaleLease,
                                                                        "Lock lease could not be freshly confirmed before stdout publication.",
                                                                    ),
                                                                ),
                                                            );
                                                        }
                                                    }
                                                    if !stale_locks.is_empty() {
                                                        let _ = rollback_many_pending_locks(
                                                            &ctx.rest,
                                                            &ctx.ledger,
                                                            stale_locks,
                                                            true,
                                                        )
                                                        .await;
                                                        continue;
                                                    }
                                                }
                                            }
                                            BatchConfirmOutcome::SomeCancelled => {
                                                for item in &mut active_tools {
                                                    item.confirmed_at = None;
                                                }
                                                continue;
                                            }
                                            BatchConfirmOutcome::Rejected(rejected) => {
                                                let mut rejected_locks = Vec::new();
                                                for item in &mut active_tools {
                                                    item.confirmed_at = None;
                                                    if item.pending_lock.as_ref().is_some_and(|p| {
                                                        rejected.contains(&p.request_id)
                                                    }) {
                                                        if let Some(p) = item.pending_lock.take() {
                                                            rejected_locks.push(p);
                                                        }
                                                        item.resp = JsonRpcResponse::ok(
                                                            Some(item.req_id.clone()),
                                                            format_tool_error_result(
                                                                &DomainError::new(
                                                                    ErrorCode::ErrStaleLease,
                                                                    "Lock lease could not be confirmed before stdout publication.",
                                                                ),
                                                            ),
                                                        );
                                                    }
                                                }
                                                if !rejected_locks.is_empty() {
                                                    let _ = rollback_many_pending_locks(
                                                        &ctx.rest,
                                                        &ctx.ledger,
                                                        rejected_locks,
                                                        false,
                                                    )
                                                    .await;
                                                }
                                                continue;
                                            }
                                            BatchConfirmOutcome::TransportError => {
                                                // Partial confirm success or lost confirm response
                                                // (`REQ-060 R1`): publish 0 bytes and atomically
                                                // roll back every unpublished lease in this batch
                                                // with `rollback_confirmed = true`.
                                                let remaining_locks: Vec<PendingLockAcquisition> =
                                                    active_tools
                                                        .into_iter()
                                                        .filter_map(|t| {
                                                            unregister_in_flight(
                                                                &in_flight_clone,
                                                                &t.req_id,
                                                            );
                                                            t.pending_lock
                                                        })
                                                        .collect();
                                                let _ = rollback_many_pending_locks(
                                                    &ctx.rest,
                                                    &ctx.ledger,
                                                    remaining_locks,
                                                    true,
                                                )
                                                .await;
                                                ctx.writer_force_stop.cancel();
                                                ctx.server_shutdown.cancel();
                                                break;
                                            }
                                        }
                                    }

                                    let Ok(encoded) = serde_json::to_string(&responses) else {
                                        let remaining_locks: Vec<PendingLockAcquisition> =
                                            active_tools
                                                .into_iter()
                                                .filter_map(|t| {
                                                    unregister_in_flight(
                                                        &in_flight_clone,
                                                        &t.req_id,
                                                    );
                                                    t.pending_lock
                                                })
                                                .collect();
                                        let _ = rollback_many_pending_locks(
                                            &ctx.rest,
                                            &ctx.ledger,
                                            remaining_locks,
                                            true,
                                        )
                                        .await;
                                        ctx.writer_force_stop.cancel();
                                        ctx.server_shutdown.cancel();
                                        break;
                                    };

                                    let in_flight_entries: Vec<(JsonRpcId, CancellationToken)> =
                                        active_tools
                                            .iter()
                                            .map(|t| (t.req_id.clone(), t.req_cancel.clone()))
                                            .collect();
                                    let cancel_tokens: Vec<CancellationToken> =
                                        active_tools.iter().map(|t| t.req_cancel.clone()).collect();
                                    let acquired_locks: Vec<(String, u64)> = active_tools
                                        .iter()
                                        .filter_map(|t| {
                                            let p = t.pending_lock.as_ref()?;
                                            p.acquired_lease_id.map(|lid| (p.resource.clone(), lid))
                                        })
                                        .collect();
                                    let min_lock_deadline = active_tools
                                        .iter()
                                        .filter_map(|t| t.pending_lock.as_ref()?.lease_deadline)
                                        .min();

                                    let decision = deliver_frame_authoritative(
                                        &out_tx_clone,
                                        encoded,
                                        in_flight_entries,
                                        acquired_locks,
                                        min_lock_deadline,
                                        &cancel_tokens,
                                        &ctx.writer_force_stop,
                                        &ctx.server_shutdown,
                                    )
                                    .await;

                                    match decision {
                                        DeliveryDecision::Written => {
                                            let published_locks: Vec<PendingLockAcquisition> =
                                                active_tools
                                                    .into_iter()
                                                    .filter_map(|t| t.pending_lock)
                                                    .filter(|p| p.acquired_lease_id.is_some())
                                                    .collect();
                                            if !published_locks.is_empty() {
                                                ctx.finalizers.submit_many(
                                                    &ctx.rest,
                                                    &ctx.session,
                                                    ctx.ready_timeout,
                                                    published_locks,
                                                    &ctx.session_shutdown,
                                                );
                                            }
                                            break;
                                        }
                                        DeliveryDecision::VisibleFlushFailed => {
                                            // Complete NDJSON line (including `\n`) is visible to
                                            // host: submit all acquired leases to the unified
                                            // `PublishFinalizerPool` so shutdown drains `Published (2)`
                                            // before WS teardown (`REQ-063 R1`, `REQ-064 R1/R4`),
                                            // NEVER release/roll back (`REQ-059 R2`).
                                            let published_locks: Vec<PendingLockAcquisition> =
                                                active_tools
                                                    .into_iter()
                                                    .filter_map(|t| t.pending_lock)
                                                    .filter(|p| p.acquired_lease_id.is_some())
                                                    .collect();
                                            if !published_locks.is_empty() {
                                                ctx.finalizers.submit_many(
                                                    &ctx.rest,
                                                    &ctx.session,
                                                    ctx.ready_timeout,
                                                    published_locks,
                                                    &ctx.session_shutdown,
                                                );
                                            }
                                            ctx.writer_force_stop.cancel();
                                            ctx.server_shutdown.cancel();
                                            break;
                                        }
                                        DeliveryDecision::AmbiguousNewlineStalled => {
                                            // Terminating `\n` OS write stalled past deadline
                                            // (`REQ-065 R1`): keep `Publishing (1)` (neither roll
                                            // back nor promote to `Published (2)`) and terminate
                                            // immediately before hub expiry.
                                            ctx.writer_force_stop.cancel();
                                            ctx.server_shutdown.cancel();
                                            break;
                                        }
                                        DeliveryDecision::ExpiredBeforeWrite => {
                                            // Writer dropped the frame with 0 bytes because a lease
                                            // expired while queued: re-loop to downgrade expired
                                            // items to `ERR_STALE_LEASE` and re-verify survivors.
                                            for item in &mut active_tools {
                                                item.confirmed_at = None;
                                            }
                                            continue;
                                        }
                                        DeliveryDecision::CancelledBeforeWrite => {
                                            // Re-run loop to filter/rollback the newly cancelled
                                            // batch element(s) with `rollback_confirmed = true`
                                            // and re-emit remaining active items.
                                            continue;
                                        }
                                        DeliveryDecision::Aborted => {
                                            let remaining_locks: Vec<PendingLockAcquisition> =
                                                active_tools
                                                    .into_iter()
                                                    .filter_map(|t| {
                                                        unregister_in_flight(
                                                            &in_flight_clone,
                                                            &t.req_id,
                                                        );
                                                        t.pending_lock
                                                    })
                                                    .collect();
                                            let _ = rollback_many_pending_locks(
                                                &ctx.rest,
                                                &ctx.ledger,
                                                remaining_locks,
                                                true,
                                            )
                                            .await;
                                            ctx.writer_force_stop.cancel();
                                            ctx.server_shutdown.cancel();
                                            break;
                                        }
                                    }
                                }
                            });
                        }
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        worker_id = %self.config.worker_id,
                        error = %err,
                        "MCP stdio read error; terminating server"
                    );
                    break;
                }
            }
        }

        // Shutdown sequence (`REQ-056 R4`, `REQ-057 R2`, `REQ-058 R2/R3`, `REQ-066 R1`,
        // `REQ-067 R1/R2`):
        // 1. Cancel all in-flight tool calls while keeping the WS `dnx_c_` token alive briefly so
        //    any undelivered `acquire_lock` rolls back and any written lock confirms on the hub
        //    before WS teardown.
        internal_shutdown.cancel();

        // 2. Reap in-flight tasks before tearing down WS, immediately interrupted if a
        //    lock-carrying frame's terminating `\n` stalls in OS stdout (`REQ-067 R1`).
        if !stalled_newline_abort.is_cancelled() {
            tokio::select! {
                biased;
                () = stalled_newline_abort.cancelled() => {}
                _ = tokio::time::timeout(IN_FLIGHT_SHUTDOWN_TIMEOUT, async {
                    while request_tasks.join_next().await.is_some() {}
                }) => {}
            }
        }
        request_tasks.abort_all();
        while request_tasks.join_next().await.is_some() {}

        // 2b. Wait up to `PUBLISH_FINALIZE_SHUTDOWN_TIMEOUT` for any pending `stage = published`
        //     retries of ALREADY-VISIBLE leases before closing WS (`REQ-063 R1`), immediately
        //     interrupted if a lock-carrying frame's terminating `\n` stalls (`REQ-067 R1`).
        if !stalled_newline_abort.is_cancelled() {
            tokio::select! {
                biased;
                () = stalled_newline_abort.cancelled() => {}
                () = finalizers.wait_until_drained(PUBLISH_FINALIZE_SHUTDOWN_TIMEOUT) => {}
            }
        }

        // 3. Close the background WS session BEFORE draining stdout — bounded to 20ms on emergency
        //    stalled-newline abort so the CLI exits strictly before hub lease expiry.
        session_shutdown.cancel();
        if let Ok(owned_session) = Arc::try_unwrap(session) {
            if stalled_newline_abort.is_cancelled() {
                let _ =
                    tokio::time::timeout(Duration::from_millis(20), owned_session.close()).await;
            } else {
                owned_session.close().await;
            }
        }

        // 4. Stop/drain the stdout writer: on emergency stalled-newline abort, abort immediately;
        //    on other error/stall (`writer_force_stop`), allow at most 50ms without draining; on
        //    clean EOF, allow the short bounded drain window (`REQ-056 R4`, `REQ-058 R2`).
        drop(out_tx);
        let mut writer_task = writer_task;
        if stalled_newline_abort.is_cancelled() {
            writer_task.abort();
            let _ = writer_task.await;
        } else if writer_force_stop.is_cancelled() {
            if tokio::time::timeout(Duration::from_millis(50), &mut writer_task)
                .await
                .is_err()
            {
                writer_task.abort();
                let _ = writer_task.await;
            }
        } else if tokio::time::timeout(STDOUT_SHUTDOWN_DRAIN_TIMEOUT, &mut writer_task)
            .await
            .is_err()
        {
            writer_force_stop.cancel();
            writer_task.abort();
            let _ = writer_task.await;
        }

        Ok(())
    }
}

struct ToolDispatchContext {
    registry: Arc<McpToolRegistry>,
    rest: Arc<HubRestClient>,
    session: Arc<McpSessionHandle>,
    ledger: Arc<LockDeliveryLedger>,
    finalizers: Arc<PublishFinalizerPool>,
    ready_timeout: Duration,
    server_shutdown: CancellationToken,
    session_shutdown: CancellationToken,
    writer_force_stop: CancellationToken,
}

fn lock_ttl_insufficient(pending: &PendingLockAcquisition) -> bool {
    pending.acquired_lease_id.is_some()
        && pending.lease_deadline.is_some_and(|dl| {
            dl.saturating_duration_since(tokio::time::Instant::now()) <= PUBLISH_MIN_REMAINING_TTL
        })
}

enum BatchItemPlan {
    ImmediateResponse(JsonRpcResponse),
    ToolCall {
        req: JsonRpcRequest,
        req_id: JsonRpcId,
        req_cancel: CancellationToken,
        permit: OwnedSemaphorePermit,
    },
}

enum ReadLineOutcome {
    Eof,
    Line(String),
    LineTooLong,
}

enum StagedWriteOutcome {
    Flushed,
    VisibleButFlushFailed,
    NewlineWriteStalled,
    NotVisible,
}

enum StdoutOp {
    Write {
        bytes: Vec<u8>,
        reply: oneshot::Sender<std::io::Result<usize>>,
    },
    Flush {
        reply: oneshot::Sender<std::io::Result<()>>,
    },
}

/// Safe dedicated-OS-thread stdout writer whose `poll_write` resolves ONLY after the underlying
/// synchronous OS pipe write finishes (`REQ-065 R1`).
struct SyncStdoutWriter {
    tx: Option<std::sync::mpsc::SyncSender<StdoutOp>>,
    in_flight_write: Option<oneshot::Receiver<std::io::Result<usize>>>,
    in_flight_flush: Option<oneshot::Receiver<std::io::Result<()>>>,
}

impl SyncStdoutWriter {
    fn spawn() -> Result<Self, DomainError> {
        let (tx, rx) = std::sync::mpsc::sync_channel::<StdoutOp>(1);
        std::thread::Builder::new()
            .name("dot-nexus-mcp-stdout".to_owned())
            .spawn(move || {
                let mut out = std::io::stdout().lock();
                while let Ok(op) = rx.recv() {
                    match op {
                        StdoutOp::Write { bytes, reply } => {
                            // `std::io::stdout()` wraps a `LineWriter`; flush immediately so
                            // Stage 1 (`body` without `\n`) hits the real OS pipe BEFORE Stage 2
                            // (`b"\n"`) is ever submitted (`REQ-065 R1`).
                            let res = std::io::Write::write_all(&mut out, &bytes)
                                .and_then(|()| std::io::Write::flush(&mut out))
                                .map(|()| bytes.len());
                            let _ = reply.send(res);
                        }
                        StdoutOp::Flush { reply } => {
                            let res = std::io::Write::flush(&mut out);
                            let _ = reply.send(res);
                        }
                    }
                }
            })
            .map_err(|err| {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    format!("Failed to spawn MCP stdout writer thread: {err}"),
                )
            })?;
        Ok(Self {
            tx: Some(tx),
            in_flight_write: None,
            in_flight_flush: None,
        })
    }
}

impl AsyncWrite for SyncStdoutWriter {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        use std::future::Future;
        use std::task::Poll;

        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        if self.in_flight_write.is_none() {
            let Some(tx) = self.tx.as_ref() else {
                return Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "MCP stdout writer closed",
                )));
            };
            let (reply_tx, reply_rx) = oneshot::channel();
            if tx
                .try_send(StdoutOp::Write {
                    bytes: buf.to_vec(),
                    reply: reply_tx,
                })
                .is_err()
            {
                return Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "MCP stdout writer thread busy or disconnected",
                )));
            }
            self.in_flight_write = Some(reply_rx);
        }

        let rx = self
            .in_flight_write
            .as_mut()
            .expect("in_flight_write initialized above");
        match std::pin::Pin::new(rx).poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(res)) => {
                self.in_flight_write = None;
                Poll::Ready(res)
            }
            Poll::Ready(Err(_)) => {
                self.in_flight_write = None;
                Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "MCP stdout writer thread exited",
                )))
            }
        }
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        use std::future::Future;
        use std::task::Poll;

        if let Some(rx) = self.in_flight_write.as_mut() {
            match std::pin::Pin::new(rx).poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(Ok(_))) => {
                    self.in_flight_write = None;
                }
                Poll::Ready(Ok(Err(err))) => {
                    self.in_flight_write = None;
                    return Poll::Ready(Err(err));
                }
                Poll::Ready(Err(_)) => {
                    self.in_flight_write = None;
                    return Poll::Ready(Err(std::io::Error::new(
                        std::io::ErrorKind::BrokenPipe,
                        "MCP stdout writer thread exited",
                    )));
                }
            }
        }

        if self.in_flight_flush.is_none() {
            let Some(tx) = self.tx.as_ref() else {
                return Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "MCP stdout writer closed",
                )));
            };
            let (reply_tx, reply_rx) = oneshot::channel();
            if tx.try_send(StdoutOp::Flush { reply: reply_tx }).is_err() {
                return Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "MCP stdout writer thread busy or disconnected",
                )));
            }
            self.in_flight_flush = Some(reply_rx);
        }

        let rx = self
            .in_flight_flush
            .as_mut()
            .expect("in_flight_flush initialized above");
        match std::pin::Pin::new(rx).poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(res)) => {
                self.in_flight_flush = None;
                Poll::Ready(res)
            }
            Poll::Ready(Err(_)) => {
                self.in_flight_flush = None;
                Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "MCP stdout writer thread exited",
                )))
            }
        }
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        self.tx.take();
        std::task::Poll::Ready(Ok(()))
    }
}

async fn sleep_until_opt(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(dl) => tokio::time::sleep_until(dl).await,
        None => std::future::pending::<()>().await,
    }
}

async fn write_ndjson_line_staged<W: AsyncWrite + Unpin>(
    writer: &mut W,
    line: &str,
    write_deadline: Option<tokio::time::Instant>,
    force_stop: &CancellationToken,
) -> StagedWriteOutcome {
    // Stage 1: Write the JSON body WITHOUT `\n` first (`REQ-065 R1`). When a real OS pipe is full,
    // blocking happens here BEFORE the terminating `\n` is ever submitted to the OS thread, so
    // aborting on `write_deadline` guarantees the success line can NEVER be completed later!
    let body = line.as_bytes();
    let mut written = 0_usize;
    while written < body.len() {
        if write_deadline.is_some_and(|dl| tokio::time::Instant::now() >= dl) {
            return StagedWriteOutcome::NotVisible;
        }
        let step = tokio::select! {
            biased;
            () = force_stop.cancelled() => return StagedWriteOutcome::NotVisible,
            () = sleep_until_opt(write_deadline), if write_deadline.is_some() => {
                return StagedWriteOutcome::NotVisible;
            }
            res = writer.write(&body[written..]) => res,
        };
        match step {
            Ok(0) | Err(_) => return StagedWriteOutcome::NotVisible,
            Ok(n) => written += n,
        }
    }

    // Re-verify deadline & cancellation right before submitting the 1-byte terminating `\n`.
    if force_stop.is_cancelled()
        || write_deadline.is_some_and(|dl| tokio::time::Instant::now() >= dl)
    {
        return StagedWriteOutcome::NotVisible;
    }

    // Stage 2: Submit the single terminating `\n` byte and wait for OS write completion.
    // Poll completion FIRST (`biased`) so an already-finished OS write whose completion signal
    // raced with `force_stop` or `write_deadline` is NEVER misclassified as stalled (`REQ-068 R1`).
    let newline_step = tokio::select! {
        biased;
        res = writer.write(b"\n") => Some(res),
        () = force_stop.cancelled() => None,
        () = sleep_until_opt(write_deadline), if write_deadline.is_some() => None,
    };
    let Some(newline_res) = newline_step else {
        return StagedWriteOutcome::NewlineWriteStalled;
    };
    match newline_res {
        Ok(1) => {}
        _ => return StagedWriteOutcome::NotVisible,
    }

    // Stage 3: Complete NDJSON line (body + `\n`) has been written by the OS pipe write and is
    // visible to the host (`REQ-059 R2`, `REQ-065 R1`, `REQ-068 R1`). Poll `flush()` FIRST so a
    // ready flush succeeds cleanly; any subsequent interruption still reports
    // `VisibleButFlushFailed` and NEVER rolls back or skips finalization!
    let flush_res = tokio::select! {
        biased;
        res = writer.flush() => res,
        () = force_stop.cancelled() => Err(std::io::Error::new(
            std::io::ErrorKind::Interrupted,
            "stdout flush interrupted after complete line became visible",
        )),
    };
    match flush_res {
        Ok(()) => StagedWriteOutcome::Flushed,
        Err(_) => StagedWriteOutcome::VisibleButFlushFailed,
    }
}

async fn read_bounded_line<R: AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
    max_bytes: usize,
) -> std::io::Result<ReadLineOutcome> {
    let mut buf = Vec::new();
    let mut exceeded = false;

    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if buf.is_empty() && !exceeded {
                return Ok(ReadLineOutcome::Eof);
            }
            break;
        }

        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            let chunk = &available[..pos];
            if !exceeded {
                if buf.len().saturating_add(chunk.len()) > max_bytes {
                    exceeded = true;
                    buf.clear();
                } else {
                    buf.extend_from_slice(chunk);
                }
            }
            reader.consume(pos + 1);
            break;
        }

        let len = available.len();
        if !exceeded {
            if buf.len().saturating_add(len) > max_bytes {
                exceeded = true;
                buf.clear();
            } else {
                buf.extend_from_slice(available);
            }
        }
        reader.consume(len);
    }

    if exceeded {
        return Ok(ReadLineOutcome::LineTooLong);
    }
    if buf.ends_with(b"\r") {
        buf.pop();
    }
    let text = String::from_utf8(buf).map_err(|err| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("Invalid UTF-8 on MCP stdio stream: {err}"),
        )
    })?;
    Ok(ReadLineOutcome::Line(text))
}

/// Strictly parses a single NDJSON JSON-RPC 2.0 line according to MCP `2025-03-26`, accepting
/// either a single request/notification object or a non-empty JSON-RPC batch array (`REQ-013 R1`,
/// `REQ-056 R1`).
pub fn parse_jsonrpc_message(raw: &str) -> Result<ParsedJsonRpcMessage, JsonRpcResponse> {
    let raw_val: Value = serde_json::from_str(raw)
        .map_err(|_| JsonRpcResponse::err(None, JSONRPC_ERR_PARSE, "Parse error", None))?;

    match raw_val {
        Value::Object(_) => parse_jsonrpc_value(raw_val).map(ParsedJsonRpcMessage::Single),
        Value::Array(items) => {
            if items.is_empty() {
                return Err(JsonRpcResponse::err(
                    None,
                    JSONRPC_ERR_INVALID_REQUEST,
                    "Invalid Request: empty JSON-RPC batch is not permitted.",
                    None,
                ));
            }
            if items.len() > MAX_JSONRPC_BATCH_SIZE {
                return Err(JsonRpcResponse::err(
                    None,
                    JSONRPC_ERR_INVALID_REQUEST,
                    format!(
                        "Invalid Request: JSON-RPC batch exceeded maximum size of {MAX_JSONRPC_BATCH_SIZE} items."
                    ),
                    None,
                ));
            }
            let parsed = items.into_iter().map(parse_jsonrpc_value).collect();
            Ok(ParsedJsonRpcMessage::Batch(parsed))
        }
        _ => Err(JsonRpcResponse::err(
            None,
            JSONRPC_ERR_INVALID_REQUEST,
            "Invalid Request: expected JSON object or non-empty batch array.",
            None,
        )),
    }
}

/// Strictly parses a single NDJSON JSON-RPC 2.0 object message according to MCP `2025-03-26`
/// (`REQ-013 R1`).
pub fn parse_jsonrpc_line(raw: &str) -> Result<JsonRpcRequest, JsonRpcResponse> {
    let raw_val: Value = serde_json::from_str(raw)
        .map_err(|_| JsonRpcResponse::err(None, JSONRPC_ERR_PARSE, "Parse error", None))?;
    parse_jsonrpc_value(raw_val)
}

fn parse_jsonrpc_value(raw_val: Value) -> Result<JsonRpcRequest, JsonRpcResponse> {
    let Some(obj) = raw_val.as_object() else {
        return Err(JsonRpcResponse::err(
            None,
            JSONRPC_ERR_INVALID_REQUEST,
            "Invalid Request: expected JSON object.",
            None,
        ));
    };

    // Distinguish omitted `id` (notification) from explicit `"id": null` (invalid request).
    let extracted_id = match obj.get("id") {
        None => None,
        Some(Value::Null) => {
            return Err(JsonRpcResponse::err(
                None,
                JSONRPC_ERR_INVALID_REQUEST,
                "Invalid Request: explicit null 'id' is forbidden in MCP requests.",
                None,
            ));
        }
        Some(Value::String(s)) => Some(JsonRpcId::String(s.clone())),
        Some(Value::Number(n)) => match n.as_i64() {
            Some(i) => Some(JsonRpcId::Number(i)),
            None => {
                return Err(JsonRpcResponse::err(
                    None,
                    JSONRPC_ERR_INVALID_REQUEST,
                    "Invalid Request: numeric 'id' must be a 64-bit integer.",
                    None,
                ));
            }
        },
        Some(_) => {
            return Err(JsonRpcResponse::err(
                None,
                JSONRPC_ERR_INVALID_REQUEST,
                "Invalid Request: 'id' must be a string or integer.",
                None,
            ));
        }
    };

    if obj.get("jsonrpc").and_then(Value::as_str) != Some(JSONRPC_VERSION) {
        return Err(JsonRpcResponse::err(
            extracted_id,
            JSONRPC_ERR_INVALID_REQUEST,
            "Invalid Request: 'jsonrpc' must be \"2.0\".",
            None,
        ));
    }

    let method_ok = obj
        .get("method")
        .and_then(Value::as_str)
        .is_some_and(|m| !m.is_empty());
    if !method_ok {
        return Err(JsonRpcResponse::err(
            extracted_id,
            JSONRPC_ERR_INVALID_REQUEST,
            "Invalid Request: 'method' must be a non-empty string.",
            None,
        ));
    }

    if let Some(params) = obj.get("params") {
        if !(params.is_object() || params.is_array() || params.is_null()) {
            return Err(JsonRpcResponse::err(
                extracted_id,
                JSONRPC_ERR_INVALID_REQUEST,
                "Invalid Request: 'params' must be an object or array.",
                None,
            ));
        }
    }

    serde_json::from_value::<JsonRpcRequest>(raw_val).map_err(|err| {
        JsonRpcResponse::err(
            extracted_id,
            JSONRPC_ERR_INVALID_REQUEST,
            format!("Invalid Request: {err}"),
            None,
        )
    })
}

fn register_in_flight(
    in_flight: &Arc<Mutex<HashMap<JsonRpcId, CancellationToken>>>,
    id: JsonRpcId,
    token: CancellationToken,
) {
    if let Ok(mut map) = in_flight.lock() {
        map.insert(id, token);
    }
}

fn unregister_in_flight(
    in_flight: &Arc<Mutex<HashMap<JsonRpcId, CancellationToken>>>,
    id: &JsonRpcId,
) {
    let mut map = in_flight
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    map.remove(id);
}

fn handle_notification(
    req: &JsonRpcRequest,
    in_flight: &Arc<Mutex<HashMap<JsonRpcId, CancellationToken>>>,
) {
    if req.method == "notifications/cancelled" {
        if let Some(target_id) = req
            .params
            .as_ref()
            .and_then(|p| p.get("requestId"))
            .and_then(|v| serde_json::from_value::<JsonRpcId>(v.clone()).ok())
        {
            if let Ok(map) = in_flight.lock() {
                if let Some(token) = map.get(&target_id) {
                    token.cancel();
                }
            }
        }
    }
}

fn dispatch_control_request(req: JsonRpcRequest, registry: &McpToolRegistry) -> JsonRpcResponse {
    match req.method.as_str() {
        "initialize" => JsonRpcResponse::ok(
            req.id,
            json!({
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "serverInfo": {
                    "name": "dot-nexus",
                    "version": env!("CARGO_PKG_VERSION"),
                },
                "capabilities": {
                    "tools": {}
                }
            }),
        ),
        "ping" => JsonRpcResponse::ok(req.id, json!({})),
        "tools/list" => JsonRpcResponse::ok(
            req.id,
            json!({
                "tools": registry.list()
            }),
        ),
        _ => JsonRpcResponse::err(
            req.id,
            JSONRPC_ERR_METHOD_NOT_FOUND,
            ErrorCode::ErrFeatureNotEnabled.as_str(),
            Some(json!({ "method": req.method })),
        ),
    }
}

fn overloaded_response(id: Option<JsonRpcId>, max_calls: usize) -> JsonRpcResponse {
    JsonRpcResponse::err(
        id,
        JSONRPC_ERR_SERVER_OVERLOADED,
        format!(
            "Server overloaded: maximum concurrent tool calls ({max_calls}) reached; retry or cancel an in-flight call."
        ),
        Some(json!({ "max_concurrent_tool_calls": max_calls })),
    )
}

async fn handle_tools_call(
    req: JsonRpcRequest,
    ctx: &ToolDispatchContext,
    req_cancel: &CancellationToken,
) -> (JsonRpcResponse, Option<PendingLockAcquisition>) {
    let Some(params_obj) = req.params.as_ref().and_then(Value::as_object) else {
        return (
            JsonRpcResponse::err(
                req.id,
                JSONRPC_ERR_INVALID_PARAMS,
                "Invalid params: 'tools/call' requires a parameter object.",
                Some(json!({ "error_code": ErrorCode::ErrValidation.as_str() })),
            ),
            None,
        );
    };

    let Some(tool_name) = params_obj
        .get("name")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    else {
        return (
            JsonRpcResponse::err(
                req.id,
                JSONRPC_ERR_INVALID_PARAMS,
                "Invalid params: 'name' must be a non-empty string.",
                Some(json!({ "error_code": ErrorCode::ErrValidation.as_str() })),
            ),
            None,
        );
    };

    // Enforce authoritative catalog allowlist (`BR-007`) and milestone gate (`R10`) BEFORE
    // checking arguments or contacting the hub.
    if !ctx.registry.is_tool_enabled(tool_name) {
        let error_code = if lookup_approved_mcp_tool(tool_name).is_some() {
            ErrorCode::ErrFeatureNotEnabled
        } else {
            ErrorCode::ErrHumanPrivilegeRequired
        };
        return (
            JsonRpcResponse::err(
                req.id,
                JSONRPC_ERR_METHOD_NOT_FOUND,
                ErrorCode::ErrFeatureNotEnabled.as_str(),
                Some(json!({
                    "tool": tool_name,
                    "error_code": error_code.as_str(),
                })),
            ),
            None,
        );
    }

    let raw_args = match params_obj.get("arguments") {
        None | Some(Value::Null) => json!({}),
        Some(val) if val.is_object() => val.clone(),
        Some(_) => {
            return (
                JsonRpcResponse::err(
                    req.id,
                    JSONRPC_ERR_INVALID_PARAMS,
                    "Invalid params: 'arguments' must be a JSON object.",
                    Some(json!({ "error_code": ErrorCode::ErrValidation.as_str() })),
                ),
                None,
            );
        }
    };

    let validated = match parse_and_validate_tool_call(tool_name, raw_args) {
        Ok(call) => call,
        Err(ToolExecError::InvalidParams(msg)) => {
            return (
                JsonRpcResponse::err(
                    req.id,
                    JSONRPC_ERR_INVALID_PARAMS,
                    msg,
                    Some(json!({ "error_code": ErrorCode::ErrValidation.as_str() })),
                ),
                None,
            );
        }
        Err(ToolExecError::HubError(err)) => {
            return (
                JsonRpcResponse::ok(req.id, format_tool_error_result(&err)),
                None,
            );
        }
    };

    let conn_token = match ctx
        .session
        .wait_for_conn_token(ctx.ready_timeout, req_cancel)
        .await
    {
        Ok(tok) => tok,
        Err(err) => {
            return (
                JsonRpcResponse::ok(req.id, format_tool_error_result(&err)),
                None,
            );
        }
    };

    match execute_validated_tool_call(
        validated,
        &ctx.rest,
        &conn_token,
        &ctx.ledger,
        &ctx.finalizers,
        req_cancel,
        &ctx.server_shutdown,
    )
    .await
    {
        Ok((payload, pending_lock)) => (
            JsonRpcResponse::ok(req.id, format_tool_success_result(payload)),
            pending_lock,
        ),
        Err(ToolExecError::InvalidParams(msg)) => (
            JsonRpcResponse::err(
                req.id,
                JSONRPC_ERR_INVALID_PARAMS,
                msg,
                Some(json!({ "error_code": ErrorCode::ErrValidation.as_str() })),
            ),
            None,
        ),
        Err(ToolExecError::HubError(err)) => (
            JsonRpcResponse::ok(req.id, format_tool_error_result(&err)),
            None,
        ),
    }
}

fn format_tool_success_result(payload: Value) -> Value {
    let text = serde_json::to_string(&payload).unwrap_or_else(|_| "{}".to_owned());
    json!({
        "content": [
            {
                "type": "text",
                "text": text,
            }
        ],
        "structuredContent": payload,
        "isError": false,
    })
}

fn format_tool_error_result(err: &DomainError) -> Value {
    let payload = json!({
        "error": {
            "code": err.code.as_str(),
            "message": err.message,
            "details": err.details,
        }
    });
    let text = serde_json::to_string(&payload)
        .unwrap_or_else(|_| format!("{{\"error\":{{\"code\":\"{}\"}}}}", err.code.as_str()));
    json!({
        "content": [
            {
                "type": "text",
                "text": text,
            }
        ],
        "structuredContent": payload,
        "isError": true,
    })
}

/// Non-blocking enqueue for immediate control/error responses on the stdin loop (`REQ-057 R2`,
/// `REQ-058 R2`).
///
/// Never stalls the stdin loop and never silently drops a response while keeping the session open:
/// if the stdout queue is full or closed, force-stops the writer (preventing trailing drains) and
/// triggers `shutdown`.
fn try_send_control_response(
    tx: &mpsc::Sender<OutMessage>,
    resp: &JsonRpcResponse,
    writer_force_stop: &CancellationToken,
    shutdown: &CancellationToken,
) -> bool {
    let Ok(encoded) = serde_json::to_string(resp) else {
        writer_force_stop.cancel();
        shutdown.cancel();
        return false;
    };
    match tx.try_send(OutMessage::control(encoded)) {
        Ok(()) => true,
        Err(mpsc::error::TrySendError::Full(_) | mpsc::error::TrySendError::Closed(_)) => {
            tracing::warn!(
                "MCP stdout queue full or closed while emitting control response; terminating session"
            );
            writer_force_stop.cancel();
            shutdown.cancel();
            false
        }
    }
}

async fn wait_any_cancelled(tokens: &[CancellationToken]) {
    if tokens.is_empty() {
        std::future::pending::<()>().await;
    }
    if tokens.iter().any(CancellationToken::is_cancelled) {
        return;
    }
    let futs: Vec<_> = tokens.iter().map(|t| Box::pin(t.cancelled())).collect();
    let _ = futures_util::future::select_all(futs).await;
}

fn map_finish_to_decision(
    finish: FrameFinish,
    cancel_tokens: &[CancellationToken],
    shutdown: &CancellationToken,
) -> DeliveryDecision {
    match finish {
        FrameFinish::Written => DeliveryDecision::Written,
        FrameFinish::VisibleFlushFailed => DeliveryDecision::VisibleFlushFailed,
        FrameFinish::AmbiguousNewlineStalled => DeliveryDecision::AmbiguousNewlineStalled,
        FrameFinish::ExpiredBeforeWrite => DeliveryDecision::ExpiredBeforeWrite,
        FrameFinish::NotVisible => {
            if !shutdown.is_cancelled() && cancel_tokens.iter().any(CancellationToken::is_cancelled)
            {
                DeliveryDecision::CancelledBeforeWrite
            } else {
                DeliveryDecision::Aborted
            }
        }
    }
}

/// Enqueues a response frame with a shared [`FrameDeliverySlot`] so the pure-stdout `writer_task`
/// and the caller always reach the exact same single decision (`REQ-058 R2`, `REQ-059 R2`,
/// `REQ-060 R3`, `REQ-063 R2`, `REQ-064 R2/R3`).
///
/// A single `delivery_deadline` (bounded further by `min_lock_deadline`) governs the entire span
/// from queue insertion through terminating `\n` publication.
#[allow(clippy::too_many_arguments)]
async fn deliver_frame_authoritative(
    tx: &mpsc::Sender<OutMessage>,
    encoded: String,
    in_flight_entries: Vec<(JsonRpcId, CancellationToken)>,
    acquired_locks: Vec<(String, u64)>,
    min_lock_deadline: Option<tokio::time::Instant>,
    cancel_tokens: &[CancellationToken],
    writer_force_stop: &CancellationToken,
    shutdown: &CancellationToken,
) -> DeliveryDecision {
    let now = tokio::time::Instant::now();
    if min_lock_deadline
        .is_some_and(|dl| dl.saturating_duration_since(now) <= PUBLISH_MIN_REMAINING_TTL)
    {
        return DeliveryDecision::ExpiredBeforeWrite;
    }

    let delivery_deadline = now + STDOUT_DELIVER_TIMEOUT;
    let enqueue_lock_deadline =
        min_lock_deadline.map(|dl| dl.checked_sub(PUBLISH_MIN_REMAINING_TTL).unwrap_or(now));
    let lock_write_deadline = min_lock_deadline.map(|dl| {
        dl.checked_sub(PUBLISH_WRITE_CUTOFF_BEFORE_EXPIRY)
            .unwrap_or(now)
    });
    let wait_deadline = match lock_write_deadline {
        Some(dl) => delivery_deadline.min(dl),
        None => delivery_deadline,
    };

    let (slot, mut done_rx) = FrameDeliverySlot::new();
    let msg = OutMessage {
        line: encoded,
        slot: Some(Arc::clone(&slot)),
        in_flight_entries,
        acquired_locks,
        min_lock_deadline,
    };

    let enqueued = match tx.try_send(msg) {
        Ok(()) => true,
        Err(mpsc::error::TrySendError::Closed(_)) => false,
        Err(mpsc::error::TrySendError::Full(msg)) => {
            let send_fut = tx.send(msg);
            let lock_enqueue_tighter =
                enqueue_lock_deadline.is_some_and(|dl| dl < delivery_deadline);
            tokio::select! {
                biased;
                () = shutdown.cancelled() => return DeliveryDecision::Aborted,
                () = wait_any_cancelled(cancel_tokens) => {
                    return if shutdown.is_cancelled() {
                        DeliveryDecision::Aborted
                    } else {
                        DeliveryDecision::CancelledBeforeWrite
                    };
                }
                () = sleep_until_opt(enqueue_lock_deadline), if lock_enqueue_tighter => {
                    return DeliveryDecision::ExpiredBeforeWrite;
                }
                () = tokio::time::sleep_until(delivery_deadline) => false,
                res = send_fut => res.is_ok(),
            }
        }
    };

    if !enqueued {
        tracing::warn!(
            "MCP stdout queue failed to accept response within timeout; terminating session"
        );
        writer_force_stop.cancel();
        shutdown.cancel();
        return DeliveryDecision::Aborted;
    }

    tokio::select! {
        biased;
        res = &mut done_rx => {
            match res {
                Ok(finish) => map_finish_to_decision(finish, cancel_tokens, shutdown),
                Err(_) => DeliveryDecision::Aborted,
            }
        }
        () = shutdown.cancelled() => {
            match slot.try_abort_if_queued() {
                (FrameState::Finished, Some(finish)) => {
                    if !matches!(finish, FrameFinish::Written | FrameFinish::NotVisible) {
                        writer_force_stop.cancel();
                    }
                    map_finish_to_decision(finish, cancel_tokens, shutdown)
                }
                _ => {
                    // Writer already claimed this frame and may have completed writing `\n` to OS
                    // stdout right before stdin EOF arrived (`REQ-068 R1`): wait up to
                    // `wait_deadline` (bounded by both `STDOUT_DELIVER_TIMEOUT` and
                    // `lock_write_deadline`, i.e., 200ms before hub expiry) BEFORE cancelling
                    // `writer_force_stop` so a completed `\n` write is always observed as
                    // `Written` and finalized while truly stalled newlines still abort before expiry.
                    match tokio::time::timeout_at(wait_deadline, &mut done_rx).await {
                        Ok(Ok(finish)) => map_finish_to_decision(finish, cancel_tokens, shutdown),
                        Ok(Err(_)) => DeliveryDecision::Aborted,
                        Err(_) => {
                            writer_force_stop.cancel();
                            match tokio::time::timeout(Duration::from_millis(200), &mut done_rx).await {
                                Ok(Ok(finish)) => map_finish_to_decision(finish, cancel_tokens, shutdown),
                                _ => DeliveryDecision::Aborted,
                            }
                        }
                    }
                }
            }
        }
        () = wait_any_cancelled(cancel_tokens) => {
            match slot.try_abort_if_queued() {
                (FrameState::Finished, Some(finish)) => {
                    map_finish_to_decision(finish, cancel_tokens, shutdown)
                }
                _ => {
                    // Writer already began writing this frame; wait for its single authoritative
                    // decision within the same bounded `wait_deadline` (`REQ-064 R3`).
                    match tokio::time::timeout_at(wait_deadline, &mut done_rx).await {
                        Ok(Ok(finish)) => map_finish_to_decision(finish, cancel_tokens, shutdown),
                        Ok(Err(_)) => DeliveryDecision::Aborted,
                        Err(_) => {
                            writer_force_stop.cancel();
                            shutdown.cancel();
                            match tokio::time::timeout(Duration::from_millis(200), &mut done_rx).await {
                                Ok(Ok(finish)) => map_finish_to_decision(finish, cancel_tokens, shutdown),
                                _ => DeliveryDecision::Aborted,
                            }
                        }
                    }
                }
            }
        }
        () = tokio::time::sleep_until(wait_deadline) => {
            match slot.try_abort_if_queued() {
                (FrameState::Finished, Some(finish)) => {
                    if !matches!(finish, FrameFinish::Written) {
                        writer_force_stop.cancel();
                        shutdown.cancel();
                    }
                    map_finish_to_decision(finish, cancel_tokens, shutdown)
                }
                _ => {
                    tracing::warn!(
                        "MCP stdout writer failed to flush response within deadline; terminating session"
                    );
                    writer_force_stop.cancel();
                    shutdown.cancel();
                    match tokio::time::timeout(Duration::from_millis(200), &mut done_rx).await {
                        Ok(Ok(finish)) => map_finish_to_decision(finish, cancel_tokens, shutdown),
                        _ => DeliveryDecision::Aborted,
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use super::*;

    struct PartialThenStallWriter {
        buf: Vec<u8>,
        max_first_chunk: usize,
        stalled: bool,
    }

    impl AsyncWrite for PartialThenStallWriter {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            src: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            if !self.stalled {
                let n = src.len().min(self.max_first_chunk);
                self.buf.extend_from_slice(&src[..n]);
                self.stalled = true;
                return Poll::Ready(Ok(n));
            }
            Poll::Pending
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn staged_write_aborts_before_newline_when_lock_deadline_expires_mid_frame() {
        let mut writer = PartialThenStallWriter {
            buf: Vec::new(),
            max_first_chunk: 8,
            stalled: false,
        };
        let force_stop = CancellationToken::new();
        let deadline = tokio::time::Instant::now() + Duration::from_millis(60);
        let outcome = write_ndjson_line_staged(
            &mut writer,
            r#"{"jsonrpc":"2.0","id":1,"result":{"status":"acquired"}}"#,
            Some(deadline),
            &force_stop,
        )
        .await;
        assert!(matches!(outcome, StagedWriteOutcome::NotVisible));
        assert_eq!(writer.buf.len(), 8);
        assert!(
            !writer.buf.contains(&b'\n'),
            "terminating newline MUST never be written after lock_deadline expires"
        );
    }

    struct SimultaneousNewlineAndCancelWriter {
        buf: Vec<u8>,
        entered_newline: Option<oneshot::Sender<()>>,
        ready_rx: Option<oneshot::Receiver<()>>,
    }

    impl AsyncWrite for SimultaneousNewlineAndCancelWriter {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            src: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            use std::future::Future;

            if src == b"\n" {
                if let Some(tx) = self.entered_newline.take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = self.ready_rx.as_mut() {
                    match Pin::new(rx).poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(_) => {
                            self.ready_rx = None;
                        }
                    }
                }
                self.buf.extend_from_slice(src);
                return Poll::Ready(Ok(1));
            }
            self.buf.extend_from_slice(src);
            Poll::Ready(Ok(src.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn req068_r1_staged_write_prefers_ready_newline_completion_over_force_stop() {
        let force_stop = CancellationToken::new();
        let (entered_tx, entered_rx) = oneshot::channel();
        let (ready_tx, ready_rx) = oneshot::channel();
        let mut writer = SimultaneousNewlineAndCancelWriter {
            buf: Vec::new(),
            entered_newline: Some(entered_tx),
            ready_rx: Some(ready_rx),
        };
        let force_stop_c = force_stop.clone();
        let driver = tokio::spawn(async move {
            let _ = entered_rx.await;
            // Make BOTH newline write completion AND `force_stop` cancellation ready BEFORE the
            // writer task is polled again (`REQ-068 R1`).
            let _ = ready_tx.send(());
            force_stop_c.cancel();
        });
        let outcome = write_ndjson_line_staged(
            &mut writer,
            r#"{"jsonrpc":"2.0","id":1,"result":{"status":"acquired"}}"#,
            Some(tokio::time::Instant::now() + Duration::from_secs(5)),
            &force_stop,
        )
        .await;
        let _ = driver.await;
        assert!(
            matches!(
                outcome,
                StagedWriteOutcome::Flushed | StagedWriteOutcome::VisibleButFlushFailed
            ),
            "ready newline completion MUST win over simultaneous force_stop cancellation rather than returning NewlineWriteStalled"
        );
        assert!(writer.buf.ends_with(b"\n"));
    }
}
