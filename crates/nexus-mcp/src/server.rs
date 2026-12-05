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
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::McpToolRegistry;
use crate::client::HubRestClient;
use crate::session::{
    DEFAULT_HEARTBEAT_INTERVAL, DEFAULT_SESSION_READY_TIMEOUT, DEFAULT_WS_PING_INTERVAL,
    DEFAULT_WS_PONG_TIMEOUT, McpSessionConfig, McpSessionHandle, McpSessionState,
};
use crate::tools::{
    LockCoordinationState, ToolExecError, build_v0_1_base_registry, execute_validated_tool_call,
    parse_and_validate_tool_call,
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
/// Maximum time the stdin/worker tasks wait to enqueue a stdout line when stdout is stalled.
const STDOUT_ENQUEUE_TIMEOUT: Duration = Duration::from_millis(250);
/// Maximum time shutdown waits for the stdout writer to drain already-queued lines (`REQ-056 R4`).
const STDOUT_SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_millis(250);
/// Maximum time shutdown waits for cancelled in-flight tasks to unwind.
const IN_FLIGHT_SHUTDOWN_TIMEOUT: Duration = Duration::from_millis(500);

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
    pub async fn run_stdio(&self, shutdown: CancellationToken) -> Result<(), DomainError> {
        self.serve_io(tokio::io::stdin(), tokio::io::stdout(), shutdown, None)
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
            internal_shutdown.clone(),
        )?);

        if let Some(obs_tx) = session_observer {
            let _ = obs_tx.send(session.subscribe());
        }

        let (out_tx, mut out_rx) = mpsc::channel::<String>(STDOUT_QUEUE_CAPACITY);
        let writer_force_stop = CancellationToken::new();
        let writer_stop_clone = writer_force_stop.clone();
        let writer_shutdown = internal_shutdown.clone();
        let writer_task = tokio::spawn(async move {
            while let Some(line) = out_rx.recv().await {
                let write_res = tokio::select! {
                    biased;
                    () = writer_stop_clone.cancelled() => break,
                    res = write_ndjson_line(&mut writer, &line) => res,
                };
                if write_res.is_err() {
                    writer_shutdown.cancel();
                    break;
                }
            }
            let _ = tokio::select! {
                biased;
                () = writer_stop_clone.cancelled() => Ok(()),
                res = writer.flush() => res,
            };
        });

        let in_flight: Arc<Mutex<HashMap<JsonRpcId, CancellationToken>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let locks = Arc::new(LockCoordinationState::default());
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
                    send_response_bounded(&out_tx, &resp, &internal_shutdown).await;
                }
                Ok(ReadLineOutcome::Line(raw_line)) => {
                    let trimmed = raw_line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }

                    match parse_jsonrpc_message(trimmed) {
                        Err(err_resp) => {
                            send_response_bounded(&out_tx, &err_resp, &internal_shutdown).await;
                        }
                        Ok(ParsedJsonRpcMessage::Single(req)) => {
                            if req.is_notification() {
                                handle_notification(&req, &in_flight);
                                continue;
                            }

                            // Control/metadata methods (`initialize`, `ping`, `tools/list`, unknown
                            // methods) NEVER consume tool execution permits and NEVER block stdin
                            // (`REQ-056 R3`).
                            if req.method != "tools/call" {
                                let resp = dispatch_control_request(req, &self.registry);
                                send_response_bounded(&out_tx, &resp, &internal_shutdown).await;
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
                                    send_response_bounded(&out_tx, &resp, &internal_shutdown).await;
                                    continue;
                                }
                            };

                            let req_cancel = internal_shutdown.child_token();
                            register_in_flight(&in_flight, req_id.clone(), req_cancel.clone());

                            let ctx = ToolDispatchContext {
                                registry: Arc::clone(&self.registry),
                                rest: Arc::clone(&self.rest),
                                session: Arc::clone(&session),
                                worker_id: self.config.worker_id.clone(),
                                locks: Arc::clone(&locks),
                                ready_timeout: self.config.session_ready_timeout,
                                server_shutdown: internal_shutdown.clone(),
                            };
                            let out_tx_clone = out_tx.clone();
                            let in_flight_clone = Arc::clone(&in_flight);

                            request_tasks.spawn(async move {
                                let _permit = permit;
                                let resp = handle_tools_call(req, &ctx, &req_cancel).await;
                                unregister_in_flight(&in_flight_clone, &req_id);
                                if !req_cancel.is_cancelled() {
                                    send_response_bounded(
                                        &out_tx_clone,
                                        &resp,
                                        &ctx.server_shutdown,
                                    )
                                    .await;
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
                                worker_id: self.config.worker_id.clone(),
                                locks: Arc::clone(&locks),
                                ready_timeout: self.config.session_ready_timeout,
                                server_shutdown: internal_shutdown.clone(),
                            });
                            let out_tx_clone = out_tx.clone();
                            let in_flight_clone = Arc::clone(&in_flight);

                            request_tasks.spawn(async move {
                                let mut sub_tasks: JoinSet<(usize, Option<JsonRpcResponse>)> =
                                    JoinSet::new();
                                let mut ordered: Vec<Option<JsonRpcResponse>> =
                                    vec![None; batch_plan.len()];

                                for (idx, step) in batch_plan.into_iter().enumerate() {
                                    match step {
                                        BatchItemPlan::ImmediateResponse(resp) => {
                                            ordered[idx] = Some(resp);
                                        }
                                        BatchItemPlan::ToolCall {
                                            req,
                                            req_id,
                                            req_cancel,
                                            permit,
                                        } => {
                                            let ctx_i = Arc::clone(&ctx);
                                            let in_flight_i = Arc::clone(&in_flight_clone);
                                            sub_tasks.spawn(async move {
                                                let _permit = permit;
                                                let resp =
                                                    handle_tools_call(req, &ctx_i, &req_cancel)
                                                        .await;
                                                unregister_in_flight(&in_flight_i, &req_id);
                                                if req_cancel.is_cancelled() {
                                                    (idx, None)
                                                } else {
                                                    (idx, Some(resp))
                                                }
                                            });
                                        }
                                    }
                                }

                                while let Some(joined) = sub_tasks.join_next().await {
                                    if let Ok((idx, maybe_resp)) = joined {
                                        ordered[idx] = maybe_resp;
                                    }
                                }

                                let responses: Vec<JsonRpcResponse> =
                                    ordered.into_iter().flatten().collect();
                                if !responses.is_empty() && !ctx.server_shutdown.is_cancelled() {
                                    if let Ok(encoded) = serde_json::to_string(&responses) {
                                        send_raw_bounded(
                                            &out_tx_clone,
                                            encoded,
                                            &ctx.server_shutdown,
                                        )
                                        .await;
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

        // Shutdown sequence (`REQ-056 R4`):
        // 1. Cancel all in-flight tool calls and the background WS session immediately.
        internal_shutdown.cancel();

        // 2. Reap in-flight tasks briefly so `Arc::try_unwrap(session)` succeeds and we can await
        //    WS close BEFORE draining stdout — ensuring hub orphan `lock_waiters` cleanup NEVER
        //    depends on a blocked/unread stdout pipe!
        let _ = tokio::time::timeout(IN_FLIGHT_SHUTDOWN_TIMEOUT, async {
            while request_tasks.join_next().await.is_some() {}
        })
        .await;
        request_tasks.abort_all();
        while request_tasks.join_next().await.is_some() {}

        if let Ok(owned_session) = Arc::try_unwrap(session) {
            owned_session.close().await;
        }

        // 3. Give the stdout writer a short bounded drain window, then force-stop and abort it if
        //    the MCP host stopped reading stdout (`REQ-056 R4`).
        drop(out_tx);
        let mut writer_task = writer_task;
        if tokio::time::timeout(STDOUT_SHUTDOWN_DRAIN_TIMEOUT, &mut writer_task)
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
    worker_id: String,
    locks: Arc<LockCoordinationState>,
    ready_timeout: Duration,
    server_shutdown: CancellationToken,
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

async fn write_ndjson_line<W: AsyncWrite + Unpin>(
    writer: &mut W,
    line: &str,
) -> std::io::Result<()> {
    writer.write_all(line.as_bytes()).await?;
    writer.write_all(b"\n").await?;
    writer.flush().await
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
    if let Ok(mut map) = in_flight.lock() {
        map.remove(id);
    }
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
) -> JsonRpcResponse {
    let Some(params_obj) = req.params.as_ref().and_then(Value::as_object) else {
        return JsonRpcResponse::err(
            req.id,
            JSONRPC_ERR_INVALID_PARAMS,
            "Invalid params: 'tools/call' requires a parameter object.",
            Some(json!({ "error_code": ErrorCode::ErrValidation.as_str() })),
        );
    };

    let Some(tool_name) = params_obj
        .get("name")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    else {
        return JsonRpcResponse::err(
            req.id,
            JSONRPC_ERR_INVALID_PARAMS,
            "Invalid params: 'name' must be a non-empty string.",
            Some(json!({ "error_code": ErrorCode::ErrValidation.as_str() })),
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
        return JsonRpcResponse::err(
            req.id,
            JSONRPC_ERR_METHOD_NOT_FOUND,
            ErrorCode::ErrFeatureNotEnabled.as_str(),
            Some(json!({
                "tool": tool_name,
                "error_code": error_code.as_str(),
            })),
        );
    }

    let raw_args = match params_obj.get("arguments") {
        None | Some(Value::Null) => json!({}),
        Some(val) if val.is_object() => val.clone(),
        Some(_) => {
            return JsonRpcResponse::err(
                req.id,
                JSONRPC_ERR_INVALID_PARAMS,
                "Invalid params: 'arguments' must be a JSON object.",
                Some(json!({ "error_code": ErrorCode::ErrValidation.as_str() })),
            );
        }
    };

    let validated = match parse_and_validate_tool_call(tool_name, raw_args) {
        Ok(call) => call,
        Err(ToolExecError::InvalidParams(msg)) => {
            return JsonRpcResponse::err(
                req.id,
                JSONRPC_ERR_INVALID_PARAMS,
                msg,
                Some(json!({ "error_code": ErrorCode::ErrValidation.as_str() })),
            );
        }
        Err(ToolExecError::HubError(err)) => {
            return JsonRpcResponse::ok(req.id, format_tool_error_result(&err));
        }
    };

    let conn_token = match ctx
        .session
        .wait_for_conn_token(ctx.ready_timeout, req_cancel)
        .await
    {
        Ok(tok) => tok,
        Err(err) => {
            return JsonRpcResponse::ok(req.id, format_tool_error_result(&err));
        }
    };

    match execute_validated_tool_call(
        validated,
        &ctx.rest,
        &conn_token,
        &ctx.worker_id,
        &ctx.locks,
        req_cancel,
        &ctx.server_shutdown,
    )
    .await
    {
        Ok(payload) => JsonRpcResponse::ok(req.id, format_tool_success_result(payload)),
        Err(ToolExecError::InvalidParams(msg)) => JsonRpcResponse::err(
            req.id,
            JSONRPC_ERR_INVALID_PARAMS,
            msg,
            Some(json!({ "error_code": ErrorCode::ErrValidation.as_str() })),
        ),
        Err(ToolExecError::HubError(err)) => {
            JsonRpcResponse::ok(req.id, format_tool_error_result(&err))
        }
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

async fn send_response_bounded(
    tx: &mpsc::Sender<String>,
    resp: &JsonRpcResponse,
    shutdown: &CancellationToken,
) {
    if let Ok(encoded) = serde_json::to_string(resp) {
        send_raw_bounded(tx, encoded, shutdown).await;
    }
}

async fn send_raw_bounded(
    tx: &mpsc::Sender<String>,
    encoded: String,
    shutdown: &CancellationToken,
) {
    match tx.try_send(encoded) {
        Ok(()) => {}
        Err(mpsc::error::TrySendError::Closed(_)) => {}
        Err(mpsc::error::TrySendError::Full(payload)) => {
            let send_fut = tx.send(payload);
            let sent = tokio::select! {
                biased;
                () = shutdown.cancelled() => false,
                res = tokio::time::timeout(STDOUT_ENQUEUE_TIMEOUT, send_fut) => {
                    res.is_ok_and(|r| r.is_ok())
                }
            };
            if !sent {
                tracing::warn!(
                    "dropping MCP stdout response because stdout queue remained full past drain timeout"
                );
            }
        }
    }
}
