//! MCP `2025-03-26` JSON-RPC 2.0 over stdio server runtime (`interface_contract.md` §4,
//! `ADR-004`, `BR-007`, `REQ-013 R1`, `TASK-011`).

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
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::McpToolRegistry;
use crate::client::HubRestClient;
use crate::session::{
    DEFAULT_HEARTBEAT_INTERVAL, DEFAULT_SESSION_READY_TIMEOUT, DEFAULT_WS_PING_INTERVAL,
    DEFAULT_WS_PONG_TIMEOUT, McpSessionConfig, McpSessionHandle, McpSessionState,
};
use crate::tools::{
    ToolExecError, build_v0_1_base_registry, execute_validated_tool_call,
    parse_and_validate_tool_call,
};

/// Maximum accepted single NDJSON request line over stdio (`2 MiB`).
const MAX_STDIO_LINE_BYTES: usize = 2 * 1024 * 1024;
/// Maximum concurrent in-flight MCP requests per stdio bridge instance.
const MAX_CONCURRENT_REQUESTS: usize = 64;
/// Bounded queue capacity for serialized stdout JSON-RPC response lines.
const STDOUT_QUEUE_CAPACITY: usize = 256;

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
        let writer_shutdown = internal_shutdown.clone();
        let writer_task = tokio::spawn(async move {
            while let Some(line) = out_rx.recv().await {
                if writer.write_all(line.as_bytes()).await.is_err()
                    || writer.write_all(b"\n").await.is_err()
                    || writer.flush().await.is_err()
                {
                    writer_shutdown.cancel();
                    break;
                }
            }
            let _ = writer.flush().await;
        });

        let in_flight: Arc<Mutex<HashMap<JsonRpcId, CancellationToken>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let concurrency = Arc::new(Semaphore::new(MAX_CONCURRENT_REQUESTS));
        let mut request_tasks: JoinSet<()> = JoinSet::new();
        let mut buf_reader = BufReader::new(reader);

        loop {
            // Reap any already-completed request tasks without blocking stdin reads.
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
                    send_response(&out_tx, &resp).await;
                }
                Ok(ReadLineOutcome::Line(raw_line)) => {
                    let trimmed = raw_line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }

                    match parse_jsonrpc_line(trimmed) {
                        Err(err_resp) => {
                            send_response(&out_tx, &err_resp).await;
                        }
                        Ok(req) => {
                            if req.is_notification() {
                                handle_notification(&req, &in_flight);
                                continue;
                            }

                            let Some(req_id) = req.id.clone() else {
                                continue;
                            };

                            let Ok(permit) = Arc::clone(&concurrency).acquire_owned().await else {
                                break;
                            };

                            let req_cancel = internal_shutdown.child_token();
                            if let Ok(mut map) = in_flight.lock() {
                                map.insert(req_id.clone(), req_cancel.clone());
                            }

                            let registry = Arc::clone(&self.registry);
                            let rest = Arc::clone(&self.rest);
                            let session_ref = Arc::clone(&session);
                            let ready_timeout = self.config.session_ready_timeout;
                            let out_tx_clone = out_tx.clone();
                            let in_flight_clone = Arc::clone(&in_flight);

                            request_tasks.spawn(async move {
                                let _permit = permit;
                                let resp = dispatch_request(
                                    req,
                                    &registry,
                                    &rest,
                                    &session_ref,
                                    ready_timeout,
                                    &req_cancel,
                                )
                                .await;
                                if let Ok(mut map) = in_flight_clone.lock() {
                                    map.remove(&req_id);
                                }
                                if !req_cancel.is_cancelled() {
                                    send_response(&out_tx_clone, &resp).await;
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

        // Cancel all in-flight tool calls and the background WS session immediately on EOF/shutdown
        // so the hub detects disconnect and purges any orphaned FIFO lock waiters (`ADR-004`).
        internal_shutdown.cancel();

        // Wait briefly for in-flight request tasks to unwind cleanly.
        let _ = tokio::time::timeout(Duration::from_secs(2), async {
            while request_tasks.join_next().await.is_some() {}
        })
        .await;
        request_tasks.abort_all();

        // Drop stdout sender so writer flushes all already-enqueued responses and finishes.
        drop(out_tx);
        let _ = writer_task.await;

        // Ensure background WS task has sent Close and dropped the TCP socket before returning.
        if let Ok(owned_session) = Arc::try_unwrap(session) {
            owned_session.close().await;
        }

        Ok(())
    }
}

enum ReadLineOutcome {
    Eof,
    Line(String),
    LineTooLong,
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

/// Strictly parses a single NDJSON JSON-RPC 2.0 message according to MCP `2025-03-26` (`REQ-013 R1`).
///
/// - Syntax errors return `-32700` with `id: null`.
/// - Explicit `"id": null` is rejected with `-32600 Invalid Request` (never treated as a notification).
/// - Omitted `"id"` deserializes as a notification (`req.is_notification() == true`).
pub fn parse_jsonrpc_line(raw: &str) -> Result<JsonRpcRequest, JsonRpcResponse> {
    let raw_val: Value = serde_json::from_str(raw)
        .map_err(|_| JsonRpcResponse::err(None, JSONRPC_ERR_PARSE, "Parse error", None))?;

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

async fn dispatch_request(
    req: JsonRpcRequest,
    registry: &McpToolRegistry,
    rest: &HubRestClient,
    session: &McpSessionHandle,
    session_ready_timeout: Duration,
    cancel: &CancellationToken,
) -> JsonRpcResponse {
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
        "tools/call" => {
            handle_tools_call(req, registry, rest, session, session_ready_timeout, cancel).await
        }
        _ => JsonRpcResponse::err(
            req.id,
            JSONRPC_ERR_METHOD_NOT_FOUND,
            ErrorCode::ErrFeatureNotEnabled.as_str(),
            Some(json!({ "method": req.method })),
        ),
    }
}

async fn handle_tools_call(
    req: JsonRpcRequest,
    registry: &McpToolRegistry,
    rest: &HubRestClient,
    session: &McpSessionHandle,
    session_ready_timeout: Duration,
    cancel: &CancellationToken,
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
    if !registry.is_tool_enabled(tool_name) {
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

    let conn_token = match session
        .wait_for_conn_token(session_ready_timeout, cancel)
        .await
    {
        Ok(tok) => tok,
        Err(err) => {
            return JsonRpcResponse::ok(req.id, format_tool_error_result(&err));
        }
    };

    match execute_validated_tool_call(validated, rest, &conn_token, cancel).await {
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

async fn send_response(tx: &mpsc::Sender<String>, resp: &JsonRpcResponse) {
    if let Ok(encoded) = serde_json::to_string(resp) {
        let _ = tx.send(encoded).await;
    }
}
