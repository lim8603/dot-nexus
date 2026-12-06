//! Background `WS /ws/worker` (`mode: "mcp_only"`) session and heartbeat manager for
//! `dot-nexus mcp` (`ADR-002`, `ADR-004`, `interface_contract.md` §3.2 & §4, `TASK-011`).
//!
//! Responsibilities:
//! - Authenticates to `/ws/worker` using the optional long-lived worker token (`dnx_w_...`) over
//!   the validated TLS connector (`--tls-ca` / `--tls-pin`).
//! - Registers as `WorkerMode::McpOnly` and publishes the issued ephemeral connection token
//!   (`dnx_c_...`) for all MCP REST tool calls.
//! - Maintains WS Ping/Pong (`5s` ping, `15s` pong timeout) and `worker.heartbeat` (`30s`) while
//!   running, and closes the socket immediately on stdio EOF / shutdown so the hub purges any
//!   orphaned FIFO `lock_waiters` entries (`ADR-004`, `NFR-006`).
//! - Distinguishes fatal `Close 4001` / auth / conflict errors from transient disconnects and
//!   `Close 4002` backpressure reconnects.

use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use nexus_agent::tls::build_ws_tls_connector;
use nexus_protocol::ws::{
    WorkerClientFrame, WorkerHeartbeatPayload, WorkerRegisterPayload, WorkerRegisteredPayload,
    WorkerServerFrame,
};
use nexus_protocol::{
    AdapterKind, DomainError, ErrorCode, ResourceLockDto, SecretToken, WorkerMode, WorkerStatus,
    new_uuid_v7,
};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Error as WsError;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::{Connector, MaybeTlsStream, WebSocketStream};
use tokio_util::sync::CancellationToken;

/// Default WS Ping interval (`interface_contract.md` §3).
pub const DEFAULT_WS_PING_INTERVAL: Duration = Duration::from_secs(5);
/// Default WS Pong liveness timeout (`interface_contract.md` §3).
pub const DEFAULT_WS_PONG_TIMEOUT: Duration = Duration::from_secs(15);
/// Default `worker.heartbeat` frame interval.
pub const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);
/// Default maximum wait for initial/reconnect `dnx_c_` token during a tool call.
pub const DEFAULT_SESSION_READY_TIMEOUT: Duration = Duration::from_secs(10);

const WS_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const REGISTER_RESPONSE_TIMEOUT: Duration = Duration::from_secs(10);
const RECONNECT_INITIAL_BACKOFF: Duration = Duration::from_millis(200);
const RECONNECT_MAX_BACKOFF: Duration = Duration::from_secs(5);
const GRACEFUL_CLOSE_TIMEOUT: Duration = Duration::from_millis(250);
const WS_CLOSE_FATAL_AUTH_OR_CONFLICT: u16 = 4001;
const WS_CLOSE_TRANSIENT_BACKPRESSURE: u16 = 4002;

type WorkerWsStream = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

/// Live connection identity established via `WS /ws/worker` (`mode: "mcp_only"`).
#[derive(Debug, Clone)]
pub struct ActiveMcpSession {
    /// Server-assigned connection identifier.
    pub connection_id: String,
    /// Monotonic worker connection epoch.
    pub conn_epoch: u64,
    /// Ephemeral connection-bound REST token (`dnx_c_...`), redacted in `Debug`.
    pub conn_token: SecretToken,
    /// Hub-authoritative active context generation.
    pub active_generation: u64,
    /// Most recent `lock.promoted` event received over WS, if any.
    pub last_promoted_lock: Option<ResourceLockDto>,
}

/// Observable lifecycle state of the background `WS /ws/worker` MCP session.
#[derive(Debug, Clone)]
pub enum McpSessionState {
    /// Establishing initial connection or reconnecting after a transient disconnect.
    Connecting,
    /// Registered with the hub and holding a valid `dnx_c_` connection token.
    Connected(ActiveMcpSession),
    /// Terminated permanently due to `401`/`403`/`ERR_WORKER_ID_CONFLICT`/`Close 4001`.
    Fatal(DomainError),
    /// Cleanly stopped via stdio EOF or shutdown cancellation.
    Stopped,
}

impl McpSessionState {
    /// Returns `true` when connected and holding an active `dnx_c_` token.
    #[must_use]
    pub const fn is_connected(&self) -> bool {
        matches!(self, Self::Connected(_))
    }
}

/// Parameters controlling the background `WS /ws/worker` session loop.
#[derive(Debug, Clone)]
pub(crate) struct McpSessionConfig {
    pub ws_url: String,
    pub worker_id: String,
    pub display_name: String,
    pub worker_token: Option<SecretToken>,
    pub tls_ca: Option<std::path::PathBuf>,
    pub tls_pin: Option<String>,
    pub ws_ping_interval: Duration,
    pub ws_pong_timeout: Duration,
    pub heartbeat_interval: Duration,
}

/// Handle to the running background `WS /ws/worker` session task.
#[derive(Debug)]
pub struct McpSessionHandle {
    state_rx: watch::Receiver<McpSessionState>,
    revalidate_tx: watch::Sender<Option<SecretToken>>,
    shutdown: CancellationToken,
    task: Option<JoinHandle<()>>,
    #[cfg(test)]
    _test_state_tx: Option<watch::Sender<McpSessionState>>,
}

/// Outcome of waiting for the background WS session to replace a 401-rejected `dnx_c_` token
/// (`REQ-070 R1`).
#[derive(Debug, Clone)]
pub(crate) enum FreshTokenWait {
    /// Background WS registered a new `dnx_c_` token distinct from `stale_token`.
    Fresh(SecretToken),
    /// Wait window elapsed while the background WS is actively reconnecting (`Connecting`).
    ConnectingTimeout,
    /// Wait window elapsed while the session still reported the exact same `stale_token`.
    UnchangedTimeout,
    /// Session terminated fatally (`Close 4001`/auth/conflict) or stopped on shutdown.
    FatalOrStopped,
    /// Caller's cancellation token fired.
    Cancelled,
}

impl McpSessionHandle {
    /// Spawns the background `WS /ws/worker` session loop after validating TLS inputs.
    pub(crate) fn spawn(
        cfg: McpSessionConfig,
        shutdown: CancellationToken,
    ) -> Result<Self, DomainError> {
        // Validate TLS CA/pin upfront before spawning the background task.
        let _ = build_ws_tls_connector(cfg.tls_ca.as_deref(), cfg.tls_pin.as_deref())?;

        let (state_tx, state_rx) = watch::channel(McpSessionState::Connecting);
        let (revalidate_tx, revalidate_rx) = watch::channel(None);
        let task_shutdown = shutdown.clone();
        let task = tokio::spawn(async move {
            run_session_loop(cfg, state_tx, revalidate_rx, task_shutdown).await;
        });

        Ok(Self {
            state_rx,
            revalidate_tx,
            shutdown,
            task: Some(task),
            #[cfg(test)]
            _test_state_tx: None,
        })
    }

    /// Returns a watch receiver for observing connection state and `lock.promoted` updates.
    #[must_use]
    pub fn subscribe(&self) -> watch::Receiver<McpSessionState> {
        self.state_rx.clone()
    }

    /// Returns the current connection state snapshot.
    #[must_use]
    pub fn current_state(&self) -> McpSessionState {
        self.state_rx.borrow().clone()
    }

    /// Waits up to `timeout` for an active `dnx_c_` connection token, aborting early on fatal
    /// session error, shutdown, or per-request cancellation.
    pub async fn wait_for_conn_token(
        &self,
        timeout: Duration,
        cancel: &CancellationToken,
    ) -> Result<SecretToken, DomainError> {
        let mut rx = self.state_rx.clone();
        let deadline = tokio::time::Instant::now() + timeout;

        loop {
            match rx.borrow_and_update().clone() {
                McpSessionState::Connected(active) => return Ok(active.conn_token),
                McpSessionState::Fatal(err) => return Err(err),
                McpSessionState::Stopped => {
                    return Err(DomainError::new(
                        ErrorCode::ErrStaleConnection,
                        "MCP hub WebSocket session has stopped.",
                    ));
                }
                McpSessionState::Connecting => {}
            }

            tokio::select! {
                biased;
                () = cancel.cancelled() => {
                    return Err(DomainError::new(
                        ErrorCode::ErrStaleConnection,
                        "MCP tool call cancelled while waiting for hub session.",
                    ));
                }
                () = self.shutdown.cancelled() => {
                    return Err(DomainError::new(
                        ErrorCode::ErrStaleConnection,
                        "MCP server is shutting down.",
                    ));
                }
                () = tokio::time::sleep_until(deadline) => {
                    return Err(DomainError::new(
                        ErrorCode::ErrStaleConnection,
                        "Timed out waiting for MCP hub WebSocket session registration (dnx_c_).",
                    ));
                }
                changed = rx.changed() => {
                    if changed.is_err() {
                        return Err(DomainError::new(
                            ErrorCode::ErrStaleConnection,
                            "MCP hub session monitor closed unexpectedly.",
                        ));
                    }
                }
            }
        }
    }

    /// Notifies the background WS loop that `stale_token` was rejected with HTTP `401` by hub
    /// REST (`REQ-070 R1`). If the currently active WS session still holds that exact token (e.g.,
    /// a half-open pre-restart socket that has not observed TCP FIN/RST yet), the session closes
    /// immediately and re-registers to obtain a fresh `dnx_c_` token (or observe `Fatal`). Late
    /// notifications for an already-replaced token are ignored so reconnect storms cannot occur.
    pub(crate) fn notify_token_unauthorized(&self, stale_token: &SecretToken) {
        let _ = self.revalidate_tx.send(Some(stale_token.clone()));
    }

    /// Waits up to `timeout` for the background WS session to register a `dnx_c_` token distinct
    /// from `stale_token` (or transition to `Fatal`/`Stopped`), enabling `PublishFinalizerPool`
    /// to survive REST-vs-WS disconnect detection lag after hub restart without hammering the
    /// hub with repeated stale-token 401s (`REQ-070 R1`).
    pub(crate) async fn wait_for_fresh_conn_token_after(
        &self,
        stale_token: &SecretToken,
        timeout: Duration,
        cancel: &CancellationToken,
    ) -> FreshTokenWait {
        let mut rx = self.state_rx.clone();
        let deadline = tokio::time::Instant::now() + timeout;

        loop {
            match rx.borrow_and_update().clone() {
                McpSessionState::Connected(active)
                    if active.conn_token.expose() != stale_token.expose() =>
                {
                    return FreshTokenWait::Fresh(active.conn_token);
                }
                McpSessionState::Fatal(_) | McpSessionState::Stopped => {
                    return FreshTokenWait::FatalOrStopped;
                }
                McpSessionState::Connecting | McpSessionState::Connected(_) => {}
            }

            tokio::select! {
                biased;
                () = cancel.cancelled() => return FreshTokenWait::Cancelled,
                () = self.shutdown.cancelled() => return FreshTokenWait::FatalOrStopped,
                () = tokio::time::sleep_until(deadline) => {
                    return match rx.borrow().clone() {
                        McpSessionState::Connected(active)
                            if active.conn_token.expose() != stale_token.expose() =>
                        {
                            FreshTokenWait::Fresh(active.conn_token)
                        }
                        McpSessionState::Fatal(_) | McpSessionState::Stopped => {
                            FreshTokenWait::FatalOrStopped
                        }
                        McpSessionState::Connecting => FreshTokenWait::ConnectingTimeout,
                        McpSessionState::Connected(_) => FreshTokenWait::UnchangedTimeout,
                    };
                }
                changed = rx.changed() => {
                    if changed.is_err() {
                        return FreshTokenWait::FatalOrStopped;
                    }
                }
            }
        }
    }

    /// Cancels the background session task and awaits clean WS close so the hub immediately
    /// releases any orphaned FIFO lock waiters.
    pub async fn close(mut self) {
        self.shutdown.cancel();
        if let Some(handle) = self.task.take() {
            let _ = handle.await;
        }
    }

    /// Test-only helper creating an immediately-connected session handle backed by a static
    /// `dnx_c_` connection token so unit tests can exercise production `PublishFinalizerPool`
    /// paths directly against a mock HTTP server (`REQ-067 R3`).
    #[cfg(test)]
    pub(crate) fn for_test_connected(conn_token: SecretToken) -> Self {
        let (state_tx, state_rx) = watch::channel(McpSessionState::Connected(ActiveMcpSession {
            connection_id: "test-conn".to_owned(),
            conn_epoch: 1,
            conn_token,
            active_generation: 1,
            last_promoted_lock: None,
        }));
        let (revalidate_tx, _revalidate_rx) = watch::channel(None);
        Self {
            state_rx,
            revalidate_tx,
            shutdown: CancellationToken::new(),
            task: None,
            _test_state_tx: Some(state_tx),
        }
    }
}

impl Drop for McpSessionHandle {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

enum ConnectOutcome {
    Connected {
        stream: Box<WorkerWsStream>,
        registered: Box<WorkerRegisteredPayload>,
    },
    Transient(String),
    Fatal(DomainError),
    Shutdown,
}

enum ConnectedLoopOutcome {
    Disconnected(String),
    Fatal(DomainError),
    Shutdown,
}

async fn run_session_loop(
    cfg: McpSessionConfig,
    state_tx: watch::Sender<McpSessionState>,
    mut revalidate_rx: watch::Receiver<Option<SecretToken>>,
    shutdown: CancellationToken,
) {
    let instance_id = new_uuid_v7();
    let host_name = resolve_host_name();
    let os_arch = format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH);
    let mut backoff = RECONNECT_INITIAL_BACKOFF;

    loop {
        if shutdown.is_cancelled() {
            let _ = state_tx.send(McpSessionState::Stopped);
            return;
        }

        let _ = state_tx.send(McpSessionState::Connecting);

        let connector = match build_ws_tls_connector(cfg.tls_ca.as_deref(), cfg.tls_pin.as_deref())
        {
            Ok(c) => c,
            Err(err) => {
                let _ = state_tx.send(McpSessionState::Fatal(err));
                return;
            }
        };

        let register_payload = WorkerRegisterPayload {
            worker_id: cfg.worker_id.clone(),
            display_name: cfg.display_name.clone(),
            mode: WorkerMode::McpOnly,
            adapter_kind: AdapterKind::GenericCommand,
            model_id: "mcp-bridge".to_owned(),
            supports_readonly_plan: false,
            host_name: host_name.clone(),
            os_arch: os_arch.clone(),
            worktree_path: None,
            instance_id: instance_id.clone(),
            takeover_ticket: None,
            active_run_ids: Vec::new(),
        };

        match connect_and_register(&cfg, connector, register_payload, &shutdown).await {
            ConnectOutcome::Connected {
                mut stream,
                registered,
            } => {
                backoff = RECONNECT_INITIAL_BACKOFF;
                let mut active = ActiveMcpSession {
                    connection_id: registered.connection_id,
                    conn_epoch: registered.conn_epoch,
                    conn_token: registered.conn_token,
                    active_generation: registered.active_generation,
                    last_promoted_lock: None,
                };
                tracing::info!(
                    worker_id = %cfg.worker_id,
                    connection_id = %active.connection_id,
                    conn_epoch = active.conn_epoch,
                    "MCP background WS /ws/worker session registered"
                );
                let _ = state_tx.send(McpSessionState::Connected(active.clone()));

                let loop_outcome = run_connected_session(
                    &mut stream,
                    &cfg,
                    &mut active,
                    &state_tx,
                    &mut revalidate_rx,
                    &shutdown,
                )
                .await;

                match loop_outcome {
                    ConnectedLoopOutcome::Shutdown => {
                        let _ = tokio::time::timeout(
                            GRACEFUL_CLOSE_TIMEOUT,
                            WebSocketStream::close(&mut stream, None),
                        )
                        .await;
                        let _ = state_tx.send(McpSessionState::Stopped);
                        return;
                    }
                    ConnectedLoopOutcome::Fatal(err) => {
                        let _ = tokio::time::timeout(
                            GRACEFUL_CLOSE_TIMEOUT,
                            WebSocketStream::close(&mut stream, None),
                        )
                        .await;
                        tracing::error!(
                            worker_id = %cfg.worker_id,
                            code = %err.code.as_str(),
                            "MCP background WS session terminated fatally"
                        );
                        let _ = state_tx.send(McpSessionState::Fatal(err));
                        return;
                    }
                    ConnectedLoopOutcome::Disconnected(reason) => {
                        // Drop stale `dnx_c_` immediately on disconnect.
                        let _ = state_tx.send(McpSessionState::Connecting);
                        tracing::warn!(
                            worker_id = %cfg.worker_id,
                            reason = %reason,
                            "MCP background WS session disconnected; scheduling reconnect"
                        );
                    }
                }
            }
            ConnectOutcome::Fatal(err) => {
                tracing::error!(
                    worker_id = %cfg.worker_id,
                    code = %err.code.as_str(),
                    "MCP WS /ws/worker registration failed fatally"
                );
                let _ = state_tx.send(McpSessionState::Fatal(err));
                return;
            }
            ConnectOutcome::Shutdown => {
                let _ = state_tx.send(McpSessionState::Stopped);
                return;
            }
            ConnectOutcome::Transient(reason) => {
                tracing::warn!(
                    worker_id = %cfg.worker_id,
                    reason = %reason,
                    backoff_ms = backoff.as_millis(),
                    "MCP WS /ws/worker connect attempt failed; retrying"
                );
            }
        }

        tokio::select! {
            biased;
            () = shutdown.cancelled() => {
                let _ = state_tx.send(McpSessionState::Stopped);
                return;
            }
            () = tokio::time::sleep(backoff) => {
                backoff = (backoff * 2).min(RECONNECT_MAX_BACKOFF);
            }
        }
    }
}

async fn connect_and_register(
    cfg: &McpSessionConfig,
    connector: Option<Connector>,
    register_payload: WorkerRegisterPayload,
    shutdown: &CancellationToken,
) -> ConnectOutcome {
    let mut request = match cfg.ws_url.as_str().into_client_request() {
        Ok(req) => req,
        Err(err) => {
            return ConnectOutcome::Fatal(DomainError::validation(format!(
                "Invalid WS /ws/worker URL: {err}"
            )));
        }
    };
    if let Some(tok) = &cfg.worker_token {
        let Ok(val) = HeaderValue::from_str(&format!("Bearer {}", tok.expose())) else {
            return ConnectOutcome::Fatal(DomainError::validation(
                "Worker token contains invalid HTTP header characters.",
            ));
        };
        request.headers_mut().insert("Authorization", val);
    }

    let connect_fut =
        tokio_tungstenite::connect_async_tls_with_config(request, None, false, connector);
    let mut ws_stream = tokio::select! {
        biased;
        () = shutdown.cancelled() => return ConnectOutcome::Shutdown,
        res = connect_fut => match res {
            Ok((stream, _resp)) => stream,
            Err(WsError::Http(resp)) => {
                let status = resp.status().as_u16();
                if status == 401 {
                    return ConnectOutcome::Fatal(DomainError::unauthorized(
                        "Hub rejected MCP WS /ws/worker handshake (401 Unauthorized).",
                    ));
                }
                if status == 403 {
                    return ConnectOutcome::Fatal(DomainError::new(
                        ErrorCode::ErrHumanPrivilegeRequired,
                        "Hub rejected MCP WS /ws/worker handshake (403 Forbidden).",
                    ));
                }
                if status == 400 {
                    return ConnectOutcome::Fatal(DomainError::validation(
                        "Hub rejected MCP WS /ws/worker handshake (400 Bad Request).",
                    ));
                }
                return ConnectOutcome::Transient(format!("WS upgrade HTTP {status}"));
            }
            Err(err) => return ConnectOutcome::Transient(format!("WS connect error: {err}")),
        },
    };

    let reg_frame = WorkerClientFrame::Register(register_payload);
    let Ok(encoded) = serde_json::to_string(&reg_frame) else {
        return ConnectOutcome::Fatal(DomainError::new(
            ErrorCode::ErrInternal,
            "Failed to serialize worker.register frame.",
        ));
    };
    if !send_text_with_timeout(&mut ws_stream, encoded).await {
        return ConnectOutcome::Transient("failed to send worker.register".to_owned());
    }

    let deadline = tokio::time::Instant::now() + REGISTER_RESPONSE_TIMEOUT;
    loop {
        tokio::select! {
            biased;
            () = shutdown.cancelled() => return ConnectOutcome::Shutdown,
            () = tokio::time::sleep_until(deadline) => {
                return ConnectOutcome::Transient("timed out awaiting worker.registered".to_owned());
            }
            incoming = ws_stream.next() => match incoming {
                Some(Ok(WsMessage::Text(text))) => {
                    match serde_json::from_str::<WorkerServerFrame>(&text) {
                        Ok(WorkerServerFrame::Registered(payload)) => {
                            return ConnectOutcome::Connected {
                                stream: Box::new(ws_stream),
                                registered: Box::new(payload),
                            };
                        }
                        Ok(WorkerServerFrame::Error(err_body)) => {
                            let domain_err = DomainError::new(err_body.code, err_body.message);
                            if is_fatal_session_error(domain_err.code) {
                                return ConnectOutcome::Fatal(domain_err);
                            }
                            return ConnectOutcome::Transient(format!(
                                "registration error {}: {}",
                                domain_err.code.as_str(),
                                domain_err.message
                            ));
                        }
                        Ok(_) => {}
                        Err(err) => {
                            tracing::debug!("ignoring non-registration frame during handshake: {err}");
                        }
                    }
                }
                Some(Ok(WsMessage::Ping(payload))) => {
                    let _ = tokio::time::timeout(
                        WS_WRITE_TIMEOUT,
                        ws_stream.send(WsMessage::Pong(payload)),
                    )
                    .await;
                }
                Some(Ok(WsMessage::Close(frame))) => {
                    if let Some(cf) = frame {
                        if cf.code == CloseCode::Library(WS_CLOSE_FATAL_AUTH_OR_CONFLICT) {
                            return ConnectOutcome::Fatal(DomainError::new(
                                ErrorCode::ErrStaleConnection,
                                format!("Hub closed MCP session fatally (4001): {}", cf.reason),
                            ));
                        }
                    }
                    return ConnectOutcome::Transient("WS closed during registration".to_owned());
                }
                Some(Ok(_)) => {}
                Some(Err(err)) => {
                    return ConnectOutcome::Transient(format!("WS error during registration: {err}"));
                }
                None => {
                    return ConnectOutcome::Transient("WS EOF during registration".to_owned());
                }
            }
        }
    }
}

async fn run_connected_session(
    ws_stream: &mut WorkerWsStream,
    cfg: &McpSessionConfig,
    active: &mut ActiveMcpSession,
    state_tx: &watch::Sender<McpSessionState>,
    revalidate_rx: &mut watch::Receiver<Option<SecretToken>>,
    shutdown: &CancellationToken,
) -> ConnectedLoopOutcome {
    let mut ping_interval = tokio::time::interval(cfg.ws_ping_interval);
    ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ping_interval.tick().await;

    let mut heartbeat_interval = tokio::time::interval(cfg.heartbeat_interval);
    heartbeat_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    heartbeat_interval.tick().await;

    // Discard any stale revalidation signal from a previous connection generation (`REQ-070 R1`).
    let _ = revalidate_rx.borrow_and_update();

    let mut last_activity = tokio::time::Instant::now();

    loop {
        tokio::select! {
            biased;
            () = shutdown.cancelled() => return ConnectedLoopOutcome::Shutdown,
            Ok(()) = revalidate_rx.changed() => {
                let matches_active = revalidate_rx
                    .borrow_and_update()
                    .as_ref()
                    .is_some_and(|tok| tok.expose() == active.conn_token.expose());
                if matches_active {
                    return ConnectedLoopOutcome::Disconnected(
                        "hub REST rejected active conn_token with 401; forcing immediate WS reconnect"
                            .to_owned(),
                    );
                }
            }
            _ = ping_interval.tick() => {
                if last_activity.elapsed() >= cfg.ws_pong_timeout {
                    return ConnectedLoopOutcome::Disconnected("WS pong timeout".to_owned());
                }
                if !tokio::time::timeout(
                    WS_WRITE_TIMEOUT,
                    ws_stream.send(WsMessage::Ping(Vec::new().into())),
                )
                .await
                .is_ok_and(|r| r.is_ok())
                {
                    return ConnectedLoopOutcome::Disconnected("WS ping send failed".to_owned());
                }
            }
            _ = heartbeat_interval.tick() => {
                let hb = WorkerClientFrame::Heartbeat(WorkerHeartbeatPayload {
                    conn_epoch: active.conn_epoch,
                    generation: active.active_generation,
                    status: WorkerStatus::Idle,
                    context_pct: None,
                    context_metric_kind: None,
                    turn_count_in_gen: 0,
                });
                let Ok(encoded) = serde_json::to_string(&hb) else {
                    return ConnectedLoopOutcome::Disconnected("heartbeat serialize error".to_owned());
                };
                if !send_text_with_timeout(ws_stream, encoded).await {
                    return ConnectedLoopOutcome::Disconnected("worker.heartbeat send failed".to_owned());
                }
            }
            incoming = ws_stream.next() => match incoming {
                Some(Ok(WsMessage::Pong(_))) => {
                    last_activity = tokio::time::Instant::now();
                }
                Some(Ok(WsMessage::Ping(payload))) => {
                    last_activity = tokio::time::Instant::now();
                    if !tokio::time::timeout(
                        WS_WRITE_TIMEOUT,
                        ws_stream.send(WsMessage::Pong(payload)),
                    )
                    .await
                    .is_ok_and(|r| r.is_ok())
                    {
                        return ConnectedLoopOutcome::Disconnected("WS pong send failed".to_owned());
                    }
                }
                Some(Ok(WsMessage::Text(text))) => {
                    last_activity = tokio::time::Instant::now();
                    match serde_json::from_str::<WorkerServerFrame>(&text) {
                        Ok(WorkerServerFrame::LockPromoted { resource_name, lock }) => {
                            tracing::info!(
                                worker_id = %cfg.worker_id,
                                resource = %resource_name,
                                lease_id = lock.lease_id,
                                "MCP worker promoted to lock owner"
                            );
                            active.last_promoted_lock = Some(lock);
                            let _ = state_tx.send(McpSessionState::Connected(active.clone()));
                        }
                        Ok(WorkerServerFrame::Error(err_body)) => {
                            let domain_err = DomainError::new(err_body.code, err_body.message);
                            if is_fatal_session_error(domain_err.code) {
                                return ConnectedLoopOutcome::Fatal(domain_err);
                            }
                            tracing::warn!(
                                worker_id = %cfg.worker_id,
                                code = %domain_err.code.as_str(),
                                message = %domain_err.message,
                                "Hub sent non-fatal WS error frame to MCP session"
                            );
                        }
                        Ok(_) => {}
                        Err(err) => {
                            tracing::debug!("ignoring unrecognized WS server frame: {err}");
                        }
                    }
                }
                Some(Ok(WsMessage::Close(frame))) => {
                    if let Some(cf) = frame {
                        if cf.code == CloseCode::Library(WS_CLOSE_FATAL_AUTH_OR_CONFLICT) {
                            return ConnectedLoopOutcome::Fatal(DomainError::new(
                                ErrorCode::ErrStaleConnection,
                                format!("Hub terminated MCP session (4001): {}", cf.reason),
                            ));
                        }
                        if cf.code == CloseCode::Library(WS_CLOSE_TRANSIENT_BACKPRESSURE) {
                            return ConnectedLoopOutcome::Disconnected(format!(
                                "Hub requested backpressure reconnect (4002): {}",
                                cf.reason
                            ));
                        }
                        return ConnectedLoopOutcome::Disconnected(format!(
                            "Hub closed WS ({:?}): {}",
                            cf.code, cf.reason
                        ));
                    }
                    return ConnectedLoopOutcome::Disconnected("Hub closed WS".to_owned());
                }
                Some(Ok(_)) => {
                    last_activity = tokio::time::Instant::now();
                }
                Some(Err(err)) => {
                    return ConnectedLoopOutcome::Disconnected(format!("WS read error: {err}"));
                }
                None => {
                    return ConnectedLoopOutcome::Disconnected("WS EOF".to_owned());
                }
            }
        }
    }
}

async fn send_text_with_timeout(ws_stream: &mut WorkerWsStream, text: String) -> bool {
    tokio::time::timeout(
        WS_WRITE_TIMEOUT,
        ws_stream.send(WsMessage::Text(text.into())),
    )
    .await
    .is_ok_and(|r| r.is_ok())
}

const fn is_fatal_session_error(code: ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::ErrUnauthorized
            | ErrorCode::ErrHumanPrivilegeRequired
            | ErrorCode::ErrWorkerIdConflict
            | ErrorCode::ErrStaleConnection
    )
}

fn resolve_host_name() -> String {
    std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "localhost".to_owned())
}
