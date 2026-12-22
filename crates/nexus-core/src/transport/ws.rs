//! WebSocket transport boundary (`WS /ws/ui` and `WS /ws/worker`, `TASK-004`/`TASK-009`,
//! `interface_contract.md` §3).
//!
//! Strictly obeys the Pragmatic Hexagonal boundary (`REQ-006 R5`): all auth, room lookup, and
//! snapshot queries delegate to `AuthService` and `RoomService`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::ws::rejection::WebSocketUpgradeRejection;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{RawQuery, State};
use axum::http::{HeaderMap, Method};
use axum::response::Response;
use futures_util::{SinkExt, StreamExt};
use nexus_protocol::ws::{
    RunAckedPayload, UiClientFrame, UiServerFrame, WorkerClientFrame, WorkerServerFrame,
};
use nexus_protocol::{DomainError, ErrorCode, WorkerMode, WorkerRunStatus};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::domain::model::{ActorContext, DomainEvent};
use crate::service::auth::{AuthService, HumanWsRegistration, RouteAuthTier};
use crate::service::dispatch::WorkerOutboundReceiver;
use crate::service::handoff::HandoffService;
use crate::service::worker::WorkerService;
use crate::state::AppState;
use crate::transport::http::{ApiError, extract_auth_headers};

/// Canonical WebSocket path for Human UI clients (`Admin` | `Member`).
pub const WS_UI_PATH: &str = "/ws/ui";

/// Canonical WebSocket path for Worker daemons and MCP bridges (`Worker`).
pub const WS_WORKER_PATH: &str = "/ws/worker";

/// WebSocket ping interval in seconds (`interface_contract.md` §7).
pub const WS_PING_INTERVAL_SEC: u64 = 5;

/// WebSocket unresponsive disconnect timeout in seconds (`interface_contract.md` §7).
pub const WS_DISCONNECT_TIMEOUT_SEC: u64 = 15;

/// Maximum time to wait for a single WebSocket frame write before treating the peer as stalled
/// and closing the socket (`REQ-027 R3`).
pub const WS_WRITE_TIMEOUT_SEC: u64 = 5;

/// Bounded per-client outbound frame queue capacity separating the control/event loop from TCP
/// write backpressure (`REQ-027 R3`).
const WS_OUTBOUND_QUEUE_CAPACITY: usize = 64;

/// Short best-effort budget to send a terminal `resync.required` and/or Close frame before
/// forcibly dropping the socket (`REQ-027 R3`).
const WS_TERMINAL_FLUSH_TIMEOUT: Duration = Duration::from_millis(250);

/// RAII guard guaranteeing `AuthService::unregister_human_ws` always executes when a `WS /ws/ui`
/// socket exits, panics, or fails to complete upgrade (`REQ-023 R1`).
struct HumanWsDropGuard {
    auth: AuthService,
    ws_conn_id: String,
}

impl Drop for HumanWsDropGuard {
    fn drop(&mut self) {
        self.auth.unregister_human_ws(&self.ws_conn_id);
    }
}

/// Maximum time to wait for the initial `worker.register` frame after `WS /ws/worker` upgrade.
const WS_WORKER_REGISTER_TIMEOUT: Duration = Duration::from_secs(10);

/// RAII guard guaranteeing `WorkerService::detach_and_disconnect` executes even if a `WS /ws/worker`
/// task panics or is aborted before reaching explicit async cleanup (`TASK-009`).
struct WorkerWsDropGuard {
    worker_service: WorkerService,
    worker_id: String,
    connection_id: String,
    runtime_handle: tokio::runtime::Handle,
    armed: bool,
}

impl WorkerWsDropGuard {
    fn new(worker_service: WorkerService, worker_id: String, connection_id: String) -> Self {
        Self {
            worker_service,
            worker_id,
            connection_id,
            runtime_handle: tokio::runtime::Handle::current(),
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for WorkerWsDropGuard {
    fn drop(&mut self) {
        if self.armed {
            let svc = self.worker_service.clone();
            let wid = self.worker_id.clone();
            let cid = self.connection_id.clone();
            self.runtime_handle.spawn(async move {
                let _ = svc.detach_and_disconnect(&wid, &cid).await;
            });
        }
    }
}

/// Handles `GET /ws/worker` upgrades for `dot-nexus agent` daemons and `dot-nexus mcp` bridges
/// (`interface_contract.md` §3.2, `TASK-009`).
pub async fn ws_worker_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
    ws: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Result<Response, ApiError> {
    // Never accept credentials in URL query strings (`interface_contract.md` §3.2).
    if let Some(q) = raw_query.as_deref() {
        for pair in q.split('&') {
            let key = pair.split('=').next().unwrap_or("").trim();
            if key.eq_ignore_ascii_case("token") || key.eq_ignore_ascii_case("access_token") {
                return Err(ApiError(DomainError::validation(
                    "Credentials must not be passed in WS query parameters; use Authorization header.",
                )));
            }
        }
    }

    // Enforce worker handshake authentication (`401`) BEFORE validating WS upgrade headers.
    let auth_headers = extract_auth_headers(&headers, &Method::GET);
    let handshake_token = state
        .auth
        .verify_worker_upgrade_token(&auth_headers)
        .await?;

    let ws = ws.map_err(|err| {
        ApiError(DomainError::validation(format!(
            "WS /ws/worker requires valid WebSocket upgrade headers: {err}"
        )))
    })?;

    Ok(ws.on_upgrade(move |socket| serve_worker_socket(state, handshake_token, socket)))
}

async fn serve_worker_socket(
    state: Arc<AppState>,
    handshake_token: Option<nexus_protocol::SecretToken>,
    socket: WebSocket,
) {
    let (mut ws_tx, mut ws_rx) = socket.split();
    let write_timeout = Duration::from_secs(WS_WRITE_TIMEOUT_SEC);

    // 1. Await the mandatory opening `worker.register` frame within bounded timeout.
    let register_payload = match tokio::time::timeout(WS_WORKER_REGISTER_TIMEOUT, async {
        loop {
            match ws_rx.next().await {
                Some(Ok(Message::Text(text))) => {
                    return match serde_json::from_str::<WorkerClientFrame>(&text) {
                        Ok(WorkerClientFrame::Register(payload)) => Ok(payload),
                        Ok(_) => Err(DomainError::validation(
                            "First frame on WS /ws/worker must be 'worker.register'.",
                        )),
                        Err(err) => Err(DomainError::validation(format!(
                            "Invalid worker.register frame: {err}"
                        ))),
                    };
                }
                Some(Ok(Message::Ping(p))) => {
                    let _ = tokio::time::timeout(write_timeout, ws_tx.send(Message::Pong(p))).await;
                }
                Some(Ok(Message::Pong(_))) => {}
                Some(Ok(Message::Binary(_))) => {
                    return Err(DomainError::validation(
                        "WS /ws/worker expects JSON text frames.",
                    ));
                }
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                    return Err(DomainError::unauthorized(
                        "WS /ws/worker closed before worker.register completed.",
                    ));
                }
            }
        }
    })
    .await
    {
        Ok(Ok(payload)) => payload,
        Ok(Err(err)) => {
            send_worker_error_and_close(&mut ws_tx, &err, write_timeout).await;
            return;
        }
        Err(_) => {
            let err = DomainError::validation("Timed out waiting for worker.register frame.");
            send_worker_error_and_close(&mut ws_tx, &err, write_timeout).await;
            return;
        }
    };

    // Subscribe to domain events BEFORE committing registration so zero post-connect queued runs
    // or lock promotions can slip into the gap.
    let mut event_rx = state.events.subscribe_events();

    // 2. Atomically register session + reconcile `active_run_ids` + attach `WorkerOutboundGate`
    //    inside `DispatchFence.read() -> WorkerOutboundGate(worker_id) -> HubStore`.
    let attached = match state
        .worker
        .register_and_attach(register_payload, handshake_token)
        .await
    {
        Ok(attached) => attached,
        Err(err) => {
            send_worker_error_and_close(&mut ws_tx, &err, write_timeout).await;
            return;
        }
    };

    let session = attached.session;
    let revoke_token = attached.revoke_token;
    let outbound_disconnect_token = attached.outbound_rx.disconnect_token().clone();
    let mut drop_guard = WorkerWsDropGuard::new(
        state.worker.clone(),
        session.worker_id.clone(),
        session.connection_id.clone(),
    );

    // 3. Deliver `worker.registered` FIRST before draining any queued FIFO frames from
    //    `WorkerOutboundReceiver` so the daemon always observes its `conn_epoch` & `rebound_runs`
    //    prior to any subsequent `dispatch.request` / `dispatch.cancel`.
    let Ok(registered_msg) =
        encode_worker_frame(&WorkerServerFrame::Registered(attached.registered))
    else {
        drop(attached.outbound_rx);
        let _ = state
            .worker
            .detach_and_disconnect(&session.worker_id, &session.connection_id)
            .await;
        drop_guard.disarm();
        return;
    };

    let sent_registered = tokio::select! {
        biased;
        () = revoke_token.cancelled() => false,
        res = tokio::time::timeout(write_timeout, ws_tx.send(registered_msg)) => {
            matches!(res, Ok(Ok(())))
        }
    };
    if !sent_registered {
        drop(attached.outbound_rx);
        let _ = state
            .worker
            .detach_and_disconnect(&session.worker_id, &session.connection_id)
            .await;
        drop_guard.disarm();
        return;
    }

    // Collect any `queued` runs reserved while this daemon was offline (respecting Busy/rebound
    // runs atomically inside `DispatchFence.read() -> WorkerOutboundGate -> HubStore`, `REQ-047 R1`).
    if session.mode == WorkerMode::Daemon {
        spawn_drain_next_queued_run(state.worker.clone(), session.worker_id.clone());
    }

    // 4. Spawn dedicated cancel-safe outbound writer task multiplexing the gate-owned single FIFO
    //    `WorkerOutboundReceiver` (`dispatch.request` / `dispatch.cancel`) and control frames.
    let (ctrl_tx, ctrl_rx) = mpsc::channel::<Message>(WS_OUTBOUND_QUEUE_CAPACITY);
    let (terminal_tx, terminal_rx) = oneshot::channel::<WorkerOutboundTerminal>();
    let mut terminal_tx = Some(terminal_tx);

    let mut writer_handle = tokio::spawn(run_worker_ws_outbound_writer(
        ws_tx,
        attached.outbound_rx,
        ctrl_rx,
        revoke_token.clone(),
        outbound_disconnect_token.clone(),
        terminal_rx,
        write_timeout,
        WS_TERMINAL_FLUSH_TIMEOUT,
    ));

    let mut ping_interval = tokio::time::interval(Duration::from_secs(WS_PING_INTERVAL_SEC));
    ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ping_interval.tick().await;

    let mut last_activity = Instant::now();
    let timeout = Duration::from_secs(WS_DISCONNECT_TIMEOUT_SEC);

    loop {
        tokio::select! {
            biased;

            () = revoke_token.cancelled() => {
                if let Some(tx) = terminal_tx.take() {
                    let _ = tx.send(WorkerOutboundTerminal::Revoked);
                }
                break;
            }

            () = outbound_disconnect_token.cancelled() => {
                let kind = if revoke_token.is_cancelled() {
                    WorkerOutboundTerminal::Revoked
                } else {
                    WorkerOutboundTerminal::BackpressureReset
                };
                if let Some(tx) = terminal_tx.take() {
                    let _ = tx.send(kind);
                }
                break;
            }

            () = ctrl_tx.closed() => {
                break;
            }

            _ = ping_interval.tick() => {
                if last_activity.elapsed() >= timeout {
                    if let Some(tx) = terminal_tx.take() {
                        let _ = tx.send(WorkerOutboundTerminal::HeartbeatTimeout);
                    }
                    break;
                }
                if ctrl_tx.try_send(Message::Ping(Vec::new().into())).is_err() {
                    break;
                }
            }

            event_res = recv_broadcast(&mut event_rx) => {
                match event_res {
                    BroadcastStep::Event(DomainEvent::WorkerRunUpdated(run)) => {
                        if session.mode == WorkerMode::Daemon && run.worker_id == session.worker_id
                        {
                            match run.status {
                                WorkerRunStatus::Queued => {
                                    spawn_drain_next_queued_run(
                                        state.worker.clone(),
                                        session.worker_id.clone(),
                                    );
                                }
                                WorkerRunStatus::Succeeded
                                | WorkerRunStatus::Failed
                                | WorkerRunStatus::Cancelled => {
                                    spawn_handoff_or_drain(
                                        state.handoff.clone(),
                                        state.worker.clone(),
                                        session.worker_id.clone(),
                                    );
                                }
                                WorkerRunStatus::Running | WorkerRunStatus::BlockedBudget => {}
                            }
                        }
                    }
                    BroadcastStep::Event(DomainEvent::LockPromoted {
                        worker_id,
                        connection_id,
                        resource_name,
                        lock,
                    }) => {
                        if worker_id == session.worker_id
                            && connection_id == session.connection_id
                        {
                            let frame = WorkerServerFrame::LockPromoted {
                                resource_name,
                                lock,
                            };
                            if let Ok(msg) = encode_worker_frame(&frame) {
                                if ctrl_tx.try_send(msg).is_err() {
                                    break;
                                }
                            }
                        }
                    }
                    BroadcastStep::Event(DomainEvent::HandoffUpdated {
                        worker_id,
                        status,
                        ..
                    }) => {
                        // Whenever a handoff settles (including an unsent manual trigger rollback
                        // that cleared `handoff_requested = 0`), schedule the same queued-run drain
                        // path used after `handoff.failed_acked` (`REQ-077 R2`).
                        if session.mode == WorkerMode::Daemon
                            && worker_id == session.worker_id
                            && matches!(status.as_str(), "failed" | "completed")
                        {
                            spawn_drain_next_queued_run(
                                state.worker.clone(),
                                session.worker_id.clone(),
                            );
                        }
                    }
                    BroadcastStep::Event(_) => {}
                    BroadcastStep::Lagged(skipped) => {
                        tracing::warn!(
                            worker_id = %session.worker_id,
                            skipped,
                            "WS /ws/worker broadcast subscriber lagged; reconciling queued runs"
                        );
                        if session.mode == WorkerMode::Daemon {
                            spawn_drain_next_queued_run(
                                state.worker.clone(),
                                session.worker_id.clone(),
                            );
                        }
                    }
                    BroadcastStep::Closed => break,
                }
            }

            incoming = ws_rx.next() => {
                match incoming {
                    Some(Ok(Message::Text(text))) => {
                        last_activity = Instant::now();
                        enum FrameAction {
                            None,
                            RunAcked(RunAckedPayload),
                            HandoffPhase1Acked {
                                handoff_id: String,
                                from_generation: u64,
                                summary_rel_path: String,
                            },
                            HandoffCommitted {
                                handoff_id: String,
                                active_generation: u64,
                            },
                            HandoffFailedAcked {
                                handoff_id: String,
                            },
                        }
                        let res: Result<FrameAction, DomainError> =
                            match serde_json::from_str::<WorkerClientFrame>(&text) {
                                Ok(WorkerClientFrame::Register(_)) => Err(DomainError::validation(
                                    "Worker is already registered on this connection.",
                                )),
                                Ok(WorkerClientFrame::Heartbeat(payload)) => state
                                    .worker
                                    .handle_heartbeat(&session, payload)
                                    .await
                                    .map(|()| FrameAction::None),
                                Ok(WorkerClientFrame::RunStarted {
                                    run_id,
                                    conn_epoch,
                                    generation,
                                }) => state
                                    .worker
                                    .handle_run_started(&session, &run_id, conn_epoch, generation)
                                    .await
                                    .map(|()| FrameAction::None),
                                Ok(WorkerClientFrame::RunStreamDelta {
                                    run_id,
                                    conn_epoch,
                                    generation,
                                    delta,
                                }) => state
                                    .worker
                                    .handle_run_stream_delta(
                                        &session,
                                        &run_id,
                                        conn_epoch,
                                        generation,
                                        delta,
                                    )
                                    .await
                                    .map(|()| FrameAction::None),
                                Ok(WorkerClientFrame::RunCompleted(payload)) => {
                                    let rid = payload.run_id.clone();
                                    match state.worker.handle_run_completed(&session, payload).await
                                    {
                                        Ok(outcome) => Ok(FrameAction::RunAcked(RunAckedPayload {
                                            run_id: rid.clone(),
                                            status: outcome.status,
                                        })),
                                        Err(err) => Err(attach_run_error_details(err, &rid)),
                                    }
                                }
                                Ok(WorkerClientFrame::RunFailed {
                                    run_id,
                                    conn_epoch,
                                    generation,
                                    error_message,
                                }) => {
                                    let rid = run_id.clone();
                                    state
                                        .worker
                                        .handle_run_failed(
                                            &session,
                                            &run_id,
                                            conn_epoch,
                                            generation,
                                            error_message,
                                        )
                                        .await
                                        .map(|status| {
                                            FrameAction::RunAcked(RunAckedPayload {
                                                run_id,
                                                status,
                                            })
                                        })
                                        .map_err(|err| attach_run_error_details(err, &rid))
                                }
                                Ok(WorkerClientFrame::HandoffPhase1Saved {
                                    handoff_id,
                                    conn_epoch,
                                    from_generation,
                                    summary_rel_path,
                                    cowork_linked,
                                    trigger_kind,
                                    summary_md,
                                    room_id,
                                }) => {
                                    let hid = handoff_id.clone();
                                    state
                                        .handoff
                                        .handle_phase1_saved(
                                            &session,
                                            handoff_id,
                                            conn_epoch,
                                            from_generation,
                                            summary_rel_path,
                                            cowork_linked,
                                            trigger_kind,
                                            summary_md,
                                            room_id,
                                        )
                                        .await
                                        .map(|out| FrameAction::HandoffPhase1Acked {
                                            handoff_id: out.handoff_id,
                                            from_generation: out.from_generation,
                                            summary_rel_path: out.summary_rel_path,
                                        })
                                        .map_err(|err| attach_handoff_error_details(err, &hid))
                                }
                                Ok(WorkerClientFrame::HandoffCommit {
                                    handoff_id,
                                    conn_epoch,
                                    from_generation,
                                    new_session_handle,
                                }) => {
                                    let hid = handoff_id.clone();
                                    state
                                        .handoff
                                        .handle_commit(
                                            &session,
                                            handoff_id,
                                            conn_epoch,
                                            from_generation,
                                            new_session_handle,
                                        )
                                        .await
                                        .map(|out| FrameAction::HandoffCommitted {
                                            handoff_id: out.handoff_id,
                                            active_generation: out.active_generation,
                                        })
                                        .map_err(|err| attach_handoff_error_details(err, &hid))
                                }
                                Ok(WorkerClientFrame::HandoffFailed {
                                    handoff_id,
                                    conn_epoch,
                                    from_generation,
                                    error_message,
                                }) => {
                                    let hid = handoff_id.clone();
                                    state
                                        .handoff
                                        .handle_failed(
                                            &session,
                                            handoff_id,
                                            conn_epoch,
                                            from_generation,
                                            error_message,
                                        )
                                        .await
                                        .map(|()| FrameAction::HandoffFailedAcked {
                                            handoff_id: hid.clone(),
                                        })
                                        .map_err(|err| attach_handoff_error_details(err, &hid))
                                }
                                Err(err) => Err(DomainError::validation(format!(
                                    "Invalid WS /ws/worker client frame: {err}"
                                ))),
                            };

                        match res {
                            Ok(FrameAction::None) => {}
                            Ok(FrameAction::RunAcked(ack)) => {
                                let ack_frame = WorkerServerFrame::RunAcked(ack);
                                if let Ok(msg) = encode_worker_frame(&ack_frame) {
                                    if ctrl_tx.try_send(msg).is_err() {
                                        break;
                                    }
                                }
                                if session.mode == WorkerMode::Daemon {
                                    spawn_handoff_or_drain(
                                        state.handoff.clone(),
                                        state.worker.clone(),
                                        session.worker_id.clone(),
                                    );
                                }
                            }
                            Ok(FrameAction::HandoffPhase1Acked {
                                handoff_id,
                                from_generation,
                                summary_rel_path,
                            }) => {
                                let frame = WorkerServerFrame::HandoffPhase1Acked {
                                    handoff_id,
                                    from_generation,
                                    summary_rel_path,
                                };
                                if let Ok(msg) = encode_worker_frame(&frame) {
                                    if ctrl_tx.try_send(msg).is_err() {
                                        break;
                                    }
                                }
                            }
                            Ok(FrameAction::HandoffCommitted {
                                handoff_id,
                                active_generation,
                            }) => {
                                let frame = WorkerServerFrame::HandoffCommitted {
                                    handoff_id,
                                    active_generation,
                                };
                                if let Ok(msg) = encode_worker_frame(&frame) {
                                    if ctrl_tx.try_send(msg).is_err() {
                                        break;
                                    }
                                }
                                if session.mode == WorkerMode::Daemon {
                                    spawn_drain_next_queued_run(
                                        state.worker.clone(),
                                        session.worker_id.clone(),
                                    );
                                }
                            }
                            Ok(FrameAction::HandoffFailedAcked { handoff_id }) => {
                                let frame = WorkerServerFrame::HandoffFailedAcked { handoff_id };
                                if let Ok(msg) = encode_worker_frame(&frame) {
                                    if ctrl_tx.try_send(msg).is_err() {
                                        break;
                                    }
                                }
                                if session.mode == WorkerMode::Daemon {
                                    spawn_drain_next_queued_run(
                                        state.worker.clone(),
                                        session.worker_id.clone(),
                                    );
                                }
                            }
                            Err(err) => {
                                let is_stale = err.code == ErrorCode::ErrStaleConnection;
                                let err_frame = WorkerServerFrame::Error(err.to_envelope().error);
                                if is_stale {
                                    if let Some(tx) = terminal_tx.take() {
                                        let term = match encode_worker_frame(&err_frame) {
                                            Ok(msg) => WorkerOutboundTerminal::ErrorAndClose(msg),
                                            Err(_) => WorkerOutboundTerminal::Revoked,
                                        };
                                        let _ = tx.send(term);
                                    }
                                    break;
                                } else if let Ok(msg) = encode_worker_frame(&err_frame) {
                                    let _ = ctrl_tx.try_send(msg);
                                }
                            }
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        last_activity = Instant::now();
                        if ctrl_tx.try_send(Message::Pong(payload)).is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Pong(_))) | Some(Ok(Message::Binary(_))) => {
                        last_activity = Instant::now();
                    }
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                        break;
                    }
                }
            }
        }
    }

    drop(ctrl_tx);
    if tokio::time::timeout(
        WS_TERMINAL_FLUSH_TIMEOUT + Duration::from_millis(50),
        &mut writer_handle,
    )
    .await
    .is_err()
    {
        writer_handle.abort();
        let _ = writer_handle.await;
    }
    drop(ws_rx);

    let _ = state
        .worker
        .detach_and_disconnect(&session.worker_id, &session.connection_id)
        .await;
    drop_guard.disarm();
}

fn attach_run_error_details(mut err: DomainError, run_id: &str) -> DomainError {
    let retryable = matches!(
        err.code,
        ErrorCode::ErrInternal | ErrorCode::ErrInsufficientStorage
    );
    if !err.details.is_object() {
        err.details = serde_json::json!({});
    }
    if let Some(obj) = err.details.as_object_mut() {
        obj.insert(
            "run_id".to_owned(),
            serde_json::Value::String(run_id.to_owned()),
        );
        obj.insert("retryable".to_owned(), serde_json::Value::Bool(retryable));
    }
    err
}

fn attach_handoff_error_details(mut err: DomainError, handoff_id: &str) -> DomainError {
    let retryable = matches!(
        err.code,
        ErrorCode::ErrInternal | ErrorCode::ErrInsufficientStorage
    );
    if !err.details.is_object() {
        err.details = serde_json::json!({});
    }
    if let Some(obj) = err.details.as_object_mut() {
        obj.insert(
            "handoff_id".to_owned(),
            serde_json::Value::String(handoff_id.to_owned()),
        );
        obj.insert("retryable".to_owned(), serde_json::Value::Bool(retryable));
    }
    err
}

fn spawn_handoff_or_drain(
    handoff_svc: HandoffService,
    worker_svc: WorkerService,
    worker_id: String,
) {
    tokio::spawn(async move {
        match handoff_svc.dispatch_scheduled_if_idle(&worker_id).await {
            Ok(true) => return,
            Ok(false) => {}
            Err(err) => {
                tracing::warn!(
                    worker_id = %worker_id,
                    error = %err,
                    "failed to check or dispatch scheduled handoff"
                );
            }
        }
        if let Err(err) = worker_svc.drain_next_queued_run(&worker_id).await {
            tracing::warn!(
                worker_id = %worker_id,
                error = %err,
                "failed to drain next queued worker run"
            );
        }
    });
}

fn spawn_drain_next_queued_run(worker_svc: WorkerService, worker_id: String) {
    tokio::spawn(async move {
        if let Err(err) = worker_svc.drain_next_queued_run(&worker_id).await {
            tracing::warn!(
                worker_id = %worker_id,
                error = %err,
                "failed to drain next queued worker run"
            );
        }
    });
}

enum WorkerOutboundTerminal {
    Revoked,
    BackpressureReset,
    HeartbeatTimeout,
    ErrorAndClose(Message),
}

#[allow(clippy::too_many_arguments)]
async fn run_worker_ws_outbound_writer<S>(
    mut ws_tx: S,
    mut outbound_rx: WorkerOutboundReceiver,
    mut ctrl_rx: mpsc::Receiver<Message>,
    revoke_token: CancellationToken,
    outbound_disconnect_token: CancellationToken,
    mut terminal_rx: oneshot::Receiver<WorkerOutboundTerminal>,
    write_timeout: Duration,
    terminal_timeout: Duration,
) where
    S: SinkExt<Message> + Unpin,
{
    loop {
        tokio::select! {
            biased;

            () = revoke_token.cancelled() => {
                send_worker_terminal_close(&mut ws_tx, WorkerOutboundTerminal::Revoked, terminal_timeout).await;
                return;
            }

            () = outbound_disconnect_token.cancelled() => {
                let kind = if revoke_token.is_cancelled() {
                    WorkerOutboundTerminal::Revoked
                } else {
                    WorkerOutboundTerminal::BackpressureReset
                };
                send_worker_terminal_close(&mut ws_tx, kind, terminal_timeout).await;
                return;
            }

            term = &mut terminal_rx => {
                if let Ok(kind) = term {
                    send_worker_terminal_close(&mut ws_tx, kind, terminal_timeout).await;
                }
                return;
            }

            maybe_ctrl = ctrl_rx.recv() => {
                let Some(msg) = maybe_ctrl else {
                    return;
                };
                if !write_worker_msg_cancellable(&mut ws_tx, msg, &outbound_disconnect_token, write_timeout).await {
                    if outbound_disconnect_token.is_cancelled() {
                        let kind = if revoke_token.is_cancelled() {
                            WorkerOutboundTerminal::Revoked
                        } else {
                            WorkerOutboundTerminal::BackpressureReset
                        };
                        send_worker_terminal_close(&mut ws_tx, kind, terminal_timeout).await;
                    }
                    return;
                }
            }

            maybe_frame = outbound_rx.recv() => {
                let Some(frame) = maybe_frame else {
                    // Gate forcibly closed/detached: distinguish credential revocation (`4001`)
                    // from queue saturation backpressure reset (`4002`) (`REQ-047 R3`).
                    let kind = if revoke_token.is_cancelled() {
                        WorkerOutboundTerminal::Revoked
                    } else {
                        WorkerOutboundTerminal::BackpressureReset
                    };
                    send_worker_terminal_close(&mut ws_tx, kind, terminal_timeout).await;
                    return;
                };
                let Ok(msg) = encode_worker_frame(&frame) else {
                    return;
                };
                if !write_worker_msg_cancellable(&mut ws_tx, msg, &outbound_disconnect_token, write_timeout).await {
                    if outbound_disconnect_token.is_cancelled() {
                        let kind = if revoke_token.is_cancelled() {
                            WorkerOutboundTerminal::Revoked
                        } else {
                            WorkerOutboundTerminal::BackpressureReset
                        };
                        send_worker_terminal_close(&mut ws_tx, kind, terminal_timeout).await;
                    }
                    return;
                }
            }
        }
    }
}

async fn write_worker_msg_cancellable<S>(
    ws_tx: &mut S,
    msg: Message,
    disconnect_cancel: &CancellationToken,
    write_timeout: Duration,
) -> bool
where
    S: SinkExt<Message> + Unpin,
{
    tokio::select! {
        biased;
        () = disconnect_cancel.cancelled() => false,
        res = tokio::time::timeout(write_timeout, ws_tx.send(msg)) => {
            matches!(res, Ok(Ok(())))
        }
    }
}

async fn send_worker_terminal_close<S>(
    ws_tx: &mut S,
    kind: WorkerOutboundTerminal,
    terminal_timeout: Duration,
) where
    S: SinkExt<Message> + Unpin,
{
    let deadline = tokio::time::Instant::now() + terminal_timeout;
    let frame = match kind {
        WorkerOutboundTerminal::Revoked => CloseFrame {
            code: 4001,
            reason: "worker session revoked, kicked, or superseded".into(),
        },
        WorkerOutboundTerminal::BackpressureReset => CloseFrame {
            code: 4002,
            reason: "outbound queue saturated; reconnect to reconcile".into(),
        },
        WorkerOutboundTerminal::HeartbeatTimeout => CloseFrame {
            code: 1001,
            reason: "heartbeat timeout".into(),
        },
        WorkerOutboundTerminal::ErrorAndClose(err_msg) => {
            let _ = tokio::time::timeout_at(deadline, ws_tx.send(err_msg)).await;
            CloseFrame {
                code: 4001,
                reason: "stale worker connection".into(),
            }
        }
    };
    let _ = tokio::time::timeout_at(deadline, ws_tx.send(Message::Close(Some(frame)))).await;
}

async fn send_worker_error_and_close<S>(ws_tx: &mut S, err: &DomainError, write_timeout: Duration)
where
    S: SinkExt<Message> + Unpin,
{
    let frame = WorkerServerFrame::Error(err.to_envelope().error);
    if let Ok(msg) = encode_worker_frame(&frame) {
        let _ = tokio::time::timeout(write_timeout, ws_tx.send(msg)).await;
    }
    let _ = tokio::time::timeout(
        WS_TERMINAL_FLUSH_TIMEOUT,
        ws_tx.send(Message::Close(Some(CloseFrame {
            code: 1008,
            reason: err.code.as_str().into(),
        }))),
    )
    .await;
}

fn encode_worker_frame(frame: &WorkerServerFrame) -> Result<Message, serde_json::Error> {
    serde_json::to_string(frame).map(|json| Message::Text(json.into()))
}

/// Handles `GET /ws/ui` upgrades for authenticated Human (`Admin` | `Member`) clients
/// (`interface_contract.md` §3.1, `FR-019`).
pub async fn ws_ui_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
    ws: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Result<Response, ApiError> {
    // Never accept tokens in URL query strings (`interface_contract.md` §3.1).
    if let Some(q) = raw_query.as_deref() {
        for pair in q.split('&') {
            let key = pair.split('=').next().unwrap_or("").trim();
            if key.eq_ignore_ascii_case("token") || key.eq_ignore_ascii_case("access_token") {
                return Err(ApiError(DomainError::validation(
                    "Credentials must not be passed in WS query parameters; use Cookie or Authorization header.",
                )));
            }
        }
    }

    // Enforce Human authentication (`401`/`403`) BEFORE validating WebSocket upgrade headers so
    // unauthenticated plain HTTP probes to `/ws/ui` always receive `401` (`US-001 AC-4`).
    let auth_headers = extract_auth_headers(&headers, &Method::GET);
    let _ = state
        .auth
        .authenticate_request(&auth_headers, RouteAuthTier::Human)
        .await?;

    let ws = ws.map_err(|err| {
        ApiError(DomainError::validation(format!(
            "WS /ws/ui requires valid WebSocket upgrade headers: {err}"
        )))
    })?;

    let registration = state.auth.register_human_ws(&auth_headers, None).await?;
    let guard = HumanWsDropGuard {
        auth: state.auth.clone(),
        ws_conn_id: registration.ws_conn_id.clone(),
    };

    Ok(ws.on_upgrade(move |socket| serve_human_ui_socket(state, registration, guard, socket)))
}

async fn serve_human_ui_socket(
    state: Arc<AppState>,
    registration: HumanWsRegistration,
    _drop_guard: HumanWsDropGuard,
    socket: WebSocket,
) {
    // Subscribe BEFORE building the initial snapshot so zero committed events are lost in the gap.
    let mut event_rx = state.events.subscribe_events();

    let actor = ActorContext::Human {
        human_id: registration.identity.human_id.clone(),
        display_name: registration.identity.display_name.clone(),
        role: registration.identity.role,
    };
    let humans_online = state.auth.online_humans();

    // Race lazy lock expiry sweep + initial snapshot build against session cancellation (`REQ-027 R3`, `ADR-004`).
    let snapshot = tokio::select! {
        biased;
        () = registration.cancel_token.cancelled() => return,
        res = async {
            let _ = state.lock.sweep_expired().await;
            state.room.build_ui_snapshot(&actor, registration.identity.clone(), humans_online).await
        } => {
            match res {
                Ok(snap) => snap,
                Err(err) => {
                    tracing::warn!(error = %err, "failed to build WS /ws/ui snapshot.init");
                    return;
                }
            }
        }
    };

    let (ws_tx, mut ws_rx) = socket.split();
    let (out_tx, out_rx) = mpsc::channel::<Message>(WS_OUTBOUND_QUEUE_CAPACITY);
    let (terminal_tx, terminal_rx) = oneshot::channel::<OutboundTerminal>();
    let mut terminal_tx = Some(terminal_tx);

    let mut writer_handle = tokio::spawn(run_ws_outbound_writer(
        ws_tx,
        out_rx,
        registration.cancel_token.clone(),
        terminal_rx,
        Duration::from_secs(WS_WRITE_TIMEOUT_SEC),
        WS_TERMINAL_FLUSH_TIMEOUT,
    ));

    // Queue `snapshot.init` through the bounded cancel-safe outbound writer task.
    let Ok(snapshot_msg) = encode_ui_frame(&UiServerFrame::SnapshotInit(snapshot)) else {
        writer_handle.abort();
        let _ = writer_handle.await;
        return;
    };
    if out_tx.try_send(snapshot_msg).is_err() {
        writer_handle.abort();
        let _ = writer_handle.await;
        return;
    }

    let mut ping_interval = tokio::time::interval(Duration::from_secs(WS_PING_INTERVAL_SEC));
    ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Skip the immediate first tick so ping fires after WS_PING_INTERVAL_SEC.
    ping_interval.tick().await;

    let mut last_activity = Instant::now();
    let timeout = Duration::from_secs(WS_DISCONNECT_TIMEOUT_SEC);

    loop {
        tokio::select! {
            biased;

            () = registration.cancel_token.cancelled() => {
                if let Some(tx) = terminal_tx.take() {
                    let _ = tx.send(OutboundTerminal::Revoked);
                }
                break;
            }

            () = out_tx.closed() => {
                // Outbound writer task exited due to broken pipe or write timeout.
                break;
            }

            _ = ping_interval.tick() => {
                if last_activity.elapsed() >= timeout {
                    if let Some(tx) = terminal_tx.take() {
                        let _ = tx.send(OutboundTerminal::HeartbeatTimeout);
                    }
                    break;
                }
                match out_tx.try_send(Message::Ping(Vec::new().into())) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        if let Some(tx) = terminal_tx.take() {
                            let _ = tx.send(OutboundTerminal::Resync {
                                skipped_events: 1,
                                reason: "slow_consumer_backpressure",
                            });
                        }
                        break;
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => break,
                }
            }

            event_res = recv_broadcast(&mut event_rx) => {
                match event_res {
                    BroadcastStep::Event(event) => {
                        if let Some(frame) = domain_event_to_ui_frame(event) {
                            let Ok(msg) = encode_ui_frame(&frame) else {
                                break;
                            };
                            match out_tx.try_send(msg) {
                                Ok(()) => {}
                                Err(mpsc::error::TrySendError::Full(_)) => {
                                    tracing::warn!(
                                        ws_conn_id = %registration.ws_conn_id,
                                        "WS /ws/ui outbound queue full; signaling resync.required and closing with 4002"
                                    );
                                    if let Some(tx) = terminal_tx.take() {
                                        let _ = tx.send(OutboundTerminal::Resync {
                                            skipped_events: 1,
                                            reason: "slow_consumer_backpressure",
                                        });
                                    }
                                    break;
                                }
                                Err(mpsc::error::TrySendError::Closed(_)) => break,
                            }
                        }
                    }
                    BroadcastStep::Lagged(skipped) => {
                        tracing::warn!(
                            ws_conn_id = %registration.ws_conn_id,
                            skipped,
                            "WS /ws/ui client lagged behind event broadcast; sending resync.required and closing with 4002"
                        );
                        if let Some(tx) = terminal_tx.take() {
                            let _ = tx.send(OutboundTerminal::Resync {
                                skipped_events: skipped,
                                reason: "event_buffer_lagged",
                            });
                        }
                        break;
                    }
                    BroadcastStep::Closed => break,
                }
            }

            incoming = ws_rx.next() => {
                match incoming {
                    Some(Ok(Message::Text(text))) => {
                        last_activity = Instant::now();
                        match serde_json::from_str::<UiClientFrame>(&text) {
                            Ok(UiClientFrame::RoomSubscribe { room_id }) => {
                                let lookup = tokio::select! {
                                    biased;
                                    () = registration.cancel_token.cancelled() => {
                                        if let Some(tx) = terminal_tx.take() {
                                            let _ = tx.send(OutboundTerminal::Revoked);
                                        }
                                        break;
                                    }
                                    res = state.room.get_room(&actor, &room_id) => res,
                                };
                                if lookup.is_ok() {
                                    state.auth.update_human_ws_active_room(
                                        &registration.ws_conn_id,
                                        Some(room_id),
                                    );
                                }
                            }
                            Err(err) => {
                                tracing::debug!(
                                    ws_conn_id = %registration.ws_conn_id,
                                    error = %err,
                                    "ignoring invalid WS /ws/ui client frame"
                                );
                            }
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        last_activity = Instant::now();
                        match out_tx.try_send(Message::Pong(payload)) {
                            Ok(()) => {}
                            Err(mpsc::error::TrySendError::Full(_)) => {
                                if let Some(tx) = terminal_tx.take() {
                                    let _ = tx.send(OutboundTerminal::Resync {
                                        skipped_events: 1,
                                        reason: "slow_consumer_backpressure",
                                    });
                                }
                                break;
                            }
                            Err(mpsc::error::TrySendError::Closed(_)) => break,
                        }
                    }
                    Some(Ok(Message::Pong(_))) => {
                        last_activity = Instant::now();
                    }
                    Some(Ok(Message::Binary(_))) => {
                        last_activity = Instant::now();
                    }
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                        break;
                    }
                }
            }
        }
    }

    drop(out_tx);
    // Allow at most a brief bounded window for any terminal Close/resync flush; if the socket is
    // stalled, abort unconditionally so `ws_tx` & `ws_rx` drop and `_drop_guard` cleans Presence.
    if tokio::time::timeout(
        WS_TERMINAL_FLUSH_TIMEOUT + Duration::from_millis(50),
        &mut writer_handle,
    )
    .await
    .is_err()
    {
        writer_handle.abort();
        let _ = writer_handle.await;
    }
    drop(ws_rx);
}

enum OutboundTerminal {
    Revoked,
    HeartbeatTimeout,
    Resync {
        skipped_events: u64,
        reason: &'static str,
    },
}

async fn run_ws_outbound_writer<S>(
    mut ws_tx: S,
    mut out_rx: mpsc::Receiver<Message>,
    session_cancel: CancellationToken,
    mut terminal_rx: oneshot::Receiver<OutboundTerminal>,
    write_timeout: Duration,
    terminal_timeout: Duration,
) where
    S: SinkExt<Message> + Unpin,
{
    loop {
        tokio::select! {
            biased;

            () = session_cancel.cancelled() => {
                send_terminal_frames(&mut ws_tx, OutboundTerminal::Revoked, &session_cancel, terminal_timeout).await;
                return;
            }

            term = &mut terminal_rx => {
                if let Ok(kind) = term {
                    send_terminal_frames(&mut ws_tx, kind, &session_cancel, terminal_timeout).await;
                }
                return;
            }

            maybe_msg = out_rx.recv() => {
                let Some(msg) = maybe_msg else {
                    return;
                };

                tokio::select! {
                    biased;

                    () = session_cancel.cancelled() => {
                        // Session revoked while socket write is in-flight/stalled: drop socket
                        // immediately without waiting on TCP backpressure (`REQ-027 R3`).
                        return;
                    }

                    term = &mut terminal_rx => {
                        if let Ok(kind) = term {
                            send_terminal_frames(&mut ws_tx, kind, &session_cancel, terminal_timeout).await;
                        }
                        return;
                    }

                    res = tokio::time::timeout(write_timeout, ws_tx.send(msg)) => {
                        match res {
                            Ok(Ok(())) => {}
                            Ok(Err(_)) | Err(_) => return,
                        }
                    }
                }
            }
        }
    }
}

async fn send_terminal_frames<S>(
    ws_tx: &mut S,
    kind: OutboundTerminal,
    session_cancel: &CancellationToken,
    terminal_timeout: Duration,
) where
    S: SinkExt<Message> + Unpin,
{
    let deadline = tokio::time::Instant::now() + terminal_timeout;
    match kind {
        OutboundTerminal::Revoked => {
            let _ = tokio::time::timeout_at(
                deadline,
                ws_tx.send(Message::Close(Some(CloseFrame {
                    code: 4001,
                    reason: "session revoked or expired".into(),
                }))),
            )
            .await;
        }
        OutboundTerminal::HeartbeatTimeout => {
            tokio::select! {
                biased;
                () = session_cancel.cancelled() => {}
                _ = tokio::time::timeout_at(
                    deadline,
                    ws_tx.send(Message::Close(Some(CloseFrame {
                        code: 1001,
                        reason: "heartbeat timeout".into(),
                    }))),
                ) => {}
            }
        }
        OutboundTerminal::Resync {
            skipped_events,
            reason,
        } => {
            let resync = UiServerFrame::ResyncRequired {
                skipped_events,
                reason: reason.to_owned(),
            };
            if let Ok(msg) = encode_ui_frame(&resync) {
                tokio::select! {
                    biased;
                    () = session_cancel.cancelled() => return,
                    res = tokio::time::timeout_at(deadline, ws_tx.send(msg)) => {
                        if !matches!(res, Ok(Ok(()))) {
                            return;
                        }
                    }
                }
            }
            tokio::select! {
                biased;
                () = session_cancel.cancelled() => {}
                _ = tokio::time::timeout_at(
                    deadline,
                    ws_tx.send(Message::Close(Some(CloseFrame {
                        code: 4002,
                        reason: "event buffer lagged; reconnect and resync via after_seq".into(),
                    }))),
                ) => {}
            }
        }
    }
}

// The step is matched as soon as it is received, so boxing would only add an allocation per event
// and stop the worker loop from matching the event variants directly.
#[allow(clippy::large_enum_variant)]
enum BroadcastStep {
    Event(DomainEvent),
    Lagged(u64),
    Closed,
}

async fn recv_broadcast(
    rx: &mut Option<tokio::sync::broadcast::Receiver<DomainEvent>>,
) -> BroadcastStep {
    match rx {
        Some(receiver) => match receiver.recv().await {
            Ok(ev) => BroadcastStep::Event(ev),
            Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => BroadcastStep::Lagged(n),
            Err(tokio::sync::broadcast::error::RecvError::Closed) => BroadcastStep::Closed,
        },
        None => std::future::pending().await,
    }
}

fn encode_ui_frame(frame: &UiServerFrame) -> Result<Message, serde_json::Error> {
    serde_json::to_string(frame).map(|json| Message::Text(json.into()))
}

fn domain_event_to_ui_frame(event: DomainEvent) -> Option<UiServerFrame> {
    match event {
        DomainEvent::HumanPresenceUpdated(humans_online) => {
            Some(UiServerFrame::HumanPresenceUpdated { humans_online })
        }
        DomainEvent::RoomUpdated(room) => Some(UiServerFrame::RoomUpdated(room)),
        DomainEvent::AmbientUpdated {
            room_id,
            ambient_worker_ids,
        } => Some(UiServerFrame::AmbientUpdated {
            room_id,
            ambient_worker_count: u32::try_from(ambient_worker_ids.len()).unwrap_or(u32::MAX),
            ambient_worker_ids,
        }),
        DomainEvent::MessagePosted(msg) => Some(UiServerFrame::MessageCreated(msg)),
        DomainEvent::MessageStreamDelta {
            run_id,
            room_id,
            thread_id,
            worker_id,
            delta,
        } => Some(UiServerFrame::MessageStreamDelta {
            run_id,
            room_id,
            thread_id,
            worker_id,
            delta,
        }),
        DomainEvent::ThreadCreated(thread) => Some(UiServerFrame::ThreadCreated(thread)),
        DomainEvent::ThreadStateChanged(thread) => Some(UiServerFrame::ThreadUpdated(thread)),
        DomainEvent::MissionTasksUpdated { thread_id } => {
            Some(UiServerFrame::MissionTasksUpdated { thread_id })
        }
        DomainEvent::WorkerPresenceChanged(worker) => Some(UiServerFrame::WorkerUpdated(worker)),
        DomainEvent::WorkerRunUpdated(run) => Some(UiServerFrame::WorkerRunUpdated(*run)),
        DomainEvent::LockStateChanged {
            locks,
            waiters,
            revision,
        } => Some(UiServerFrame::LockUpdated {
            locks,
            waiters,
            revision,
        }),
        DomainEvent::LockPromoted { .. } => None,
        DomainEvent::KillSwitchChanged { state, .. } => {
            Some(UiServerFrame::KillSwitchUpdated(state))
        }
        DomainEvent::HandoffUpdated {
            worker_id,
            handoff_id,
            status,
        } => Some(UiServerFrame::HandoffUpdated {
            worker_id,
            handoff_id,
            status,
        }),
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use std::time::{Duration, Instant};

    use axum::extract::ws::Message;
    use futures_util::Sink;
    use tokio::sync::{mpsc, oneshot};
    use tokio_util::sync::CancellationToken;

    use super::{OutboundTerminal, run_ws_outbound_writer};

    /// Deterministic test sink whose `poll_ready` / `poll_flush` permanently return `Pending`,
    /// simulating a completely full kernel TCP send buffer on a stalled WebSocket peer (`REQ-027 R3`).
    struct StalledSink;

    impl Sink<Message> for StalledSink {
        type Error = std::io::Error;

        fn poll_ready(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Pending
        }

        fn start_send(self: Pin<&mut Self>, _item: Message) -> Result<(), Self::Error> {
            Ok(())
        }

        fn poll_flush(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Pending
        }

        fn poll_close(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Pending
        }
    }

    #[tokio::test]
    async fn ws_outbound_writer_exits_promptly_on_revoke_lag_and_timeout_when_sink_stalls() {
        // 1. Revoke (`session_cancel`) while sink is permanently stalled -> exits immediately (<200ms).
        {
            let (out_tx, out_rx) = mpsc::channel(8);
            let cancel = CancellationToken::new();
            let (_term_tx, term_rx) = oneshot::channel();
            let writer = tokio::spawn(run_ws_outbound_writer(
                StalledSink,
                out_rx,
                cancel.clone(),
                term_rx,
                Duration::from_secs(30),
                Duration::from_millis(80),
            ));
            out_tx
                .send(Message::Text("stalled-payload".into()))
                .await
                .expect("enqueue");
            tokio::time::sleep(Duration::from_millis(20)).await;

            let started = Instant::now();
            cancel.cancel();
            tokio::time::timeout(Duration::from_millis(500), writer)
                .await
                .expect("revoked writer must not hang on stalled sink")
                .expect("join");
            assert!(started.elapsed() < Duration::from_millis(250));
        }

        // 2. Lag (`OutboundTerminal::Resync`) while sink is permanently stalled -> exits within
        //    bounded `terminal_timeout` rather than hanging forever.
        {
            let (out_tx, out_rx) = mpsc::channel(8);
            let cancel = CancellationToken::new();
            let (term_tx, term_rx) = oneshot::channel();
            let writer = tokio::spawn(run_ws_outbound_writer(
                StalledSink,
                out_rx,
                cancel,
                term_rx,
                Duration::from_secs(30),
                Duration::from_millis(80),
            ));
            out_tx
                .send(Message::Text("stalled-payload".into()))
                .await
                .expect("enqueue");
            tokio::time::sleep(Duration::from_millis(20)).await;

            let _ = term_tx.send(OutboundTerminal::Resync {
                skipped_events: 10,
                reason: "event_buffer_lagged",
            });
            tokio::time::timeout(Duration::from_millis(500), writer)
                .await
                .expect("lagged writer must exit within bounded terminal_timeout on stalled sink")
                .expect("join");
        }

        // 3. Stalled write with no revoke/lag -> exits automatically upon `write_timeout`.
        {
            let (out_tx, out_rx) = mpsc::channel(8);
            let cancel = CancellationToken::new();
            let (_term_tx, term_rx) = oneshot::channel();
            let writer = tokio::spawn(run_ws_outbound_writer(
                StalledSink,
                out_rx,
                cancel,
                term_rx,
                Duration::from_millis(80),
                Duration::from_millis(50),
            ));
            out_tx
                .send(Message::Text("stalled-payload".into()))
                .await
                .expect("enqueue");
            tokio::time::timeout(Duration::from_millis(500), writer)
                .await
                .expect("stalled writer must exit automatically after write_timeout")
                .expect("join");
        }
    }

    #[tokio::test]
    async fn worker_outbound_writer_sends_4002_on_saturation_and_4001_on_credential_revocation() {
        use std::sync::{Arc, Mutex};

        use nexus_protocol::ws::{CancelReason, DispatchRequestPayload};
        use nexus_protocol::{ExecutionMode, RunTriggerKind};

        use super::run_worker_ws_outbound_writer;
        use crate::domain::model::HubConfig;
        use crate::infra::store::HubStore;
        use crate::state::AppState;

        struct RecordingSink {
            frames: Arc<Mutex<Vec<Message>>>,
        }

        impl futures_util::Sink<Message> for RecordingSink {
            type Error = std::io::Error;

            fn poll_ready(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<Result<(), Self::Error>> {
                Poll::Ready(Ok(()))
            }

            fn start_send(self: Pin<&mut Self>, item: Message) -> Result<(), Self::Error> {
                self.frames.lock().expect("lock").push(item);
                Ok(())
            }

            fn poll_flush(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<Result<(), Self::Error>> {
                Poll::Ready(Ok(()))
            }

            fn poll_close(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<Result<(), Self::Error>> {
                Poll::Ready(Ok(()))
            }
        }

        let store = HubStore::in_memory().expect("store");
        let (state, _pub) = AppState::with_defaults(HubConfig::default(), store);
        let now_str = crate::infra::store::format_utc_ts(state.clock.now_utc());
        state
            .store
            .write(move |tx| {
                tx.execute(
                    "INSERT INTO workers (
                        worker_id, display_name, mode, adapter_kind, model_id,
                        supports_readonly_plan, host_name, os_arch, status,
                        instance_id, connection_id, conn_epoch, active_generation,
                        context_pct, context_metric_kind, turn_count_in_gen,
                        handoff_requested, last_heartbeat_at, updated_at
                     ) VALUES (
                        'sat-w', 'Sat', 'daemon', 'claude_code', 'm',
                        1, 'h', 'os', 'idle',
                        'inst-sat', 'conn-sat', 1, 1,
                        0, 'estimated', 0, 0, ?1, ?1
                     )",
                    rusqlite::params![now_str],
                )
                .expect("seed worker");
                for rid in ["run-sat-1", "run-sat-2"] {
                    tx.execute(
                        "INSERT INTO worker_runs (
                            run_id, worker_id, generation, connection_id,
                            adapter_kind, model_id, room_id, thread_id,
                            trigger_message_id, result_message_id, trigger_kind,
                            mission_phase, mission_task_id, mission_task_revision,
                            mission_task_outcome, origin_actor_type, status,
                            suppressed_no_reply, prompt_preview, created_at
                         ) VALUES (
                            ?1, 'sat-w', 1, 'conn-sat',
                            'claude_code', 'm', 'general', NULL,
                            NULL, NULL, 'mention',
                            NULL, NULL, NULL,
                            NULL, 'human', 'queued',
                            0, 'p', ?2
                         )",
                        rusqlite::params![rid, now_str],
                    )
                    .expect("seed run");
                }
                Ok(())
            })
            .await
            .expect("seed");

        let sample_payload = |rid: &str| DispatchRequestPayload {
            run_id: rid.to_owned(),
            generation: 1,
            execution_mode: ExecutionMode::Normal,
            room_id: "general".to_owned(),
            thread_id: None,
            trigger_kind: RunTriggerKind::Mention,
            mission_phase: None,
            mission_task_id: None,
            mission_task_revision: None,
            prompt_md: "p".to_owned(),
            ambient_policy_md: None,
            recent_context: Vec::new(),
            assigned_skills: Vec::new(),
            session_handle: None,
            blind_mode: false,
        };

        // 1. Saturated cancel triggers ONLY child `outbound_disconnect_token` -> Close 4002 (reconnectable).
        {
            let revoke_token = CancellationToken::new();
            let outbound_disconnect_token = revoke_token.child_token();
            let mut outbound_rx = state
                .dispatch
                .attach_worker_channel_with_capacity(
                    "sat-w",
                    "conn-sat",
                    1,
                    outbound_disconnect_token.clone(),
                )
                .await
                .expect("attach cap 1");

            // Deliver run-sat-1 out of the queue, then fill capacity=1 with run-sat-2.
            state
                .dispatch
                .dispatch_start("sat-w", "run-sat-1", sample_payload("run-sat-1"))
                .await
                .expect("dispatch 1");
            let _ = outbound_rx.try_recv().expect("deliver 1");
            state
                .dispatch
                .dispatch_start("sat-w", "run-sat-2", sample_payload("run-sat-2"))
                .await
                .expect("dispatch 2 fills cap=1");

            // Cancelling run-sat-1 cannot fit in full cap=1 queue -> purges & cancels ONLY child token.
            state
                .dispatch
                .cancel_single_run("sat-w", "run-sat-1", CancelReason::Timeout)
                .await
                .expect("cancel run-sat-1");
            assert!(outbound_disconnect_token.is_cancelled());
            assert!(
                !revoke_token.is_cancelled(),
                "queue saturation must NOT cancel credential revocation token"
            );

            let frames = Arc::new(Mutex::new(Vec::new()));
            let (_ctrl_tx, ctrl_rx) = mpsc::channel(4);
            let (_term_tx, term_rx) = oneshot::channel();
            run_worker_ws_outbound_writer(
                RecordingSink {
                    frames: Arc::clone(&frames),
                },
                outbound_rx,
                ctrl_rx,
                revoke_token,
                outbound_disconnect_token,
                term_rx,
                Duration::from_secs(1),
                Duration::from_millis(250),
            )
            .await;

            let recorded = frames.lock().expect("lock");
            let close_code = recorded.iter().find_map(|m| match m {
                Message::Close(Some(cf)) => Some(cf.code),
                _ => None,
            });
            assert_eq!(
                close_code,
                Some(4002),
                "queue saturation disconnect MUST send Close 4002 (reconnectable), not 4001"
            );
        }

        // 2. Credential revocation (`kick`/`takeover`/`rotate`) cancels `revoke_token` -> Close 4001 (fatal).
        {
            let revoke_token = CancellationToken::new();
            let outbound_disconnect_token = revoke_token.child_token();
            let outbound_rx = state
                .dispatch
                .attach_worker_channel_with_capacity(
                    "sat-w",
                    "conn-sat",
                    1,
                    outbound_disconnect_token.clone(),
                )
                .await
                .expect("attach cap 1");

            revoke_token.cancel();
            let frames = Arc::new(Mutex::new(Vec::new()));
            let (_ctrl_tx, ctrl_rx) = mpsc::channel(4);
            let (_term_tx, term_rx) = oneshot::channel();
            run_worker_ws_outbound_writer(
                RecordingSink {
                    frames: Arc::clone(&frames),
                },
                outbound_rx,
                ctrl_rx,
                revoke_token,
                outbound_disconnect_token,
                term_rx,
                Duration::from_secs(1),
                Duration::from_millis(250),
            )
            .await;

            let recorded = frames.lock().expect("lock");
            let close_code = recorded.iter().find_map(|m| match m {
                Message::Close(Some(cf)) => Some(cf.code),
                _ => None,
            });
            assert_eq!(
                close_code,
                Some(4001),
                "credential revocation / Admin kick MUST send Close 4001 (fatal)"
            );
        }
    }
}
