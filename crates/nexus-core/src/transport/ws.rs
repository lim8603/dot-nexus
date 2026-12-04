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
use nexus_protocol::DomainError;
use nexus_protocol::ws::{UiClientFrame, UiServerFrame};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::domain::model::{ActorContext, DomainEvent};
use crate::service::auth::{AuthService, HumanWsRegistration, RouteAuthTier};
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
        DomainEvent::MessagePosted(msg) => Some(UiServerFrame::MessageCreated(msg)),
        DomainEvent::ThreadStateChanged(thread) => Some(UiServerFrame::ThreadUpdated(thread)),
        DomainEvent::WorkerPresenceChanged(worker) => Some(UiServerFrame::WorkerUpdated(worker)),
        DomainEvent::WorkerRunUpdated(run) => Some(UiServerFrame::WorkerRunUpdated(run)),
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
}
