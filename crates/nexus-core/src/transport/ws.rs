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
    let snapshot = match state
        .room
        .build_ui_snapshot(&actor, registration.identity.clone(), humans_online)
        .await
    {
        Ok(snap) => snap,
        Err(err) => {
            tracing::warn!(error = %err, "failed to build WS /ws/ui snapshot.init");
            return;
        }
    };

    let (mut ws_tx, mut ws_rx) = socket.split();

    if !send_ui_frame(&mut ws_tx, &UiServerFrame::SnapshotInit(snapshot)).await {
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
                let _ = ws_tx.send(Message::Close(Some(CloseFrame {
                    code: 4001,
                    reason: "session revoked or expired".into(),
                }))).await;
                break;
            }

            _ = ping_interval.tick() => {
                if last_activity.elapsed() >= timeout {
                    let _ = ws_tx.send(Message::Close(Some(CloseFrame {
                        code: 1001,
                        reason: "heartbeat timeout".into(),
                    }))).await;
                    break;
                }
                if ws_tx.send(Message::Ping(Vec::new().into())).await.is_err() {
                    break;
                }
            }

            event_res = recv_broadcast(&mut event_rx) => {
                match event_res {
                    BroadcastStep::Event(event) => {
                        if let Some(frame) = domain_event_to_ui_frame(event) {
                            if !send_ui_frame(&mut ws_tx, &frame).await {
                                break;
                            }
                        }
                    }
                    BroadcastStep::Lagged(skipped) => {
                        tracing::warn!(
                            ws_conn_id = %registration.ws_conn_id,
                            skipped,
                            "WS /ws/ui client lagged behind event broadcast; sending resync.required and closing with 4002"
                        );
                        let resync = UiServerFrame::ResyncRequired {
                            skipped_events: skipped,
                            reason: "event_buffer_lagged".to_owned(),
                        };
                        let _ = send_ui_frame(&mut ws_tx, &resync).await;
                        let _ = ws_tx
                            .send(Message::Close(Some(CloseFrame {
                                code: 4002,
                                reason: "event buffer lagged; reconnect and resync via after_seq"
                                    .into(),
                            })))
                            .await;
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
                                if state.room.get_room(&actor, &room_id).await.is_ok() {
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
                        if ws_tx.send(Message::Pong(payload)).await.is_err() {
                            break;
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

async fn send_ui_frame<S>(ws_tx: &mut S, frame: &UiServerFrame) -> bool
where
    S: SinkExt<Message> + Unpin,
{
    let Ok(json) = serde_json::to_string(frame) else {
        return false;
    };
    ws_tx.send(Message::Text(json.into())).await.is_ok()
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
        DomainEvent::KillSwitchChanged { state, .. } => {
            Some(UiServerFrame::KillSwitchUpdated(state))
        }
    }
}
