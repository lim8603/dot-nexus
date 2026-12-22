//! HTTP REST router (`axum`), 3-tier RBAC request extractors, sliding session cookie refresh
//! middleware (`REQ-022 R6`), and canonical `ApiError` -> JSON `ErrorEnvelope` mapping
//! (`ADR-001`, `ADR-002`, `interface_contract.md` §2).
//!
//! Strictly obeys the Pragmatic Hexagonal boundary (`REQ-006 R5`): zero SQL and zero domain
//! invariants are written in handlers; all auth/RBAC/storage logic delegates to `service`.

use std::io::SeekFrom;
use std::sync::{Arc, Mutex as StdMutex};

use axum::body::Body;
use axum::extract::rejection::{JsonRejection, QueryRejection};
use axum::extract::{DefaultBodyLimit, FromRequestParts, Multipart, Path, Query, Request, State};
use axum::http::header::{self, HeaderMap, HeaderName, HeaderValue};
use axum::http::request::Parts;
use axum::http::{Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, delete, get, patch, post, put};
use axum::{Json, Router};
use cap_std::fs::Dir;
use nexus_protocol::{
    AcquireLockRequest, AcquireLockResponse, AmbientWorkersResponse, AttachmentDto,
    AuthModeResponse, CancelLockWaitResponse, ConfirmLockDeliveryRequest,
    ConfirmLockDeliveryResponse, CreateHumanRequest, CreateMissionTaskRequest, CreateRoomRequest,
    CreateThreadRequest, CreateThreadResponse, DecideMissionPlanRequest, DeleteMissionTaskRequest,
    DomainError, ErrorCode, HealthResponse, HumanAccountDto, HumanIdentity, HumanListResponse,
    HumanWithTokenResponse, HumansPresenceResponse, KillSwitchRequest, KillSwitchResponse,
    KillSwitchStateDto, LockListResponse, LoginRequest, LogoutResponse, MessageDto,
    MessageListResponse, MissionTaskMutationResponse, MissionThreadResponse, NoAuthSessionRequest,
    PostMessageRequest, ReadyForMissionApprovalRequest, ReleaseLockRequest, ReleaseLockResponse,
    RenewLockRequest, ReplaceMissionModeratorRequest, ResourceLockDto, ResumeKillSwitchRequest,
    RevokeHumanResponse, RoomListResponse, RoomSummary, SecretToken, SetAmbientWorkerRequest,
    SetRoomBudgetRequest, SetRoomLeaderRequest, TakeoverTicketResponse, ThreadDetailResponse,
    ThreadListResponse, ThreadStatus, ThreadSummary, TransferLeaderRequest, TriggerHandoffRequest,
    TriggerHandoffResponse, UpdateHumanRequest, UpdateMissionTaskRequest, WorkerKickResponse,
    WorkerListResponse, WorkerRunListResponse, WorkerRunStatus, WorkerTokenResponse, new_uuid_v7,
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio_util::io::ReaderStream;

use crate::domain::auth::{
    SESSION_TTL_DAYS, encode_hex_lower, extract_session_cookie, format_clear_session_cookie,
    format_session_cookie,
};
use crate::domain::media::{
    RangeParseResult, classify_media_mime_and_inline_safety, format_content_disposition,
    parse_http_range_header, sanitize_original_filename,
};
use crate::infra::fs::NexusDataDir;
use crate::infra::store::InFlightUploadGuard;
use crate::service::auth::{AuthHeaders, AuthenticatedRequest, RouteAuthTier};
use crate::service::mission::{PlanTransition, TaskEdit};
use crate::service::room::{
    MessageListQuery, PublishedAttachmentCleanup, RoomService, UploadedAttachmentCommit,
};
use crate::service::worker::WorkerRunListQuery;
use crate::state::AppState;
use crate::transport::ui::serve_embedded_ui;
use crate::transport::ws::{WS_UI_PATH, WS_WORKER_PATH, ws_ui_handler, ws_worker_handler};

/// HTTP transport adapter mapping `DomainError` 1:1 to HTTP status code and `ErrorEnvelope`.
#[derive(Debug)]
pub struct ApiError(pub DomainError);

impl From<DomainError> for ApiError {
    fn from(value: DomainError) -> Self {
        Self(value)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = StatusCode::from_u16(self.0.http_status_code())
            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let envelope = self.0.to_envelope();
        (status, Json(envelope)).into_response()
    }
}

/// Request-scoped slot populated by auth extractors when a sliding browser session was extended
/// in SQLite so the response middleware re-emits `Set-Cookie` with refreshed `Max-Age` (`REQ-022 R6`).
#[derive(Clone, Default)]
struct SessionRefreshSlot(Arc<StdMutex<Option<SecretToken>>>);

impl SessionRefreshSlot {
    fn record(&self, cookie: SecretToken) {
        if let Ok(mut guard) = self.0.lock() {
            *guard = Some(cookie);
        }
    }

    fn take(&self) -> Option<SecretToken> {
        self.0.lock().ok().and_then(|mut guard| guard.take())
    }
}

/// Extractor for shared Worker (`dnx_c_`) or Human (`Admin` | `Member`) routes.
#[derive(Debug, Clone)]
pub struct SharedActor(pub AuthenticatedRequest);

/// Extractor for Human-only routes (`Admin` | `Member`; rejects Workers with `403`).
#[derive(Debug, Clone)]
pub struct HumanActor(pub AuthenticatedRequest);

/// Extractor for Admin-only routes (`/api/v1/admin/*`; rejects `Member` and `Worker` with distinct `403`s).
#[derive(Debug, Clone)]
pub struct AdminActor(pub AuthenticatedRequest);

impl FromRequestParts<Arc<AppState>> for SharedActor {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<AppState>,
    ) -> Result<Self, Self::Rejection> {
        let headers = extract_auth_headers(&parts.headers, &parts.method);
        let auth = state
            .auth
            .authenticate_request(&headers, RouteAuthTier::Shared)
            .await?;
        record_session_refresh(parts, &auth);
        Ok(Self(auth))
    }
}

impl FromRequestParts<Arc<AppState>> for HumanActor {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<AppState>,
    ) -> Result<Self, Self::Rejection> {
        let headers = extract_auth_headers(&parts.headers, &parts.method);
        let auth = state
            .auth
            .authenticate_request(&headers, RouteAuthTier::Human)
            .await?;
        record_session_refresh(parts, &auth);
        Ok(Self(auth))
    }
}

impl FromRequestParts<Arc<AppState>> for AdminActor {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<AppState>,
    ) -> Result<Self, Self::Rejection> {
        let headers = extract_auth_headers(&parts.headers, &parts.method);
        let auth = state
            .auth
            .authenticate_request(&headers, RouteAuthTier::Admin)
            .await?;
        record_session_refresh(parts, &auth);
        Ok(Self(auth))
    }
}

fn record_session_refresh(parts: &Parts, auth: &AuthenticatedRequest) {
    if let Some(cookie) = &auth.refreshed_session_cookie {
        if let Some(slot) = parts.extensions.get::<SessionRefreshSlot>() {
            slot.record(cookie.clone());
        }
    }
}

/// Builds the top-level `axum` HTTP router wired to `AppState`.
pub fn build_router(state: Arc<AppState>) -> Router {
    build_router_with(state, Router::new())
}

/// Builds the hub router with host-specific routes under the same session middleware.
pub fn build_router_with(state: Arc<AppState>, host_routes: Router<Arc<AppState>>) -> Router {
    crate::service::dispatch::debate::spawn_timer(Arc::downgrade(&state));
    crate::service::ambient::spawn_coordinator(&state);
    Router::new()
        .merge(host_routes)
        // Public routes (`ADR-002` §4, `interface_contract.md` §2.1)
        .route("/api/v1/health", get(health_handler))
        .route("/api/v1/auth/mode", get(auth_mode_handler))
        .route("/api/v1/auth/login", post(login_handler))
        .route(
            "/api/v1/auth/no-auth-session",
            post(no_auth_session_handler),
        )
        // Human-only routes (`Admin` | `Member`)
        .route("/api/v1/auth/me", get(auth_me_handler))
        .route("/api/v1/auth/logout", post(logout_handler))
        .route("/api/v1/humans/presence", get(humans_presence_handler))
        // Human-only WebSocket (`WS /ws/ui`, `interface_contract.md` §3.1)
        .route(WS_UI_PATH, get(ws_ui_handler))
        // Worker daemon & MCP WebSocket (`WS /ws/worker`, `interface_contract.md` §3.2, `TASK-009`)
        .route(WS_WORKER_PATH, get(ws_worker_handler))
        // Shared Worker (`dnx_c_`) + Human routes (`interface_contract.md` §2.2, §2.5)
        .route("/api/v1/workers", get(list_workers_handler))
        .route(
            "/api/v1/workers/{worker_id}/runs",
            get(list_worker_runs_handler),
        )
        .route(
            "/api/v1/workers/{worker_id}/handoff",
            post(trigger_handoff_handler),
        )
        .route(
            "/api/v1/rooms",
            get(list_rooms_handler).post(create_room_handler),
        )
        .route(
            "/api/v1/rooms/{room_id}/messages",
            get(list_messages_handler).post(post_message_handler),
        )
        .route(
            "/api/v1/rooms/{room_id}/threads",
            get(list_threads_handler).post(create_thread_handler),
        )
        .route("/api/v1/threads/{thread_id}", get(read_thread_handler))
        .route(
            "/api/v1/threads/{thread_id}/tasks",
            post(create_mission_task_handler)
                .patch(update_mission_task_handler)
                .delete(delete_mission_task_handler),
        )
        .route(
            "/api/v1/threads/{thread_id}/ready-for-approval",
            post(ready_for_mission_approval_handler),
        )
        .route(
            "/api/v1/threads/{thread_id}/approve",
            post(approve_mission_handler),
        )
        .route(
            "/api/v1/threads/{thread_id}/resume",
            post(resume_mission_handler),
        )
        .route(
            "/api/v1/threads/{thread_id}/moderator",
            put(replace_mission_moderator_handler),
        )
        .route(
            "/api/v1/threads/{thread_id}/conclude",
            post(conclude_thread_handler),
        )
        .route(
            "/api/v1/rooms/{room_id}/leader/transfer",
            post(transfer_room_leader_handler),
        )
        .route(
            "/api/v1/rooms/{room_id}/files",
            post(upload_room_file_handler).layer(DefaultBodyLimit::disable()),
        )
        .route("/api/v1/files/{attachment_id}", get(download_file_handler))
        // Shared resource locks & FIFO queue (`interface_contract.md` §2.4, `ADR-004`, `TASK-006`)
        .route("/api/v1/locks", get(list_locks_handler))
        .route(
            "/api/v1/locks/{resource}/acquire",
            post(acquire_lock_handler),
        )
        .route("/api/v1/locks/{resource}/renew", post(renew_lock_handler))
        .route(
            "/api/v1/locks/{resource}/release",
            post(release_lock_handler),
        )
        .route(
            "/api/v1/locks/{resource}/confirm",
            post(confirm_lock_delivery_handler),
        )
        .route(
            "/api/v1/locks/{resource}/wait",
            delete(cancel_lock_wait_handler),
        )
        // Admin-only routes (`/api/v1/admin/*`)
        .route(
            "/api/v1/admin/humans",
            get(admin_list_humans_handler).post(admin_create_human_handler),
        )
        .route(
            "/api/v1/admin/humans/{human_id}",
            patch(admin_update_human_handler),
        )
        .route(
            "/api/v1/admin/humans/{human_id}/rotate-token",
            post(admin_rotate_human_token_handler),
        )
        .route(
            "/api/v1/admin/humans/{human_id}/revoke",
            post(admin_revoke_human_handler),
        )
        .route(
            "/api/v1/admin/workers/{worker_id}/token",
            post(admin_issue_worker_token_handler),
        )
        .route(
            "/api/v1/admin/workers/{worker_id}/kick",
            post(admin_kick_worker_handler),
        )
        .route(
            "/api/v1/admin/workers/{worker_id}/takeover-ticket",
            post(admin_issue_takeover_ticket_handler),
        )
        .route(
            "/api/v1/admin/locks/{resource}/force-release",
            post(admin_force_release_lock_handler),
        )
        .route(
            "/api/v1/admin/locks/{resource}/waiters/{worker_id}",
            delete(admin_remove_lock_waiter_handler),
        )
        .route(
            "/api/v1/admin/rooms/{room_id}/leader",
            put(admin_set_room_leader_handler),
        )
        .route(
            "/api/v1/admin/rooms/{room_id}/budget",
            put(admin_set_room_budget_handler),
        )
        .route(
            "/api/v1/admin/rooms/{room_id}/ambient-workers",
            get(admin_list_ambient_workers_handler)
                .put(admin_set_ambient_worker_handler)
                .delete(admin_remove_ambient_worker_handler),
        )
        .route("/api/v1/admin/kill-switch", post(admin_kill_switch_handler))
        .route("/api/v1/admin/resume", post(admin_resume_handler))
        .route("/api/v1/admin/tls/ca.pem", get(admin_export_ca_handler))
        // Protected catch-all fallbacks guaranteeing 100% `401` on all non-public `/api/v1/*` and `/ws/*`
        .route("/api/v1/admin/{*rest}", any(protected_admin_not_found))
        .route("/api/v1/{*rest}", any(protected_shared_not_found))
        .route("/ws/{*rest}", any(protected_ws_not_found))
        // Embedded Web UI static assets & SPA fallback (`TASK-005`, `T2`, `embedded-ui` feature)
        .fallback(serve_embedded_ui)
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            session_cookie_refresh_middleware,
        ))
        .with_state(state)
}

async fn session_cookie_refresh_middleware(
    State(state): State<Arc<AppState>>,
    mut req: Request,
    next: Next,
) -> Response {
    let slot = SessionRefreshSlot::default();
    req.extensions_mut().insert(slot.clone());
    let mut response = next.run(req).await;

    // Never overwrite an explicit `Set-Cookie` emitted by the handler (e.g. `/auth/logout`).
    if !response.headers().contains_key(header::SET_COOKIE) {
        if let Some(raw_cookie) = slot.take() {
            let max_age_sec = u64::try_from(SESSION_TTL_DAYS * 86_400).unwrap_or(604_800);
            let cookie_val =
                format_session_cookie(raw_cookie.expose(), state.config.tls_enabled, max_age_sec);
            if let Ok(header_val) = HeaderValue::from_str(&cookie_val) {
                response
                    .headers_mut()
                    .append(header::SET_COOKIE, header_val);
            }
        }
    }

    response
}

pub(crate) fn extract_auth_headers(headers: &HeaderMap, method: &Method) -> AuthHeaders {
    let bearer_token = headers
        .get(header::AUTHORIZATION)
        .and_then(|val| val.to_str().ok())
        .and_then(|raw| {
            let trimmed = raw.trim();
            trimmed
                .strip_prefix("Bearer ")
                .or_else(|| trimmed.strip_prefix("bearer "))
        })
        .map(str::trim)
        .filter(|tok| !tok.is_empty())
        .map(SecretToken::from);

    let session_cookie = extract_session_cookie(
        headers
            .get_all(header::COOKIE)
            .iter()
            .filter_map(|v| v.to_str().ok()),
    )
    .map(SecretToken::from);

    let client_header = headers
        .get("x-nexus-client")
        .and_then(|val| val.to_str().ok())
        .map(str::to_owned);

    let sec_fetch_site = headers
        .get("sec-fetch-site")
        .and_then(|val| val.to_str().ok())
        .map(str::to_owned);

    let origin = headers
        .get(header::ORIGIN)
        .and_then(|val| val.to_str().ok())
        .map(str::to_owned);

    let host = headers
        .get(header::HOST)
        .and_then(|val| val.to_str().ok())
        .map(str::to_owned);

    let is_mutating = !matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS);

    AuthHeaders {
        bearer_token,
        session_cookie,
        client_header,
        sec_fetch_site,
        origin,
        host,
        is_mutating,
    }
}

async fn health_handler(State(state): State<Arc<AppState>>) -> Json<HealthResponse> {
    Json(state.auth.health())
}

async fn auth_mode_handler(State(state): State<Arc<AppState>>) -> Json<AuthModeResponse> {
    Json(state.auth.auth_mode())
}

async fn login_handler(
    State(state): State<Arc<AppState>>,
    Json(req): Json<LoginRequest>,
) -> Result<Response, ApiError> {
    let (identity, raw_cookie) = state.auth.login(&req.token).await?;
    let max_age_sec = u64::try_from(SESSION_TTL_DAYS * 86_400).unwrap_or(604_800);
    let cookie_val = format_session_cookie(&raw_cookie, state.config.tls_enabled, max_age_sec);
    let mut response = (StatusCode::OK, Json(identity)).into_response();
    if let Ok(header_val) = HeaderValue::from_str(&cookie_val) {
        response
            .headers_mut()
            .append(header::SET_COOKIE, header_val);
    }
    Ok(response)
}

async fn no_auth_session_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    maybe_body: Option<Json<NoAuthSessionRequest>>,
) -> Result<Response, ApiError> {
    let auth_headers = extract_auth_headers(&headers, &Method::POST);
    let req = maybe_body.map(|Json(b)| b).unwrap_or_default();
    let (identity, raw_cookie) = state
        .auth
        .create_no_auth_session(&req, &auth_headers)
        .await?;
    let max_age_sec = u64::try_from(SESSION_TTL_DAYS * 86_400).unwrap_or(604_800);
    let cookie_val = format_session_cookie(&raw_cookie, state.config.tls_enabled, max_age_sec);
    let mut response = (StatusCode::OK, Json(identity)).into_response();
    if let Ok(header_val) = HeaderValue::from_str(&cookie_val) {
        response
            .headers_mut()
            .append(header::SET_COOKIE, header_val);
    }
    Ok(response)
}

async fn auth_me_handler(HumanActor(auth): HumanActor) -> Result<Json<HumanIdentity>, ApiError> {
    Ok(Json(auth.actor.human_identity()?))
}

async fn logout_handler(
    State(state): State<Arc<AppState>>,
    HumanActor(auth): HumanActor,
) -> Result<Response, ApiError> {
    state.auth.logout(auth.session_id_hash.as_deref()).await?;
    let clear_cookie = format_clear_session_cookie(state.config.tls_enabled);
    let mut response = (StatusCode::OK, Json(LogoutResponse { logged_out: true })).into_response();
    if let Ok(header_val) = HeaderValue::from_str(&clear_cookie) {
        response
            .headers_mut()
            .append(header::SET_COOKIE, header_val);
    }
    Ok(response)
}

async fn humans_presence_handler(
    State(state): State<Arc<AppState>>,
    HumanActor(_auth): HumanActor,
) -> Json<HumansPresenceResponse> {
    Json(HumansPresenceResponse {
        humans_online: state.auth.online_humans(),
    })
}

async fn list_rooms_handler(
    State(state): State<Arc<AppState>>,
    SharedActor(auth): SharedActor,
) -> Result<Json<RoomListResponse>, ApiError> {
    let rooms = state.room.list_rooms(&auth.actor).await?;
    Ok(Json(RoomListResponse { rooms }))
}

async fn create_room_handler(
    State(state): State<Arc<AppState>>,
    HumanActor(auth): HumanActor,
    Json(req): Json<CreateRoomRequest>,
) -> Result<(StatusCode, Json<RoomSummary>), ApiError> {
    let room = state.room.create_room(&auth.actor, req).await?;
    Ok((StatusCode::CREATED, Json(room)))
}

#[derive(Debug, Deserialize, Default)]
struct ListMessagesQueryParams {
    after_seq: Option<i64>,
    before_seq: Option<i64>,
    thread_id: Option<String>,
    #[serde(default)]
    include_threads: bool,
    limit: Option<usize>,
}

async fn list_messages_handler(
    State(state): State<Arc<AppState>>,
    SharedActor(auth): SharedActor,
    Path(room_id): Path<String>,
    Query(params): Query<ListMessagesQueryParams>,
) -> Result<Json<MessageListResponse>, ApiError> {
    let response = state
        .room
        .list_messages(
            &auth.actor,
            &room_id,
            MessageListQuery {
                after_seq: params.after_seq,
                before_seq: params.before_seq,
                thread_id: params.thread_id,
                include_threads: params.include_threads,
                limit: params.limit,
            },
        )
        .await?;
    Ok(Json(response))
}

async fn post_message_handler(
    State(state): State<Arc<AppState>>,
    SharedActor(auth): SharedActor,
    Path(room_id): Path<String>,
    Json(req): Json<PostMessageRequest>,
) -> Result<(StatusCode, Json<MessageDto>), ApiError> {
    let message = state.room.post_message(&auth.actor, &room_id, req).await?;
    Ok((StatusCode::CREATED, Json(message)))
}

#[derive(Debug, Deserialize)]
struct ListThreadsQuery {
    status: Option<ThreadStatus>,
}

async fn list_threads_handler(
    State(state): State<Arc<AppState>>,
    SharedActor(auth): SharedActor,
    Path(room_id): Path<String>,
    Query(params): Query<ListThreadsQuery>,
) -> Result<Json<ThreadListResponse>, ApiError> {
    Ok(Json(
        state
            .orchestrator
            .list_threads(&auth.actor, &room_id, params.status)
            .await?,
    ))
}

async fn create_thread_handler(
    State(state): State<Arc<AppState>>,
    HumanActor(auth): HumanActor,
    Path(room_id): Path<String>,
    Json(req): Json<CreateThreadRequest>,
) -> Result<(StatusCode, Json<CreateThreadResponse>), ApiError> {
    let response = state
        .orchestrator
        .create_thread(&auth.actor, &room_id, req)
        .await?;
    Ok((StatusCode::CREATED, Json(response)))
}

async fn read_thread_handler(
    State(state): State<Arc<AppState>>,
    SharedActor(auth): SharedActor,
    Path(thread_id): Path<String>,
) -> Result<Json<ThreadDetailResponse>, ApiError> {
    Ok(Json(
        state
            .orchestrator
            .read_thread(&auth.actor, &thread_id)
            .await?,
    ))
}

async fn conclude_thread_handler(
    State(state): State<Arc<AppState>>,
    SharedActor(auth): SharedActor,
    Path(thread_id): Path<String>,
    body: axum::body::Bytes,
) -> Result<Json<ThreadSummary>, ApiError> {
    Ok(Json(
        state
            .dispatch
            .conclude_thread(&auth.actor, &thread_id, &body)
            .await?,
    ))
}

fn mission_body<T>(body: Result<Json<T>, JsonRejection>) -> Result<T, ApiError> {
    body.map(|Json(value)| value).map_err(|err| {
        ApiError(DomainError::validation(format!(
            "Invalid mission request: {err}"
        )))
    })
}

async fn create_mission_task_handler(
    State(state): State<Arc<AppState>>,
    SharedActor(auth): SharedActor,
    Path(id): Path<String>,
    body: Result<Json<CreateMissionTaskRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<MissionTaskMutationResponse>), ApiError> {
    let result = apply_mission_task_edit(
        &state,
        auth.actor,
        id,
        TaskEdit::Create(mission_body(body)?),
    )
    .await?;
    Ok((StatusCode::CREATED, Json(result)))
}

async fn update_mission_task_handler(
    State(state): State<Arc<AppState>>,
    SharedActor(auth): SharedActor,
    Path(id): Path<String>,
    body: Result<Json<UpdateMissionTaskRequest>, JsonRejection>,
) -> Result<Json<MissionTaskMutationResponse>, ApiError> {
    Ok(Json(
        apply_mission_task_edit(
            &state,
            auth.actor,
            id,
            TaskEdit::Update(mission_body(body)?),
        )
        .await?,
    ))
}

async fn delete_mission_task_handler(
    State(state): State<Arc<AppState>>,
    SharedActor(auth): SharedActor,
    Path(id): Path<String>,
    body: Result<Json<DeleteMissionTaskRequest>, JsonRejection>,
) -> Result<Json<MissionTaskMutationResponse>, ApiError> {
    Ok(Json(
        apply_mission_task_edit(
            &state,
            auth.actor,
            id,
            TaskEdit::Delete(mission_body(body)?.task_id),
        )
        .await?,
    ))
}

async fn apply_mission_task_edit(
    state: &AppState,
    actor: crate::domain::model::ActorContext,
    id: String,
    edit: TaskEdit,
) -> Result<MissionTaskMutationResponse, ApiError> {
    let orchestrator = state.orchestrator.clone();
    Ok(state
        .dispatch
        .serialize_mission_task_edit(async move {
            orchestrator.edit_mission_task(&actor, &id, edit).await
        })
        .await?)
}

async fn ready_for_mission_approval_handler(
    State(state): State<Arc<AppState>>,
    HumanActor(auth): HumanActor,
    Path(id): Path<String>,
    body: Result<Json<ReadyForMissionApprovalRequest>, JsonRejection>,
) -> Result<Json<MissionThreadResponse>, ApiError> {
    let req = mission_body(body)?;
    Ok(Json(
        apply_mission_transition(
            &state,
            auth.actor,
            id,
            PlanTransition::Ready(req.expected_plan_version),
        )
        .await?,
    ))
}

async fn approve_mission_handler(
    State(state): State<Arc<AppState>>,
    HumanActor(auth): HumanActor,
    Path(id): Path<String>,
    body: Result<Json<DecideMissionPlanRequest>, JsonRejection>,
) -> Result<Json<MissionThreadResponse>, ApiError> {
    Ok(Json(
        apply_mission_transition(
            &state,
            auth.actor,
            id,
            PlanTransition::Decide(mission_body(body)?),
        )
        .await?,
    ))
}

async fn resume_mission_handler(
    State(state): State<Arc<AppState>>,
    HumanActor(auth): HumanActor,
    Path(id): Path<String>,
) -> Result<Json<MissionThreadResponse>, ApiError> {
    Ok(Json(
        apply_mission_transition(&state, auth.actor, id, PlanTransition::Resume).await?,
    ))
}

async fn replace_mission_moderator_handler(
    State(state): State<Arc<AppState>>,
    HumanActor(auth): HumanActor,
    Path(id): Path<String>,
    body: Result<Json<ReplaceMissionModeratorRequest>, JsonRejection>,
) -> Result<Json<MissionThreadResponse>, ApiError> {
    Ok(Json(
        apply_mission_transition(
            &state,
            auth.actor,
            id,
            PlanTransition::ReplaceModerator(mission_body(body)?),
        )
        .await?,
    ))
}

async fn apply_mission_transition(
    state: &AppState,
    actor: crate::domain::model::ActorContext,
    id: String,
    transition: PlanTransition,
) -> Result<MissionThreadResponse, ApiError> {
    let orchestrator = state.orchestrator.clone();
    Ok(state
        .dispatch
        .serialize_mission_transition(async move {
            orchestrator
                .transition_mission_plan(&actor, &id, transition)
                .await
        })
        .await?)
}

async fn list_workers_handler(
    State(state): State<Arc<AppState>>,
    SharedActor(auth): SharedActor,
) -> Result<Json<WorkerListResponse>, ApiError> {
    let workers = state.worker.list_workers(&auth.actor).await?;
    Ok(Json(WorkerListResponse { workers }))
}

#[derive(Debug, Deserialize, Default)]
struct ListWorkerRunsQueryParams {
    status: Option<String>,
    room_id: Option<String>,
    #[serde(default)]
    hide_no_reply: bool,
    before_run_id: Option<String>,
    limit: Option<usize>,
}

async fn list_worker_runs_handler(
    State(state): State<Arc<AppState>>,
    SharedActor(auth): SharedActor,
    Path(worker_id): Path<String>,
    params: Result<Query<ListWorkerRunsQueryParams>, QueryRejection>,
) -> Result<Json<WorkerRunListResponse>, ApiError> {
    let Query(params) = params.map_err(|err| {
        ApiError(DomainError::validation(format!(
            "Invalid query parameters: {err}"
        )))
    })?;
    let status = match params.status {
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(WorkerRunStatus::parse_str(trimmed).ok_or_else(|| {
                    DomainError::validation(format!(
                        "Invalid status filter '{trimmed}'. Expected one of: queued, running, succeeded, failed, cancelled, blocked_budget."
                    ))
                })?)
            }
        }
        None => None,
    };

    let response = state
        .worker
        .list_worker_runs(
            &auth.actor,
            &worker_id,
            WorkerRunListQuery {
                status,
                room_id: params.room_id,
                hide_no_reply: params.hide_no_reply,
                before_run_id: params.before_run_id,
                limit: params.limit,
            },
        )
        .await?;
    Ok(Json(response))
}

async fn trigger_handoff_handler(
    State(state): State<Arc<AppState>>,
    SharedActor(auth): SharedActor,
    Path(worker_id): Path<String>,
    body: Option<Json<TriggerHandoffRequest>>,
) -> Result<(StatusCode, Json<TriggerHandoffResponse>), ApiError> {
    let req = body.map(|Json(r)| r).unwrap_or_default();
    let res = state
        .handoff
        .trigger_handoff(&auth.actor, &worker_id, req)
        .await?;
    Ok((StatusCode::ACCEPTED, Json(res)))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UploadStage {
    Creating,
    Staged,
    Publishing,
    Published,
    HandedToCommit,
    Cancelled,
}

struct UploadLifecycleState {
    stage: UploadStage,
    /// Holds a freshly created temp file handle across the `spawn_blocking` boundary so
    /// cancellation closes the OS handle strictly BEFORE `remove_file` on Windows (`REQ-026 R1`).
    pending_created_file: Option<std::fs::File>,
}

/// Cancel-safe RAII upload lifecycle guard coordinating `create_attachment_temp_file` and
/// `publish_attachment_temp_file` `spawn_blocking` tasks with HTTP request cancellation and
/// ownership handoff into `RoomService::commit_uploaded_attachment` (`REQ-026 R1`, `REQ-026 R2`).
struct UploadLifecycleGuard {
    room: RoomService,
    room_dir: Arc<Dir>,
    tmp_name: String,
    attachment_id: String,
    state: Arc<StdMutex<UploadLifecycleState>>,
    in_flight: Option<InFlightUploadGuard>,
}

impl UploadLifecycleGuard {
    fn new(
        room: RoomService,
        room_id: &str,
        room_dir: Arc<Dir>,
        tmp_name: String,
        attachment_id: String,
    ) -> Self {
        let in_flight = Some(room.store().register_in_flight_upload(
            room_id,
            tmp_name.clone(),
            attachment_id.clone(),
        ));
        Self {
            room,
            room_dir,
            tmp_name,
            attachment_id,
            state: Arc::new(StdMutex::new(UploadLifecycleState {
                stage: UploadStage::Creating,
                pending_created_file: None,
            })),
            in_flight,
        }
    }

    async fn create_staged_file(
        &self,
        #[cfg(test)] after_create_hook: Option<Box<dyn FnOnce() + Send>>,
    ) -> Result<tokio::fs::File, DomainError> {
        let room = self.room.clone();
        let room_dir = Arc::clone(&self.room_dir);
        let tmp_name = self.tmp_name.clone();
        let state = Arc::clone(&self.state);

        tokio::task::spawn_blocking(move || {
            let file = match NexusDataDir::create_attachment_temp_file(&room_dir, &tmp_name) {
                Ok(f) => f,
                Err(err) => {
                    let mut st = state
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    if st.stage == UploadStage::Creating {
                        st.stage = UploadStage::Cancelled;
                    }
                    return Err(err);
                }
            };

            #[cfg(test)]
            if let Some(hook) = after_create_hook {
                hook();
            }

            let mut st = state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if st.stage == UploadStage::Cancelled {
                drop(st);
                // Close OS handle strictly before unlinking (required on Windows).
                drop(file);
                room.remove_orphan_upload_file(
                    &room_dir,
                    &tmp_name,
                    "cancelled_during_upload_create",
                );
                return Err(DomainError::new(
                    ErrorCode::ErrInternal,
                    "Upload cancelled during temp file staging.",
                ));
            }

            st.pending_created_file = Some(file);
            st.stage = UploadStage::Staged;
            Ok(())
        })
        .await
        .map_err(|_| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "Upload staging task failed unexpectedly.",
            )
        })??;

        let std_file = {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            st.pending_created_file.take()
        }
        .ok_or_else(|| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "Staged upload file handle missing after creation.",
            )
        })?;

        Ok(tokio::fs::File::from_std(std_file))
    }

    async fn publish_staged_file(
        &self,
        #[cfg(test)] after_publish_hook: Option<Box<dyn FnOnce() + Send>>,
    ) -> Result<(), DomainError> {
        {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if st.stage != UploadStage::Staged {
                return Err(DomainError::new(
                    ErrorCode::ErrInternal,
                    "Upload is not in staged state for publish.",
                ));
            }
            st.stage = UploadStage::Publishing;
        }

        let room = self.room.clone();
        let room_dir = Arc::clone(&self.room_dir);
        let tmp_name = self.tmp_name.clone();
        let attachment_id = self.attachment_id.clone();
        let state = Arc::clone(&self.state);

        tokio::task::spawn_blocking(move || {
            {
                let st = state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if st.stage == UploadStage::Cancelled {
                    drop(st);
                    room.remove_orphan_upload_file(
                        &room_dir,
                        &tmp_name,
                        "cancelled_before_upload_publish",
                    );
                    return Err(DomainError::new(
                        ErrorCode::ErrInternal,
                        "Upload cancelled before publish.",
                    ));
                }
            }

            let res =
                NexusDataDir::publish_attachment_temp_file(&room_dir, &tmp_name, &attachment_id);

            #[cfg(test)]
            if let Some(hook) = after_publish_hook {
                hook();
            }

            let mut st = state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if st.stage == UploadStage::Cancelled {
                drop(st);
                if res.is_ok() {
                    room.remove_orphan_upload_file(
                        &room_dir,
                        &attachment_id,
                        "cancelled_during_upload_publish",
                    );
                } else {
                    room.remove_orphan_upload_file(
                        &room_dir,
                        &tmp_name,
                        "cancelled_after_failed_upload_publish",
                    );
                }
                return Err(DomainError::new(
                    ErrorCode::ErrInternal,
                    "Upload cancelled during publish.",
                ));
            }

            if res.is_ok() {
                st.stage = UploadStage::Published;
            } else {
                st.stage = UploadStage::Staged;
            }
            res
        })
        .await
        .map_err(|_| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "Upload publish task failed unexpectedly.",
            )
        })?
    }

    /// Atomically transfers cleanup ownership (and active in-flight upload protection) of the
    /// published `<attachment_id>` file to `PublishedAttachmentCleanup` for
    /// `RoomService::commit_uploaded_attachment` (`REQ-026 R1`, `R2`, `REQ-028 R1`).
    fn into_published_cleanup(mut self) -> PublishedAttachmentCleanup {
        {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            st.stage = UploadStage::HandedToCommit;
        }
        let in_flight = self.in_flight.take();
        self.room.new_published_attachment_cleanup(
            Arc::clone(&self.room_dir),
            self.attachment_id.clone(),
            in_flight,
        )
    }
}

impl Drop for UploadLifecycleGuard {
    fn drop(&mut self) {
        let (prev_stage, pending_file) = {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let prev = st.stage;
            let file = st.pending_created_file.take();
            match prev {
                UploadStage::Creating
                | UploadStage::Staged
                | UploadStage::Publishing
                | UploadStage::Published => {
                    st.stage = UploadStage::Cancelled;
                }
                UploadStage::HandedToCommit | UploadStage::Cancelled => {}
            }
            (prev, file)
        };

        // Close any pending OS file handle strictly before unlinking (required on Windows).
        drop(pending_file);

        match prev_stage {
            UploadStage::Staged => {
                self.room.remove_orphan_upload_file(
                    &self.room_dir,
                    &self.tmp_name,
                    "aborted_staged_upload",
                );
            }
            UploadStage::Published => {
                self.room.remove_orphan_upload_file(
                    &self.room_dir,
                    &self.attachment_id,
                    "aborted_published_upload",
                );
            }
            UploadStage::Creating
            | UploadStage::Publishing
            | UploadStage::HandedToCommit
            | UploadStage::Cancelled => {}
        }
    }
}

async fn upload_room_file_handler(
    State(state): State<Arc<AppState>>,
    SharedActor(auth): SharedActor,
    Path(room_id): Path<String>,
    mut multipart: Multipart,
) -> Result<(StatusCode, Json<AttachmentDto>), ApiError> {
    let room_dir = Arc::new(
        state
            .room
            .prepare_room_attachment_upload(&auth.actor, &room_id)
            .await?,
    );

    // Locate and stream the first multipart file part directly without borrowing `multipart` across iterations.
    while let Some(mut field) = multipart.next_field().await.map_err(map_multipart_err)? {
        let is_file_field = field.name() == Some("file") || field.file_name().is_some();
        if !is_file_field {
            continue;
        }

        let raw_filename = field.file_name().unwrap_or("unnamed").to_owned();
        let sanitized_filename = sanitize_original_filename(&raw_filename);
        let declared_ct = field.content_type().map(str::to_owned);

        let attachment_id = new_uuid_v7();
        let tmp_name = format!(".upload.{attachment_id}.tmp");

        // Declare `guard` strictly BEFORE `async_file` so Rust drops `async_file` (closing the
        // OS file handle on Windows) BEFORE `guard::drop` attempts `remove_file` (`REQ-026 R1`).
        let guard = UploadLifecycleGuard::new(
            state.room.clone(),
            &room_id,
            Arc::clone(&room_dir),
            tmp_name,
            attachment_id.clone(),
        );

        #[cfg(test)]
        let mut async_file = guard.create_staged_file(None).await?;
        #[cfg(not(test))]
        let mut async_file = guard.create_staged_file().await?;

        let mut hasher = Sha256::new();
        let mut sniff_buf: Vec<u8> = Vec::with_capacity(4096);
        let mut total_bytes: u64 = 0;
        let max_bytes = state.config.max_upload_bytes;

        while let Some(chunk) = field.chunk().await.map_err(map_multipart_err)? {
            let chunk_len = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
            total_bytes = total_bytes.saturating_add(chunk_len);
            if total_bytes > max_bytes {
                return Err(ApiError(DomainError::validation(format!(
                    "Uploaded attachment exceeds maximum allowed size of {max_bytes} bytes."
                ))));
            }

            hasher.update(&chunk);
            if sniff_buf.len() < 4096 {
                let take = (4096 - sniff_buf.len()).min(chunk.len());
                sniff_buf.extend_from_slice(&chunk[..take]);
            }

            if let Err(err) = async_file.write_all(&chunk).await {
                return Err(ApiError(map_upload_io_err(err)));
            }
        }

        if let Err(err) = async_file.flush().await {
            return Err(ApiError(map_upload_io_err(err)));
        }
        if let Err(err) = async_file.sync_all().await {
            return Err(ApiError(map_upload_io_err(err)));
        }
        // Close the file handle before atomic rename (required on Windows).
        drop(async_file);

        #[cfg(test)]
        guard.publish_staged_file(None).await?;
        #[cfg(not(test))]
        guard.publish_staged_file().await?;

        let published_cleanup = guard.into_published_cleanup();

        let sha256_hex = encode_hex_lower(&hasher.finalize());
        let (mime_type, is_inline_safe) = classify_media_mime_and_inline_safety(
            &sniff_buf,
            &sanitized_filename,
            declared_ct.as_deref(),
        );

        let committed = state
            .room
            .commit_uploaded_attachment(
                &auth.actor,
                published_cleanup,
                UploadedAttachmentCommit {
                    attachment_id,
                    room_id,
                    original_filename: sanitized_filename,
                    mime_type,
                    byte_size: total_bytes,
                    sha256: sha256_hex,
                    is_inline_safe,
                },
            )
            .await?;

        return Ok((StatusCode::CREATED, Json(committed)));
    }

    Err(ApiError(DomainError::validation(
        "Multipart upload must contain a file part.",
    )))
}

async fn download_file_handler(
    State(state): State<Arc<AppState>>,
    SharedActor(auth): SharedActor,
    Path(attachment_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let opened = state
        .room
        .open_attachment_for_download(&auth.actor, &attachment_id)
        .await?;

    let total = opened.disk_byte_size;
    let range_result = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .map(|raw| parse_http_range_header(raw, total))
        .unwrap_or(RangeParseResult::Full);

    let mut async_file = tokio::fs::File::from_std(opened.file);
    let (status, content_len, content_range, body) = match range_result {
        RangeParseResult::Unsatisfiable => {
            let mut resp = StatusCode::RANGE_NOT_SATISFIABLE.into_response();
            if let Ok(val) = HeaderValue::from_str(&format!("bytes */{total}")) {
                resp.headers_mut().insert(header::CONTENT_RANGE, val);
            }
            resp.headers_mut().insert(
                HeaderName::from_static("x-content-type-options"),
                HeaderValue::from_static("nosniff"),
            );
            return Ok(resp);
        }
        RangeParseResult::Partial { start, end } => {
            async_file.seek(SeekFrom::Start(start)).await.map_err(|_| {
                ApiError(DomainError::new(
                    ErrorCode::ErrInternal,
                    "Failed to seek attachment stream for Range request.",
                ))
            })?;
            let len = end - start + 1;
            let limited = async_file.take(len);
            let stream = ReaderStream::with_capacity(limited, 64 * 1024);
            (
                StatusCode::PARTIAL_CONTENT,
                len,
                Some(format!("bytes {start}-{end}/{total}")),
                Body::from_stream(stream),
            )
        }
        RangeParseResult::Full => {
            let stream = ReaderStream::with_capacity(async_file, 64 * 1024);
            (StatusCode::OK, total, None, Body::from_stream(stream))
        }
    };

    let mut response = (status, body).into_response();
    let hdrs = response.headers_mut();
    hdrs.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    hdrs.insert(
        HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    hdrs.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    if let Ok(len_val) = HeaderValue::from_str(&content_len.to_string()) {
        hdrs.insert(header::CONTENT_LENGTH, len_val);
    }
    if let Some(cr) = content_range {
        if let Ok(cr_val) = HeaderValue::from_str(&cr) {
            hdrs.insert(header::CONTENT_RANGE, cr_val);
        }
    }

    let content_type_str = if opened.metadata.is_inline_safe {
        if opened.metadata.mime_type == "text/plain" {
            "text/plain; charset=utf-8".to_owned()
        } else {
            opened.metadata.mime_type.clone()
        }
    } else {
        // Force non-executable download + CSP sandbox for active/scriptable content (`NFR-005`).
        hdrs.insert(
            header::CONTENT_SECURITY_POLICY,
            HeaderValue::from_static("sandbox"),
        );
        "application/octet-stream".to_owned()
    };
    if let Ok(ct_val) = HeaderValue::from_str(&content_type_str) {
        hdrs.insert(header::CONTENT_TYPE, ct_val);
    }

    let cd = format_content_disposition(opened.metadata.is_inline_safe, &opened.metadata.filename);
    if let Ok(cd_val) = HeaderValue::from_str(&cd) {
        hdrs.insert(header::CONTENT_DISPOSITION, cd_val);
    }

    Ok(response)
}

fn map_multipart_err(err: axum::extract::multipart::MultipartError) -> ApiError {
    ApiError(DomainError::validation(format!(
        "Invalid or aborted multipart upload stream: {err}"
    )))
}

fn map_upload_io_err(err: std::io::Error) -> DomainError {
    if err.raw_os_error() == Some(28) || err.raw_os_error() == Some(112) {
        DomainError::new(
            ErrorCode::ErrInsufficientStorage,
            "Local disk space exhausted while streaming attachment upload.",
        )
    } else {
        DomainError::new(
            ErrorCode::ErrInternal,
            "Failed to persist uploaded attachment bytes.",
        )
    }
}

async fn list_locks_handler(
    State(state): State<Arc<AppState>>,
    SharedActor(auth): SharedActor,
) -> Result<Json<LockListResponse>, ApiError> {
    let locks = state.lock.list_locks(&auth.actor).await?;
    Ok(Json(locks))
}

async fn acquire_lock_handler(
    State(state): State<Arc<AppState>>,
    SharedActor(auth): SharedActor,
    Path(resource): Path<String>,
    Json(req): Json<AcquireLockRequest>,
) -> Result<Json<AcquireLockResponse>, ApiError> {
    let cancel_token = match &auth.actor {
        crate::domain::model::ActorContext::Worker { connection_id, .. } => {
            state.auth.worker_connection_cancel_token(connection_id)
        }
        crate::domain::model::ActorContext::Human { .. } => None,
    };
    let outcome = state
        .lock
        .acquire_lock_with_cancel(&auth.actor, &resource, req, cancel_token)
        .await?;
    Ok(Json(outcome))
}

async fn renew_lock_handler(
    State(state): State<Arc<AppState>>,
    SharedActor(auth): SharedActor,
    Path(resource): Path<String>,
    Json(req): Json<RenewLockRequest>,
) -> Result<Json<ResourceLockDto>, ApiError> {
    let lock = state.lock.renew_lock(&auth.actor, &resource, req).await?;
    Ok(Json(lock))
}

async fn release_lock_handler(
    State(state): State<Arc<AppState>>,
    SharedActor(auth): SharedActor,
    Path(resource): Path<String>,
    Json(req): Json<ReleaseLockRequest>,
) -> Result<Json<ReleaseLockResponse>, ApiError> {
    let resp = state.lock.release_lock(&auth.actor, &resource, req).await?;
    Ok(Json(resp))
}

async fn confirm_lock_delivery_handler(
    State(state): State<Arc<AppState>>,
    SharedActor(auth): SharedActor,
    Path(resource): Path<String>,
    Json(req): Json<ConfirmLockDeliveryRequest>,
) -> Result<Json<ConfirmLockDeliveryResponse>, ApiError> {
    let resp = state
        .lock
        .confirm_lock_delivery(&auth.actor, &resource, req)
        .await?;
    Ok(Json(resp))
}

#[derive(Debug, Default, Deserialize)]
struct CancelLockWaitQuery {
    #[serde(default)]
    request_id: Option<String>,
    #[serde(default)]
    release_if_acquired: Option<bool>,
    #[serde(default)]
    rollback_confirmed: Option<bool>,
}

async fn cancel_lock_wait_handler(
    State(state): State<Arc<AppState>>,
    SharedActor(auth): SharedActor,
    Path(resource): Path<String>,
    Query(query): Query<CancelLockWaitQuery>,
) -> Result<Json<CancelLockWaitResponse>, ApiError> {
    let resp = match query.request_id.as_deref() {
        Some(request_id) => {
            state
                .lock
                .cancel_lock_wait_for_request_with_options(
                    &auth.actor,
                    &resource,
                    request_id,
                    query.release_if_acquired.unwrap_or(false),
                    query.rollback_confirmed.unwrap_or(false),
                )
                .await?
        }
        None => {
            if query.release_if_acquired == Some(true) || query.rollback_confirmed == Some(true) {
                return Err(DomainError::validation(
                    "Query parameters 'release_if_acquired=true' and 'rollback_confirmed=true' require 'request_id'.",
                )
                .into());
            }
            state.lock.cancel_lock_wait(&auth.actor, &resource).await?
        }
    };
    Ok(Json(resp))
}

async fn admin_force_release_lock_handler(
    State(state): State<Arc<AppState>>,
    AdminActor(auth): AdminActor,
    Path(resource): Path<String>,
) -> Result<Json<ReleaseLockResponse>, ApiError> {
    let resp = state
        .lock
        .force_release_lock(&auth.actor, &resource)
        .await?;
    Ok(Json(resp))
}

async fn admin_remove_lock_waiter_handler(
    State(state): State<Arc<AppState>>,
    AdminActor(auth): AdminActor,
    Path((resource, worker_id)): Path<(String, String)>,
) -> Result<Json<CancelLockWaitResponse>, ApiError> {
    let resp = state
        .lock
        .admin_remove_waiter(&auth.actor, &resource, &worker_id)
        .await?;
    Ok(Json(resp))
}

async fn admin_list_humans_handler(
    State(state): State<Arc<AppState>>,
    AdminActor(auth): AdminActor,
) -> Result<Json<HumanListResponse>, ApiError> {
    let humans = state.auth.list_humans(&auth.actor).await?;
    Ok(Json(HumanListResponse { humans }))
}

async fn admin_create_human_handler(
    State(state): State<Arc<AppState>>,
    AdminActor(auth): AdminActor,
    Json(req): Json<CreateHumanRequest>,
) -> Result<(StatusCode, Json<HumanWithTokenResponse>), ApiError> {
    let created = state.auth.create_human(&auth.actor, req).await?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn admin_update_human_handler(
    State(state): State<Arc<AppState>>,
    AdminActor(auth): AdminActor,
    Path(human_id): Path<String>,
    Json(req): Json<UpdateHumanRequest>,
) -> Result<Json<HumanAccountDto>, ApiError> {
    let updated = state.auth.update_human(&auth.actor, &human_id, req).await?;
    Ok(Json(updated))
}

async fn admin_rotate_human_token_handler(
    State(state): State<Arc<AppState>>,
    AdminActor(auth): AdminActor,
    Path(human_id): Path<String>,
) -> Result<Json<HumanWithTokenResponse>, ApiError> {
    let rotated = state
        .auth
        .rotate_human_token(&auth.actor, &human_id)
        .await?;
    Ok(Json(rotated))
}

async fn admin_revoke_human_handler(
    State(state): State<Arc<AppState>>,
    AdminActor(auth): AdminActor,
    Path(human_id): Path<String>,
) -> Result<Json<RevokeHumanResponse>, ApiError> {
    let human = state.auth.revoke_human(&auth.actor, &human_id).await?;
    Ok(Json(RevokeHumanResponse { human }))
}

async fn admin_issue_worker_token_handler(
    State(state): State<Arc<AppState>>,
    AdminActor(auth): AdminActor,
    Path(worker_id): Path<String>,
) -> Result<Json<WorkerTokenResponse>, ApiError> {
    let issued = state
        .auth
        .issue_worker_token(&auth.actor, &worker_id)
        .await?;
    Ok(Json(issued))
}

async fn admin_kick_worker_handler(
    State(state): State<Arc<AppState>>,
    AdminActor(auth): AdminActor,
    Path(worker_id): Path<String>,
) -> Result<Json<WorkerKickResponse>, ApiError> {
    let kicked = state.auth.kick_worker(&auth.actor, &worker_id).await?;
    Ok(Json(kicked))
}

async fn admin_issue_takeover_ticket_handler(
    State(state): State<Arc<AppState>>,
    AdminActor(auth): AdminActor,
    Path(worker_id): Path<String>,
) -> Result<Json<TakeoverTicketResponse>, ApiError> {
    let ticket = state
        .auth
        .issue_takeover_ticket(&auth.actor, &worker_id)
        .await?;
    Ok(Json(ticket))
}

async fn transfer_room_leader_handler(
    State(state): State<Arc<AppState>>,
    SharedActor(auth): SharedActor,
    Path(room_id): Path<String>,
    Json(req): Json<TransferLeaderRequest>,
) -> Result<Json<RoomSummary>, ApiError> {
    let room = state
        .room
        .transfer_room_leader(&auth.actor, &room_id, req)
        .await?;
    Ok(Json(room))
}

async fn admin_set_room_leader_handler(
    State(state): State<Arc<AppState>>,
    AdminActor(auth): AdminActor,
    Path(room_id): Path<String>,
    Json(req): Json<SetRoomLeaderRequest>,
) -> Result<Json<RoomSummary>, ApiError> {
    let room = state
        .room
        .set_room_leader(&auth.actor, &room_id, req)
        .await?;
    Ok(Json(room))
}

async fn admin_set_room_budget_handler(
    State(state): State<Arc<AppState>>,
    AdminActor(auth): AdminActor,
    Path(room_id): Path<String>,
    Json(req): Json<SetRoomBudgetRequest>,
) -> Result<Json<RoomSummary>, ApiError> {
    let room = state
        .room
        .set_room_budget(&auth.actor, &room_id, req)
        .await?;
    Ok(Json(room))
}

async fn admin_list_ambient_workers_handler(
    State(state): State<Arc<AppState>>,
    AdminActor(auth): AdminActor,
    Path(room_id): Path<String>,
) -> Result<Json<AmbientWorkersResponse>, ApiError> {
    Ok(Json(
        state.ambient.list_workers(&auth.actor, &room_id).await?,
    ))
}

async fn admin_set_ambient_worker_handler(
    State(state): State<Arc<AppState>>,
    AdminActor(auth): AdminActor,
    Path(room_id): Path<String>,
    Json(req): Json<SetAmbientWorkerRequest>,
) -> Result<Json<AmbientWorkersResponse>, ApiError> {
    Ok(Json(
        state.ambient.set_worker(&auth.actor, &room_id, req).await?,
    ))
}

#[derive(Deserialize)]
struct RemoveAmbientWorkerParams {
    worker_id: String,
}

async fn admin_remove_ambient_worker_handler(
    State(state): State<Arc<AppState>>,
    AdminActor(auth): AdminActor,
    Path(room_id): Path<String>,
    Query(params): Query<RemoveAmbientWorkerParams>,
) -> Result<Json<AmbientWorkersResponse>, ApiError> {
    Ok(Json(
        state
            .ambient
            .remove_worker(&auth.actor, &room_id, &params.worker_id)
            .await?,
    ))
}

async fn admin_kill_switch_handler(
    State(state): State<Arc<AppState>>,
    AdminActor(auth): AdminActor,
    Json(req): Json<KillSwitchRequest>,
) -> Result<Json<KillSwitchResponse>, ApiError> {
    let res = state.dispatch.trigger_kill_switch(&auth.actor, req).await?;
    Ok(Json(res))
}

async fn admin_resume_handler(
    State(state): State<Arc<AppState>>,
    AdminActor(auth): AdminActor,
    Json(req): Json<ResumeKillSwitchRequest>,
) -> Result<Json<KillSwitchStateDto>, ApiError> {
    let state_dto = state.dispatch.resume_kill_switch(&auth.actor, req).await?;
    Ok(Json(state_dto))
}

async fn admin_export_ca_handler(
    State(state): State<Arc<AppState>>,
    AdminActor(auth): AdminActor,
) -> Result<Response, ApiError> {
    let info = state.auth.export_ca_for_admin(&auth.actor)?;
    let mut response = (StatusCode::OK, info.ca_pem).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/x-pem-file"),
    );
    response.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    if let Ok(fp) = HeaderValue::from_str(&info.fingerprint_sha256) {
        response
            .headers_mut()
            .insert(HeaderName::from_static("x-nexus-ca-fingerprint"), fp);
    }
    Ok(response)
}

async fn protected_admin_not_found(AdminActor(_auth): AdminActor) -> ApiError {
    ApiError(DomainError::new(
        ErrorCode::ErrNotFound,
        "Requested admin API endpoint does not exist.",
    ))
}

async fn protected_shared_not_found(SharedActor(_auth): SharedActor) -> ApiError {
    ApiError(DomainError::new(
        ErrorCode::ErrNotFound,
        "Requested API endpoint does not exist.",
    ))
}

async fn protected_ws_not_found(SharedActor(_auth): SharedActor) -> ApiError {
    ApiError(DomainError::new(
        ErrorCode::ErrNotFound,
        "Requested WebSocket endpoint does not exist.",
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode, header};
    use chrono::{Duration, TimeZone, Utc};
    use nexus_protocol::{
        AuthModeResponse, CreateHumanRequest, ErrorCode, ErrorEnvelope, HealthResponse,
        HumanIdentity, HumanRole, HumanWithTokenResponse, PROTOCOL_VERSION, RoomListResponse,
        new_uuid_v7,
    };
    use rusqlite::params;
    use tower::ServiceExt;

    use crate::domain::model::HubConfig;
    use crate::infra::fs::NexusDataDir;
    use crate::infra::store::{HubStore, format_utc_ts};
    use crate::infra::tls::{TlsConfig, prepare_tls_runtime};
    use crate::ports::{FixedClock, RecordingEventPublisher};
    use crate::state::AppState;

    use super::build_router;

    async fn read_json<T: serde::de::DeserializeOwned>(res: axum::response::Response) -> T {
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .expect("read body");
        serde_json::from_slice(&bytes).expect("parse json")
    }

    fn extract_cookie_pair(res: &axum::response::Response) -> String {
        let raw = res
            .headers()
            .get(header::SET_COOKIE)
            .expect("Set-Cookie header")
            .to_str()
            .expect("utf8 cookie");
        raw.split(';').next().expect("name=val").to_owned()
    }

    #[tokio::test]
    async fn public_health_and_auth_mode_routes_work_through_app_state() {
        let fixed_time = Utc.with_ymd_and_hms(2026, 11, 27, 9, 0, 0).unwrap();
        let config = HubConfig {
            auth_enabled: true,
            tls_enabled: true,
            ..HubConfig::default()
        };
        let state = Arc::new(AppState::new(
            config,
            Arc::new(HubStore::in_memory().expect("open in-memory store")),
            Arc::new(FixedClock::new(fixed_time)),
            Arc::new(RecordingEventPublisher::new()),
        ));

        let app = build_router(state);

        let health_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/health")
                    .body(Body::empty())
                    .expect("build health request"),
            )
            .await
            .expect("health response");
        assert_eq!(health_res.status(), StatusCode::OK);
        let health: HealthResponse = read_json(health_res).await;
        assert_eq!(health.status, "ok");
        assert_eq!(health.protocol_version, PROTOCOL_VERSION);
        assert!(health.tls_enabled);
        assert_eq!(health.timestamp_utc, fixed_time);

        let mode_res = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/auth/mode")
                    .body(Body::empty())
                    .expect("build auth mode request"),
            )
            .await
            .expect("auth mode response");
        assert_eq!(mode_res.status(), StatusCode::OK);
        let mode: AuthModeResponse = read_json(mode_res).await;
        assert_eq!(
            mode,
            AuthModeResponse {
                auth_enabled: true,
                tls_enabled: true,
                is_up_mode: true,
            }
        );
    }

    #[tokio::test]
    async fn full_three_tier_rbac_cookie_sliding_refresh_and_dnx_c_boundary_over_http() {
        let base_tmp =
            std::env::temp_dir().join(format!("dot-nexus-http-rbac-test-{}", new_uuid_v7()));
        let data_dir = base_tmp.join("nexus");
        let tls_cfg = TlsConfig::resolve("0.0.0.0", None, None, false).expect("tls");
        let tls_bundle = prepare_tls_runtime(&NexusDataDir::new(&data_dir), &tls_cfg, "0.0.0.0")
            .expect("gen tls")
            .expect("tls enabled");

        let fixed_time = Utc.with_ymd_and_hms(2026, 11, 28, 14, 0, 0).unwrap();
        let clock = Arc::new(FixedClock::new(fixed_time));
        let config = HubConfig {
            data_dir: data_dir.clone(),
            bind_host: "0.0.0.0".to_owned(),
            auth_enabled: true,
            tls_enabled: true,
            is_up_mode: false,
            save_tokens: true,
            allow_insecure_http: false,
            ..HubConfig::default()
        };
        let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
        let state = Arc::new(AppState::new(
            config,
            Arc::clone(&store),
            Arc::clone(&clock) as Arc<dyn crate::ports::Clock>,
            Arc::new(RecordingEventPublisher::new()),
        ));
        let boot = state.auth.bootstrap().await.expect("bootstrap");
        let admin_token = boot.initial_admin_token.expect("admin token");
        let cluster_worker_token = boot.initial_worker_token.expect("worker token");

        let ts = format_utc_ts(fixed_time);
        store
            .write(move |tx| {
                tx.execute(
                    "INSERT INTO workers
                        (worker_id, display_name, mode, adapter_kind, model_id, supports_readonly_plan,
                         host_name, os_arch, worktree_path, status, instance_id, connection_id,
                         conn_epoch, worker_token_hash, active_generation, active_session_handle,
                         context_pct, context_metric_kind, turn_count_in_gen, handoff_requested,
                         last_heartbeat_at, updated_at)
                     VALUES ('w1', 'Worker 1', 'daemon', 'claude_code', 'claude-sonnet-4-6', 1,
                             'host', 'windows/x86_64', '.', 'offline', NULL, NULL,
                             0, NULL, 1, NULL, 0, 'exact', 0, 0, ?1, ?1)",
                    params![ts],
                )
                .map_err(|_| nexus_protocol::DomainError::new(ErrorCode::ErrInternal, "seed"))?;
                Ok(())
            })
            .await
            .expect("seed worker");

        let app = build_router(Arc::clone(&state));

        // 1. Unauthenticated requests to protected & unknown `/api/v1/*` and `/ws/*` MUST return 401.
        for path in [
            "/api/v1/auth/me",
            "/api/v1/rooms",
            "/api/v1/admin/humans",
            "/api/v1/admin/tls/ca.pem",
            "/api/v1/nonexistent",
            "/ws/ui",
        ] {
            let res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(path)
                        .body(Body::empty())
                        .expect("req"),
                )
                .await
                .expect("res");
            assert_eq!(res.status(), StatusCode::UNAUTHORIZED, "path: {path}");
            let env: ErrorEnvelope = read_json(res).await;
            assert_eq!(env.error.code, ErrorCode::ErrUnauthorized);
        }

        // 2. Admin login sets `Secure; HttpOnly; SameSite=Strict` cookie (tls_enabled = true).
        let login_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/auth/login")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::to_vec(&serde_json::json!({ "token": admin_token.expose() }))
                            .expect("json"),
                    ))
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(login_res.status(), StatusCode::OK);
        let set_cookie = login_res
            .headers()
            .get(header::SET_COOKIE)
            .expect("set-cookie")
            .to_str()
            .expect("str")
            .to_owned();
        assert!(set_cookie.contains("HttpOnly"));
        assert!(set_cookie.contains("SameSite=Strict"));
        assert!(set_cookie.contains("Secure"));
        let admin_cookie = extract_cookie_pair(&login_res);
        let admin_me: HumanIdentity = read_json(login_res).await;
        assert_eq!(admin_me.role, HumanRole::Admin);

        // 3. Sliding session refresh over HTTP (`REQ-022 R6`): advance clock 6 days -> `/auth/me`
        //    extends DB expiry AND re-emits `Set-Cookie` with `Max-Age=604800` and `Secure`.
        clock.advance(Duration::days(6));
        let slid_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/auth/me")
                    .header(header::COOKIE, &admin_cookie)
                    .body(Body::empty())
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(slid_res.status(), StatusCode::OK);
        let refreshed_cookie = slid_res
            .headers()
            .get(header::SET_COOKIE)
            .expect("slid request must emit refreshed Set-Cookie (REQ-022 R6)")
            .to_str()
            .expect("utf8");
        assert!(refreshed_cookie.starts_with(&admin_cookie));
        assert!(refreshed_cookie.contains("Max-Age=604800"));
        assert!(refreshed_cookie.contains("HttpOnly"));
        assert!(refreshed_cookie.contains("SameSite=Strict"));
        assert!(refreshed_cookie.contains("Secure"));

        // 4. Admin creates Member `alice`.
        let create_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/admin/humans")
                    .header(header::COOKIE, &admin_cookie)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::to_vec(&CreateHumanRequest {
                            human_id: "alice".to_owned(),
                            display_name: "Alice".to_owned(),
                            role: HumanRole::Member,
                        })
                        .expect("json"),
                    ))
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(create_res.status(), StatusCode::CREATED);
        let alice: HumanWithTokenResponse = read_json(create_res).await;
        assert_eq!(alice.human.role, HumanRole::Member);

        // 5. Member can call Human (`/auth/me`) and Shared (`/rooms`), but gets `403 ERR_ADMIN_PRIVILEGE_REQUIRED` on `/admin/*`.
        let member_admin_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/admin/humans")
                    .header(
                        header::AUTHORIZATION,
                        format!("Bearer {}", alice.token.expose()),
                    )
                    .body(Body::empty())
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(member_admin_res.status(), StatusCode::FORBIDDEN);
        let env: ErrorEnvelope = read_json(member_admin_res).await;
        assert_eq!(env.error.code, ErrorCode::ErrAdminPrivilegeRequired);

        // 6. Long-lived `dnx_w_` gets `401 ERR_CONNECTION_TOKEN_REQUIRED` on `/rooms`, forged `dnx_w_` gets `401 ERR_UNAUTHORIZED`.
        let dnx_w_rooms = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/rooms")
                    .header(
                        header::AUTHORIZATION,
                        format!("Bearer {}", cluster_worker_token.expose()),
                    )
                    .body(Body::empty())
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(dnx_w_rooms.status(), StatusCode::UNAUTHORIZED);
        let env: ErrorEnvelope = read_json(dnx_w_rooms).await;
        assert_eq!(env.error.code, ErrorCode::ErrConnectionTokenRequired);

        let bogus_w_admin = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/admin/humans")
                    .header(header::AUTHORIZATION, "Bearer dnx_w_forged_invalid_token")
                    .body(Body::empty())
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(bogus_w_admin.status(), StatusCode::UNAUTHORIZED);
        let env: ErrorEnvelope = read_json(bogus_w_admin).await;
        assert_eq!(env.error.code, ErrorCode::ErrUnauthorized);

        // 7. Active `dnx_c_` succeeds on `/rooms`, blocked `403` on Human/Admin, stale `409` after `kick`.
        let grant = state
            .auth
            .establish_worker_session("w1", "inst-1", Some(&cluster_worker_token), None)
            .await
            .expect("worker grant");

        let worker_rooms = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/rooms")
                    .header(
                        header::AUTHORIZATION,
                        format!("Bearer {}", grant.conn_token.expose()),
                    )
                    .body(Body::empty())
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(worker_rooms.status(), StatusCode::OK);
        let rooms_body: RoomListResponse = read_json(worker_rooms).await;
        assert!(rooms_body.rooms.iter().any(|r| r.room_id == "general"));

        let kick_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/admin/workers/w1/kick")
                    .header(header::COOKIE, &admin_cookie)
                    .body(Body::empty())
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(kick_res.status(), StatusCode::OK);
        assert!(grant.cancel_token.is_cancelled());

        let stale_rooms = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/rooms")
                    .header(
                        header::AUTHORIZATION,
                        format!("Bearer {}", grant.conn_token.expose()),
                    )
                    .body(Body::empty())
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(stale_rooms.status(), StatusCode::CONFLICT);
        let env: ErrorEnvelope = read_json(stale_rooms).await;
        assert_eq!(env.error.code, ErrorCode::ErrStaleConnection);

        // 8. Admin CA export returns PEM + fingerprint + nosniff.
        let ca_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/admin/tls/ca.pem")
                    .header(header::COOKIE, &admin_cookie)
                    .body(Body::empty())
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(ca_res.status(), StatusCode::OK);
        assert_eq!(
            ca_res
                .headers()
                .get("x-nexus-ca-fingerprint")
                .expect("fingerprint")
                .to_str()
                .expect("str"),
            tls_bundle.fingerprint_sha256
        );

        // 9. Logout clears cookie (`Max-Age=0`, NOT overwritten by sliding middleware) and invalidates session.
        clock.advance(Duration::days(2));
        let logout_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/auth/logout")
                    .header(header::COOKIE, &admin_cookie)
                    .body(Body::empty())
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(logout_res.status(), StatusCode::OK);
        let clear_hdr = logout_res
            .headers()
            .get(header::SET_COOKIE)
            .expect("clear cookie")
            .to_str()
            .expect("str");
        assert!(clear_hdr.contains("Max-Age=0"));

        let after_logout = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/auth/me")
                    .header(header::COOKIE, &admin_cookie)
                    .body(Body::empty())
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(after_logout.status(), StatusCode::UNAUTHORIZED);

        let _ = std::fs::remove_dir_all(&base_tmp);
    }

    #[tokio::test]
    async fn no_auth_mode_enforces_same_origin_csrf_on_admin_mutations_and_worker_isolation() {
        let fixed_time = Utc.with_ymd_and_hms(2026, 11, 28, 15, 0, 0).unwrap();
        let config = HubConfig {
            auth_enabled: false,
            tls_enabled: false,
            ..HubConfig::default()
        };
        let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
        let state = Arc::new(AppState::new(
            config,
            Arc::clone(&store),
            Arc::new(FixedClock::new(fixed_time)),
            Arc::new(RecordingEventPublisher::new()),
        ));
        state.auth.bootstrap().await.expect("bootstrap no-auth");

        let app = build_router(Arc::clone(&state));

        let create_body = serde_json::to_vec(&CreateHumanRequest {
            human_id: "carol".to_owned(),
            display_name: "Carol".to_owned(),
            role: HumanRole::Member,
        })
        .expect("json");

        // 1. Unauthenticated / cross-origin / unverifiable-origin Admin mutations MUST be blocked (`REQ-022 R3`).
        let unauth_admin = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/admin/humans")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(create_body.clone()))
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(unauth_admin.status(), StatusCode::UNAUTHORIZED);

        let cross_origin_unauth = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/admin/humans")
                    .header("sec-fetch-site", "cross-site")
                    .header(header::ORIGIN, "https://evil.example")
                    .header(header::HOST, "127.0.0.1:7700")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(create_body.clone()))
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(cross_origin_unauth.status(), StatusCode::FORBIDDEN);

        // 2. `POST /api/v1/auth/no-auth-session` rejects cross-site / mismatched Origin.
        let csrf_rejected = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/auth/no-auth-session")
                    .header("sec-fetch-site", "cross-site")
                    .body(Body::empty())
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(csrf_rejected.status(), StatusCode::FORBIDDEN);

        // 3. Same-origin Web UI obtains `local-admin` session cookie.
        let ok_session = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/auth/no-auth-session")
                    .header("sec-fetch-site", "same-origin")
                    .header(header::ORIGIN, "http://127.0.0.1:7700")
                    .header(header::HOST, "127.0.0.1:7700")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"display_name":"Solo Dev"}"#))
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(ok_session.status(), StatusCode::OK);
        let cookie_pair = extract_cookie_pair(&ok_session);
        let me: HumanIdentity = read_json(ok_session).await;
        assert_eq!(me.human_id, "local-admin");
        assert_eq!(me.display_name, "Solo Dev");

        // 4. Even WITH the `no-auth-session` cookie, an Admin mutation missing `Sec-Fetch-Site: same-origin`
        //    or carrying a cross-origin `Origin` MUST be rejected (`REQ-022 R3`).
        let missing_origin_with_cookie = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/admin/humans")
                    .header(header::COOKIE, &cookie_pair)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(create_body.clone()))
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(missing_origin_with_cookie.status(), StatusCode::FORBIDDEN);

        let mismatched_origin_with_cookie = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/admin/humans")
                    .header(header::COOKIE, &cookie_pair)
                    .header("sec-fetch-site", "same-origin")
                    .header(header::ORIGIN, "http://evil.example")
                    .header(header::HOST, "127.0.0.1:7700")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(create_body.clone()))
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(
            mismatched_origin_with_cookie.status(),
            StatusCode::FORBIDDEN
        );

        // 5. Same-origin authenticated session succeeds on Admin mutation!
        let same_origin_admin = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/admin/humans")
                    .header(header::COOKIE, &cookie_pair)
                    .header("sec-fetch-site", "same-origin")
                    .header(header::ORIGIN, "http://127.0.0.1:7700")
                    .header(header::HOST, "127.0.0.1:7700")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(create_body))
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(same_origin_admin.status(), StatusCode::CREATED);

        // 6. Worker client header is STILL blocked on `/admin/*` (`403`) and requires `dnx_c_` on `/rooms` (`401`).
        let worker_admin = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/admin/humans")
                    .header("x-nexus-client", "worker")
                    .header(header::COOKIE, &cookie_pair)
                    .header("sec-fetch-site", "same-origin")
                    .body(Body::empty())
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(worker_admin.status(), StatusCode::FORBIDDEN);
        let env: ErrorEnvelope = read_json(worker_admin).await;
        assert_eq!(env.error.code, ErrorCode::ErrHumanPrivilegeRequired);

        let worker_shared_no_token = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/rooms")
                    .header("x-nexus-client", "mcp")
                    .body(Body::empty())
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(worker_shared_no_token.status(), StatusCode::UNAUTHORIZED);
        let env: ErrorEnvelope = read_json(worker_shared_no_token).await;
        assert_eq!(env.error.code, ErrorCode::ErrConnectionTokenRequired);
    }

    #[tokio::test]
    async fn upload_lifecycle_guard_cleans_up_on_cancellation_during_create_and_publish() {
        use super::UploadLifecycleGuard;
        use tokio::io::AsyncWriteExt;
        let base_tmp =
            std::env::temp_dir().join(format!("nexus-r1-upload-cancel-{}", new_uuid_v7()));
        let data_dir = base_tmp.join(".nexus");
        let layout = NexusDataDir::new(&data_dir);
        let store = HubStore::open_file(layout.db_path()).expect("open db");
        let config = HubConfig {
            data_dir: data_dir.clone(),
            auth_enabled: true,
            tls_enabled: false,
            is_up_mode: false,
            save_tokens: false,
            allow_insecure_http: true,
            ..HubConfig::default()
        };
        let (state, _bus) = AppState::with_defaults(config, store);
        let _boot = state.auth.bootstrap().await.expect("bootstrap");

        let admin_actor = crate::domain::model::ActorContext::Human {
            human_id: "admin".to_owned(),
            display_name: "Admin".to_owned(),
            role: nexus_protocol::HumanRole::Admin,
        };
        let room_dir = Arc::new(
            state
                .room
                .prepare_room_attachment_upload(&admin_actor, "general")
                .await
                .expect("prepare room dir"),
        );
        let room_files_path = data_dir.join("files").join("general");

        // 1. Cancel while `create_attachment_temp_file` is inside `spawn_blocking` right AFTER
        //    creating `.upload.<id>.tmp` on disk -> blocking thread must close handle & unlink it.
        {
            let att_id = new_uuid_v7();
            let tmp_name = format!(".upload.{att_id}.tmp");
            let guard = UploadLifecycleGuard::new(
                state.room.clone(),
                "general",
                Arc::clone(&room_dir),
                tmp_name.clone(),
                att_id,
            );
            let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();

            let task = tokio::spawn(async move {
                let _ = guard
                    .create_staged_file(Some(Box::new(move || {
                        let _ = entered_tx.send(());
                        let _ = release_rx.recv();
                    })))
                    .await;
            });

            tokio::task::spawn_blocking(move || entered_rx.recv())
                .await
                .expect("join")
                .expect("blocking create reached pause");
            assert!(
                room_files_path.join(&tmp_name).exists(),
                "staged temp file should exist while paused in create_staged_file"
            );

            // Cancel HTTP task while blocking thread is paused, then release blocking thread.
            task.abort();
            let _ = task.await;
            let _ = release_tx.send(());

            // Wait briefly for the detached blocking thread to finish unlinking.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while room_files_path.join(&tmp_name).exists() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "orphan temp file was not deleted after cancellation during create"
                );
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }

        // 2. Cancel while `publish_attachment_temp_file` is inside `spawn_blocking` right AFTER
        //    renaming `.upload.<id>.tmp` -> `<id>` -> blocking thread must unlink `<id>`.
        {
            let att_id = new_uuid_v7();
            let tmp_name = format!(".upload.{att_id}.tmp");
            let guard = UploadLifecycleGuard::new(
                state.room.clone(),
                "general",
                Arc::clone(&room_dir),
                tmp_name,
                att_id.clone(),
            );
            let mut async_file = guard.create_staged_file(None).await.expect("create staged");
            async_file
                .write_all(b"cancel-during-publish-payload")
                .await
                .expect("write");
            async_file.flush().await.expect("flush");
            drop(async_file);

            let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let task = tokio::spawn(async move {
                let _ = guard
                    .publish_staged_file(Some(Box::new(move || {
                        let _ = entered_tx.send(());
                        let _ = release_rx.recv();
                    })))
                    .await;
            });

            tokio::task::spawn_blocking(move || entered_rx.recv())
                .await
                .expect("join")
                .expect("blocking publish reached pause");
            assert!(
                room_files_path.join(&att_id).exists(),
                "published file should exist right after rename while paused"
            );

            task.abort();
            let _ = task.await;
            let _ = release_tx.send(());

            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while room_files_path.join(&att_id).exists() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "orphan published file was not deleted after cancellation during publish"
                );
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }

        // 3. Cancel AFTER `publish_staged_file` succeeds, BEFORE DB commit handoff -> drop cleans `<id>`.
        {
            let att_id = new_uuid_v7();
            let tmp_name = format!(".upload.{att_id}.tmp");
            let guard = UploadLifecycleGuard::new(
                state.room.clone(),
                "general",
                Arc::clone(&room_dir),
                tmp_name,
                att_id.clone(),
            );
            let mut async_file = guard.create_staged_file(None).await.expect("create staged");
            async_file
                .write_all(b"cancel-after-publish")
                .await
                .expect("write");
            drop(async_file);
            guard.publish_staged_file(None).await.expect("publish");
            assert!(room_files_path.join(&att_id).exists());
            drop(guard);
            assert!(
                !room_files_path.join(&att_id).exists(),
                "dropping UploadLifecycleGuard in Published state must delete published file"
            );
        }

        // Verify zero leftover files in `files/general`.
        let entries: Vec<_> = std::fs::read_dir(&room_files_path)
            .expect("read room files dir")
            .collect();
        assert!(
            entries.is_empty(),
            "expected zero orphan files in files/general, found {}",
            entries.len()
        );
        assert_eq!(state.room.pending_orphan_file_cleanup_count(), 0);

        drop(room_dir);
        drop(state);
        let _ = std::fs::remove_dir_all(&base_tmp);
    }

    #[tokio::test]
    async fn embedded_ui_routes_security_headers_spa_fallback_and_api_isolation() {
        let store = HubStore::in_memory().expect("open in-memory store");
        let config = HubConfig {
            auth_enabled: true,
            tls_enabled: false,
            is_up_mode: true,
            save_tokens: false,
            allow_insecure_http: true,
            ..HubConfig::default()
        };
        let (state, _bus) = AppState::with_defaults(config, store);
        let app = build_router(Arc::new(state));

        // API and WS catch-alls MUST remain `401` regardless of `embedded-ui` feature.
        for path in ["/api/v1/unknown-route", "/ws/unknown-socket"] {
            let res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(path)
                        .body(Body::empty())
                        .expect("req"),
                )
                .await
                .expect("res");
            assert_eq!(
                res.status(),
                StatusCode::UNAUTHORIZED,
                "protected path {path} must never fall back to embedded UI"
            );
        }

        // POST / is always 405 Method Not Allowed.
        let post_root = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/")
                    .body(Body::empty())
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(post_root.status(), StatusCode::METHOD_NOT_ALLOWED);

        #[cfg(feature = "embedded-ui")]
        {
            let root_res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/")
                        .body(Body::empty())
                        .expect("req"),
                )
                .await
                .expect("res");
            assert_eq!(root_res.status(), StatusCode::OK);
            let ct = root_res
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            assert!(ct.starts_with("text/html"));
            assert_eq!(
                root_res
                    .headers()
                    .get(header::X_CONTENT_TYPE_OPTIONS)
                    .and_then(|v| v.to_str().ok()),
                Some("nosniff")
            );
            let csp = root_res
                .headers()
                .get(header::CONTENT_SECURITY_POLICY)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            assert!(csp.contains("default-src 'self'"));
            assert!(csp.contains("object-src 'none'"));
            let html = String::from_utf8(
                axum::body::to_bytes(root_res.into_body(), 1024 * 1024)
                    .await
                    .expect("bytes")
                    .to_vec(),
            )
            .expect("utf8");
            assert!(html.contains("<div id=\"app\"></div>"));
            assert!(
                !html.contains("http://") && !html.contains("https://"),
                "embedded index.html must contain zero external CDN/font URLs"
            );

            // PWA manifest, service worker, and local SVG icon must be served with exact MIME types.
            for (uri, expected_prefix) in [
                ("/manifest.webmanifest", "application/manifest+json"),
                ("/sw.js", "application/javascript"),
                ("/icons/icon.svg", "image/svg+xml"),
            ] {
                let res = app
                    .clone()
                    .oneshot(
                        Request::builder()
                            .uri(uri)
                            .body(Body::empty())
                            .expect("req"),
                    )
                    .await
                    .expect("res");
                assert_eq!(res.status(), StatusCode::OK, "expected 200 for {uri}");
                let got_ct = res
                    .headers()
                    .get(header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                assert!(
                    got_ct.starts_with(expected_prefix),
                    "expected {expected_prefix} for {uri}, got {got_ct}"
                );
                let body = String::from_utf8(
                    axum::body::to_bytes(res.into_body(), 1024 * 1024)
                        .await
                        .expect("asset bytes")
                        .to_vec(),
                )
                .expect("utf8 asset");
                let sanitized = if uri == "/icons/icon.svg" {
                    body.replace("xmlns=\"http://www.w3.org/2000/svg\"", "")
                } else {
                    body.clone()
                };
                assert!(
                    !sanitized.contains("http://") && !sanitized.contains("https://"),
                    "embedded asset {uri} must contain zero external URLs"
                );
                if uri == "/manifest.webmanifest" {
                    assert!(body.contains("\"standalone\""));
                    assert!(body.contains("\"start_url\""));
                } else if uri == "/sw.js" {
                    assert!(!body.contains("__DOT_NEXUS_SW_CACHE__"));
                    assert!(!body.contains("__DOT_NEXUS_SW_ASSETS__"));
                    assert!(body.contains("url.pathname.startsWith(\"/api/\")"));
                    assert!(body.contains("url.pathname.startsWith(\"/ws/\")"));
                    assert!(body.contains("req.mode === \"navigate\""));
                    // Verify every JS/CSS asset referenced by embedded `index.html` is listed in
                    // `SHELL_ASSETS` so first-install offline reload works without a second online load (`REQ-083 R2`).
                    let mut referenced_assets = Vec::new();
                    for prefix in ["src=\"/assets/", "href=\"/assets/"] {
                        let mut rest = html.as_str();
                        while let Some(idx) = rest.find(prefix) {
                            let after = &rest[idx + prefix.len()..];
                            if let Some(end) = after.find('"') {
                                referenced_assets.push(format!("/assets/{}", &after[..end]));
                                rest = &after[end + 1..];
                            } else {
                                break;
                            }
                        }
                    }
                    assert!(
                        referenced_assets.len() >= 2,
                        "expected index.html to reference at least entry JS and CSS assets, found {referenced_assets:?}"
                    );
                    for asset_path in &referenced_assets {
                        assert!(
                            body.contains(asset_path),
                            "embedded /sw.js SHELL_ASSETS missing {asset_path}"
                        );
                        let asset_res = app
                            .clone()
                            .oneshot(
                                Request::builder()
                                    .uri(asset_path)
                                    .body(Body::empty())
                                    .expect("asset req"),
                            )
                            .await
                            .expect("asset res");
                        assert_eq!(
                            asset_res.status(),
                            StatusCode::OK,
                            "precached asset {asset_path} must be served with 200 OK"
                        );
                    }
                }
            }

            // SPA client-side route falls back to index.html (`200`).
            let spa_res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/rooms/general")
                        .body(Body::empty())
                        .expect("req"),
                )
                .await
                .expect("res");
            assert_eq!(spa_res.status(), StatusCode::OK);

            // Missing static asset MUST return `404`, never HTML.
            let missing_asset = app
                .oneshot(
                    Request::builder()
                        .uri("/assets/nonexistent-chunk.js")
                        .body(Body::empty())
                        .expect("req"),
                )
                .await
                .expect("res");
            assert_eq!(missing_asset.status(), StatusCode::NOT_FOUND);
        }

        #[cfg(not(feature = "embedded-ui"))]
        {
            let root_res = app
                .oneshot(
                    Request::builder()
                        .uri("/")
                        .body(Body::empty())
                        .expect("req"),
                )
                .await
                .expect("res");
            assert_eq!(root_res.status(), StatusCode::NOT_FOUND);
            let env: ErrorEnvelope = read_json(root_res).await;
            assert_eq!(env.error.code, ErrorCode::ErrNotFound);
        }
    }
}
