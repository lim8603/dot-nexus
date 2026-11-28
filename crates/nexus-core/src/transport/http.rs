//! HTTP REST router (`axum`), 3-tier RBAC request extractors, and canonical
//! `ApiError` -> JSON `ErrorEnvelope` mapping (`ADR-001`, `ADR-002`, `interface_contract.md` §2).
//!
//! Strictly obeys the Pragmatic Hexagonal boundary (`REQ-006 R5`): zero SQL and zero domain
//! invariants are written in handlers; all auth/RBAC/storage logic delegates to `service`.

use std::sync::Arc;

use axum::extract::{FromRequestParts, Path, State};
use axum::http::StatusCode;
use axum::http::header::{self, HeaderMap, HeaderName, HeaderValue};
use axum::http::request::Parts;
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, patch, post};
use axum::{Json, Router};
use nexus_protocol::{
    AuthModeResponse, CreateHumanRequest, DomainError, ErrorCode, HealthResponse, HumanAccountDto,
    HumanIdentity, HumanListResponse, HumanWithTokenResponse, HumansPresenceResponse, LoginRequest,
    LogoutResponse, NoAuthSessionRequest, RevokeHumanResponse, RoomListResponse, SecretToken,
    TakeoverTicketResponse, UpdateHumanRequest, WorkerKickResponse, WorkerTokenResponse,
};

use crate::domain::auth::{
    SESSION_TTL_DAYS, extract_session_cookie, format_clear_session_cookie, format_session_cookie,
};
use crate::service::auth::{AuthHeaders, AuthenticatedRequest, RouteAuthTier};
use crate::state::AppState;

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
        let headers = extract_auth_headers(&parts.headers);
        let auth = state
            .auth
            .authenticate_request(&headers, RouteAuthTier::Shared)
            .await?;
        Ok(Self(auth))
    }
}

impl FromRequestParts<Arc<AppState>> for HumanActor {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<AppState>,
    ) -> Result<Self, Self::Rejection> {
        let headers = extract_auth_headers(&parts.headers);
        let auth = state
            .auth
            .authenticate_request(&headers, RouteAuthTier::Human)
            .await?;
        Ok(Self(auth))
    }
}

impl FromRequestParts<Arc<AppState>> for AdminActor {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<AppState>,
    ) -> Result<Self, Self::Rejection> {
        let headers = extract_auth_headers(&parts.headers);
        let auth = state
            .auth
            .authenticate_request(&headers, RouteAuthTier::Admin)
            .await?;
        Ok(Self(auth))
    }
}

/// Builds the top-level `axum` HTTP router wired to `AppState`.
pub fn build_router(state: Arc<AppState>) -> Router {
    Router::new()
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
        // Shared Worker (`dnx_c_`) + Human routes
        .route("/api/v1/rooms", get(list_rooms_handler))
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
        .route("/api/v1/admin/tls/ca.pem", get(admin_export_ca_handler))
        // Protected catch-all fallbacks guaranteeing 100% `401` on all non-public `/api/v1/*` and `/ws/*`
        .route("/api/v1/admin/{*rest}", any(protected_admin_not_found))
        .route("/api/v1/{*rest}", any(protected_shared_not_found))
        .route("/ws/{*rest}", any(protected_ws_not_found))
        .with_state(state)
}

fn extract_auth_headers(headers: &HeaderMap) -> AuthHeaders {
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

    AuthHeaders {
        bearer_token,
        session_cookie,
        client_header,
        sec_fetch_site,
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
    let auth_headers = extract_auth_headers(&headers);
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
    use chrono::{TimeZone, Utc};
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
            }
        );
    }

    #[tokio::test]
    async fn full_three_tier_rbac_cookie_security_and_dnx_c_boundary_over_http() {
        let base_tmp =
            std::env::temp_dir().join(format!("dot-nexus-http-rbac-test-{}", new_uuid_v7()));
        let data_dir = base_tmp.join("nexus");
        let tls_cfg = TlsConfig::resolve("0.0.0.0", None, None, false).expect("tls");
        let tls_bundle = prepare_tls_runtime(&NexusDataDir::new(&data_dir), &tls_cfg, "0.0.0.0")
            .expect("gen tls")
            .expect("tls enabled");

        let fixed_time = Utc.with_ymd_and_hms(2026, 11, 28, 14, 0, 0).unwrap();
        let config = HubConfig {
            data_dir: data_dir.clone(),
            bind_host: "0.0.0.0".to_owned(),
            auth_enabled: true,
            tls_enabled: true,
            is_up_mode: false,
            save_tokens: true,
            allow_insecure_http: false,
        };
        let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
        let state = Arc::new(AppState::new(
            config,
            Arc::clone(&store),
            Arc::new(FixedClock::new(fixed_time)),
            Arc::new(RecordingEventPublisher::new()),
        ));
        let boot = state.auth.bootstrap().await.expect("bootstrap");
        let admin_token = boot.initial_admin_token.expect("admin token");
        let cluster_worker_token = boot.initial_worker_token.expect("worker token");

        // Seed worker row for WS session establishment test.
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

        // 2. Admin login sets `Secure; HttpOnly; SameSite=Strict` cookie (since tls_enabled = true).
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

        // 3. Admin creates Member `alice`.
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

        // 4. Member can call Human (`/auth/me`) and Shared (`/rooms`), but gets `403 ERR_ADMIN_PRIVILEGE_REQUIRED` on `/admin/*`.
        let me_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/auth/me")
                    .header(
                        header::AUTHORIZATION,
                        format!("Bearer {}", alice.token.expose()),
                    )
                    .body(Body::empty())
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(me_res.status(), StatusCode::OK);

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

        // 5. Long-lived `dnx_w_` gets `401 ERR_CONNECTION_TOKEN_REQUIRED` on `/rooms` and `403 ERR_HUMAN_PRIVILEGE_REQUIRED` on `/admin/*`.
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

        // Forged `dnx_w_bogus` gets `401 ERR_UNAUTHORIZED` even on `/admin/*` (never leaks 403).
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

        // 6. Active `dnx_c_` succeeds on `/rooms`, gets `403 ERR_HUMAN_PRIVILEGE_REQUIRED` on `/auth/me` and `/admin/*`,
        //    and gets `409 ERR_STALE_CONNECTION` immediately after Admin `/admin/workers/w1/kick`.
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

        let worker_me = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/auth/me")
                    .header(
                        header::AUTHORIZATION,
                        format!("Bearer {}", grant.conn_token.expose()),
                    )
                    .body(Body::empty())
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(worker_me.status(), StatusCode::FORBIDDEN);
        let env: ErrorEnvelope = read_json(worker_me).await;
        assert_eq!(env.error.code, ErrorCode::ErrHumanPrivilegeRequired);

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

        // 7. Admin CA export endpoint returns PEM + fingerprint + nosniff; Member is blocked.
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
        assert_eq!(
            ca_res
                .headers()
                .get(header::X_CONTENT_TYPE_OPTIONS)
                .expect("nosniff")
                .to_str()
                .expect("str"),
            "nosniff"
        );

        // 8. Admin logout invalidates session cookie immediately.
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
    async fn no_auth_mode_enforces_csrf_worker_header_isolation_and_dnx_c_requirement() {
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

        // 1. `POST /api/v1/auth/no-auth-session` without `Sec-Fetch-Site: same-origin` is rejected (CSRF).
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

        // 2. Same-origin Web UI gets `local-admin` session cookie with display_name override (no `Secure` on loopback).
        let ok_session = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/auth/no-auth-session")
                    .header("sec-fetch-site", "same-origin")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"display_name":"Solo Dev"}"#))
                    .expect("req"),
            )
            .await
            .expect("res");
        assert_eq!(ok_session.status(), StatusCode::OK);
        let set_cookie = ok_session
            .headers()
            .get(header::SET_COOKIE)
            .expect("set-cookie")
            .to_str()
            .expect("str")
            .to_owned();
        assert!(set_cookie.contains("HttpOnly"));
        assert!(set_cookie.contains("SameSite=Strict"));
        assert!(!set_cookie.contains("Secure"));
        let cookie_pair = extract_cookie_pair(&ok_session);
        let me: HumanIdentity = read_json(ok_session).await;
        assert_eq!(me.human_id, "local-admin");
        assert_eq!(me.display_name, "Solo Dev");

        // 3. Even in `--no-auth`, `X-Nexus-Client: worker` is blocked on `/admin/*` with `403`
        //    and requires `dnx_c_` on Shared REST (`401 ERR_CONNECTION_TOKEN_REQUIRED`)!
        let worker_admin = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/admin/humans")
                    .header("x-nexus-client", "worker")
                    .header(header::COOKIE, &cookie_pair)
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
}
