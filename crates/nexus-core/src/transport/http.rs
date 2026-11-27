//! HTTP REST router (`axum`) and canonical `ApiError` -> JSON `ErrorEnvelope` mapping.

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use nexus_protocol::{AuthModeResponse, DomainError, HealthResponse};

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

/// Builds the top-level `axum` HTTP router wired to `AppState`.
pub fn build_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/api/v1/health", get(health_handler))
        .route("/api/v1/auth/mode", get(auth_mode_handler))
        .with_state(state)
}

async fn health_handler(State(state): State<Arc<AppState>>) -> Json<HealthResponse> {
    Json(state.auth.health())
}

async fn auth_mode_handler(State(state): State<Arc<AppState>>) -> Json<AuthModeResponse> {
    Json(state.auth.auth_mode())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use chrono::{TimeZone, Utc};
    use nexus_protocol::{AuthModeResponse, HealthResponse, PROTOCOL_VERSION};
    use tower::ServiceExt;

    use crate::domain::model::HubConfig;
    use crate::infra::store::HubStore;
    use crate::ports::{FixedClock, RecordingEventPublisher};
    use crate::state::AppState;

    use super::build_router;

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

        let body_bytes = axum::body::to_bytes(health_res.into_body(), usize::MAX)
            .await
            .expect("read health body");
        let health: HealthResponse =
            serde_json::from_slice(&body_bytes).expect("parse health json");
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

        let mode_bytes = axum::body::to_bytes(mode_res.into_body(), usize::MAX)
            .await
            .expect("read auth mode body");
        let mode: AuthModeResponse =
            serde_json::from_slice(&mode_bytes).expect("parse auth mode json");
        assert_eq!(
            mode,
            AuthModeResponse {
                auth_enabled: true,
                tls_enabled: true,
            }
        );
    }
}
