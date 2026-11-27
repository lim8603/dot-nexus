//! Authentication, 3-tier RBAC, and Human account service (`TASK-003`).

use std::sync::Arc;

use nexus_protocol::{AuthModeResponse, HealthResponse, PROTOCOL_VERSION};

use crate::domain::model::HubConfig;
use crate::infra::store::HubStore;
use crate::ports::{Clock, EventPublisher};

/// Service coordinating hub authentication, sessions, and Human RBAC.
#[derive(Clone)]
pub struct AuthService {
    config: HubConfig,
    store: Arc<HubStore>,
    clock: Arc<dyn Clock>,
    events: Arc<dyn EventPublisher>,
}

impl AuthService {
    /// Creates a new `AuthService` wired with concrete `HubStore` and core ports.
    #[must_use]
    pub fn new(
        config: HubConfig,
        store: Arc<HubStore>,
        clock: Arc<dyn Clock>,
        events: Arc<dyn EventPublisher>,
    ) -> Self {
        Self {
            config,
            store,
            clock,
            events,
        }
    }

    /// Builds the public `GET /api/v1/health` response payload.
    #[must_use]
    pub fn health(&self) -> HealthResponse {
        HealthResponse {
            status: "ok".to_owned(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            protocol_version: PROTOCOL_VERSION,
            tls_enabled: self.config.tls_enabled,
            timestamp_utc: self.clock.now_utc(),
        }
    }

    /// Builds the public `GET /api/v1/auth/mode` response payload.
    #[must_use]
    pub fn auth_mode(&self) -> AuthModeResponse {
        AuthModeResponse {
            auth_enabled: self.config.auth_enabled,
            tls_enabled: self.config.tls_enabled,
        }
    }

    /// Returns a reference to the backing `HubStore`.
    #[must_use]
    pub fn store(&self) -> &Arc<HubStore> {
        &self.store
    }

    /// Returns a reference to the `EventPublisher` port.
    #[must_use]
    pub fn events(&self) -> &Arc<dyn EventPublisher> {
        &self.events
    }
}
