//! Always-on worker daemon scaffold (`TASK-009`).

use std::path::PathBuf;
use std::time::Duration;

use nexus_protocol::{AdapterKind, DomainError, SecretToken};

/// Configuration for `dot-nexus agent`.
#[derive(Debug, Clone)]
pub struct AgentDaemonConfig {
    /// Target hub base URL (e.g., `http://127.0.0.1:7700` or `https://192.168.1.10:7700`).
    pub hub_url: String,
    /// Fixed worker identifier (`@worker-id` without leading `@`).
    pub worker_id: String,
    /// Worker authentication token (`dnx_w_...`), redacted in logs.
    pub worker_token: Option<SecretToken>,
    /// Optional one-time Admin takeover ticket (`dnx_t_...`), redacted in logs.
    pub takeover_ticket: Option<SecretToken>,
    /// Selected adapter kind.
    pub adapter_kind: AdapterKind,
    /// Isolated worktree directory outside `.nexus/`.
    pub worktree_path: PathBuf,
    /// Local deadman cancellation grace period upon WS disconnect (`default 30s`, `REQ-002 R7`).
    pub disconnect_grace: Duration,
}

/// Worker daemon handle (full WebSocket loop, reconnection reconciliation, and `cancelled_run_ids`
/// tombstone cache implemented in `TASK-009`).
#[derive(Debug, Clone)]
pub struct AgentDaemon {
    config: AgentDaemonConfig,
}

impl AgentDaemon {
    /// Creates a new `AgentDaemon` with the supplied configuration.
    #[must_use]
    pub const fn new(config: AgentDaemonConfig) -> Self {
        Self { config }
    }

    /// Returns the daemon configuration.
    #[must_use]
    pub const fn config(&self) -> &AgentDaemonConfig {
        &self.config
    }

    /// Starts the daemon loop (implemented in `TASK-009`).
    pub async fn run(&self) -> Result<(), DomainError> {
        Err(DomainError::feature_not_enabled(
            "dot-nexus agent daemon loop is scheduled for TASK-009.",
        ))
    }
}
