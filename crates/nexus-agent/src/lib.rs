//! `nexus-agent`: Worker daemon and the `AgentAdapter` core port (`ADR-001`, `ADR-003`).

pub mod adapter;
pub mod daemon;
pub mod tls;
pub mod tombstone;

pub use adapter::{
    AdapterError, AdapterEvent, AdapterInvokeRequest, AdapterInvokeResult, AgentAdapter,
};
pub use daemon::{
    AgentDaemon, AgentDaemonConfig, DEFAULT_DISCONNECT_GRACE, DaemonStateSnapshot,
    MAX_DISCONNECT_GRACE, MAX_DISCONNECT_GRACE_SEC, MIN_DISCONNECT_GRACE, MIN_DISCONNECT_GRACE_SEC,
    validate_disconnect_grace,
};
pub use tombstone::CancelledRunTombstones;
