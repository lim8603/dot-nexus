//! `nexus-agent`: Worker daemon and the `AgentAdapter` core port (`ADR-001`, `ADR-003`).

pub mod adapter;
pub mod daemon;
pub mod tls;
pub mod tombstone;

pub use adapter::{
    AdapterError, AdapterEvent, AdapterInvokeRequest, AdapterInvokeResult, AgentAdapter,
};
pub use daemon::{AgentDaemon, AgentDaemonConfig, DaemonStateSnapshot};
pub use tombstone::CancelledRunTombstones;
