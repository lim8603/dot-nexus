//! `nexus-agent`: Worker daemon and the `AgentAdapter` core port (`ADR-001`, `ADR-003`).

pub mod adapter;
pub mod daemon;

pub use adapter::{
    AdapterError, AdapterEvent, AdapterInvokeRequest, AdapterInvokeResult, AgentAdapter,
};
pub use daemon::{AgentDaemon, AgentDaemonConfig};
