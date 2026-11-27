//! Shared protocol types, error contracts, WebSocket frames, and MCP schemas for `dot-nexus`.

pub mod error;
pub mod mcp;
pub mod secret;
pub mod types;
pub mod ws;

/// Numeric wire protocol version advertised by the hub.
pub const PROTOCOL_VERSION: u32 = 1;

/// REST API version prefix.
pub const API_VERSION: &str = "v1";

/// Target MCP specification version (`interface_contract.md` §4).
pub const MCP_PROTOCOL_VERSION: &str = "2025-03-26";

/// Generates a time-ordered UUID v7 string used for entity identifiers (`data_model.md`).
#[must_use]
pub fn new_uuid_v7() -> String {
    uuid::Uuid::now_v7().to_string()
}

pub use error::{DomainError, ErrorBody, ErrorCode, ErrorEnvelope, InternalReasonCode};
pub use secret::SecretToken;
pub use types::*;
