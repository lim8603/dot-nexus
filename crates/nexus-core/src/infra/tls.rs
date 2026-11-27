//! Built-in TLS / local CA infrastructure scaffold (`ADR-002`, implemented in `TASK-003`).

use std::path::PathBuf;

/// TLS listener configuration derived from CLI flags and host bind address.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TlsConfig {
    /// Whether HTTPS/WSS is enabled.
    pub enabled: bool,
    /// Optional operator-supplied certificate path (`--tls-cert`).
    pub cert_path: Option<PathBuf>,
    /// Optional operator-supplied private key path (`--tls-key`).
    pub key_path: Option<PathBuf>,
}
