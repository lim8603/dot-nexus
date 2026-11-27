//! Optional LAN mDNS discovery scaffold (`_dot-nexus._tcp.local.`, implemented in `TASK-004`).

/// Canonical mDNS service type advertised on LAN.
pub const MDNS_SERVICE_TYPE: &str = "_dot-nexus._tcp.local.";

/// mDNS announcement configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MdnsConfig {
    /// Whether mDNS advertisement is active (`false` when `--no-mdns` is set).
    pub enabled: bool,
    /// Listening port advertised to LAN peers.
    pub port: u16,
}

impl Default for MdnsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            port: 7700,
        }
    }
}
