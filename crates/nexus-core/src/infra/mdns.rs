//! Optional LAN mDNS discovery advertiser (`_dot-nexus._tcp.local.`, `FR-012`, `TASK-004`).
//!
//! Uses pure-Rust `mdns-sd`. Multicast failure in restricted/air-gapped VLANs is logged as a
//! warning and NEVER blocks hub startup; explicit `--hub <URL>` remains a first-class path.

use mdns_sd::{ServiceDaemon, ServiceInfo};
use nexus_protocol::PROTOCOL_VERSION;

use crate::domain::auth::is_loopback_host;

/// Canonical mDNS service type advertised on LAN (`FR-012`).
pub const MDNS_SERVICE_TYPE: &str = "_dot-nexus._tcp.local.";

/// mDNS announcement configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MdnsConfig {
    /// Whether mDNS advertisement is active (`false` when `--no-mdns` is set).
    pub enabled: bool,
    /// Listening port advertised to LAN peers.
    pub port: u16,
    /// Optional human-readable instance label (defaults to sanitized host name).
    pub instance_name: Option<String>,
}

impl Default for MdnsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            port: 7700,
            instance_name: None,
        }
    }
}

/// Active mDNS advertisement guard that unregisters and shuts down the daemon on drop.
pub struct MdnsAdvertiser {
    daemon: ServiceDaemon,
    service_fullname: String,
}

impl MdnsAdvertiser {
    /// Starts advertising `_dot-nexus._tcp.local.` on the local LAN unless disabled or bound to
    /// loopback only. Returns `None` without failing hub startup if mDNS is unavailable.
    #[must_use]
    pub fn start(config: &MdnsConfig, bind_host: &str, tls_enabled: bool) -> Option<Self> {
        if !config.enabled || is_loopback_host(bind_host) {
            return None;
        }

        let daemon = match ServiceDaemon::new() {
            Ok(d) => d,
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "mDNS advertisement unavailable on this host; clients can still connect via explicit --hub URL"
                );
                return None;
            }
        };

        let host_label = config
            .instance_name
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .map(sanitize_mdns_label)
            .unwrap_or_else(default_host_label);
        let instance_name = format!("dot-nexus-{host_label}-{}", config.port);
        let host_fqdn = format!("{host_label}.local.");

        let tls_val = if tls_enabled { "1" } else { "0" };
        let proto_val = PROTOCOL_VERSION.to_string();
        let properties = [
            ("version", env!("CARGO_PKG_VERSION")),
            ("protocol_version", proto_val.as_str()),
            ("tls", tls_val),
        ];

        let service_info = match ServiceInfo::new(
            MDNS_SERVICE_TYPE,
            &instance_name,
            &host_fqdn,
            "",
            config.port,
            &properties[..],
        ) {
            Ok(info) => info.enable_addr_auto(),
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "failed to build mDNS service record; continuing without LAN mDNS advertisement"
                );
                let _ = daemon.shutdown();
                return None;
            }
        };

        let service_fullname = service_info.get_fullname().to_owned();
        if let Err(err) = daemon.register(service_info) {
            tracing::warn!(
                error = %err,
                "failed to register mDNS service; continuing without LAN mDNS advertisement"
            );
            let _ = daemon.shutdown();
            return None;
        }

        tracing::info!(
            service = %service_fullname,
            port = config.port,
            tls_enabled,
            "mDNS LAN discovery advertisement active"
        );

        Some(Self {
            daemon,
            service_fullname,
        })
    }

    /// Returns the registered full mDNS service name.
    #[must_use]
    pub fn service_fullname(&self) -> &str {
        &self.service_fullname
    }
}

impl Drop for MdnsAdvertiser {
    fn drop(&mut self) {
        let _ = self.daemon.unregister(&self.service_fullname);
        let _ = self.daemon.shutdown();
    }
}

fn default_host_label() -> String {
    let raw = std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .unwrap_or_else(|_| "hub".to_owned());
    sanitize_mdns_label(&raw)
}

fn sanitize_mdns_label(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-')
        .take(32)
        .collect::<String>()
        .to_ascii_lowercase();
    let trimmed = cleaned.trim_matches('-');
    if trimmed.is_empty() {
        "hub".to_owned()
    } else {
        trimmed.to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::{MDNS_SERVICE_TYPE, MdnsAdvertiser, MdnsConfig, sanitize_mdns_label};

    #[test]
    fn mdns_skips_loopback_and_disabled_configs_cleanly() {
        assert_eq!(MDNS_SERVICE_TYPE, "_dot-nexus._tcp.local.");
        assert_eq!(sanitize_mdns_label("My_Host.01!"), "myhost01");
        assert_eq!(sanitize_mdns_label("!!!"), "hub");

        let cfg = MdnsConfig {
            enabled: true,
            port: 7700,
            instance_name: None,
        };
        assert!(MdnsAdvertiser::start(&cfg, "127.0.0.1", false).is_none());

        let disabled = MdnsConfig {
            enabled: false,
            port: 7700,
            instance_name: None,
        };
        assert!(MdnsAdvertiser::start(&disabled, "0.0.0.0", true).is_none());
    }
}
