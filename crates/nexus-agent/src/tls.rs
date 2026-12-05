//! Worker WebSocket URL validation and TLS trust/pinning configuration (`ADR-002` §3, `R11`,
//! `interface_contract.md` §3.2 & §6).

use std::io::BufReader;
use std::net::IpAddr;
use std::path::Path;
use std::sync::{Arc, OnceLock};

use nexus_protocol::{DomainError, ErrorCode};
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::{CertificateError, ClientConfig, DigitallySignedStruct, Error as RustlsError};
use rustls::{RootCertStore, SignatureScheme};
use rustls_pki_types::{CertificateDer, ServerName, UnixTime};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio_tungstenite::Connector;

/// Canonical hub WebSocket endpoint path for worker daemons and MCP bridges.
const WS_WORKER_PATH: &str = "/ws/worker";

/// Ensures the process-wide `rustls` `ring` CryptoProvider is installed once.
fn ensure_ring_crypto_provider() {
    static INIT: OnceLock<()> = OnceLock::new();
    INIT.get_or_init(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

/// Returns `true` when `host` resolves lexically to a loopback address (`localhost`, `127.0.0.0/8`, `::1`).
#[must_use]
pub fn is_loopback_host(host: &str) -> bool {
    let trimmed = host.trim();
    let unbracketed = trimmed
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(trimmed);
    if unbracketed.eq_ignore_ascii_case("localhost") {
        return true;
    }
    unbracketed
        .parse::<IpAddr>()
        .is_ok_and(|ip| ip.is_loopback())
}

/// Normalizes a hub base URL (`http://`, `https://`, `ws://`, `wss://`) into its `/ws/worker`
/// WebSocket URL and enforces the non-loopback TLS policy (`ADR-002` §3, `R11`).
///
/// Returns `(ws_url, is_tls)`.
pub fn build_worker_ws_url(
    hub_url: &str,
    allow_insecure_http: bool,
) -> Result<(String, bool), DomainError> {
    let trimmed = hub_url.trim();
    if trimmed.is_empty() {
        return Err(DomainError::validation("--hub URL must not be empty."));
    }
    if trimmed.contains('?') || trimmed.contains('#') {
        return Err(DomainError::validation(
            "--hub URL must not contain query parameters or fragments.",
        ));
    }

    let (ws_scheme, is_tls, rest) = if let Some(r) = trimmed.strip_prefix("https://") {
        ("wss", true, r)
    } else if let Some(r) = trimmed.strip_prefix("wss://") {
        ("wss", true, r)
    } else if let Some(r) = trimmed.strip_prefix("http://") {
        ("ws", false, r)
    } else if let Some(r) = trimmed.strip_prefix("ws://") {
        ("ws", false, r)
    } else {
        return Err(DomainError::validation(
            "--hub URL must start with http://, https://, ws://, or wss://.",
        ));
    };

    let (authority, raw_path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    if authority.is_empty() || authority.contains('@') {
        return Err(DomainError::validation(
            "--hub URL must specify a valid host[:port] without userinfo.",
        ));
    }

    let host = extract_host_from_authority(authority)?;
    if !is_tls && !is_loopback_host(host) && !allow_insecure_http {
        return Err(DomainError::validation(format!(
            "Refusing plaintext WS to non-loopback host '{host}'; use https:// / wss:// with --tls-ca or --tls-pin, or pass --allow-insecure-http explicitly."
        )));
    }

    let clean_path = raw_path.trim_end_matches('/');
    let final_path = if clean_path.is_empty() {
        WS_WORKER_PATH.to_owned()
    } else if clean_path.ends_with(WS_WORKER_PATH) {
        clean_path.to_owned()
    } else {
        format!("{clean_path}{WS_WORKER_PATH}")
    };

    Ok((format!("{ws_scheme}://{authority}{final_path}"), is_tls))
}

/// Normalizes a hub base URL (`http://`, `https://`, `ws://`, `wss://`) into its HTTP(S) base URL
/// (stripping any trailing `/ws/worker` suffix and trailing slashes) and enforces the non-loopback
/// TLS policy (`ADR-002` §3, `R11`).
///
/// Returns `(http_base_url, is_tls)`.
pub fn build_hub_http_url(
    hub_url: &str,
    allow_insecure_http: bool,
) -> Result<(String, bool), DomainError> {
    let trimmed = hub_url.trim();
    if trimmed.is_empty() {
        return Err(DomainError::validation("--hub URL must not be empty."));
    }
    if trimmed.contains('?') || trimmed.contains('#') {
        return Err(DomainError::validation(
            "--hub URL must not contain query parameters or fragments.",
        ));
    }

    let (http_scheme, is_tls, rest) = if let Some(r) = trimmed.strip_prefix("https://") {
        ("https", true, r)
    } else if let Some(r) = trimmed.strip_prefix("wss://") {
        ("https", true, r)
    } else if let Some(r) = trimmed.strip_prefix("http://") {
        ("http", false, r)
    } else if let Some(r) = trimmed.strip_prefix("ws://") {
        ("http", false, r)
    } else {
        return Err(DomainError::validation(
            "--hub URL must start with http://, https://, ws://, or wss://.",
        ));
    };

    let (authority, raw_path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    if authority.is_empty() || authority.contains('@') {
        return Err(DomainError::validation(
            "--hub URL must specify a valid host[:port] without userinfo.",
        ));
    }

    let host = extract_host_from_authority(authority)?;
    if !is_tls && !is_loopback_host(host) && !allow_insecure_http {
        return Err(DomainError::validation(format!(
            "Refusing plaintext HTTP to non-loopback host '{host}'; use https:// with --tls-ca or --tls-pin, or pass --allow-insecure-http explicitly."
        )));
    }

    let clean_path = raw_path.trim_end_matches('/');
    let base_path = clean_path
        .strip_suffix(WS_WORKER_PATH)
        .unwrap_or(clean_path);

    Ok((format!("{http_scheme}://{authority}{base_path}"), is_tls))
}

fn extract_host_from_authority(authority: &str) -> Result<&str, DomainError> {
    if authority.starts_with('[') {
        let Some(end) = authority.find(']') else {
            return Err(DomainError::validation(
                "Malformed IPv6 host in --hub URL (missing ']').",
            ));
        };
        let host = &authority[..=end];
        let after = &authority[end + 1..];
        if !after.is_empty() {
            let Some(port) = after.strip_prefix(':') else {
                return Err(DomainError::validation(
                    "Malformed port suffix after IPv6 host in --hub URL.",
                ));
            };
            if port.is_empty() || port.parse::<u16>().is_err() {
                return Err(DomainError::validation("Invalid port number in --hub URL."));
            }
        }
        return Ok(host);
    }

    match authority.rsplit_once(':') {
        Some((host, port)) if !host.is_empty() => {
            if port.is_empty() || port.parse::<u16>().is_err() {
                return Err(DomainError::validation("Invalid port number in --hub URL."));
            }
            Ok(host)
        }
        _ => Ok(authority),
    }
}

/// Parses a SHA-256 certificate pin string (64 hex characters, accepting optional `sha256:` prefix
/// and optional `:` / `-` / whitespace separators).
pub fn parse_sha256_pin(raw: &str) -> Result<[u8; 32], DomainError> {
    let trimmed = raw.trim();
    let without_prefix = trimmed
        .strip_prefix("sha256:")
        .or_else(|| trimmed.strip_prefix("SHA256:"))
        .unwrap_or(trimmed);
    let hex_only: String = without_prefix
        .chars()
        .filter(|c| !matches!(c, ':' | '-' | ' ' | '\t'))
        .collect();
    if hex_only.len() != 64 {
        return Err(DomainError::validation(
            "--tls-pin must be a 64-hex-character SHA-256 certificate fingerprint.",
        ));
    }
    let bytes = hex_only.as_bytes();
    let mut out = [0u8; 32];
    for i in 0..32 {
        let hi = hex_nibble(bytes[i * 2])?;
        let lo = hex_nibble(bytes[i * 2 + 1])?;
        out[i] = (hi << 4) | lo;
    }
    Ok(out)
}

fn hex_nibble(b: u8) -> Result<u8, DomainError> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(DomainError::validation(
            "--tls-pin contains non-hexadecimal characters.",
        )),
    }
}

/// Builds an optional `rustls::ClientConfig` honoring `--tls-ca` and/or `--tls-pin`
/// (`interface_contract.md` §3.2 & §6). Shared by both WS (`tokio-tungstenite`) and HTTP
/// (`reqwest`) worker/MCP clients so CA trust and certificate pinning behave identically.
pub fn build_rustls_client_config(
    tls_ca: Option<&Path>,
    tls_pin: Option<&str>,
) -> Result<Option<Arc<ClientConfig>>, DomainError> {
    ensure_ring_crypto_provider();

    let ca_certs: Option<Vec<CertificateDer<'static>>> = match tls_ca {
        Some(path) => {
            let pem_bytes = std::fs::read(path).map_err(|err| {
                DomainError::validation(format!(
                    "Failed to read --tls-ca PEM '{}': {err}",
                    path.display()
                ))
            })?;
            let mut reader = BufReader::new(pem_bytes.as_slice());
            let parsed: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut reader)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|err| {
                    DomainError::validation(format!(
                        "Failed to parse --tls-ca PEM '{}': {err}",
                        path.display()
                    ))
                })?;
            if parsed.is_empty() {
                return Err(DomainError::validation(format!(
                    "--tls-ca PEM '{}' contains zero certificates.",
                    path.display()
                )));
            }
            Some(parsed)
        }
        None => None,
    };

    let pin_digest = match tls_pin {
        Some(raw) => Some(parse_sha256_pin(raw)?),
        None => None,
    };

    match (ca_certs, pin_digest) {
        (None, None) => Ok(None),
        (Some(certs), None) => {
            let mut roots = RootCertStore::empty();
            for cert in certs {
                roots.add(cert).map_err(|err| {
                    DomainError::validation(format!("Invalid CA certificate in --tls-ca: {err}"))
                })?;
            }
            let provider = Arc::new(rustls::crypto::ring::default_provider());
            let cfg = ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .map_err(|err| {
                    DomainError::new(
                        ErrorCode::ErrInternal,
                        format!("Failed to configure rustls protocol versions: {err}"),
                    )
                })?
                .with_root_certificates(roots)
                .with_no_client_auth();
            Ok(Some(Arc::new(cfg)))
        }
        (maybe_ca_certs, Some(pin)) => {
            let provider = Arc::new(rustls::crypto::ring::default_provider());
            let (ca_verifier, ca_digests) = if let Some(certs) = maybe_ca_certs {
                let mut roots = RootCertStore::empty();
                let mut digests = Vec::with_capacity(certs.len());
                for cert in certs {
                    let digest: [u8; 32] = Sha256::digest(cert.as_ref()).into();
                    digests.push(digest);
                    roots.add(cert).map_err(|err| {
                        DomainError::validation(format!(
                            "Invalid CA certificate in --tls-ca: {err}"
                        ))
                    })?;
                }
                let verifier = WebPkiServerVerifier::builder_with_provider(
                    Arc::new(roots),
                    Arc::clone(&provider),
                )
                .build()
                .map_err(|err| {
                    DomainError::validation(format!(
                        "Failed to build WebPKI verifier for --tls-ca: {err}"
                    ))
                })?;
                (Some(verifier), digests)
            } else {
                (None, Vec::new())
            };

            let verifier = Arc::new(PinnedServerCertVerifier {
                expected_pin: pin,
                ca_verifier,
                ca_digests,
                provider: Arc::clone(&provider),
            });

            let cfg = ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .map_err(|err| {
                    DomainError::new(
                        ErrorCode::ErrInternal,
                        format!("Failed to configure rustls protocol versions: {err}"),
                    )
                })?
                .dangerous()
                .with_custom_certificate_verifier(verifier)
                .with_no_client_auth();

            Ok(Some(Arc::new(cfg)))
        }
    }
}

/// Builds an optional `tokio-tungstenite` TLS connector honoring `--tls-ca` and/or `--tls-pin`
/// (`interface_contract.md` §3.2 & §6).
pub fn build_ws_tls_connector(
    tls_ca: Option<&Path>,
    tls_pin: Option<&str>,
) -> Result<Option<Connector>, DomainError> {
    Ok(build_rustls_client_config(tls_ca, tls_pin)?.map(Connector::Rustls))
}

#[derive(Debug)]
struct PinnedServerCertVerifier {
    expected_pin: [u8; 32],
    ca_verifier: Option<Arc<WebPkiServerVerifier>>,
    ca_digests: Vec<[u8; 32]>,
    provider: Arc<CryptoProvider>,
}

impl PinnedServerCertVerifier {
    fn matches_pin(&self, cert: &CertificateDer<'_>) -> bool {
        let digest = Sha256::digest(cert.as_ref());
        bool::from(digest.as_slice().ct_eq(&self.expected_pin))
    }
}

impl ServerCertVerifier for PinnedServerCertVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, RustlsError> {
        if let Some(ca_verifier) = &self.ca_verifier {
            // Both `--tls-ca` and `--tls-pin` provided: enforce full WebPKI chain verification
            // against `--tls-ca` AND require the pin to match the leaf, an intermediate, or a
            // configured CA root.
            let verified = ca_verifier.verify_server_cert(
                end_entity,
                intermediates,
                server_name,
                ocsp_response,
                now,
            )?;
            let matched = self.matches_pin(end_entity)
                || intermediates.iter().any(|c| self.matches_pin(c))
                || self
                    .ca_digests
                    .iter()
                    .any(|d| bool::from(d.ct_eq(&self.expected_pin)));
            if matched {
                return Ok(verified);
            }
            return Err(RustlsError::InvalidCertificate(
                CertificateError::UnknownIssuer,
            ));
        }

        // `--tls-pin` only:
        // 1. Direct leaf certificate pin: TLS handshake signature binds the server's private key
        //    to `end_entity`.
        if self.matches_pin(end_entity) {
            return Ok(ServerCertVerified::assertion());
        }

        // 2. Pinned local CA certificate presented in the served chain (`[leaf, ca]` from hub's
        //    auto-generated TLS): MUST cryptographically verify that `end_entity` is signed by
        //    that pinned CA, valid at `now`, and matches `server_name` (defeats rogue-leaf +
        //    appended-victim-CA spoofing).
        if let Some(pinned_ca) = intermediates.iter().find(|c| self.matches_pin(c)) {
            let mut roots = RootCertStore::empty();
            roots
                .add(pinned_ca.clone())
                .map_err(|_| RustlsError::InvalidCertificate(CertificateError::BadEncoding))?;
            let verifier = WebPkiServerVerifier::builder_with_provider(
                Arc::new(roots),
                Arc::clone(&self.provider),
            )
            .build()
            .map_err(|_| RustlsError::InvalidCertificate(CertificateError::UnknownIssuer))?;
            return verifier.verify_server_cert(
                end_entity,
                intermediates,
                server_name,
                ocsp_response,
                now,
            );
        }

        Err(RustlsError::InvalidCertificate(
            CertificateError::UnknownIssuer,
        ))
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::{build_worker_ws_url, is_loopback_host, parse_sha256_pin};

    #[test]
    fn worker_ws_url_normalization_and_non_loopback_tls_policy() {
        assert!(is_loopback_host("127.0.0.1"));
        assert!(is_loopback_host("localhost"));
        assert!(is_loopback_host("[::1]"));
        assert!(!is_loopback_host("192.168.1.10"));

        assert_eq!(
            build_worker_ws_url("http://127.0.0.1:7700", false).expect("loopback http"),
            ("ws://127.0.0.1:7700/ws/worker".to_owned(), false)
        );
        assert_eq!(
            build_worker_ws_url("https://192.168.1.10:7700/", false).expect("lan https"),
            ("wss://192.168.1.10:7700/ws/worker".to_owned(), true)
        );
        assert_eq!(
            build_worker_ws_url("wss://192.168.1.10:7700/ws/worker", false).expect("lan wss"),
            ("wss://192.168.1.10:7700/ws/worker".to_owned(), true)
        );

        // Plaintext to LAN rejected without `--allow-insecure-http`.
        assert!(build_worker_ws_url("http://192.168.1.10:7700", false).is_err());
        assert!(build_worker_ws_url("ws://192.168.1.10:7700", false).is_err());
        assert_eq!(
            build_worker_ws_url("http://192.168.1.10:7700", true).expect("explicit insecure"),
            ("ws://192.168.1.10:7700/ws/worker".to_owned(), false)
        );
    }

    #[test]
    fn sha256_pin_parser_accepts_plain_colon_and_prefixed_hex() {
        let plain = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let colon = "sha256:01:23:45:67:89:AB:CD:EF:01:23:45:67:89:AB:CD:EF:01:23:45:67:89:AB:CD:EF:01:23:45:67:89:AB:CD:EF";
        let d1 = parse_sha256_pin(plain).expect("plain");
        let d2 = parse_sha256_pin(colon).expect("colon");
        assert_eq!(d1, d2);
        assert!(parse_sha256_pin("deadbeef").is_err());
        assert!(
            parse_sha256_pin("zz23456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
                .is_err()
        );
    }
}
