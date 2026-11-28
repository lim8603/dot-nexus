//! Built-in automatic TLS / local CA (`rcgen` + `rustls` `ring`) and host-local CA export
//! (`ADR-002` §3, `data_model.md` §3, `interface_contract.md` §2.1 & §6, `TASK-003`).

use std::io::BufReader;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use nexus_protocol::{DomainError, ErrorCode};
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyPair, KeyUsagePurpose, SanType,
};
use rustls::ServerConfig;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use sha2::{Digest, Sha256};

use crate::domain::auth::{encode_hex_lower, format_fingerprint_colon, is_loopback_host};
use crate::infra::fs::{
    NexusDataDir, ensure_dir_not_link, read_file_non_link_optional, write_file_atomic_safe,
};

/// Ensures the process-wide `rustls` `ring` CryptoProvider is installed exactly once.
fn ensure_ring_crypto_provider() {
    static PROVIDER_INIT: OnceLock<()> = OnceLock::new();
    PROVIDER_INIT.get_or_init(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

/// TLS listener configuration derived from CLI flags and host bind address (`ADR-002` §3).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TlsConfig {
    /// Whether HTTPS/WSS is enabled.
    pub enabled: bool,
    /// Optional operator-supplied certificate path (`--tls-cert`).
    pub cert_path: Option<PathBuf>,
    /// Optional operator-supplied private key path (`--tls-key`).
    pub key_path: Option<PathBuf>,
    /// `true` when non-loopback plaintext HTTP/WS was explicitly permitted via `--allow-insecure-http`.
    pub insecure_http_warning: bool,
}

impl TlsConfig {
    /// Resolves TLS policy from bind host and CLI flags (`ADR-002` §3):
    /// - Loopback (`127.0.0.1`, `::1`, `localhost`): plaintext allowed unless custom cert+key given.
    /// - Non-loopback (`0.0.0.0`, LAN IP, hostname): TLS enabled by default (auto local CA or custom PKI);
    ///   plaintext permitted ONLY with explicit `--allow-insecure-http`.
    pub fn resolve(
        bind_host: &str,
        tls_cert: Option<PathBuf>,
        tls_key: Option<PathBuf>,
        allow_insecure_http: bool,
    ) -> Result<Self, DomainError> {
        let has_custom = match (&tls_cert, &tls_key) {
            (Some(_), Some(_)) => true,
            (None, None) => false,
            _ => {
                return Err(DomainError::validation(
                    "Both --tls-cert and --tls-key must be provided together.",
                ));
            }
        };

        if has_custom {
            return Ok(Self {
                enabled: true,
                cert_path: tls_cert,
                key_path: tls_key,
                insecure_http_warning: false,
            });
        }

        if is_loopback_host(bind_host) {
            return Ok(Self {
                enabled: false,
                cert_path: None,
                key_path: None,
                insecure_http_warning: false,
            });
        }

        if allow_insecure_http {
            tracing::warn!(
                bind_host = %bind_host,
                "Running non-loopback hub over plaintext HTTP/WS (--allow-insecure-http); use only on trusted encrypted overlay networks."
            );
            return Ok(Self {
                enabled: false,
                cert_path: None,
                key_path: None,
                insecure_http_warning: true,
            });
        }

        Ok(Self {
            enabled: true,
            cert_path: None,
            key_path: None,
            insecure_http_warning: false,
        })
    }
}

/// Origin of the active TLS certificate material.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsCertSource {
    /// Auto-generated `.nexus/tls/{ca.pem,cert.pem,key.pem}` local CA + SAN leaf certificate.
    AutoLocalCa {
        /// `true` when freshly generated on this boot; `false` when reused from disk.
        newly_generated: bool,
    },
    /// Operator-supplied enterprise PKI certificate (`--tls-cert` + `--tls-key`).
    CustomPki,
}

/// Ready-to-serve TLS bundle loaded or generated at hub startup.
#[derive(Clone)]
pub struct TlsRuntimeBundle {
    /// `rustls` server configuration (TLS 1.3 + TLS 1.2, `ring` provider).
    pub server_config: Arc<ServerConfig>,
    /// Source of the certificate material.
    pub source: TlsCertSource,
    /// Public CA PEM when using built-in local CA (`None` for custom PKI).
    pub ca_pem: Option<String>,
    /// Lowercase hex SHA-256 fingerprint of the CA cert (auto CA) or leaf cert (custom PKI).
    pub fingerprint_sha256: String,
    /// Colon-separated uppercase SHA-256 fingerprint for CLI banners (`--tls-pin` verification).
    pub fingerprint_colon: String,
}

impl TlsRuntimeBundle {
    /// Constructs a `tokio_rustls::TlsAcceptor` ready to wrap incoming TCP streams (`TASK-004`).
    #[must_use]
    pub fn tls_acceptor(&self) -> tokio_rustls::TlsAcceptor {
        tokio_rustls::TlsAcceptor::from(Arc::clone(&self.server_config))
    }
}

impl std::fmt::Debug for TlsRuntimeBundle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TlsRuntimeBundle")
            .field("source", &self.source)
            .field("has_ca_pem", &self.ca_pem.is_some())
            .field("fingerprint_sha256", &self.fingerprint_sha256)
            .finish()
    }
}

/// Result of host-local `dot-nexus admin tls export-ca` (`REQ-003 R9`, `REQ-004 R7`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportedCaInfo {
    /// Public CA certificate PEM contents.
    pub ca_pem: String,
    /// Lowercase 64-character SHA-256 hex digest of the CA DER bytes.
    pub fingerprint_sha256: String,
    /// Uppercase colon-separated SHA-256 digest for visual verification.
    pub fingerprint_colon: String,
    /// Destination path written when `--out` was specified.
    pub written_to: Option<PathBuf>,
}

/// Loads or generates TLS materials according to `config` and returns a ready `rustls::ServerConfig`.
pub fn prepare_tls_runtime(
    data_dir: &NexusDataDir,
    config: &TlsConfig,
    bind_host: &str,
) -> Result<Option<TlsRuntimeBundle>, DomainError> {
    if !config.enabled {
        return Ok(None);
    }

    ensure_ring_crypto_provider();

    if let (Some(cert_path), Some(key_path)) = (&config.cert_path, &config.key_path) {
        let cert_bytes = read_file_non_link_optional(cert_path)?.ok_or_else(|| {
            DomainError::not_found(format!(
                "Custom TLS certificate not found at {}",
                cert_path.display()
            ))
        })?;
        let key_bytes = read_file_non_link_optional(key_path)?.ok_or_else(|| {
            DomainError::not_found(format!(
                "Custom TLS private key not found at {}",
                key_path.display()
            ))
        })?;

        let certs = parse_pem_certs(&cert_bytes)?;
        let key = parse_pem_private_key(&key_bytes)?;
        let (fingerprint_sha256, fingerprint_colon) = cert_der_fingerprint(&certs[0]);
        let server_config = build_server_config(certs, key)?;

        return Ok(Some(TlsRuntimeBundle {
            server_config,
            source: TlsCertSource::CustomPki,
            ca_pem: None,
            fingerprint_sha256,
            fingerprint_colon,
        }));
    }

    let tls_dir = data_dir.tls_dir();
    let ca_path = tls_dir.join("ca.pem");
    let cert_path = tls_dir.join("cert.pem");
    let key_path = tls_dir.join("key.pem");

    if tls_dir.exists() {
        ensure_dir_not_link(&tls_dir)?;
    }

    let existing_ca = read_file_non_link_optional(&ca_path)?;
    let existing_cert = read_file_non_link_optional(&cert_path)?;
    let existing_key = read_file_non_link_optional(&key_path)?;

    match (existing_ca, existing_cert, existing_key) {
        (Some(ca_bytes), Some(cert_bytes), Some(key_bytes)) => {
            let ca_certs = parse_pem_certs(&ca_bytes)?;
            let server_certs = parse_pem_certs(&cert_bytes)?;
            let server_key = parse_pem_private_key(&key_bytes)?;
            let (fingerprint_sha256, fingerprint_colon) = cert_der_fingerprint(&ca_certs[0]);
            let server_config = build_server_config(server_certs, server_key)?;
            let ca_pem = String::from_utf8(ca_bytes).map_err(|_| {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    ".nexus/tls/ca.pem is not valid UTF-8 PEM.",
                )
            })?;

            Ok(Some(TlsRuntimeBundle {
                server_config,
                source: TlsCertSource::AutoLocalCa {
                    newly_generated: false,
                },
                ca_pem: Some(ca_pem),
                fingerprint_sha256,
                fingerprint_colon,
            }))
        }
        (None, None, None) => {
            let generated = generate_local_ca_and_server_cert(bind_host)?;

            std::fs::create_dir_all(&tls_dir).map_err(|_| {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    "Failed to create .nexus/tls directory.",
                )
            })?;
            ensure_dir_not_link(&tls_dir)?;

            // Persist only public ca.pem, server cert.pem, and owner-only server key.pem
            // (`data_model.md` §3). The ephemeral CA signing key is intentionally never written to disk.
            write_file_atomic_safe(&ca_path, generated.ca_pem.as_bytes(), false)?;
            write_file_atomic_safe(&cert_path, generated.cert_pem.as_bytes(), false)?;
            write_file_atomic_safe(&key_path, generated.key_pem.as_bytes(), true)?;

            let ca_certs = parse_pem_certs(generated.ca_pem.as_bytes())?;
            let server_certs = parse_pem_certs(generated.cert_pem.as_bytes())?;
            let server_key = parse_pem_private_key(generated.key_pem.as_bytes())?;
            let (fingerprint_sha256, fingerprint_colon) = cert_der_fingerprint(&ca_certs[0]);
            let server_config = build_server_config(server_certs, server_key)?;

            Ok(Some(TlsRuntimeBundle {
                server_config,
                source: TlsCertSource::AutoLocalCa {
                    newly_generated: true,
                },
                ca_pem: Some(generated.ca_pem),
                fingerprint_sha256,
                fingerprint_colon,
            }))
        }
        _ => Err(DomainError::new(
            ErrorCode::ErrInternal,
            "Incomplete .nexus/tls/ directory detected (expected ca.pem, cert.pem, and key.pem together). \
             Remove partial files or provide explicit --tls-cert and --tls-key.",
        )),
    }
}

/// Reads `<data_dir>/tls/ca.pem`, computes its SHA-256 DER fingerprint, and optionally writes it to `out_path`
/// (`REQ-003 R9`, `REQ-004 R7`, `interface_contract.md` §2.6 & §6).
pub fn export_ca_pem(
    data_dir: &NexusDataDir,
    out_path: Option<&Path>,
) -> Result<ExportedCaInfo, DomainError> {
    let tls_dir = data_dir.tls_dir();
    if tls_dir.exists() {
        ensure_dir_not_link(&tls_dir)?;
    }

    let ca_path = tls_dir.join("ca.pem");
    let ca_bytes = read_file_non_link_optional(&ca_path)?.ok_or_else(|| {
        DomainError::not_found(format!(
            "Local CA certificate not found at {}. Start the hub with TLS enabled first.",
            ca_path.display()
        ))
    })?;

    let ca_certs = parse_pem_certs(&ca_bytes)?;
    let (fingerprint_sha256, fingerprint_colon) = cert_der_fingerprint(&ca_certs[0]);
    let ca_pem = String::from_utf8(ca_bytes).map_err(|_| {
        DomainError::new(
            ErrorCode::ErrInternal,
            ".nexus/tls/ca.pem is not valid UTF-8 PEM.",
        )
    })?;

    let written_to = if let Some(dest) = out_path {
        write_file_atomic_safe(dest, ca_pem.as_bytes(), false)?;
        Some(dest.to_path_buf())
    } else {
        None
    };

    Ok(ExportedCaInfo {
        ca_pem,
        fingerprint_sha256,
        fingerprint_colon,
        written_to,
    })
}

/// Builds a `rustls::ClientConfig` trusting ONLY the supplied CA PEM (for `--tls-ca` and TLS tests).
pub fn build_client_config_with_ca_pem(
    ca_pem: &[u8],
) -> Result<Arc<rustls::ClientConfig>, DomainError> {
    ensure_ring_crypto_provider();
    let certs = parse_pem_certs(ca_pem)?;
    let mut roots = rustls::RootCertStore::empty();
    for cert in certs {
        roots.add(cert).map_err(|_| {
            DomainError::validation("Failed to add CA certificate to TLS trust store.")
        })?;
    }
    let cfg = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(cfg))
}

struct GeneratedTlsPems {
    ca_pem: String,
    cert_pem: String,
    key_pem: String,
}

fn generate_local_ca_and_server_cert(bind_host: &str) -> Result<GeneratedTlsPems, DomainError> {
    let ca_key = KeyPair::generate().map_err(|_| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "Failed to generate local CA keypair.",
        )
    })?;

    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    let mut ca_dn = DistinguishedName::new();
    ca_dn.push(DnType::CommonName, "dot-nexus Local CA");
    ca_dn.push(DnType::OrganizationName, "dot-nexus");
    ca_params.distinguished_name = ca_dn;

    let ca_cert = ca_params.self_signed(&ca_key).map_err(|_| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "Failed to self-sign local CA certificate.",
        )
    })?;

    let server_key = KeyPair::generate().map_err(|_| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "Failed to generate server TLS keypair.",
        )
    })?;

    let mut server_params = CertificateParams::default();
    server_params.is_ca = IsCa::NoCa;
    server_params.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyEncipherment,
    ];
    server_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let mut server_dn = DistinguishedName::new();
    server_dn.push(DnType::CommonName, "dot-nexus Hub");
    server_params.distinguished_name = server_dn;
    server_params.subject_alt_names = collect_server_sans(bind_host);

    let server_cert = server_params
        .signed_by(&server_key, &ca_cert, &ca_key)
        .map_err(|_| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "Failed to sign server TLS certificate with local CA.",
            )
        })?;

    let ca_pem = ca_cert.pem();
    // Include leaf + CA in cert chain so verifying clients can inspect the chain cleanly.
    let cert_pem = format!("{}{}", server_cert.pem(), ca_pem);
    let key_pem = server_key.serialize_pem();

    Ok(GeneratedTlsPems {
        ca_pem,
        cert_pem,
        key_pem,
    })
}

fn push_dns_san(sans: &mut Vec<SanType>, name: &str) {
    if let Ok(ia5) = name.try_into() {
        let candidate = SanType::DnsName(ia5);
        if !sans.contains(&candidate) {
            sans.push(candidate);
        }
    }
}

fn push_ip_san(sans: &mut Vec<SanType>, ip: IpAddr) {
    let candidate = SanType::IpAddress(ip);
    if !sans.contains(&candidate) {
        sans.push(candidate);
    }
}

fn collect_server_sans(bind_host: &str) -> Vec<SanType> {
    let mut sans: Vec<SanType> = Vec::new();

    push_dns_san(&mut sans, "localhost");
    push_ip_san(&mut sans, IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
    push_ip_san(&mut sans, IpAddr::V6(std::net::Ipv6Addr::LOCALHOST));

    let trimmed = bind_host
        .trim()
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(bind_host.trim());
    if let Ok(ip) = trimmed.parse::<IpAddr>() {
        if !ip.is_unspecified() {
            push_ip_san(&mut sans, ip);
        }
    } else if !trimmed.is_empty() {
        push_dns_san(&mut sans, trimmed);
    }

    if let Some(local_ip) = detect_outbound_lan_ip() {
        push_ip_san(&mut sans, local_ip);
    }

    if let Ok(host_env) = std::env::var("COMPUTERNAME").or_else(|_| std::env::var("HOSTNAME")) {
        let lower = host_env.trim().to_ascii_lowercase();
        if !lower.is_empty()
            && lower
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.')
        {
            push_dns_san(&mut sans, &lower);
            if !lower.contains('.') {
                push_dns_san(&mut sans, &format!("{lower}.local"));
            }
        }
    }

    sans
}

/// Best-effort non-transmitting UDP route probe to discover the primary local LAN IPv4 address
/// without sending any packet over the network (`BR-005` air-gap safe).
fn detect_outbound_lan_ip() -> Option<IpAddr> {
    let socket = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    // RFC 5737 TEST-NET-1 documentation address; `connect` on UDP performs a local OS routing
    // table lookup only and transmits zero packets.
    socket.connect("192.0.2.1:80").ok()?;
    let local = socket.local_addr().ok()?.ip();
    if local.is_unspecified() || local.is_loopback() {
        None
    } else {
        Some(local)
    }
}

fn parse_pem_certs(pem_bytes: &[u8]) -> Result<Vec<CertificateDer<'static>>, DomainError> {
    let mut reader = BufReader::new(pem_bytes);
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| DomainError::validation("Invalid PEM certificate chain."))?;
    if certs.is_empty() {
        return Err(DomainError::validation(
            "PEM certificate file contains no certificates.",
        ));
    }
    Ok(certs)
}

fn parse_pem_private_key(pem_bytes: &[u8]) -> Result<PrivateKeyDer<'static>, DomainError> {
    let mut reader = BufReader::new(pem_bytes);
    rustls_pemfile::private_key(&mut reader)
        .map_err(|_| DomainError::validation("Invalid PEM private key."))?
        .ok_or_else(|| DomainError::validation("PEM key file contains no private key."))
}

fn cert_der_fingerprint(cert: &CertificateDer<'_>) -> (String, String) {
    let digest = Sha256::digest(cert.as_ref());
    (
        encode_hex_lower(digest.as_slice()),
        format_fingerprint_colon(digest.as_slice()),
    )
}

fn build_server_config(
    certs: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
) -> Result<Arc<ServerConfig>, DomainError> {
    let cfg = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|_| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "Failed to build rustls ServerConfig from certificate and private key.",
            )
        })?;
    Ok(Arc::new(cfg))
}

#[cfg(test)]
mod tests {
    use nexus_protocol::{ErrorCode, new_uuid_v7};
    use rustls_pki_types::ServerName;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio_rustls::{TlsAcceptor, TlsConnector};

    use crate::infra::fs::NexusDataDir;

    use super::{
        TlsCertSource, TlsConfig, build_client_config_with_ca_pem, export_ca_pem,
        prepare_tls_runtime,
    };

    #[test]
    fn tls_policy_resolution_enforces_loopback_vs_lan_rules() {
        let up_local = TlsConfig::resolve("127.0.0.1", None, None, false).expect("loopback");
        assert!(!up_local.enabled);
        assert!(!up_local.insecure_http_warning);

        let hub_lan = TlsConfig::resolve("0.0.0.0", None, None, false).expect("non-loopback");
        assert!(hub_lan.enabled);
        assert!(!hub_lan.insecure_http_warning);

        let hub_insecure =
            TlsConfig::resolve("0.0.0.0", None, None, true).expect("explicit insecure");
        assert!(!hub_insecure.enabled);
        assert!(hub_insecure.insecure_http_warning);

        let unpaired = TlsConfig::resolve("127.0.0.1", Some("cert.pem".into()), None, false)
            .expect_err("unpaired tls flags must fail");
        assert_eq!(unpaired.code, ErrorCode::ErrValidation);
    }

    #[tokio::test]
    async fn auto_tls_generates_reuses_exports_ca_and_completes_real_tls_handshake() {
        let base_tmp = std::env::temp_dir().join(format!("dot-nexus-tls-test-{}", new_uuid_v7()));
        let data_dir = NexusDataDir::new(base_tmp.join("nexus"));
        let tls_cfg = TlsConfig::resolve("0.0.0.0", None, None, false).expect("lan tls");

        // 1. First boot generates ca.pem, cert.pem, key.pem (no ca-key.pem on disk).
        let first = prepare_tls_runtime(&data_dir, &tls_cfg, "0.0.0.0")
            .expect("generate auto tls")
            .expect("tls enabled");
        assert_eq!(
            first.source,
            TlsCertSource::AutoLocalCa {
                newly_generated: true
            }
        );
        assert!(data_dir.tls_dir().join("ca.pem").exists());
        assert!(data_dir.tls_dir().join("cert.pem").exists());
        assert!(data_dir.tls_dir().join("key.pem").exists());
        assert!(!data_dir.tls_dir().join("ca-key.pem").exists());

        // 2. Second boot reuses the exact same CA and fingerprint without regenerating.
        let second = prepare_tls_runtime(&data_dir, &tls_cfg, "0.0.0.0")
            .expect("reuse auto tls")
            .expect("tls enabled");
        assert_eq!(
            second.source,
            TlsCertSource::AutoLocalCa {
                newly_generated: false
            }
        );
        assert_eq!(first.fingerprint_sha256, second.fingerprint_sha256);

        // 3. Host-local export-ca writes ca.pem and returns identical SHA-256 fingerprint.
        let exported_path = base_tmp.join("exported-ca.pem");
        let exported = export_ca_pem(&data_dir, Some(&exported_path)).expect("export local ca.pem");
        assert_eq!(exported.fingerprint_sha256, first.fingerprint_sha256);
        assert_eq!(
            std::fs::read_to_string(&exported_path).expect("read exported ca"),
            exported.ca_pem
        );

        // 4. Perform a REAL rustls TLS handshake using the exported CA PEM.
        let client_cfg = build_client_config_with_ca_pem(exported.ca_pem.as_bytes())
            .expect("build client config trusting exported CA");
        let acceptor = TlsAcceptor::from(second.server_config.clone());
        let connector = TlsConnector::from(client_cfg);

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test tcp listener");
        let addr = listener.local_addr().expect("local addr");

        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept");
            let mut tls_stream = acceptor.accept(stream).await.expect("tls server accept");
            let mut buf = [0u8; 4];
            tls_stream.read_exact(&mut buf).await.expect("read ping");
            assert_eq!(&buf, b"ping");
            tls_stream.write_all(b"pong").await.expect("write pong");
            tls_stream.shutdown().await.expect("shutdown");
        });

        let tcp = TcpStream::connect(addr).await.expect("connect");
        let server_name = ServerName::try_from("localhost").expect("localhost sni");
        let mut client_tls = connector
            .connect(server_name, tcp)
            .await
            .expect("tls client handshake with local CA");
        client_tls.write_all(b"ping").await.expect("write ping");
        let mut reply = [0u8; 4];
        client_tls.read_exact(&mut reply).await.expect("read pong");
        assert_eq!(&reply, b"pong");
        server_task.await.expect("server task finished");

        let _ = std::fs::remove_dir_all(&base_tmp);
    }

    #[test]
    fn incomplete_tls_dir_is_rejected_without_silent_overwrite() {
        let base_tmp =
            std::env::temp_dir().join(format!("dot-nexus-tls-partial-{}", new_uuid_v7()));
        let data_dir = NexusDataDir::new(base_tmp.join("nexus"));
        std::fs::create_dir_all(data_dir.tls_dir()).expect("create tls dir");
        std::fs::write(data_dir.tls_dir().join("ca.pem"), b"partial").expect("write partial");

        let tls_cfg = TlsConfig::resolve("0.0.0.0", None, None, false).expect("lan tls");
        let err = prepare_tls_runtime(&data_dir, &tls_cfg, "0.0.0.0")
            .expect_err("partial tls dir must fail");
        assert_eq!(err.code, ErrorCode::ErrInternal);

        let _ = std::fs::remove_dir_all(&base_tmp);
    }
}
