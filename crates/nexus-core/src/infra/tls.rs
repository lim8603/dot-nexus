//! Built-in automatic TLS / local CA (`rcgen` + `rustls` `ring`) and host-local CA export
//! (`ADR-002` §3, `data_model.md` §3, `interface_contract.md` §2.1 & §6, `TASK-003`, `REQ-022 R4/R5`).

use std::collections::BTreeSet;
use std::io::BufReader;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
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
use x509_parser::extensions::GeneralName;

use crate::domain::auth::{encode_hex_lower, format_fingerprint_colon, is_loopback_host};
use crate::infra::fs::{
    NexusDataDir, ensure_dir_not_link, read_file_non_link_optional,
    read_file_non_link_optional_checked, write_file_atomic_safe,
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
    /// Optional additional DNS names or IP addresses to embed in auto-generated server SANs.
    pub extra_sans: Vec<String>,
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
                extra_sans: Vec::new(),
                insecure_http_warning: false,
            });
        }

        if is_loopback_host(bind_host) {
            return Ok(Self {
                enabled: false,
                cert_path: None,
                key_path: None,
                extra_sans: Vec::new(),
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
                extra_sans: Vec::new(),
                insecure_http_warning: true,
            });
        }

        Ok(Self {
            enabled: true,
            cert_path: None,
            key_path: None,
            extra_sans: Vec::new(),
            insecure_http_warning: false,
        })
    }
}

/// Origin of the active TLS certificate material.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsCertSource {
    /// Auto-generated `.nexus/tls/{ca.pem,ca-key.pem,cert.pem,key.pem}` local CA + SAN leaf certificate.
    AutoLocalCa {
        /// `true` when freshly generated (or re-signed for new SANs) on this boot; `false` when reused as-is.
        newly_generated: bool,
        /// `true` when an existing trusted `ca.pem` re-signed `cert.pem` to cover updated LAN/bind SANs.
        leaf_resigned_under_existing_ca: bool,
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

/// Normalized SAN entry used for deterministic SAN comparison (`REQ-022 R5`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum NormalizedSan {
    Dns(String),
    Ip(IpAddr),
}

impl NormalizedSan {
    fn display_label(&self) -> String {
        match self {
            Self::Dns(name) => name.clone(),
            Self::Ip(ip) => ip.to_string(),
        }
    }
}

/// Loads or generates TLS materials according to `config`, enumerating all local OS network
/// interfaces without requiring a default route (`REQ-022 R4/R5`).
pub fn prepare_tls_runtime(
    data_dir: &NexusDataDir,
    config: &TlsConfig,
    bind_host: &str,
) -> Result<Option<TlsRuntimeBundle>, DomainError> {
    let lan_ips = discover_local_lan_ips();
    prepare_tls_runtime_with_lan_ips(data_dir, config, bind_host, &lan_ips)
}

/// Deterministic entry point allowing tests to simulate air-gapped no-default-route LANs,
/// multi-NIC hosts, and bind-address changes (`REQ-022 R5`).
pub fn prepare_tls_runtime_with_lan_ips(
    data_dir: &NexusDataDir,
    config: &TlsConfig,
    bind_host: &str,
    discovered_lan_ips: &[IpAddr],
) -> Result<Option<TlsRuntimeBundle>, DomainError> {
    prepare_tls_runtime_inner(
        data_dir,
        config,
        bind_host,
        discovered_lan_ips,
        |path, bytes| write_file_atomic_safe(path, bytes, false),
    )
}

fn prepare_tls_runtime_inner<F>(
    data_dir: &NexusDataDir,
    config: &TlsConfig,
    bind_host: &str,
    discovered_lan_ips: &[IpAddr],
    publish_renewed_cert: F,
) -> Result<Option<TlsRuntimeBundle>, DomainError>
where
    F: FnOnce(&Path, &[u8]) -> Result<(), DomainError>,
{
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
        // Custom private keys must also satisfy non-link checks.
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
    let ca_key_path = tls_dir.join("ca-key.pem");
    let cert_path = tls_dir.join("cert.pem");
    let key_path = tls_dir.join("key.pem");

    if tls_dir.exists() {
        ensure_dir_not_link(&tls_dir)?;
    }

    let existing_ca = read_file_non_link_optional(&ca_path)?;
    let existing_cert = read_file_non_link_optional(&cert_path)?;
    // Enforce owner-only ACL (`0600` on Unix / protected owner-only DACL on Windows) before loading `key.pem` (`REQ-022 R4`).
    let existing_key = read_file_non_link_optional_checked(&key_path, true)?;

    let required_sans = collect_required_sans(bind_host, &config.extra_sans, discovered_lan_ips);

    match (existing_ca, existing_cert, existing_key) {
        (Some(ca_bytes), Some(cert_bytes), Some(key_bytes)) => {
            let ca_certs = parse_pem_certs(&ca_bytes)?;
            let server_certs = parse_pem_certs(&cert_bytes)?;
            let ca_pem = String::from_utf8(ca_bytes).map_err(|_| {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    ".nexus/tls/ca.pem is not valid UTF-8 PEM.",
                )
            })?;
            let (fingerprint_sha256, fingerprint_colon) = cert_der_fingerprint(&ca_certs[0]);

            // Verify whether the existing leaf certificate already covers every required SAN (`REQ-022 R5`).
            let existing_sans = extract_cert_sans(&server_certs[0])?;
            let missing: Vec<NormalizedSan> = required_sans
                .iter()
                .filter(|san| !existing_sans.contains(*san))
                .cloned()
                .collect();

            if missing.is_empty() {
                let server_key = parse_pem_private_key(&key_bytes)?;
                let server_config = build_server_config(server_certs, server_key)?;
                return Ok(Some(TlsRuntimeBundle {
                    server_config,
                    source: TlsCertSource::AutoLocalCa {
                        newly_generated: false,
                        leaf_resigned_under_existing_ca: false,
                    },
                    ca_pem: Some(ca_pem),
                    fingerprint_sha256,
                    fingerprint_colon,
                }));
            }

            // SANs changed (e.g. bind host changed or new LAN NIC appeared). Re-sign ONLY the leaf
            // certificate under the existing trusted `ca.pem` if owner-only `ca-key.pem` exists.
            let existing_ca_key = read_file_non_link_optional_checked(&ca_key_path, true)?;
            let Some(ca_key_bytes) = existing_ca_key else {
                let missing_list = missing
                    .iter()
                    .map(NormalizedSan::display_label)
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(DomainError::validation(format!(
                    "Existing .nexus/tls/cert.pem does not cover current bind/LAN SAN(s): [{missing_list}], \
                     and .nexus/tls/ca-key.pem is absent so the leaf certificate cannot be re-signed under the existing CA. \
                     Provide --tls-cert/--tls-key or regenerate .nexus/tls/."
                )));
            };

            let ca_key_pem = String::from_utf8(ca_key_bytes).map_err(|_| {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    ".nexus/tls/ca-key.pem is not valid UTF-8 PEM.",
                )
            })?;
            let existing_server_key_pem = String::from_utf8(key_bytes.clone()).map_err(|_| {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    ".nexus/tls/key.pem is not valid UTF-8 PEM.",
                )
            })?;

            // Keep previously covered SANs as well as all newly required SANs so existing clients stay valid.
            let mut merged_sans = existing_sans;
            merged_sans.extend(required_sans.clone());

            // Re-sign ONLY the leaf certificate under the existing CA + existing `key.pem` after
            // verifying `ca-key.pem` matches `ca.pem`'s SubjectPublicKeyInfo (`REQ-023 R4`).
            let resigned_cert_pem = resign_server_cert_with_existing_key(
                &ca_certs[0],
                &ca_pem,
                &ca_key_pem,
                &existing_server_key_pem,
                &merged_sans,
            )?;

            // Validate the newly signed certificate + existing server private key in memory BEFORE
            // touching disk so a bad cert or mismatch can never corrupt `.nexus/tls/` (`REQ-023 R4`).
            let new_server_certs = parse_pem_certs(resigned_cert_pem.as_bytes())?;
            let renewed_sans = extract_cert_sans(&new_server_certs[0])?;
            if required_sans.iter().any(|san| !renewed_sans.contains(san)) {
                return Err(DomainError::new(
                    ErrorCode::ErrInternal,
                    "Renewed TLS certificate failed SAN coverage verification before publish.",
                ));
            }
            let existing_server_key = parse_pem_private_key(&key_bytes)?;
            let server_config = build_server_config(new_server_certs, existing_server_key)?;

            // Single-file atomic publish of `cert.pem` ONLY; `key.pem` is never rewritten so an
            // I/O failure or crash mid-renewal can never leave a mismatched `(cert.pem, key.pem)`.
            publish_renewed_cert(&cert_path, resigned_cert_pem.as_bytes())?;

            Ok(Some(TlsRuntimeBundle {
                server_config,
                source: TlsCertSource::AutoLocalCa {
                    newly_generated: true,
                    leaf_resigned_under_existing_ca: true,
                },
                ca_pem: Some(ca_pem),
                fingerprint_sha256,
                fingerprint_colon,
            }))
        }
        (None, None, None) => {
            let generated = generate_local_ca_and_server_cert(&required_sans)?;

            std::fs::create_dir_all(&tls_dir).map_err(|_| {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    "Failed to create .nexus/tls directory.",
                )
            })?;
            ensure_dir_not_link(&tls_dir)?;

            // Persist public `ca.pem`/`cert.pem` and strictly owner-only `key.pem`/`ca-key.pem` (`REQ-022 R4/R5`).
            write_file_atomic_safe(&ca_path, generated.ca_pem.as_bytes(), false)?;
            write_file_atomic_safe(&ca_key_path, generated.ca_key_pem.as_bytes(), true)?;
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
                    leaf_resigned_under_existing_ca: false,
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

/// Enumerates all local non-loopback, non-link-local unicast IPv4/IPv6 addresses directly from OS
/// interface tables (`GetAdaptersAddresses` / `getifaddrs`) without requiring a default route or
/// sending any network packet (`REQ-022 R5`, `BR-005`).
#[must_use]
pub fn discover_local_lan_ips() -> Vec<IpAddr> {
    let mut found = BTreeSet::new();
    if let Ok(ifaces) = if_addrs::get_if_addrs() {
        for iface in ifaces {
            let ip = iface.ip();
            if is_usable_lan_ip(ip) {
                found.insert(ip);
            }
        }
    }
    found.into_iter().collect()
}

fn is_usable_lan_ip(ip: IpAddr) -> bool {
    if ip.is_unspecified() || ip.is_loopback() || ip.is_multicast() {
        return false;
    }
    match ip {
        IpAddr::V4(v4) => !v4.is_link_local() && !v4.is_broadcast(),
        IpAddr::V6(v6) => !is_ipv6_link_local(v6),
    }
}

const fn is_ipv6_link_local(ip: Ipv6Addr) -> bool {
    (ip.segments()[0] & 0xffc0) == 0xfe80
}

struct GeneratedTlsPems {
    ca_pem: String,
    ca_key_pem: String,
    cert_pem: String,
    key_pem: String,
}

fn generate_local_ca_and_server_cert(
    required_sans: &BTreeSet<NormalizedSan>,
) -> Result<GeneratedTlsPems, DomainError> {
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
    let cert_pem = sign_leaf_with_ca(
        &ca_cert,
        &ca_key,
        &ca_cert.pem(),
        &server_key,
        required_sans,
    )?;

    Ok(GeneratedTlsPems {
        ca_pem: ca_cert.pem(),
        ca_key_pem: ca_key.serialize_pem(),
        cert_pem,
        key_pem: server_key.serialize_pem(),
    })
}

/// Re-signs a leaf certificate under an existing CA using the EXISTING server private key after
/// verifying byte-for-byte that `ca-key.pem`'s SubjectPublicKeyInfo matches `ca.pem` (`REQ-023 R4`).
fn resign_server_cert_with_existing_key(
    ca_der: &CertificateDer<'_>,
    ca_pem: &str,
    ca_key_pem: &str,
    existing_server_key_pem: &str,
    required_sans: &BTreeSet<NormalizedSan>,
) -> Result<String, DomainError> {
    let ca_key = KeyPair::from_pem(ca_key_pem).map_err(|_| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "Failed to parse .nexus/tls/ca-key.pem for leaf certificate re-signing.",
        )
    })?;

    // Verify `ca-key.pem` corresponds to the exact public key embedded in `ca.pem` BEFORE
    // signing or touching any file on disk (`REQ-023 R4`).
    let (_, parsed_ca) = x509_parser::parse_x509_certificate(ca_der.as_ref()).map_err(|_| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "Failed to parse .nexus/tls/ca.pem while verifying CA key consistency.",
        )
    })?;
    let expected_spki_der = parsed_ca.public_key().raw;
    let actual_spki_der = ca_key.public_key_der();
    if actual_spki_der.as_slice() != expected_spki_der {
        return Err(DomainError::validation(
            "Refused TLS SAN renewal: .nexus/tls/ca-key.pem does not match the public key of .nexus/tls/ca.pem. \
             Existing certificate and key were left untouched.",
        ));
    }

    let server_key = KeyPair::from_pem(existing_server_key_pem).map_err(|_| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "Failed to parse existing .nexus/tls/key.pem for single-file SAN renewal.",
        )
    })?;

    let ca_params = CertificateParams::from_ca_cert_pem(ca_pem).map_err(|_| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "Failed to parse .nexus/tls/ca.pem parameters for leaf certificate re-signing.",
        )
    })?;
    let ca_cert = ca_params.self_signed(&ca_key).map_err(|_| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "Failed to reconstruct local CA issuer from ca.pem and ca-key.pem.",
        )
    })?;

    sign_leaf_with_ca(&ca_cert, &ca_key, ca_pem, &server_key, required_sans)
}

fn sign_leaf_with_ca(
    ca_cert: &rcgen::Certificate,
    ca_key: &KeyPair,
    original_ca_pem: &str,
    server_key: &KeyPair,
    required_sans: &BTreeSet<NormalizedSan>,
) -> Result<String, DomainError> {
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
    server_params.subject_alt_names = to_rcgen_sans(required_sans);

    let server_cert = server_params
        .signed_by(server_key, ca_cert, ca_key)
        .map_err(|_| {
            DomainError::new(
                ErrorCode::ErrInternal,
                "Failed to sign server TLS certificate with local CA.",
            )
        })?;

    // Preserve the exact original `ca.pem` in the served chain so trusting clients match byte-for-byte.
    Ok(format!("{}{}", server_cert.pem(), original_ca_pem))
}

fn to_rcgen_sans(sans: &BTreeSet<NormalizedSan>) -> Vec<SanType> {
    let mut out = Vec::with_capacity(sans.len());
    for san in sans {
        match san {
            NormalizedSan::Dns(name) => {
                if let Ok(ia5) = name.clone().try_into() {
                    out.push(SanType::DnsName(ia5));
                }
            }
            NormalizedSan::Ip(ip) => out.push(SanType::IpAddress(*ip)),
        }
    }
    out
}

fn collect_required_sans(
    bind_host: &str,
    extra_sans: &[String],
    discovered_lan_ips: &[IpAddr],
) -> BTreeSet<NormalizedSan> {
    let mut sans = BTreeSet::new();

    sans.insert(NormalizedSan::Dns("localhost".to_owned()));
    sans.insert(NormalizedSan::Ip(IpAddr::V4(Ipv4Addr::LOCALHOST)));
    sans.insert(NormalizedSan::Ip(IpAddr::V6(Ipv6Addr::LOCALHOST)));

    let trimmed = bind_host
        .trim()
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(bind_host.trim());

    let bind_is_wildcard = match trimmed.parse::<IpAddr>() {
        Ok(ip) if ip.is_unspecified() => true,
        Ok(ip) => {
            sans.insert(NormalizedSan::Ip(ip));
            false
        }
        Err(_) => {
            if !trimmed.is_empty() {
                sans.insert(NormalizedSan::Dns(trimmed.to_ascii_lowercase()));
            }
            false
        }
    };

    // Include ALL enumerated non-loopback LAN IPs when binding wildcard (`0.0.0.0`/`::`) or any
    // non-loopback address so air-gapped and multi-NIC hosts are always reachable (`REQ-022 R5`).
    if bind_is_wildcard || !is_loopback_host(bind_host) {
        for &ip in discovered_lan_ips {
            if is_usable_lan_ip(ip) {
                sans.insert(NormalizedSan::Ip(ip));
            }
        }
    }

    for extra in extra_sans {
        let candidate = extra
            .trim()
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(extra.trim());
        if let Ok(ip) = candidate.parse::<IpAddr>() {
            if !ip.is_unspecified() {
                sans.insert(NormalizedSan::Ip(ip));
            }
        } else if !candidate.is_empty() {
            sans.insert(NormalizedSan::Dns(candidate.to_ascii_lowercase()));
        }
    }

    if let Ok(host_env) = std::env::var("COMPUTERNAME").or_else(|_| std::env::var("HOSTNAME")) {
        let lower = host_env.trim().to_ascii_lowercase();
        if !lower.is_empty()
            && lower
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.')
        {
            sans.insert(NormalizedSan::Dns(lower.clone()));
            if !lower.contains('.') {
                sans.insert(NormalizedSan::Dns(format!("{lower}.local")));
            }
        }
    }

    sans
}

fn extract_cert_sans(cert: &CertificateDer<'_>) -> Result<BTreeSet<NormalizedSan>, DomainError> {
    let (_, parsed) = x509_parser::parse_x509_certificate(cert.as_ref()).map_err(|_| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "Failed to parse X.509 leaf certificate while inspecting SANs.",
        )
    })?;
    let mut sans = BTreeSet::new();
    if let Ok(Some(ext)) = parsed.subject_alternative_name() {
        for name in &ext.value.general_names {
            match name {
                GeneralName::DNSName(dns) => {
                    sans.insert(NormalizedSan::Dns(dns.to_ascii_lowercase()));
                }
                GeneralName::IPAddress(bytes) => match bytes.len() {
                    4 => {
                        let octets: [u8; 4] = [bytes[0], bytes[1], bytes[2], bytes[3]];
                        sans.insert(NormalizedSan::Ip(IpAddr::V4(Ipv4Addr::from(octets))));
                    }
                    16 => {
                        let mut octets = [0u8; 16];
                        octets.copy_from_slice(bytes);
                        sans.insert(NormalizedSan::Ip(IpAddr::V6(Ipv6Addr::from(octets))));
                    }
                    _ => {}
                },
                _ => {}
            }
        }
    }
    Ok(sans)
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
    use std::net::{IpAddr, Ipv4Addr};

    use nexus_protocol::{ErrorCode, new_uuid_v7};
    use rustls_pki_types::ServerName;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio_rustls::TlsConnector;

    use crate::infra::fs::NexusDataDir;

    use super::{
        TlsCertSource, TlsConfig, build_client_config_with_ca_pem, export_ca_pem,
        prepare_tls_runtime, prepare_tls_runtime_with_lan_ips,
    };

    async fn verify_tls_handshake_for_server_name(
        bundle: &super::TlsRuntimeBundle,
        ca_pem: &[u8],
        server_name: ServerName<'static>,
    ) {
        let client_cfg =
            build_client_config_with_ca_pem(ca_pem).expect("build client config trusting CA");
        let acceptor = bundle.tls_acceptor();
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
        let mut client_tls = connector
            .connect(server_name, tcp)
            .await
            .expect("tls client handshake with local CA");
        client_tls.write_all(b"ping").await.expect("write ping");
        let mut reply = [0u8; 4];
        client_tls.read_exact(&mut reply).await.expect("read pong");
        assert_eq!(&reply, b"pong");
        server_task.await.expect("server task finished");
    }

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
    async fn auto_tls_covers_multi_nic_lan_ips_resigns_on_bind_change_and_enforces_key_acl() {
        let base_tmp = std::env::temp_dir().join(format!("dot-nexus-tls-test-{}", new_uuid_v7()));
        let data_dir = NexusDataDir::new(base_tmp.join("nexus"));
        let tls_cfg = TlsConfig::resolve("0.0.0.0", None, None, false).expect("lan tls");

        let nic1 = IpAddr::V4(Ipv4Addr::new(10, 10, 0, 5));
        let nic2 = IpAddr::V4(Ipv4Addr::new(172, 16, 20, 8));

        // 1. First boot generates ca.pem, ca-key.pem, cert.pem, key.pem covering BOTH LAN NICs.
        let first = prepare_tls_runtime_with_lan_ips(&data_dir, &tls_cfg, "0.0.0.0", &[nic1, nic2])
            .expect("generate auto tls")
            .expect("tls enabled");
        assert_eq!(
            first.source,
            TlsCertSource::AutoLocalCa {
                newly_generated: true,
                leaf_resigned_under_existing_ca: false,
            }
        );

        let exported_path = base_tmp.join("exported-ca.pem");
        let exported = export_ca_pem(&data_dir, Some(&exported_path)).expect("export ca.pem");
        assert_eq!(exported.fingerprint_sha256, first.fingerprint_sha256);

        // Verify REAL TLS handshakes using BOTH LAN IP SANs (not just localhost!).
        verify_tls_handshake_for_server_name(
            &first,
            exported.ca_pem.as_bytes(),
            ServerName::IpAddress(nic1.into()),
        )
        .await;
        verify_tls_handshake_for_server_name(
            &first,
            exported.ca_pem.as_bytes(),
            ServerName::IpAddress(nic2.into()),
        )
        .await;

        // 2. Second boot with same NICs reuses cert/key untouched.
        let second =
            prepare_tls_runtime_with_lan_ips(&data_dir, &tls_cfg, "0.0.0.0", &[nic1, nic2])
                .expect("reuse auto tls")
                .expect("tls enabled");
        assert_eq!(
            second.source,
            TlsCertSource::AutoLocalCa {
                newly_generated: false,
                leaf_resigned_under_existing_ca: false,
            }
        );
        assert_eq!(first.fingerprint_sha256, second.fingerprint_sha256);

        // 3. Changing bind address to a new LAN IP re-signs ONLY leaf under the SAME trusted `ca.pem`
        //    and reuses the EXISTING `key.pem` byte-for-byte (`REQ-023 R4`)!
        let key_bytes_before_resign =
            std::fs::read(data_dir.tls_dir().join("key.pem")).expect("read key.pem before resign");
        let new_bind_ip = IpAddr::V4(Ipv4Addr::new(192, 168, 50, 10));
        let resigned =
            prepare_tls_runtime_with_lan_ips(&data_dir, &tls_cfg, "192.168.50.10", &[nic1, nic2])
                .expect("re-sign under existing CA")
                .expect("tls enabled");
        assert_eq!(
            resigned.source,
            TlsCertSource::AutoLocalCa {
                newly_generated: true,
                leaf_resigned_under_existing_ca: true,
            }
        );
        assert_eq!(
            resigned.fingerprint_sha256, first.fingerprint_sha256,
            "CA fingerprint must stay identical when re-signing leaf"
        );
        let key_bytes_after_resign =
            std::fs::read(data_dir.tls_dir().join("key.pem")).expect("read key.pem after resign");
        assert_eq!(
            key_bytes_after_resign, key_bytes_before_resign,
            "SAN renewal must reuse existing key.pem unchanged (REQ-023 R4)"
        );
        // Existing client trusting ORIGINAL `exported.ca_pem` completes handshake for the new IP!
        verify_tls_handshake_for_server_name(
            &resigned,
            exported.ca_pem.as_bytes(),
            ServerName::IpAddress(new_bind_ip.into()),
        )
        .await;

        // 3b. Simulated mid-renewal `cert.pem` publish failure leaves existing `(cert.pem, key.pem)`
        //     intact and bootable, and a subsequent retry succeeds cleanly (`REQ-023 R4`).
        let cert_before_failed_publish =
            std::fs::read(data_dir.tls_dir().join("cert.pem")).expect("read cert before failure");
        let publish_err = super::prepare_tls_runtime_inner(
            &data_dir,
            &tls_cfg,
            "192.168.60.20",
            &[nic1, nic2],
            |_path, _bytes| {
                Err(nexus_protocol::DomainError::new(
                    ErrorCode::ErrInternal,
                    "simulated atomic cert.pem publish failure",
                ))
            },
        )
        .expect_err("simulated cert publish failure must propagate");
        assert_eq!(publish_err.code, ErrorCode::ErrInternal);
        assert_eq!(
            std::fs::read(data_dir.tls_dir().join("cert.pem")).expect("read cert after failure"),
            cert_before_failed_publish,
            "failed publish must leave previous cert.pem untouched"
        );
        assert_eq!(
            std::fs::read(data_dir.tls_dir().join("key.pem")).expect("read key after failure"),
            key_bytes_before_resign,
            "failed publish must leave key.pem untouched"
        );
        // Previous valid bundle still loads and completes TLS handshake!
        let recovered_prev =
            prepare_tls_runtime_with_lan_ips(&data_dir, &tls_cfg, "192.168.50.10", &[nic1, nic2])
                .expect("previous cert/key pair must remain valid after failed renewal")
                .expect("tls enabled");
        verify_tls_handshake_for_server_name(
            &recovered_prev,
            exported.ca_pem.as_bytes(),
            ServerName::IpAddress(new_bind_ip.into()),
        )
        .await;

        // 3c. Mismatched `ca-key.pem` (different keypair than `ca.pem`) MUST be rejected BEFORE
        //     touching `cert.pem` or `key.pem` (`REQ-023 R4`).
        let saved_ca_key =
            std::fs::read(data_dir.tls_dir().join("ca-key.pem")).expect("save valid ca-key.pem");
        let wrong_ca_key = rcgen::KeyPair::generate().expect("generate mismatched ca key");
        crate::infra::fs::write_file_atomic_safe(
            &data_dir.tls_dir().join("ca-key.pem"),
            wrong_ca_key.serialize_pem().as_bytes(),
            true,
        )
        .expect("write mismatched ca-key.pem");
        let mismatch_err =
            prepare_tls_runtime_with_lan_ips(&data_dir, &tls_cfg, "192.168.70.30", &[nic1, nic2])
                .expect_err("mismatched ca-key.pem must be rejected before writing cert.pem");
        assert_eq!(mismatch_err.code, ErrorCode::ErrValidation);
        assert_eq!(
            std::fs::read(data_dir.tls_dir().join("cert.pem")).expect("cert unchanged on mismatch"),
            cert_before_failed_publish
        );
        assert_eq!(
            std::fs::read(data_dir.tls_dir().join("key.pem")).expect("key unchanged on mismatch"),
            key_bytes_before_resign
        );
        // Restore valid ca-key.pem and confirm retry succeeds!
        crate::infra::fs::write_file_atomic_safe(
            &data_dir.tls_dir().join("ca-key.pem"),
            &saved_ca_key,
            true,
        )
        .expect("restore valid ca-key.pem");
        let retried_ip = IpAddr::V4(Ipv4Addr::new(192, 168, 70, 30));
        let retried =
            prepare_tls_runtime_with_lan_ips(&data_dir, &tls_cfg, "192.168.70.30", &[nic1, nic2])
                .expect("retry after restoring ca-key.pem succeeds")
                .expect("tls enabled");
        assert_eq!(
            std::fs::read(data_dir.tls_dir().join("key.pem")).expect("key still unchanged"),
            key_bytes_before_resign
        );
        verify_tls_handshake_for_server_name(
            &retried,
            exported.ca_pem.as_bytes(),
            ServerName::IpAddress(retried_ip.into()),
        )
        .await;

        // 4. If `ca-key.pem` was removed by operator and bind address changes again -> explicit ERR_VALIDATION!
        std::fs::remove_file(data_dir.tls_dir().join("ca-key.pem")).expect("remove ca-key.pem");
        let missing_san_err =
            prepare_tls_runtime_with_lan_ips(&data_dir, &tls_cfg, "192.168.99.42", &[nic1, nic2])
                .expect_err("missing SAN without ca-key.pem must fail explicitly");
        assert_eq!(missing_san_err.code, ErrorCode::ErrValidation);
        assert!(missing_san_err.message.contains("192.168.99.42"));

        // 5. Widening ACL on `key.pem` MUST cause reload to refuse loading (`REQ-022 R4`).
        let key_path = data_dir.tls_dir().join("key.pem");
        #[cfg(windows)]
        {
            let status = std::process::Command::new("icacls.exe")
                .arg(&key_path)
                .args(["/grant", "*S-1-1-0:(R)"])
                .status()
                .expect("widen key.pem ACL with Everyone read");
            assert!(status.success());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o644))
                .expect("widen key.pem permissions");
        }
        let acl_err =
            prepare_tls_runtime_with_lan_ips(&data_dir, &tls_cfg, "192.168.50.10", &[nic1, nic2])
                .expect_err("overly permissive key.pem ACL must be rejected on reuse");
        assert_eq!(acl_err.code, ErrorCode::ErrInternal);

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
