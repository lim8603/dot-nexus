//! Pure authentication, token classification, slug validation, cookie formatting, and
//! constant-time comparison helpers (`ADR-002`, `FR-019`, `data_model.md` §1.14).
//!
//! This module contains zero I/O, zero database calls, and zero `axum` types.

use std::net::IpAddr;

use nexus_protocol::{DomainError, ErrorCode};
use subtle::ConstantTimeEq;

/// Default seeded administrator identifier (`ADR-002` §1).
pub const DEFAULT_ADMIN_HUMAN_ID: &str = "admin";

/// Synthetic administrator identifier used exclusively in `--no-auth` mode (`ADR-002` §5).
pub const NO_AUTH_ADMIN_HUMAN_ID: &str = "local-admin";

/// Browser session cookie name (`ADR-002`, `interface_contract.md` §2.1).
pub const SESSION_COOKIE_NAME: &str = "dnx_session";

/// Sliding browser session duration in days (`data_model.md` §1.15).
pub const SESSION_TTL_DAYS: i64 = 7;

/// Minimum interval (seconds) between sliding session DB writes to avoid write amplification.
pub const SESSION_SLIDE_MIN_INTERVAL_SEC: i64 = 60;

/// One-time Admin takeover ticket validity window in seconds (`interface_contract.md` §2.6).
pub const TAKEOVER_TICKET_TTL_SEC: i64 = 60;

/// Prefix for individual Human tokens (`dnx_h_<human_id>_<secret>`).
pub const TOKEN_PREFIX_HUMAN: &str = "dnx_h_";

/// Prefix for long-lived Worker registration tokens (`dnx_w_<secret>` or `dnx_w_<worker_id>_<secret>`).
pub const TOKEN_PREFIX_WORKER: &str = "dnx_w_";

/// Prefix for ephemeral connection-bound Worker REST tokens (`dnx_c_<secret>`).
pub const TOKEN_PREFIX_CONNECTION: &str = "dnx_c_";

/// Prefix for one-time Admin worker takeover tickets (`dnx_t_<secret>`).
pub const TOKEN_PREFIX_TAKEOVER: &str = "dnx_t_";

/// Maximum accepted length of a Human display name.
pub const MAX_DISPLAY_NAME_LEN: usize = 64;

/// Token prefix classification matching `ADR-002`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TokenKind {
    /// Human individual token (`dnx_h_`).
    Human,
    /// Long-lived Worker registration token (`dnx_w_`).
    Worker,
    /// Ephemeral connection-bound Worker REST token (`dnx_c_`).
    Connection,
    /// One-time Admin worker takeover ticket (`dnx_t_`).
    Takeover,
    /// Unrecognized or malformed credential prefix.
    Unknown,
}

/// Classifies a raw bearer token string by its canonical prefix.
#[must_use]
pub fn classify_token(raw: &str) -> TokenKind {
    if raw.starts_with(TOKEN_PREFIX_HUMAN) {
        TokenKind::Human
    } else if raw.starts_with(TOKEN_PREFIX_WORKER) {
        TokenKind::Worker
    } else if raw.starts_with(TOKEN_PREFIX_CONNECTION) {
        TokenKind::Connection
    } else if raw.starts_with(TOKEN_PREFIX_TAKEOVER) {
        TokenKind::Takeover
    } else {
        TokenKind::Unknown
    }
}

/// Validates a Human account identifier against `^[a-z0-9][a-z0-9_-]{0,31}$` (`data_model.md` §1.14).
pub fn validate_human_id(id: &str) -> Result<(), DomainError> {
    if id.is_empty() || id.len() > 32 {
        return Err(DomainError::validation(
            "human_id must be 1..=32 lowercase ASCII alphanumeric, '-' or '_' characters.",
        ));
    }
    let bytes = id.as_bytes();
    if !is_lower_alnum(bytes[0]) {
        return Err(DomainError::validation(
            "human_id must start with a lowercase ASCII letter or digit.",
        ));
    }
    if !bytes
        .iter()
        .all(|&b| is_lower_alnum(b) || b == b'-' || b == b'_')
    {
        return Err(DomainError::validation(
            "human_id may contain only lowercase ASCII letters, digits, '-' and '_'.",
        ));
    }
    Ok(())
}

/// Validates a newly created Human account identifier, additionally reserving `local-admin`.
pub fn validate_creatable_human_id(id: &str) -> Result<(), DomainError> {
    validate_human_id(id)?;
    if id == NO_AUTH_ADMIN_HUMAN_ID {
        return Err(DomainError::validation(
            "human_id 'local-admin' is reserved for --no-auth mode.",
        ));
    }
    Ok(())
}

/// Validates a Worker identifier against `^[a-z0-9][a-z0-9_-]{0,63}$` (`data_model.md` §1.9).
pub fn validate_worker_id(id: &str) -> Result<(), DomainError> {
    if id.is_empty() || id.len() > 64 {
        return Err(DomainError::validation(
            "worker_id must be 1..=64 lowercase ASCII alphanumeric, '-' or '_' characters.",
        ));
    }
    let bytes = id.as_bytes();
    if !is_lower_alnum(bytes[0]) {
        return Err(DomainError::validation(
            "worker_id must start with a lowercase ASCII letter or digit.",
        ));
    }
    if !bytes
        .iter()
        .all(|&b| is_lower_alnum(b) || b == b'-' || b == b'_')
    {
        return Err(DomainError::validation(
            "worker_id may contain only lowercase ASCII letters, digits, '-' and '_'.",
        ));
    }
    Ok(())
}

/// Validates and trims a Human display name.
pub fn validate_display_name(raw: &str) -> Result<String, DomainError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().count() > MAX_DISPLAY_NAME_LEN {
        return Err(DomainError::validation(format!(
            "display_name must be 1..={MAX_DISPLAY_NAME_LEN} non-whitespace characters."
        )));
    }
    if trimmed.chars().any(char::is_control) {
        return Err(DomainError::validation(
            "display_name must not contain control characters.",
        ));
    }
    Ok(trimmed.to_owned())
}

/// Returns `true` when `host` resolves lexically to a loopback bind address (`127.0.0.0/8`, `::1`,
/// or `localhost`), matching `ADR-002` §3.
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

/// Returns `true` when the `X-Nexus-Client` header value declares a Worker or MCP client (`ADR-002` §5).
#[must_use]
pub fn is_worker_client_header(value: &str) -> bool {
    let trimmed = value.trim();
    trimmed.eq_ignore_ascii_case("worker") || trimmed.eq_ignore_ascii_case("mcp")
}

/// Returns `true` when `Sec-Fetch-Site` strictly declares `same-origin` (`ADR-002` §5).
#[must_use]
pub fn is_same_origin_fetch_site(value: &str) -> bool {
    value.trim().eq_ignore_ascii_case("same-origin")
}

/// Returns `true` when an HTTP `Origin` header (`http[s]://<authority>`) matches the request's
/// `Host` header authority (`REQ-022 R3`), defending against cross-origin browser requests.
#[must_use]
pub fn is_origin_matching_host(origin: &str, host: &str, tls_enabled: bool) -> bool {
    let origin_trimmed = origin.trim().trim_end_matches('/');
    let host_trimmed = host.trim();
    if origin_trimmed.is_empty()
        || host_trimmed.is_empty()
        || origin_trimmed.eq_ignore_ascii_case("null")
    {
        return false;
    }

    let (scheme, authority) = if let Some(rest) = origin_trimmed.strip_prefix("https://") {
        ("https", rest)
    } else if let Some(rest) = origin_trimmed.strip_prefix("http://") {
        ("http", rest)
    } else {
        return false;
    };

    // Origin must not contain path/query/userinfo delimiters.
    if authority.contains('/')
        || authority.contains('?')
        || authority.contains('#')
        || authority.contains('@')
    {
        return false;
    }

    if tls_enabled && scheme != "https" {
        return false;
    }

    let default_port = if scheme == "https" { "443" } else { "80" };
    normalize_authority_with_default_port(authority, default_port).eq_ignore_ascii_case(
        &normalize_authority_with_default_port(host_trimmed, default_port),
    )
}

fn normalize_authority_with_default_port(authority: &str, default_port: &str) -> String {
    let lower = authority.to_ascii_lowercase();
    if lower.starts_with('[') {
        if lower.contains("]:") {
            lower
        } else {
            format!("{lower}:{default_port}")
        }
    } else if lower.contains(':') {
        lower
    } else {
        format!("{lower}:{default_port}")
    }
}

/// Extracts the `dnx_session` cookie value from one or more HTTP `Cookie` header strings.
#[must_use]
pub fn extract_session_cookie<'a, I>(cookie_headers: I) -> Option<&'a str>
where
    I: IntoIterator<Item = &'a str>,
{
    for header in cookie_headers {
        for pair in header.split(';') {
            let trimmed = pair.trim();
            if let Some((name, value)) = trimmed.split_once('=') {
                if name.trim() == SESSION_COOKIE_NAME {
                    let val = value.trim();
                    if !val.is_empty() {
                        return Some(val);
                    }
                }
            }
        }
    }
    None
}

/// Formats the `Set-Cookie` header value for an authenticated Human browser session (`ADR-002` §3).
#[must_use]
pub fn format_session_cookie(
    raw_session_token: &str,
    tls_enabled: bool,
    max_age_sec: u64,
) -> String {
    if tls_enabled {
        format!(
            "{SESSION_COOKIE_NAME}={raw_session_token}; Path=/; HttpOnly; SameSite=Strict; Secure; Max-Age={max_age_sec}"
        )
    } else {
        format!(
            "{SESSION_COOKIE_NAME}={raw_session_token}; Path=/; HttpOnly; SameSite=Strict; Max-Age={max_age_sec}"
        )
    }
}

/// Formats the `Set-Cookie` header value that immediately clears `dnx_session` on logout.
#[must_use]
pub fn format_clear_session_cookie(tls_enabled: bool) -> String {
    if tls_enabled {
        format!("{SESSION_COOKIE_NAME}=; Path=/; HttpOnly; SameSite=Strict; Secure; Max-Age=0")
    } else {
        format!("{SESSION_COOKIE_NAME}=; Path=/; HttpOnly; SameSite=Strict; Max-Age=0")
    }
}

/// Encodes bytes as lowercase hexadecimal.
#[must_use]
pub fn encode_hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Formats a SHA-256 digest as uppercase colon-separated octets (e.g. `AA:BB:...`) for CLI display.
#[must_use]
pub fn format_fingerprint_colon(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(bytes.len().saturating_mul(3));
    for (idx, &b) in bytes.iter().enumerate() {
        if idx > 0 {
            out.push(':');
        }
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Returns `true` when `s` is a canonical 64-character lowercase hexadecimal SHA-256 digest.
#[must_use]
pub fn is_valid_sha256_hex(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Compares two strings in constant time using `subtle::ConstantTimeEq`.
#[must_use]
pub fn constant_time_eq_str(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    ab.len() == bb.len() && bool::from(ab.ct_eq(bb))
}

/// Compares two 32-byte digests in constant time using `subtle::ConstantTimeEq`.
#[must_use]
pub fn constant_time_eq_digest(a: &[u8; 32], b: &[u8; 32]) -> bool {
    bool::from(a.ct_eq(b))
}

/// Builds a structured `DomainError` tagged with `reason = ERR_NO_ACTIVE_ADMIN_CREDENTIAL`
/// (`ADR-002` §1 Case C.3) without disturbing the 32 public HTTP `ErrorCode` variants.
#[must_use]
pub fn no_active_admin_credential_error(data_dir_display: &str) -> DomainError {
    DomainError::with_details(
        ErrorCode::ErrUnauthorized,
        format!(
            "ERR_NO_ACTIVE_ADMIN_CREDENTIAL: No active persistent admin credential exists in SQLite `humans`. \
             Run host-local recovery: `dot-nexus admin user reset-admin-token --data-dir {data_dir_display} --create-emergency-admin <new_id>`."
        ),
        serde_json::json!({ "reason": "ERR_NO_ACTIVE_ADMIN_CREDENTIAL" }),
    )
}

/// Builds a structured `DomainError` tagged with `reason = ERR_ACCOUNT_REVOKED`
/// (`ADR-002` §1, `REQ-008 R3`) refusing reactivation of a revoked account.
#[must_use]
pub fn account_revoked_error(human_id: &str) -> DomainError {
    DomainError::with_details(
        ErrorCode::ErrValidation,
        format!(
            "ERR_ACCOUNT_REVOKED: Account '{human_id}' is revoked and cannot be reactivated. \
             Use `--create-emergency-admin <new_id>` only if all active admin accounts are lost."
        ),
        serde_json::json!({
            "reason": "ERR_ACCOUNT_REVOKED",
            "human_id": human_id
        }),
    )
}

const fn is_lower_alnum(b: u8) -> bool {
    b.is_ascii_lowercase() || b.is_ascii_digit()
}

#[cfg(test)]
mod tests {
    use nexus_protocol::ErrorCode;

    use super::{
        TokenKind, classify_token, constant_time_eq_str, encode_hex_lower, extract_session_cookie,
        format_clear_session_cookie, format_fingerprint_colon, format_session_cookie,
        is_loopback_host, is_valid_sha256_hex, validate_creatable_human_id, validate_display_name,
        validate_human_id, validate_worker_id,
    };

    #[test]
    fn token_classification_covers_all_canonical_prefixes() {
        assert_eq!(classify_token("dnx_h_admin_abc"), TokenKind::Human);
        assert_eq!(classify_token("dnx_w_cluster_abc"), TokenKind::Worker);
        assert_eq!(classify_token("dnx_c_ephemeral"), TokenKind::Connection);
        assert_eq!(classify_token("dnx_t_ticket"), TokenKind::Takeover);
        assert_eq!(classify_token("bearer_other"), TokenKind::Unknown);
    }

    #[test]
    fn slug_and_display_name_validation_enforce_contract() {
        assert!(validate_human_id("admin").is_ok());
        assert!(validate_human_id("alice_dev-01").is_ok());
        assert_eq!(
            validate_human_id("").expect_err("empty").code,
            ErrorCode::ErrValidation
        );
        assert_eq!(
            validate_human_id("Alice").expect_err("uppercase").code,
            ErrorCode::ErrValidation
        );
        assert_eq!(
            validate_human_id("-alice").expect_err("leading dash").code,
            ErrorCode::ErrValidation
        );
        assert_eq!(
            validate_human_id("a".repeat(33).as_str())
                .expect_err("too long")
                .code,
            ErrorCode::ErrValidation
        );
        assert_eq!(
            validate_creatable_human_id("local-admin")
                .expect_err("reserved")
                .code,
            ErrorCode::ErrValidation
        );

        assert!(validate_worker_id("claude-desk_01").is_ok());
        assert!(validate_worker_id("bad/worker").is_err());

        assert_eq!(
            validate_display_name("  Alice Kim  ").expect("valid name"),
            "Alice Kim"
        );
        assert!(validate_display_name("   ").is_err());
        assert!(validate_display_name("bad\nname").is_err());
    }

    #[test]
    fn loopback_and_cookie_helpers_match_tls_policy() {
        assert!(is_loopback_host("127.0.0.1"));
        assert!(is_loopback_host("127.0.0.2"));
        assert!(is_loopback_host("::1"));
        assert!(is_loopback_host("[::1]"));
        assert!(is_loopback_host("localhost"));
        assert!(!is_loopback_host("0.0.0.0"));
        assert!(!is_loopback_host("::"));
        assert!(!is_loopback_host("192.168.1.10"));

        let cookie_tls = format_session_cookie("tok123", true, 3600);
        assert!(cookie_tls.contains("HttpOnly"));
        assert!(cookie_tls.contains("SameSite=Strict"));
        assert!(cookie_tls.contains("Secure"));

        let cookie_plain = format_session_cookie("tok123", false, 3600);
        assert!(cookie_plain.contains("HttpOnly"));
        assert!(cookie_plain.contains("SameSite=Strict"));
        assert!(!cookie_plain.contains("Secure"));

        assert!(format_clear_session_cookie(true).contains("Max-Age=0"));
        assert_eq!(
            extract_session_cookie(["foo=bar; dnx_session=abc123; baz=1"]),
            Some("abc123")
        );
        assert_eq!(extract_session_cookie(["foo=bar"]), None);

        assert!(super::is_origin_matching_host(
            "http://127.0.0.1:7700",
            "127.0.0.1:7700",
            false
        ));
        assert!(super::is_origin_matching_host(
            "https://hub.lan",
            "hub.lan:443",
            true
        ));
        assert!(!super::is_origin_matching_host(
            "http://hub.lan",
            "hub.lan",
            true
        ));
        assert!(!super::is_origin_matching_host(
            "https://evil.example",
            "127.0.0.1:7700",
            false
        ));
        assert!(!super::is_origin_matching_host(
            "null",
            "127.0.0.1:7700",
            false
        ));
    }

    #[test]
    fn hex_and_constant_time_helpers_work() {
        let hex = encode_hex_lower(&[0x0a, 0xff]);
        assert_eq!(hex, "0aff");
        assert_eq!(format_fingerprint_colon(&[0x0a, 0xff]), "0A:FF");
        assert!(is_valid_sha256_hex(&"a".repeat(64)));
        assert!(!is_valid_sha256_hex(&"A".repeat(64)));
        assert!(!is_valid_sha256_hex("short"));
        assert!(constant_time_eq_str("same", "same"));
        assert!(!constant_time_eq_str("same", "diff"));
        assert!(!constant_time_eq_str("same", "longer"));
    }
}
