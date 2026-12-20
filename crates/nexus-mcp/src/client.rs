//! Hub HTTP(S) REST client for `dot-nexus mcp` (`ADR-002` §2, `interface_contract.md` §2 & §4).
//!
//! Security boundary:
//! - NEVER stores or transmits long-lived `dnx_w_` tokens. Every REST request authenticates
//!   exclusively with the ephemeral `dnx_c_` connection token issued by `WS /ws/worker`.
//! - Shares `nexus_agent::tls::build_rustls_client_config` so `--tls-ca` and `--tls-pin` are
//!   enforced identically across WS and HTTP(S) connections.
//! - Rejects path-traversal / reserved characters in path segments (`room_id`, `resource`) before
//!   constructing request URLs.

use std::path::Path;
use std::time::Duration;

use nexus_agent::tls::{build_hub_http_url, build_rustls_client_config};
use nexus_protocol::{DomainError, ErrorCode, ErrorEnvelope, SecretToken};
use reqwest::Method;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio_util::sync::CancellationToken;

/// Default timeout for standard non-blocking hub REST requests (`15s`).
pub const DEFAULT_REST_TIMEOUT: Duration = Duration::from_secs(15);
/// Extra margin added on top of `acquire_lock.wait_timeout_sec` (`0..=120s`) so HTTP client
/// timeout never prematurely aborts a bounded wait (`ADR-004`).
pub const BOUNDED_WAIT_TIMEOUT_MARGIN: Duration = Duration::from_secs(15);
/// Maximum HTTP response payload accepted from the hub (`8 MiB`).
const MAX_HUB_RESPONSE_BYTES: usize = 8 * 1024 * 1024;

/// Authenticated HTTP(S) client targeting a `dot-nexus` hub using `dnx_c_` connection tokens only.
#[derive(Debug, Clone)]
pub(crate) struct HubRestClient {
    base_url: String,
    http: reqwest::Client,
}

impl HubRestClient {
    /// Validates hub URL + TLS CA/pin inputs and builds a `reqwest::Client`.
    pub(crate) fn try_new(
        hub_url: &str,
        allow_insecure_http: bool,
        tls_ca: Option<&Path>,
        tls_pin: Option<&str>,
    ) -> Result<Self, DomainError> {
        let (base_url, _is_tls) = build_hub_http_url(hub_url, allow_insecure_http)?;
        let rustls_cfg = build_rustls_client_config(tls_ca, tls_pin)?;

        let mut builder = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none());
        if let Some(cfg) = rustls_cfg {
            builder = builder.use_preconfigured_tls((*cfg).clone());
        } else {
            builder = builder.use_rustls_tls();
        }
        let http = builder.build().map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("Failed to initialize MCP HTTP client: {err}"),
            )
        })?;

        Ok(Self { base_url, http })
    }

    /// Sends a `GET` request with optional query parameters, authenticating with `conn_token`.
    pub(crate) async fn get_json<T: DeserializeOwned>(
        &self,
        segments: &[&str],
        query: &[(&str, String)],
        conn_token: &SecretToken,
        timeout: Duration,
        cancel: &CancellationToken,
    ) -> Result<T, DomainError> {
        let url = self.build_url(segments)?;
        let mut req = self
            .http
            .request(Method::GET, &url)
            .bearer_auth(conn_token.expose())
            .timeout(timeout);
        if !query.is_empty() {
            req = req.query(query);
        }
        execute_json_request(req, cancel).await
    }

    /// Sends a `POST` request with a JSON body, authenticating with `conn_token`.
    pub(crate) async fn post_json<B: Serialize, T: DeserializeOwned>(
        &self,
        segments: &[&str],
        body: &B,
        conn_token: &SecretToken,
        timeout: Duration,
        cancel: &CancellationToken,
    ) -> Result<T, DomainError> {
        self.write_json(Method::POST, segments, body, conn_token, timeout, cancel)
            .await
    }

    /// Sends a `PATCH` request with a JSON body, authenticating with `conn_token`.
    pub(crate) async fn patch_json<B: Serialize, T: DeserializeOwned>(
        &self,
        segments: &[&str],
        body: &B,
        conn_token: &SecretToken,
        timeout: Duration,
        cancel: &CancellationToken,
    ) -> Result<T, DomainError> {
        self.write_json(Method::PATCH, segments, body, conn_token, timeout, cancel)
            .await
    }

    async fn write_json<B: Serialize, T: DeserializeOwned>(
        &self,
        method: Method,
        segments: &[&str],
        body: &B,
        conn_token: &SecretToken,
        timeout: Duration,
        cancel: &CancellationToken,
    ) -> Result<T, DomainError> {
        let url = self.build_url(segments)?;
        let req = self
            .http
            .request(method, &url)
            .bearer_auth(conn_token.expose())
            .json(body)
            .timeout(timeout);
        execute_json_request(req, cancel).await
    }

    /// Sends a `DELETE` request, authenticating with `conn_token`.
    pub(crate) async fn delete_json<T: DeserializeOwned>(
        &self,
        segments: &[&str],
        conn_token: &SecretToken,
        timeout: Duration,
        cancel: &CancellationToken,
    ) -> Result<T, DomainError> {
        self.delete_json_with_query(segments, &[], conn_token, timeout, cancel)
            .await
    }

    /// Sends a `DELETE` request with optional query parameters, authenticating with `conn_token`.
    pub(crate) async fn delete_json_with_query<T: DeserializeOwned>(
        &self,
        segments: &[&str],
        query: &[(&str, String)],
        conn_token: &SecretToken,
        timeout: Duration,
        cancel: &CancellationToken,
    ) -> Result<T, DomainError> {
        let url = self.build_url(segments)?;
        let mut req = self
            .http
            .request(Method::DELETE, &url)
            .bearer_auth(conn_token.expose())
            .timeout(timeout);
        if !query.is_empty() {
            req = req.query(query);
        }
        execute_json_request(req, cancel).await
    }

    fn build_url(&self, segments: &[&str]) -> Result<String, DomainError> {
        let mut url = self.base_url.clone();
        for seg in segments {
            validate_path_segment(seg)?;
            url.push('/');
            url.push_str(seg);
        }
        Ok(url)
    }
}

/// Validates a single URL path segment against traversal, separator, and control characters.
pub(crate) fn validate_path_segment(segment: &str) -> Result<(), DomainError> {
    if segment.is_empty() || segment == "." || segment == ".." {
        return Err(DomainError::validation(
            "Path identifier must be a non-empty single path segment.",
        ));
    }
    if segment.contains('/')
        || segment.contains('\\')
        || segment.contains('?')
        || segment.contains('#')
        || segment.contains('%')
        || segment.contains("..")
        || segment.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return Err(DomainError::validation(format!(
            "Invalid path identifier '{segment}': contains forbidden path or whitespace characters."
        )));
    }
    Ok(())
}

async fn execute_json_request<T: DeserializeOwned>(
    request: reqwest::RequestBuilder,
    cancel: &CancellationToken,
) -> Result<T, DomainError> {
    let response = tokio::select! {
        biased;
        () = cancel.cancelled() => {
            return Err(DomainError::new(
                ErrorCode::ErrStaleConnection,
                "MCP hub REST request cancelled.",
            ));
        }
        res = request.send() => res.map_err(|err| {
            if err.is_timeout() {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    format!("Hub REST request timed out: {err}"),
                )
            } else {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    format!("Hub REST request failed: {err}"),
                )
            }
        })?,
    };

    let status = response.status();
    if status.is_redirection() {
        return Err(DomainError::validation(format!(
            "Hub REST endpoint returned unexpected HTTP {} redirect; automatic redirects are disabled to preserve transport and token boundaries.",
            status.as_u16()
        )));
    }
    let bytes = read_bounded_body(response, cancel).await?;

    if !status.is_success() {
        if let Ok(env) = serde_json::from_slice::<ErrorEnvelope>(&bytes) {
            return Err(DomainError {
                code: env.error.code,
                message: env.error.message,
                details: env.error.details,
            });
        }
        let excerpt = String::from_utf8_lossy(&bytes[..bytes.len().min(512)]).into_owned();
        let code = match status.as_u16() {
            400 => ErrorCode::ErrValidation,
            401 => ErrorCode::ErrUnauthorized,
            403 => ErrorCode::ErrHumanPrivilegeRequired,
            404 => ErrorCode::ErrNotFound,
            409 => ErrorCode::ErrStaleConnection,
            429 => ErrorCode::ErrTurnBudgetExhausted,
            501 => ErrorCode::ErrFeatureNotEnabled,
            507 => ErrorCode::ErrInsufficientStorage,
            _ => ErrorCode::ErrInternal,
        };
        return Err(DomainError::new(
            code,
            format!("Hub returned HTTP {} ({})", status.as_u16(), excerpt.trim()),
        ));
    }

    serde_json::from_slice::<T>(&bytes).map_err(|err| {
        DomainError::new(
            ErrorCode::ErrInternal,
            format!("Failed to decode hub JSON response: {err}"),
        )
    })
}

async fn read_bounded_body(
    mut response: reqwest::Response,
    cancel: &CancellationToken,
) -> Result<Vec<u8>, DomainError> {
    let mut buf = Vec::new();
    loop {
        let next_chunk = tokio::select! {
            biased;
            () = cancel.cancelled() => {
                return Err(DomainError::new(
                    ErrorCode::ErrStaleConnection,
                    "MCP hub REST response read cancelled.",
                ));
            }
            chunk = response.chunk() => chunk.map_err(|err| {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    format!("Failed reading hub REST response body: {err}"),
                )
            })?,
        };
        let Some(chunk) = next_chunk else {
            break;
        };
        if buf.len().saturating_add(chunk.len()) > MAX_HUB_RESPONSE_BYTES {
            return Err(DomainError::new(
                ErrorCode::ErrInternal,
                format!(
                    "Hub REST response exceeded maximum allowed size of {MAX_HUB_RESPONSE_BYTES} bytes."
                ),
            ));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}
