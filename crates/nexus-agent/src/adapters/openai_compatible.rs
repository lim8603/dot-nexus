//! OpenAI-Compatible HTTP SSE adapter (`ADR-003`, `interface_contract.md` §5, `B1`,
//! `REQ-052 R3/R4/R5/R6/R8`).
//!
//! Enables first-class air-gapped integration with Ollama, vLLM, llama-server, and LM Studio
//! via `POST <base_url>/v1/chat/completions` with:
//! - SSE streaming (`stream: true`, `stream_options.include_usage: true`) requiring explicit
//!   `data: [DONE]` completion before succeeding (`REQ-052 R6`), plus non-streaming JSON fallback,
//! - Shared chunk-boundary-independent [`SseLineParser`] enforcing identical per-line and total
//!   byte limits across both standard SSE and header-stripped SSE fallback (`REQ-052 R4/R8`),
//! - Incremental `DeepSeek-R1` / `Qwen3` reasoning separation (`reasoning_content` / `reasoning`
//!   fields AND chunk-boundary-safe `<think>...</think>` tag splitting) with bounded accumulation,
//! - Exact context percentage (`usage.prompt_tokens / context_window_tokens`) with estimated fallback,
//! - Two-phase staged multi-turn session history (`invoke` stages per `run_id`; `commit_run_session`
//!   persists disk-first then memory-second ONLY after hub `Succeeded` ack; `discard_run_session`
//!   drops failed/rejected/cancelled turns without polluting history, `REQ-052 R5`),
//! - Enforced `ExecutionMode::ReadOnlyPlan` support (no tool/shell execution capability exposed).

use std::collections::HashMap;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::StreamExt;
use nexus_protocol::{
    AdapterKind, DomainError, ErrorCode, ExecutionMode, SecretToken, TokenUsage, new_uuid_v7,
};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::adapter::{
    AdapterError, AdapterEvent, AdapterInvokeRequest, AdapterInvokeResult, AgentAdapter,
};
use crate::adapters::{
    EstimatedContextTracker, MAX_ADAPTER_FINAL_TEXT_BYTES, MAX_ADAPTER_REASONING_BYTES,
    append_bounded, emit_event, exact_context_metric,
};
use crate::daemon::validate_and_canonicalize_worktree;

/// Default model identifier when none is explicitly configured.
pub const DEFAULT_OPENAI_COMPAT_MODEL_ID: &str = "local-openai-default";

/// Default context window size assumed when not explicitly configured (`32,768` tokens).
pub const DEFAULT_OPENAI_CONTEXT_WINDOW_TOKENS: u64 = 32_768;

/// Maximum retained historical chat messages per session (100 user/assistant pairs).
const MAX_HISTORY_MESSAGES: usize = 200;

/// Default maximum single SSE line size (`2 MiB`, `REQ-052 R8`).
pub const DEFAULT_MAX_SSE_LINE_BYTES: usize = 2 * 1024 * 1024;

/// Default maximum cumulative SSE stream bytes accepted per run (`4 MiB`, `REQ-052 R4`).
pub const DEFAULT_MAX_SSE_TOTAL_BYTES: usize = 4 * 1024 * 1024;

/// Maximum error response body bytes read for diagnostics (`4 KiB`).
const MAX_HTTP_ERROR_BODY_BYTES: usize = 4 * 1024;

/// Maximum non-streaming JSON response body size accepted (`4 MiB`).
const MAX_NON_STREAMING_BODY_BYTES: usize = 4 * 1024 * 1024;

/// Configuration for [`OpenAiCompatibleAdapter`].
#[derive(Debug, Clone)]
pub struct OpenAiCompatibleConfig {
    /// Base URL of the OpenAI-compatible server (e.g., `http://127.0.0.1:11434`).
    pub base_url: String,
    /// Model identifier sent in the request payload and reported to the hub.
    pub model_id: String,
    /// Optional API bearer key (redacted in `Debug`; omitted for local unauthenticated servers).
    pub api_key: Option<SecretToken>,
    /// Context window denominator used to compute `ContextMetric::Exact` from `prompt_tokens`.
    pub context_window_tokens: u64,
    /// Optional custom CA PEM path for HTTPS local/corporate LLM gateways.
    pub tls_ca: Option<PathBuf>,
    /// Optional directory for persisting multi-turn session history JSON files.
    pub session_store_dir: Option<PathBuf>,
    /// Maximum accumulated `final_text` bytes per run (defaults to `256 KiB`).
    pub max_final_text_bytes: usize,
    /// Maximum accumulated `reasoning_text` bytes per run (defaults to `256 KiB`).
    pub max_reasoning_bytes: usize,
    /// Maximum single SSE line length in bytes (defaults to `2 MiB`).
    pub max_sse_line_bytes: usize,
    /// Maximum cumulative SSE response bytes per run (defaults to `4 MiB`).
    pub max_sse_total_bytes: usize,
}

impl OpenAiCompatibleConfig {
    /// Creates a minimal configuration targeting `base_url` with sensible local-LLM defaults.
    #[must_use]
    pub fn new(base_url: impl Into<String>, model_id: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into(),
            model_id: model_id.into(),
            api_key: None,
            context_window_tokens: DEFAULT_OPENAI_CONTEXT_WINDOW_TOKENS,
            tls_ca: None,
            session_store_dir: None,
            max_final_text_bytes: MAX_ADAPTER_FINAL_TEXT_BYTES,
            max_reasoning_bytes: MAX_ADAPTER_REASONING_BYTES,
            max_sse_line_bytes: DEFAULT_MAX_SSE_LINE_BYTES,
            max_sse_total_bytes: DEFAULT_MAX_SSE_TOTAL_BYTES,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ChatMessage {
    role: String,
    content: String,
}

#[derive(Debug, Clone)]
struct StagedSessionTurn {
    session_handle: String,
    user_prompt: String,
    assistant_reply: String,
}

/// Concrete [`AgentAdapter`] for local/LAN OpenAI-compatible HTTP LLM servers.
#[derive(Debug)]
pub struct OpenAiCompatibleAdapter {
    endpoint_url: String,
    model_id: String,
    api_key: Option<SecretToken>,
    context_window_tokens: u64,
    max_final_text_bytes: usize,
    max_reasoning_bytes: usize,
    max_sse_line_bytes: usize,
    max_sse_total_bytes: usize,
    client: reqwest::Client,
    managed: bool,
    session_store_dir: Option<PathBuf>,
    sessions: Arc<Mutex<HashMap<String, Vec<ChatMessage>>>>,
    staged_turns: Arc<Mutex<HashMap<String, StagedSessionTurn>>>,
    estimator: Arc<EstimatedContextTracker>,
}

impl OpenAiCompatibleAdapter {
    /// Validates configuration and constructs an [`OpenAiCompatibleAdapter`].
    pub fn try_new(config: OpenAiCompatibleConfig) -> Result<Self, DomainError> {
        let endpoint_url = build_chat_completions_url(&config.base_url)?;

        let is_loopback = is_loopback_endpoint(&endpoint_url);
        let mut builder = reqwest::Client::builder();
        if is_loopback {
            // Avoid corporate/system HTTP proxy hijacking local Ollama/vLLM/mock endpoints.
            builder = builder.no_proxy();
        }
        if let Some(ca_path) = config.tls_ca.as_deref() {
            let pem = std::fs::read(ca_path).map_err(|err| {
                DomainError::validation(format!(
                    "failed to read --tls-ca '{}' for OpenAI-compatible client: {err}",
                    ca_path.display()
                ))
            })?;
            let certs = reqwest::Certificate::from_pem_bundle(&pem).map_err(|err| {
                DomainError::validation(format!(
                    "invalid PEM certificate in '{}': {err}",
                    ca_path.display()
                ))
            })?;
            for cert in certs {
                builder = builder.add_root_certificate(cert);
            }
        }

        let client = builder.build().map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("failed to construct HTTP client: {err}"),
            )
        })?;

        Self::with_client(config, endpoint_url, client, false)
    }

    fn with_client(
        config: OpenAiCompatibleConfig,
        endpoint_url: String,
        client: reqwest::Client,
        managed: bool,
    ) -> Result<Self, DomainError> {
        let model_id = config.model_id.trim().to_owned();
        if model_id.is_empty() {
            return Err(DomainError::validation(
                "OpenAiCompatibleAdapter requires a non-empty model_id.",
            ));
        }

        if let Some(dir) = config.session_store_dir.as_deref() {
            ensure_private_session_store_dir(dir)?;
        }

        Ok(Self {
            endpoint_url,
            model_id,
            api_key: config.api_key,
            context_window_tokens: config.context_window_tokens,
            max_final_text_bytes: config.max_final_text_bytes.max(1),
            max_reasoning_bytes: config.max_reasoning_bytes.max(1),
            max_sse_line_bytes: config.max_sse_line_bytes.max(1),
            max_sse_total_bytes: config.max_sse_total_bytes.max(1),
            client,
            managed,
            session_store_dir: config.session_store_dir,
            sessions: Arc::new(Mutex::new(HashMap::new())),
            staged_turns: Arc::new(Mutex::new(HashMap::new())),
            estimator: Arc::new(EstimatedContextTracker::new_default()),
        })
    }

    /// Builds an adapter for a hub-managed profile with pinned DNS and no redirects or proxies.
    pub async fn try_new_managed(config: OpenAiCompatibleConfig) -> Result<Self, DomainError> {
        let (endpoint, client) =
            managed_endpoint(&config.base_url, config.api_key.as_ref()).await?;
        Self::with_client(config, endpoint.into(), client, true)
    }

    /// Retrieves bounded model IDs through the same network policy used by managed chat requests.
    pub async fn managed_models(
        base_url: &str,
        key: Option<&SecretToken>,
    ) -> Result<Vec<String>, DomainError> {
        let (mut endpoint, client) = managed_endpoint(base_url, key).await?;
        let parent = endpoint.path().trim_end_matches("/chat/completions");
        endpoint.set_path(&format!("{parent}/models"));
        tokio::time::timeout(Duration::from_secs(15), async {
            let mut request = client.get(endpoint);
            if let Some(key) = key {
                request = request.bearer_auth(key.expose());
            }
            let mut response = request.send().await.map_err(managed_transport_error)?;
            if !response.status().is_success() {
                return Err(managed_status_error(response.status()));
            }
            let mut body = Vec::new();
            while let Some(chunk) = response.chunk().await.map_err(managed_transport_error)? {
                if body.len().saturating_add(chunk.len()) > 256 * 1024 {
                    return Err(DomainError::validation("The model list is too large."));
                }
                body.extend_from_slice(&chunk);
            }
            let payload: Value = serde_json::from_slice(&body).map_err(|_| {
                DomainError::validation("The server returned an invalid model list.")
            })?;
            let entries = payload
                .get("data")
                .and_then(Value::as_array)
                .filter(|entries| entries.len() <= 1024)
                .ok_or_else(|| {
                    DomainError::validation("The model list is invalid or too large.")
                })?;
            let mut models: Vec<String> = entries
                .iter()
                .filter_map(|entry| entry.get("id").and_then(Value::as_str))
                .filter(|id| !id.is_empty() && id.len() <= 256 && !id.chars().any(char::is_control))
                .filter(|id| key.is_none_or(|key| !id.contains(key.expose())))
                .map(str::to_owned)
                .collect();
            models.sort_unstable();
            models.dedup();
            Ok(models)
        })
        .await
        .map_err(|_| DomainError::validation("The model list request timed out."))?
    }

    /// Exercises the real chat path with an isolated session and bounded output.
    pub async fn check_connection(&self) -> Result<(), DomainError> {
        let request = AdapterInvokeRequest {
            run_id: new_uuid_v7(),
            generation: 1,
            execution_mode: ExecutionMode::Normal,
            prompt: "Reply briefly with OK.".to_owned(),
            system_skills_block: None,
            session_handle: None,
            worktree_path: PathBuf::new(),
            timeout: Duration::from_secs(90),
        };
        let (events, receiver) = mpsc::channel(1);
        drop(receiver);
        let result = self
            .invoke_chat(request, CancellationToken::new(), events, Some(64))
            .await;
        match result {
            Ok(result)
                if !result.final_text.trim().is_empty()
                    || result
                        .reasoning_text
                        .as_deref()
                        .is_some_and(|text| !text.trim().is_empty()) =>
            {
                Ok(())
            }
            Ok(_) => Err(DomainError::validation(
                "The model completed without returning text.",
            )),
            Err(AdapterError::TimedOut(_)) => {
                Err(DomainError::validation("The model response timed out."))
            }
            Err(AdapterError::BackendFailure(message)) => Err(DomainError::validation(message)),
            Err(_) => Err(DomainError::validation(
                "The server returned an invalid completion.",
            )),
        }
    }

    /// Returns the resolved `/v1/chat/completions` endpoint URL.
    #[must_use]
    pub fn endpoint_url(&self) -> &str {
        &self.endpoint_url
    }

    async fn load_session_history(
        &self,
        session_handle: &str,
    ) -> Result<Vec<ChatMessage>, AdapterError> {
        validate_session_handle_slug(session_handle)?;
        if let Ok(guard) = self.sessions.lock() {
            if let Some(history) = guard.get(session_handle) {
                return Ok(history.clone());
            }
        }
        if let Some(dir) = self.session_store_dir.as_deref() {
            let path = dir.join(format!("{session_handle}.json"));
            if tokio::fs::try_exists(&path).await.unwrap_or(false) {
                let raw = tokio::fs::read_to_string(&path).await.map_err(|err| {
                    AdapterError::BackendFailure(format!(
                        "failed to read session history '{}': {err}",
                        path.display()
                    ))
                })?;
                let parsed: Vec<ChatMessage> = serde_json::from_str(&raw).map_err(|err| {
                    AdapterError::ParseError(format!(
                        "corrupted session history '{}': {err}",
                        path.display()
                    ))
                })?;
                if let Ok(mut guard) = self.sessions.lock() {
                    guard.insert(session_handle.to_owned(), parsed.clone());
                }
                return Ok(parsed);
            }
        }
        Ok(Vec::new())
    }

    fn stage_session_turn(
        &self,
        run_id: &str,
        session_handle: &str,
        user_prompt: &str,
        assistant_reply: &str,
    ) -> Result<(), AdapterError> {
        validate_session_handle_slug(session_handle)?;
        let mut guard = self.staged_turns.lock().map_err(|_| {
            AdapterError::BackendFailure("staged session history lock poisoned".to_owned())
        })?;
        guard.insert(
            run_id.to_owned(),
            StagedSessionTurn {
                session_handle: session_handle.to_owned(),
                user_prompt: user_prompt.to_owned(),
                assistant_reply: assistant_reply.to_owned(),
            },
        );
        Ok(())
    }

    /// Commits a previously staged turn (`run_id`) disk-first and memory-second (`REQ-052 R5`).
    /// Idempotent: duplicate calls for an already-committed or unknown `run_id` succeed cleanly.
    async fn commit_staged_turn(&self, run_id: &str) -> Result<(), AdapterError> {
        let staged = {
            let guard = self.staged_turns.lock().map_err(|_| {
                AdapterError::BackendFailure("staged session history lock poisoned".to_owned())
            })?;
            match guard.get(run_id) {
                Some(turn) => turn.clone(),
                None => return Ok(()),
            }
        };

        validate_session_handle_slug(&staged.session_handle)?;

        // Build candidate history on a clone BEFORE mutating either disk or memory.
        let mut candidate = self.load_session_history(&staged.session_handle).await?;
        candidate.push(ChatMessage {
            role: "user".to_owned(),
            content: staged.user_prompt,
        });
        candidate.push(ChatMessage {
            role: "assistant".to_owned(),
            content: staged.assistant_reply,
        });
        if candidate.len() > MAX_HISTORY_MESSAGES {
            let drain_count = candidate.len() - MAX_HISTORY_MESSAGES;
            candidate.drain(..drain_count);
        }

        // Disk-first persistence: if writing fails, in-memory `sessions` remains untouched!
        if let Some(dir) = self.session_store_dir.as_deref() {
            persist_history_atomic(dir, &staged.session_handle, &candidate).await?;
        }

        // Memory-second visibility + remove staged entry atomically.
        {
            let mut sessions_guard = self.sessions.lock().map_err(|_| {
                AdapterError::BackendFailure("session history lock poisoned".to_owned())
            })?;
            sessions_guard.insert(staged.session_handle, candidate);
        }
        if let Ok(mut staged_guard) = self.staged_turns.lock() {
            staged_guard.remove(run_id);
        }
        Ok(())
    }

    fn discard_staged_turn(&self, run_id: &str) {
        if let Ok(mut guard) = self.staged_turns.lock() {
            guard.remove(run_id);
        }
    }
}

/// Normalizes a user-supplied base URL into a `/v1/chat/completions` endpoint URL.
pub fn build_chat_completions_url(base_url: &str) -> Result<String, DomainError> {
    let trimmed = base_url.trim();
    if trimmed.is_empty() {
        return Err(DomainError::validation(
            "--base-url is required for the openai_compatible adapter.",
        ));
    }
    let parsed = reqwest::Url::parse(trimmed)
        .map_err(|err| DomainError::validation(format!("invalid --base-url: {err}")))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(DomainError::validation(format!(
            "--base-url must use http:// or https:// (got '{}').",
            parsed.scheme()
        )));
    }
    if parsed.host_str().is_none() {
        return Err(DomainError::validation(
            "--base-url must include a valid host.",
        ));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(DomainError::validation(
            "--base-url must not embed credentials in the URL; use --api-key instead.",
        ));
    }

    let mut normalized = parsed;
    let path = normalized.path().trim_end_matches('/');
    let new_path = if path.ends_with("/chat/completions") {
        path.to_owned()
    } else if path.ends_with("/v1") {
        format!("{path}/chat/completions")
    } else if path.is_empty() {
        "/v1/chat/completions".to_owned()
    } else {
        format!("{path}/v1/chat/completions")
    };
    normalized.set_path(&new_path);
    normalized.set_query(None);
    normalized.set_fragment(None);
    Ok(normalized.to_string())
}

fn is_loopback_endpoint(url: &str) -> bool {
    reqwest::Url::parse(url)
        .ok()
        .and_then(|u| u.host_str().map(str::to_ascii_lowercase))
        .is_some_and(|h| matches!(h.as_str(), "127.0.0.1" | "localhost" | "::1" | "[::1]"))
}

/// Return the canonical base for the exact managed chat endpoint.
pub fn managed_base_url(base_url: &str) -> Result<String, DomainError> {
    let supplied = reqwest::Url::parse(base_url.trim())
        .map_err(|_| DomainError::validation("Enter a valid model server URL."))?;
    if supplied.query().is_some() || supplied.fragment().is_some() {
        return Err(DomainError::validation(
            "The model server URL cannot contain a query or fragment.",
        ));
    }
    let chat = build_chat_completions_url(base_url).map_err(|_| {
        DomainError::validation("Enter an HTTP or HTTPS model server URL without credentials.")
    })?;
    Ok(chat
        .strip_suffix("/v1/chat/completions")
        .map_or_else(|| chat.clone(), |prefix| format!("{prefix}/v1")))
}

async fn managed_endpoint(
    base_url: &str,
    key: Option<&SecretToken>,
) -> Result<(reqwest::Url, reqwest::Client), DomainError> {
    let base = managed_base_url(base_url)?;
    let endpoint = reqwest::Url::parse(&build_chat_completions_url(&base)?)
        .map_err(|_| DomainError::validation("Enter a valid model server URL."))?;
    let host = endpoint
        .host_str()
        .ok_or_else(|| DomainError::validation("Enter a model server hostname."))?
        .trim_matches(['[', ']']);
    let port = endpoint
        .port_or_known_default()
        .ok_or_else(|| DomainError::validation("Enter a model server port."))?;
    let addresses: Vec<_> = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::net::lookup_host((host, port)),
    )
    .await
    .map_err(|_| DomainError::validation("Model server DNS resolution timed out."))?
    .map_err(|_| DomainError::validation("The model server hostname could not be resolved."))?
    .collect();
    if addresses.is_empty()
        || addresses
            .iter()
            .any(|address| !allowed_model_ip(address.ip()))
    {
        return Err(DomainError::validation(
            "The model server resolved to a disallowed address.",
        ));
    }
    if key.is_some()
        && endpoint.scheme() != "https"
        && addresses
            .iter()
            .any(|address| !address.ip().to_canonical().is_loopback())
    {
        return Err(DomainError::validation(
            "Use HTTPS when sending an API key to a model server on another computer.",
        ));
    }
    let mut builder = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(8))
        .resolve_to_addrs(host, &addresses);
    if endpoint.scheme() == "https" {
        let roots = tokio::task::spawn_blocking(rustls_native_certs::load_native_certs)
            .await
            .map_err(|_| DomainError::validation("Could not load the host trust store."))?;
        for cert in roots.certs {
            if let Ok(cert) = reqwest::Certificate::from_der(cert.as_ref()) {
                builder = builder.add_root_certificate(cert);
            }
        }
    }
    let client = builder
        .build()
        .map_err(|_| DomainError::validation("Could not initialize the model connection."))?;
    Ok((endpoint, client))
}

fn allowed_model_ip(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(ip) => {
            !ip.is_unspecified()
                && !ip.is_multicast()
                && !ip.is_link_local()
                && !ip.is_broadcast()
                && ip.octets()[0] != 0
        }
        IpAddr::V6(ip) => !ip.is_unspecified() && !ip.is_multicast() && !ip.is_unicast_link_local(),
    }
}

fn managed_status_error(status: reqwest::StatusCode) -> DomainError {
    DomainError::validation(status_message(status.as_u16()))
}

fn status_message(code: u16) -> &'static str {
    match code {
        301..=399 => "The model server redirected the request. Enter its final URL.",
        401 | 403 => "The model server rejected the API key or access to this model.",
        404 => "The server could not find the model or API endpoint. Check the model ID and URL.",
        408 | 504 => "The model server timed out.",
        429 => "The model server is rate limited. Try again shortly.",
        500..=599 => "The model server returned an internal error.",
        _ => "The model server rejected the request. Check its URL and model ID.",
    }
}

const CONNECTION_ERROR: &str =
    "Could not connect to the model server. Check its address and TLS certificate.";
const REQUEST_TIMEOUT: &str = "The model server request timed out.";

fn is_public_model_error(text: &str) -> bool {
    matches!(
        text,
        CONNECTION_ERROR
            | REQUEST_TIMEOUT
            | "The model server reported an error."
            | "The model server reported a streaming error."
    ) || [301, 401, 404, 408, 429, 500, 400]
        .into_iter()
        .any(|code| status_message(code) == text)
}

fn managed_transport_error(err: reqwest::Error) -> DomainError {
    let message = if err.is_timeout() {
        REQUEST_TIMEOUT
    } else {
        CONNECTION_ERROR
    };
    DomainError::validation(message)
}

fn validate_session_handle_slug(handle: &str) -> Result<(), AdapterError> {
    if handle.is_empty()
        || handle.len() > 128
        || !handle
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(AdapterError::BackendFailure(format!(
            "invalid session_handle '{handle}' for OpenAI-compatible history store"
        )));
    }
    Ok(())
}

/// Initializes and validates `dir` as a private, account-owned session history store (`REQ-076 R4`):
/// - Rejects symlinks and non-directory paths.
/// - On Unix, creates the directory with `0700`, enforces no group/other permission bits
///   (`mode & 0o077 == 0`), and verifies owner UID ownership via an ephemeral `0600` probe file
///   without requiring `unsafe` or external crates.
fn ensure_private_session_store_dir(dir: &Path) -> Result<(), DomainError> {
    if let Ok(meta) = std::fs::symlink_metadata(dir) {
        if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
            return Err(DomainError::validation(format!(
                "session_store_dir '{}' must be a real directory (not a symlink or file).",
                dir.display()
            )));
        }
    } else {
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            let mut builder = std::fs::DirBuilder::new();
            builder.recursive(true).mode(0o700);
            builder.create(dir).map_err(|err| {
                DomainError::validation(format!(
                    "failed to initialize session_store_dir '{}': {err}",
                    dir.display()
                ))
            })?;
        }
        #[cfg(not(unix))]
        {
            std::fs::create_dir_all(dir).map_err(|err| {
                DomainError::validation(format!(
                    "failed to initialize session_store_dir '{}': {err}",
                    dir.display()
                ))
            })?;
        }
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};

        let meta = std::fs::symlink_metadata(dir).map_err(|err| {
            DomainError::validation(format!(
                "failed to stat session_store_dir '{}': {err}",
                dir.display()
            ))
        })?;
        if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
            return Err(DomainError::validation(format!(
                "session_store_dir '{}' must be a real directory (not a symlink).",
                dir.display()
            )));
        }
        if (meta.mode() & 0o077) != 0 {
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)).map_err(
                |err| {
                    DomainError::validation(format!(
                        "failed to tighten permissions on session_store_dir '{}' to 0700: {err}",
                        dir.display()
                    ))
                },
            )?;
            let rechecked = std::fs::symlink_metadata(dir).map_err(|err| {
                DomainError::validation(format!(
                    "failed to re-stat session_store_dir '{}': {err}",
                    dir.display()
                ))
            })?;
            if (rechecked.mode() & 0o077) != 0 {
                return Err(DomainError::validation(format!(
                    "session_store_dir '{}' remains group/world-accessible (mode {:o}); refusing to store session history.",
                    dir.display(),
                    rechecked.mode() & 0o777
                )));
            }
        }
        // Verify directory owner UID equals current effective UID by creating a `0600` probe file
        // and comparing its kernel-assigned UID against the directory's UID.
        let probe_path = dir.join(format!(".uid-probe-{}.tmp", new_uuid_v7()));
        let probe_file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&probe_path)
            .map_err(|err| {
                DomainError::validation(format!(
                    "session_store_dir '{}' is not writable by current account: {err}",
                    dir.display()
                ))
            })?;
        let probe_uid = probe_file.metadata().map(|m| m.uid());
        drop(probe_file);
        let _ = std::fs::remove_file(&probe_path);
        let current_uid = probe_uid.map_err(|err| {
            DomainError::validation(format!(
                "failed to verify account ownership of session_store_dir '{}': {err}",
                dir.display()
            ))
        })?;
        if meta.uid() != current_uid {
            return Err(DomainError::validation(format!(
                "session_store_dir '{}' is owned by uid {}, not current account uid {}; refusing to store session history.",
                dir.display(),
                meta.uid(),
                current_uid
            )));
        }
    }

    Ok(())
}

async fn persist_history_atomic(
    dir: &Path,
    session_handle: &str,
    messages: &[ChatMessage],
) -> Result<(), AdapterError> {
    let serialized = serde_json::to_vec_pretty(messages).map_err(|err| {
        AdapterError::BackendFailure(format!("failed to serialize session history: {err}"))
    })?;
    let dir_owned = dir.to_path_buf();
    let handle_owned = session_handle.to_owned();

    tokio::task::spawn_blocking(move || -> Result<(), AdapterError> {
        use std::io::Write;

        ensure_private_session_store_dir(&dir_owned).map_err(|err| {
            AdapterError::BackendFailure(format!(
                "session store directory validation failed: {err}"
            ))
        })?;
        let target = dir_owned.join(format!("{handle_owned}.json"));
        let tmp = dir_owned.join(format!("{handle_owned}.{}.tmp", new_uuid_v7()));

        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            // Create the history file with mode `0600` from birth regardless of process umask
            // (`REQ-076 R4`).
            opts.mode(0o600);
        }
        let mut file = opts.open(&tmp).map_err(|err| {
            AdapterError::BackendFailure(format!("failed to create temp session history: {err}"))
        })?;
        if let Err(err) = file.write_all(&serialized).and_then(|()| file.sync_all()) {
            drop(file);
            let _ = std::fs::remove_file(&tmp);
            return Err(AdapterError::BackendFailure(format!(
                "failed to write temp session history: {err}"
            )));
        }
        drop(file);

        if let Err(err) = std::fs::rename(&tmp, &target) {
            let _ = std::fs::remove_file(&tmp);
            return Err(AdapterError::BackendFailure(format!(
                "failed to commit session history '{}': {err}",
                target.display()
            )));
        }
        Ok(())
    })
    .await
    .map_err(|err| {
        AdapterError::BackendFailure(format!("session history persistence task failed: {err}"))
    })?
}

/// Chunk-boundary-independent SSE line decoder enforcing identical per-line and cumulative
/// byte limits across streaming SSE and header-stripped SSE fallback, including CRLF split
/// across chunk boundaries (`REQ-052 R4/R8`, `REQ-053 R7`).
#[derive(Debug)]
pub struct SseLineParser {
    max_line_bytes: usize,
    max_total_bytes: usize,
    total_bytes: usize,
    pending_line: Vec<u8>,
    /// Defers a trailing `\r` at chunk end until the next byte clarifies whether it forms `\r\n`
    /// (`REQ-053 R7`).
    pending_cr: bool,
}

impl SseLineParser {
    /// Creates a new [`SseLineParser`] with explicit per-line and cumulative total byte ceilings.
    #[must_use]
    pub fn new(max_line_bytes: usize, max_total_bytes: usize) -> Self {
        Self {
            max_line_bytes: max_line_bytes.max(1),
            max_total_bytes: max_total_bytes.max(1),
            total_bytes: 0,
            pending_line: Vec::new(),
            pending_cr: false,
        }
    }

    /// Pushes raw HTTP chunk bytes and returns every complete line terminated by `\n` or `\r\n`.
    /// Per-line length excludes the line terminator consistently even when `\r` and `\n` arrive
    /// in separate chunks (`REQ-052 R8`, `REQ-053 R7`).
    pub fn push_bytes(&mut self, chunk: &[u8]) -> Result<Vec<String>, AdapterError> {
        self.total_bytes = self.total_bytes.saturating_add(chunk.len());
        if self.total_bytes > self.max_total_bytes {
            return Err(AdapterError::ParseError(format!(
                "SSE stream exceeded maximum cumulative limit of {} bytes",
                self.max_total_bytes
            )));
        }

        let mut lines = Vec::new();
        for &b in chunk {
            if self.pending_cr {
                self.pending_cr = false;
                if b == b'\n' {
                    // Deferred `\r` + current `\n` formed a CRLF line terminator.
                    let line = String::from_utf8_lossy(&self.pending_line).into_owned();
                    self.pending_line.clear();
                    lines.push(line);
                    continue;
                }
                // Previous `\r` was NOT followed by `\n`: treat it as content now.
                if self.pending_line.len() >= self.max_line_bytes {
                    return Err(AdapterError::ParseError(format!(
                        "SSE line exceeded maximum limit of {} bytes",
                        self.max_line_bytes
                    )));
                }
                self.pending_line.push(b'\r');
            }

            if b == b'\r' {
                self.pending_cr = true;
            } else if b == b'\n' {
                let line = String::from_utf8_lossy(&self.pending_line).into_owned();
                self.pending_line.clear();
                lines.push(line);
            } else {
                if self.pending_line.len() >= self.max_line_bytes {
                    return Err(AdapterError::ParseError(format!(
                        "SSE line exceeded maximum limit of {} bytes",
                        self.max_line_bytes
                    )));
                }
                self.pending_line.push(b);
            }
        }
        Ok(lines)
    }

    /// Flushes any trailing line that lacked a final `\n` at EOF.
    pub fn finish(&mut self) -> Option<String> {
        self.pending_cr = false;
        if self.pending_line.is_empty() {
            return None;
        }
        let line = String::from_utf8_lossy(&self.pending_line).into_owned();
        self.pending_line.clear();
        Some(line)
    }
}

async fn read_bounded_response_bytes(
    response: reqwest::Response,
    max_bytes: usize,
    truncate_on_limit: bool,
    cancel: &CancellationToken,
    deadline: tokio::time::Instant,
    timeout: std::time::Duration,
) -> Result<Vec<u8>, AdapterError> {
    let mut stream = response.bytes_stream();
    let mut out = Vec::new();
    loop {
        let chunk = tokio::select! {
            biased;
            () = cancel.cancelled() => {
                return Err(AdapterError::Cancelled("cancelled while reading HTTP response body".to_owned()));
            }
            () = tokio::time::sleep_until(deadline) => {
                return Err(AdapterError::TimedOut(timeout));
            }
            item = stream.next() => item,
        };
        match chunk {
            Some(Ok(bytes)) => {
                let remaining = max_bytes.saturating_sub(out.len());
                if bytes.len() > remaining {
                    if truncate_on_limit {
                        out.extend_from_slice(&bytes[..remaining]);
                        break;
                    }
                    return Err(AdapterError::ParseError(format!(
                        "HTTP response body exceeded maximum limit of {max_bytes} bytes"
                    )));
                }
                out.extend_from_slice(&bytes);
            }
            Some(Err(err)) => {
                return Err(AdapterError::BackendFailure(format!(
                    "HTTP body read failed: {err}"
                )));
            }
            None => break,
        }
    }
    Ok(out)
}

/// Chunk emitted by [`ThinkTagSplitter`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ThinkChunk {
    /// Visible assistant output text.
    Output(String),
    /// Separated `<think>...</think>` reasoning trace.
    Reasoning(String),
}

/// Chunk-boundary-safe incremental splitter for `<think>...</think>` tags emitted by
/// DeepSeek-R1 / Qwen3 models inside `delta.content`.
#[derive(Debug, Default)]
pub struct ThinkTagSplitter {
    in_think: bool,
    pending: String,
}

const OPEN_THINK_TAG: &str = "<think>";
const CLOSE_THINK_TAG: &str = "</think>";

impl ThinkTagSplitter {
    /// Pushes an incoming content delta and returns all ready output/reasoning chunks.
    pub fn push(&mut self, input: &str) -> Vec<ThinkChunk> {
        if input.is_empty() {
            return Vec::new();
        }
        self.pending.push_str(input);
        let mut out = Vec::new();

        loop {
            let tag = if self.in_think {
                CLOSE_THINK_TAG
            } else {
                OPEN_THINK_TAG
            };

            if let Some(pos) = self.pending.find(tag) {
                if pos > 0 {
                    let text = self.pending[..pos].to_owned();
                    out.push(if self.in_think {
                        ThinkChunk::Reasoning(text)
                    } else {
                        ThinkChunk::Output(text)
                    });
                }
                self.pending.drain(..pos + tag.len());
                self.in_think = !self.in_think;
                continue;
            }

            let hold = longest_tag_prefix_suffix(&self.pending, tag);
            let emit_len = self.pending.len().saturating_sub(hold);
            if emit_len > 0 {
                let text = self.pending[..emit_len].to_owned();
                self.pending.drain(..emit_len);
                out.push(if self.in_think {
                    ThinkChunk::Reasoning(text)
                } else {
                    ThinkChunk::Output(text)
                });
            }
            break;
        }

        out
    }

    /// Flushes any trailing buffered characters when the stream finishes.
    pub fn finish(&mut self) -> Option<ThinkChunk> {
        if self.pending.is_empty() {
            return None;
        }
        let text = std::mem::take(&mut self.pending);
        Some(if self.in_think {
            ThinkChunk::Reasoning(text)
        } else {
            ThinkChunk::Output(text)
        })
    }
}

/// Returns the byte length of the longest suffix of `haystack` that is a proper prefix of `tag`.
/// Because `tag` is pure ASCII, any matching byte offset is guaranteed to lie on a UTF-8 boundary.
fn longest_tag_prefix_suffix(haystack: &str, tag: &str) -> usize {
    let h_bytes = haystack.as_bytes();
    let t_bytes = tag.as_bytes();
    let max_len = h_bytes.len().min(t_bytes.len().saturating_sub(1));
    for len in (1..=max_len).rev() {
        if h_bytes[h_bytes.len() - len..] == t_bytes[..len] {
            return len;
        }
    }
    0
}

#[derive(Debug)]
struct OpenAiStreamAccumulator {
    max_final_text_bytes: usize,
    max_reasoning_bytes: usize,
    final_text: String,
    reasoning_text: String,
    usage: Option<TokenUsage>,
    splitter: ThinkTagSplitter,
    saw_done: bool,
    sanitize_errors: bool,
}

impl OpenAiStreamAccumulator {
    fn new(max_final_text_bytes: usize, max_reasoning_bytes: usize) -> Self {
        Self {
            max_final_text_bytes: max_final_text_bytes.max(1),
            max_reasoning_bytes: max_reasoning_bytes.max(1),
            final_text: String::new(),
            reasoning_text: String::new(),
            usage: None,
            splitter: ThinkTagSplitter::default(),
            saw_done: false,
            sanitize_errors: false,
        }
    }

    async fn handle_sse_line(
        &mut self,
        line: &str,
        events: &mpsc::Sender<AdapterEvent>,
    ) -> Result<(), AdapterError> {
        if let Some(data) = line.strip_prefix("data:") {
            self.handle_sse_data(data, events).await?;
        }
        Ok(())
    }

    async fn handle_sse_data(
        &mut self,
        data: &str,
        events: &mpsc::Sender<AdapterEvent>,
    ) -> Result<(), AdapterError> {
        let trimmed = data.trim();
        if trimmed.is_empty() {
            return Ok(());
        }
        if trimmed == "[DONE]" {
            self.saw_done = true;
            return Ok(());
        }
        let val: Value = serde_json::from_str(trimmed).map_err(|err| {
            AdapterError::ParseError(format!("invalid JSON in OpenAI SSE chunk: {err}"))
        })?;

        if let Some(err_obj) = val.get("error") {
            if self.sanitize_errors {
                return Err(AdapterError::BackendFailure(
                    "The model server reported a streaming error.".to_owned(),
                ));
            }
            let msg = err_obj
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("OpenAI-compatible backend returned stream error");
            return Err(AdapterError::BackendFailure(msg.to_owned()));
        }

        if let Some(u) = val.get("usage").and_then(parse_openai_usage) {
            self.usage = Some(u);
        }

        if let Some(choices) = val.get("choices").and_then(Value::as_array) {
            if let Some(choice0) = choices.first() {
                if let Some(delta) = choice0.get("delta") {
                    if let Some(reasoning) = delta
                        .get("reasoning_content")
                        .or_else(|| delta.get("reasoning"))
                        .and_then(Value::as_str)
                    {
                        if !reasoning.is_empty() {
                            append_bounded(
                                &mut self.reasoning_text,
                                reasoning,
                                self.max_reasoning_bytes,
                                "reasoning_text",
                            )?;
                            emit_event(events, AdapterEvent::ReasoningDelta(reasoning.to_owned()))
                                .await;
                        }
                    }

                    if let Some(content) = delta.get("content").and_then(Value::as_str) {
                        self.push_content_chunk(content, events).await?;
                    }
                }
            }
        }
        Ok(())
    }

    async fn push_content_chunk(
        &mut self,
        content: &str,
        events: &mpsc::Sender<AdapterEvent>,
    ) -> Result<(), AdapterError> {
        for piece in self.splitter.push(content) {
            match piece {
                ThinkChunk::Output(t) => {
                    append_bounded(
                        &mut self.final_text,
                        &t,
                        self.max_final_text_bytes,
                        "final_text",
                    )?;
                    emit_event(events, AdapterEvent::OutputDelta(t)).await;
                }
                ThinkChunk::Reasoning(r) => {
                    append_bounded(
                        &mut self.reasoning_text,
                        &r,
                        self.max_reasoning_bytes,
                        "reasoning_text",
                    )?;
                    emit_event(events, AdapterEvent::ReasoningDelta(r)).await;
                }
            }
        }
        Ok(())
    }

    async fn finish(&mut self, events: &mpsc::Sender<AdapterEvent>) -> Result<(), AdapterError> {
        if let Some(piece) = self.splitter.finish() {
            match piece {
                ThinkChunk::Output(t) => {
                    append_bounded(
                        &mut self.final_text,
                        &t,
                        self.max_final_text_bytes,
                        "final_text",
                    )?;
                    emit_event(events, AdapterEvent::OutputDelta(t)).await;
                }
                ThinkChunk::Reasoning(r) => {
                    append_bounded(
                        &mut self.reasoning_text,
                        &r,
                        self.max_reasoning_bytes,
                        "reasoning_text",
                    )?;
                    emit_event(events, AdapterEvent::ReasoningDelta(r)).await;
                }
            }
        }
        Ok(())
    }
}

fn parse_openai_usage(val: &Value) -> Option<TokenUsage> {
    let obj = val.as_object()?;
    let input_tokens = obj
        .get("prompt_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let output_tokens = obj
        .get("completion_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cached = obj
        .get("prompt_tokens_details")
        .and_then(|d| d.get("cached_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    if input_tokens == 0 && output_tokens == 0 && cached == 0 {
        return None;
    }
    Some(TokenUsage {
        input_tokens,
        output_tokens,
        cache_creation_input_tokens: 0,
        cache_read_input_tokens: cached,
    })
}

fn build_system_message(
    system_skills_block: Option<&str>,
    execution_mode: ExecutionMode,
) -> Option<String> {
    let mut parts = Vec::new();
    if let Some(skills) = system_skills_block.map(str::trim).filter(|s| !s.is_empty()) {
        parts.push(format!("### Assigned Skills (SHA-256 Verified)\n{skills}"));
    }
    if execution_mode == ExecutionMode::ReadOnlyPlan {
        parts.push(
            "Execution mode: READ_ONLY_PLAN. Produce planning output only; no workspace or shell mutations are permitted."
                .to_owned(),
        );
    }
    (!parts.is_empty()).then(|| parts.join("\n\n"))
}

#[async_trait]
impl AgentAdapter for OpenAiCompatibleAdapter {
    fn kind(&self) -> AdapterKind {
        AdapterKind::OpenAiCompatible
    }

    fn model_id(&self) -> &str {
        &self.model_id
    }

    fn supports_enforced_readonly_plan(&self) -> bool {
        // Pure text HTTP completion API with zero shell/file tool execution capability.
        true
    }

    fn persists_sessions_durably(&self) -> bool {
        self.session_store_dir.is_some()
    }

    async fn invoke(
        &self,
        req: AdapterInvokeRequest,
        cancel: CancellationToken,
        events: mpsc::Sender<AdapterEvent>,
    ) -> Result<AdapterInvokeResult, AdapterError> {
        self.invoke_chat(req, cancel, events, None).await
    }

    async fn commit_run_session(&self, run_id: &str) -> Result<(), AdapterError> {
        self.commit_staged_turn(run_id).await.map_err(|error| {
            if self.managed {
                AdapterError::BackendFailure("Could not save the model session.".into())
            } else {
                error
            }
        })
    }

    async fn discard_run_session(&self, run_id: &str) {
        self.discard_staged_turn(run_id);
    }
}

impl OpenAiCompatibleAdapter {
    async fn invoke_chat(
        &self,
        req: AdapterInvokeRequest,
        cancel: CancellationToken,
        events: mpsc::Sender<AdapterEvent>,
        output_limit: Option<u64>,
    ) -> Result<AdapterInvokeResult, AdapterError> {
        let result = self
            .invoke_chat_inner(req, cancel, events, output_limit)
            .await;
        if !self.managed {
            return result;
        }
        result.map_err(|err| match err {
            AdapterError::Cancelled(_) | AdapterError::TimedOut(_) => err,
            AdapterError::BackendFailure(ref text) if is_public_model_error(text) => err,
            AdapterError::ParseError(_) => {
                AdapterError::ParseError("The model server returned an invalid response.".into())
            }
            _ => AdapterError::BackendFailure("The model request could not be completed.".into()),
        })
    }

    async fn invoke_chat_inner(
        &self,
        req: AdapterInvokeRequest,
        cancel: CancellationToken,
        events: mpsc::Sender<AdapterEvent>,
        output_limit: Option<u64>,
    ) -> Result<AdapterInvokeResult, AdapterError> {
        if cancel.is_cancelled() {
            return Err(AdapterError::Cancelled(
                "cancelled prior to OpenAI-compatible HTTP request".to_owned(),
            ));
        }

        // Connection probes never touch the file system or session history.
        if output_limit.is_none() {
            validate_and_canonicalize_worktree(&req.worktree_path).map_err(|err| {
                AdapterError::BackendFailure(format!("invalid adapter worktree: {}", err.message))
            })?;
        }

        let session_handle = req
            .session_handle
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("oai_{}", new_uuid_v7()));

        let history = if output_limit.is_some() {
            Vec::new()
        } else {
            self.load_session_history(&session_handle).await?
        };

        let mut messages = Vec::with_capacity(history.len() + 2);
        if let Some(system_msg) =
            build_system_message(req.system_skills_block.as_deref(), req.execution_mode)
        {
            messages.push(ChatMessage {
                role: "system".to_owned(),
                content: system_msg,
            });
        }
        messages.extend(history);
        messages.push(ChatMessage {
            role: "user".to_owned(),
            content: req.prompt.clone(),
        });

        let prompt_bytes: usize = messages.iter().map(|m| m.content.len()).sum();

        let mut payload = json!({
            "model": self.model_id,
            "messages": messages,
            "stream": true,
            "stream_options": { "include_usage": true },
        });
        if let Some(limit) = output_limit {
            payload["max_tokens"] = json!(limit);
        }

        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        if let Some(key) = self.api_key.as_ref() {
            let header_val =
                HeaderValue::from_str(&format!("Bearer {}", key.expose())).map_err(|_| {
                    AdapterError::BackendFailure(
                        "invalid characters in OpenAI-compatible API key header".to_owned(),
                    )
                })?;
            headers.insert(AUTHORIZATION, header_val);
        }

        let deadline = tokio::time::Instant::now() + req.timeout;
        let send_fut = self
            .client
            .post(&self.endpoint_url)
            .headers(headers)
            .json(&payload)
            .send();

        let response = tokio::select! {
            biased;
            () = cancel.cancelled() => {
                return Err(AdapterError::Cancelled("cancelled while sending HTTP request".to_owned()));
            }
            () = tokio::time::sleep_until(deadline) => {
                return Err(AdapterError::TimedOut(req.timeout));
            }
            res = send_fut => {
                res.map_err(|err| AdapterError::BackendFailure(if self.managed {
                    managed_transport_error(err).message
                } else {
                    format!("HTTP request failed: {err}")
                }))?
            }
        };

        let status = response.status();
        let content_type = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();

        if !status.is_success() {
            if self.managed {
                return Err(AdapterError::BackendFailure(
                    managed_status_error(status).message,
                ));
            }
            let err_bytes = read_bounded_response_bytes(
                response,
                MAX_HTTP_ERROR_BODY_BYTES,
                true,
                &cancel,
                deadline,
                req.timeout,
            )
            .await?;
            let body_text = String::from_utf8_lossy(&err_bytes);
            let snippet: String = body_text.chars().take(512).collect();
            return Err(AdapterError::BackendFailure(format!(
                "OpenAI-compatible endpoint returned HTTP {status}: {snippet}"
            )));
        }

        let mut acc =
            OpenAiStreamAccumulator::new(self.max_final_text_bytes, self.max_reasoning_bytes);
        acc.sanitize_errors = self.managed;
        let redact = self.managed.then_some(self.api_key.as_ref()).flatten();
        // A server can echo its credential across arbitrary stream chunk boundaries.
        let events = if redact.is_some() {
            let (discard, receiver) = mpsc::channel(1);
            drop(receiver);
            discard
        } else {
            events
        };

        if content_type.contains("text/event-stream") {
            let mut stream = response.bytes_stream();
            let mut line_parser =
                SseLineParser::new(self.max_sse_line_bytes, self.max_sse_total_bytes);

            loop {
                let next_chunk = tokio::select! {
                    biased;
                    () = cancel.cancelled() => {
                        return Err(AdapterError::Cancelled("cancelled while streaming SSE response".to_owned()));
                    }
                    () = tokio::time::sleep_until(deadline) => {
                        return Err(AdapterError::TimedOut(req.timeout));
                    }
                    item = stream.next() => item,
                };

                match next_chunk {
                    Some(Ok(bytes)) => {
                        for line in line_parser.push_bytes(&bytes)? {
                            acc.handle_sse_line(&line, &events).await?;
                            if acc.saw_done {
                                break;
                            }
                        }
                        if acc.saw_done {
                            break;
                        }
                    }
                    Some(Err(err)) => {
                        return Err(AdapterError::BackendFailure(format!(
                            "SSE stream read error: {err}"
                        )));
                    }
                    None => {
                        if let Some(trailing) = line_parser.finish() {
                            acc.handle_sse_line(&trailing, &events).await?;
                        }
                        break;
                    }
                }
            }

            // CRITICAL (`REQ-052 R6`): Incomplete SSE stream reaching EOF without `[DONE]` MUST
            // fail rather than committing truncated/empty output.
            if !acc.saw_done {
                return Err(AdapterError::BackendFailure(
                    "incomplete OpenAI SSE stream: reached EOF before [DONE] marker".to_owned(),
                ));
            }
            acc.finish(&events).await?;
        } else {
            // Non-streaming JSON fallback (`application/json`), with unified SSE fallback if a
            // proxy stripped `Content-Type: text/event-stream`.
            let fallback_limit = MAX_NON_STREAMING_BODY_BYTES.min(self.max_sse_total_bytes);
            let body_bytes = read_bounded_response_bytes(
                response,
                fallback_limit,
                false,
                &cancel,
                deadline,
                req.timeout,
            )
            .await?;
            let is_sse_body = body_bytes
                .iter()
                .position(|b| !b.is_ascii_whitespace())
                .is_some_and(|idx| body_bytes[idx..].starts_with(b"data:"));

            if is_sse_body {
                // Apply the EXACT SAME line length, total byte, and `[DONE]` rules (`REQ-052 R6/R8`).
                let mut line_parser =
                    SseLineParser::new(self.max_sse_line_bytes, self.max_sse_total_bytes);
                for line in line_parser.push_bytes(&body_bytes)? {
                    acc.handle_sse_line(&line, &events).await?;
                    if acc.saw_done {
                        break;
                    }
                }
                if !acc.saw_done {
                    if let Some(trailing) = line_parser.finish() {
                        acc.handle_sse_line(&trailing, &events).await?;
                    }
                }
                if !acc.saw_done {
                    return Err(AdapterError::BackendFailure(
                        "incomplete OpenAI SSE fallback body: missing [DONE] marker".to_owned(),
                    ));
                }
                acc.finish(&events).await?;
            } else {
                let val: Value = serde_json::from_slice(&body_bytes).map_err(|err| {
                    AdapterError::ParseError(format!(
                        "invalid JSON chat completion response: {err}"
                    ))
                })?;
                if self.managed && val.get("error").is_some_and(|e| !e.is_null()) {
                    return Err(AdapterError::BackendFailure(
                        "The model server reported an error.".into(),
                    ));
                }
                if let Some(u) = val.get("usage").and_then(parse_openai_usage) {
                    acc.usage = Some(u);
                }
                let message = val
                    .get("choices")
                    .and_then(Value::as_array)
                    .and_then(|arr| arr.first())
                    .and_then(|c| c.get("message"))
                    .ok_or_else(|| {
                        AdapterError::ParseError(
                            "chat completion JSON missing choices[0].message".to_owned(),
                        )
                    })?;

                if let Some(reasoning) = message
                    .get("reasoning_content")
                    .or_else(|| message.get("reasoning"))
                    .and_then(Value::as_str)
                {
                    if !reasoning.is_empty() {
                        append_bounded(
                            &mut acc.reasoning_text,
                            reasoning,
                            self.max_reasoning_bytes,
                            "reasoning_text",
                        )?;
                        emit_event(&events, AdapterEvent::ReasoningDelta(reasoning.to_owned()))
                            .await;
                    }
                }
                if let Some(content) = message.get("content").and_then(Value::as_str) {
                    acc.push_content_chunk(content, &events).await?;
                    acc.finish(&events).await?;
                }
            }
        }

        let sanitize = |text: String| match redact {
            Some(key) => text.replace(key.expose(), "[REDACTED]"),
            None => text,
        };
        let final_text = sanitize(acc.final_text);
        let reasoning_text = (!acc.reasoning_text.is_empty()).then(|| sanitize(acc.reasoning_text));
        let context_metric = acc
            .usage
            .and_then(|u| exact_context_metric(u.input_tokens, self.context_window_tokens))
            .unwrap_or_else(|| {
                self.estimator
                    .record_turn(req.generation, prompt_bytes, final_text.len())
            });

        // Stage turn under `run_id` WITHOUT making it visible yet; `commit_run_session` persists
        // disk-first then memory-second ONLY after durable `Succeeded` confirmation (`REQ-052 R5`).
        if output_limit.is_none() {
            self.stage_session_turn(&req.run_id, &session_handle, &req.prompt, &final_text)?;
        }

        Ok(AdapterInvokeResult {
            final_text,
            reasoning_text,
            session_handle: Some(session_handle),
            usage: acc.usage,
            context_metric,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{SseLineParser, ThinkChunk, ThinkTagSplitter, build_chat_completions_url};

    #[test]
    fn url_normalization_handles_v1_and_trailing_slashes() {
        assert_eq!(
            build_chat_completions_url("http://127.0.0.1:11434").expect("url"),
            "http://127.0.0.1:11434/v1/chat/completions"
        );
        assert_eq!(
            build_chat_completions_url("http://127.0.0.1:11434/v1/").expect("url"),
            "http://127.0.0.1:11434/v1/chat/completions"
        );
        assert_eq!(
            build_chat_completions_url("https://llm.lan/api/v1/chat/completions").expect("url"),
            "https://llm.lan/api/v1/chat/completions"
        );
        assert!(build_chat_completions_url("ftp://llm.lan").is_err());
        assert!(build_chat_completions_url("http://user:pass@127.0.0.1:11434").is_err());
    }

    #[test]
    fn think_tag_splitter_handles_arbitrary_chunk_boundaries() {
        let mut splitter = ThinkTagSplitter::default();
        let mut outputs = String::new();
        let mut reasonings = String::new();

        let full = "Pre <thi";
        let full2 = "nk>step 1\nstep 2</thi";
        let full3 = "nk>Final answer.";

        for chunk in [full, full2, full3] {
            for piece in splitter.push(chunk) {
                match piece {
                    ThinkChunk::Output(t) => outputs.push_str(&t),
                    ThinkChunk::Reasoning(r) => reasonings.push_str(&r),
                }
            }
        }
        if let Some(piece) = splitter.finish() {
            match piece {
                ThinkChunk::Output(t) => outputs.push_str(&t),
                ThinkChunk::Reasoning(r) => reasonings.push_str(&r),
            }
        }

        assert_eq!(outputs, "Pre Final answer.");
        assert_eq!(reasonings, "step 1\nstep 2");
    }

    #[test]
    fn sse_line_parser_limit_is_independent_of_http_chunk_boundaries() {
        // Each line is 10 bytes (`data: 1234`), max_line_bytes = 10, max_total_bytes = 64.
        // Deliver all 3 lines inside ONE 33-byte chunk (larger than max_line_bytes=10!):
        // MUST SUCCEED because each individual line is <= 10 bytes (`REQ-052 R8`).
        let payload = b"data: 1234\ndata: 5678\ndata: 9012\n";
        let mut single_chunk = SseLineParser::new(10, 64);
        let lines_single = single_chunk
            .push_bytes(payload)
            .expect("multiple short lines in one large chunk must succeed");
        assert_eq!(lines_single, vec!["data: 1234", "data: 5678", "data: 9012"]);

        // Deliver the exact same payload 3 bytes at a time -> identical output!
        let mut split_chunks = SseLineParser::new(10, 64);
        let mut lines_split = Vec::new();
        for piece in payload.chunks(3) {
            lines_split.extend(split_chunks.push_bytes(piece).expect("split chunk ok"));
        }
        assert_eq!(lines_split, lines_single);

        // An 11-byte line MUST fail regardless of chunking.
        let mut over_line = SseLineParser::new(10, 64);
        assert!(over_line.push_bytes(b"data: 12345\n").is_err());

        // Cumulative total > 25 bytes MUST fail even when every line is <= 10 bytes (`REQ-052 R4`).
        let mut over_total = SseLineParser::new(10, 25);
        assert!(over_total.push_bytes(payload).is_err());

        // R7 regression: exact-limit (10-byte) CRLF line MUST succeed identically whether delivered
        // in one chunk OR split right between `\r` and `\n`!
        let crlf_payload = b"data: 1234\r\ndata: 5678\r\n";
        let mut crlf_one = SseLineParser::new(10, 64);
        let one = crlf_one
            .push_bytes(crlf_payload)
            .expect("single chunk CRLF at exact limit");
        assert_eq!(one, vec!["data: 1234", "data: 5678"]);

        let mut crlf_split = SseLineParser::new(10, 64);
        let mut split_out = Vec::new();
        // Split right after `\r` (index 11) so chunk 1 ends with `\r` and chunk 2 starts with `\n`.
        split_out.extend(
            crlf_split
                .push_bytes(&crlf_payload[..11])
                .expect("chunk ending in CR at exact limit must defer judgment"),
        );
        split_out.extend(
            crlf_split
                .push_bytes(&crlf_payload[11..23])
                .expect("second chunk ending in CR must defer judgment"),
        );
        split_out.extend(
            crlf_split
                .push_bytes(&crlf_payload[23..])
                .expect("final LF completes line"),
        );
        assert_eq!(split_out, one);
    }

    #[tokio::test]
    async fn session_store_enforces_private_directory_and_atomic_history_file_r4() {
        let base =
            std::env::temp_dir().join(format!("dnx-oai-r4-perm-{}", nexus_protocol::new_uuid_v7()));
        std::fs::create_dir_all(&base).expect("create base");

        // Regular file path MUST be rejected as session_store_dir.
        let file_not_dir = base.join("not-a-dir");
        std::fs::write(&file_not_dir, b"x").expect("write file");
        assert!(super::ensure_private_session_store_dir(&file_not_dir).is_err());

        // Real directory succeeds and writes session history atomically.
        let store_dir = base.join("sessions");
        super::ensure_private_session_store_dir(&store_dir).expect("init private dir");
        let msgs = vec![super::ChatMessage {
            role: "user".to_owned(),
            content: "secret bootstrap decision".to_owned(),
        }];
        super::persist_history_atomic(&store_dir, "sess-r4-1", &msgs)
            .await
            .expect("persist history");
        let saved = store_dir.join("sess-r4-1.json");
        assert!(saved.is_file());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let dir_mode = std::fs::symlink_metadata(&store_dir)
                .expect("dir meta")
                .permissions()
                .mode()
                & 0o777;
            let file_mode = std::fs::symlink_metadata(&saved)
                .expect("file meta")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(dir_mode, 0o700, "session dir must be 0700 on Unix");
            assert_eq!(
                file_mode, 0o600,
                "session history file must be 0600 on Unix"
            );
        }

        let _ = std::fs::remove_dir_all(&base);
    }
}
