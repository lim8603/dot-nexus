//! OpenAI-Compatible HTTP SSE adapter (`ADR-003`, `interface_contract.md` §5, `B1`).
//!
//! Enables first-class air-gapped integration with Ollama, vLLM, llama-server, and LM Studio
//! via `POST <base_url>/v1/chat/completions` with:
//! - SSE streaming (`stream: true`, `stream_options.include_usage: true`) and non-streaming JSON fallback,
//! - Incremental `DeepSeek-R1` / `Qwen3` reasoning separation (`reasoning_content` / `reasoning`
//!   fields AND chunk-boundary-safe `<think>...</think>` tag splitting),
//! - Exact context percentage (`usage.prompt_tokens / context_window_tokens`) with estimated fallback,
//! - Local multi-turn session history keyed by `session_handle` (in-memory + optional atomic JSON file),
//! - Enforced `ExecutionMode::ReadOnlyPlan` support (no tool/shell execution capability exposed).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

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
use crate::adapters::{EstimatedContextTracker, emit_event, exact_context_metric};
use crate::daemon::validate_worktree_path;

/// Default model identifier when none is explicitly configured.
pub const DEFAULT_OPENAI_COMPAT_MODEL_ID: &str = "local-openai-default";

/// Default context window size assumed when not explicitly configured (`32,768` tokens).
pub const DEFAULT_OPENAI_CONTEXT_WINDOW_TOKENS: u64 = 32_768;

/// Maximum retained historical chat messages per session (100 user/assistant pairs).
const MAX_HISTORY_MESSAGES: usize = 200;

/// Maximum SSE line buffer size before aborting with `ParseError` (`2 MiB`).
const MAX_SSE_LINE_BYTES: usize = 2 * 1024 * 1024;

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
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ChatMessage {
    role: String,
    content: String,
}

/// Concrete [`AgentAdapter`] for local/LAN OpenAI-compatible HTTP LLM servers.
#[derive(Debug)]
pub struct OpenAiCompatibleAdapter {
    endpoint_url: String,
    model_id: String,
    api_key: Option<SecretToken>,
    context_window_tokens: u64,
    client: reqwest::Client,
    session_store_dir: Option<PathBuf>,
    sessions: Arc<Mutex<HashMap<String, Vec<ChatMessage>>>>,
    estimator: Arc<EstimatedContextTracker>,
}

impl OpenAiCompatibleAdapter {
    /// Validates configuration and constructs an [`OpenAiCompatibleAdapter`].
    pub fn try_new(config: OpenAiCompatibleConfig) -> Result<Self, DomainError> {
        let endpoint_url = build_chat_completions_url(&config.base_url)?;
        let model_id = config.model_id.trim().to_owned();
        if model_id.is_empty() {
            return Err(DomainError::validation(
                "OpenAiCompatibleAdapter requires a non-empty model_id.",
            ));
        }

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

        if let Some(dir) = config.session_store_dir.as_deref() {
            std::fs::create_dir_all(dir).map_err(|err| {
                DomainError::validation(format!(
                    "failed to initialize session_store_dir '{}': {err}",
                    dir.display()
                ))
            })?;
        }

        Ok(Self {
            endpoint_url,
            model_id,
            api_key: config.api_key,
            context_window_tokens: config.context_window_tokens,
            client,
            session_store_dir: config.session_store_dir,
            sessions: Arc::new(Mutex::new(HashMap::new())),
            estimator: Arc::new(EstimatedContextTracker::new_default()),
        })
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

    async fn save_session_turn(
        &self,
        session_handle: &str,
        user_prompt: &str,
        assistant_reply: &str,
    ) -> Result<(), AdapterError> {
        validate_session_handle_slug(session_handle)?;
        let updated = {
            let mut guard = self.sessions.lock().map_err(|_| {
                AdapterError::BackendFailure("session history lock poisoned".to_owned())
            })?;
            let entry = guard.entry(session_handle.to_owned()).or_default();
            entry.push(ChatMessage {
                role: "user".to_owned(),
                content: user_prompt.to_owned(),
            });
            entry.push(ChatMessage {
                role: "assistant".to_owned(),
                content: assistant_reply.to_owned(),
            });
            if entry.len() > MAX_HISTORY_MESSAGES {
                let drain_count = entry.len() - MAX_HISTORY_MESSAGES;
                entry.drain(..drain_count);
            }
            entry.clone()
        };

        if let Some(dir) = self.session_store_dir.as_deref() {
            persist_history_atomic(dir, session_handle, &updated).await?;
        }
        Ok(())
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

async fn persist_history_atomic(
    dir: &Path,
    session_handle: &str,
    messages: &[ChatMessage],
) -> Result<(), AdapterError> {
    let serialized = serde_json::to_vec_pretty(messages).map_err(|err| {
        AdapterError::BackendFailure(format!("failed to serialize session history: {err}"))
    })?;
    let target = dir.join(format!("{session_handle}.json"));
    let tmp = dir.join(format!("{session_handle}.{}.tmp", new_uuid_v7()));
    tokio::fs::write(&tmp, serialized).await.map_err(|err| {
        AdapterError::BackendFailure(format!("failed to write temp session history: {err}"))
    })?;
    if let Err(err) = tokio::fs::rename(&tmp, &target).await {
        let _ = tokio::fs::remove_file(&tmp).await;
        return Err(AdapterError::BackendFailure(format!(
            "failed to commit session history '{}': {err}",
            target.display()
        )));
    }
    Ok(())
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

#[derive(Debug, Default)]
struct OpenAiStreamAccumulator {
    final_text: String,
    reasoning_text: String,
    usage: Option<TokenUsage>,
    splitter: ThinkTagSplitter,
    saw_done: bool,
}

impl OpenAiStreamAccumulator {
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
                    // Explicit reasoning field (`reasoning_content` or `reasoning`).
                    if let Some(reasoning) = delta
                        .get("reasoning_content")
                        .or_else(|| delta.get("reasoning"))
                        .and_then(Value::as_str)
                    {
                        if !reasoning.is_empty() {
                            self.reasoning_text.push_str(reasoning);
                            emit_event(events, AdapterEvent::ReasoningDelta(reasoning.to_owned()))
                                .await;
                        }
                    }

                    // Content field may also contain inline `<think>...</think>` tags.
                    if let Some(content) = delta.get("content").and_then(Value::as_str) {
                        self.push_content_chunk(content, events).await;
                    }
                }
            }
        }
        Ok(())
    }

    async fn push_content_chunk(&mut self, content: &str, events: &mpsc::Sender<AdapterEvent>) {
        for piece in self.splitter.push(content) {
            match piece {
                ThinkChunk::Output(t) => {
                    self.final_text.push_str(&t);
                    emit_event(events, AdapterEvent::OutputDelta(t)).await;
                }
                ThinkChunk::Reasoning(r) => {
                    self.reasoning_text.push_str(&r);
                    emit_event(events, AdapterEvent::ReasoningDelta(r)).await;
                }
            }
        }
    }

    async fn finish(&mut self, events: &mpsc::Sender<AdapterEvent>) {
        if let Some(piece) = self.splitter.finish() {
            match piece {
                ThinkChunk::Output(t) => {
                    self.final_text.push_str(&t);
                    emit_event(events, AdapterEvent::OutputDelta(t)).await;
                }
                ThinkChunk::Reasoning(r) => {
                    self.reasoning_text.push_str(&r);
                    emit_event(events, AdapterEvent::ReasoningDelta(r)).await;
                }
            }
        }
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

    async fn invoke(
        &self,
        req: AdapterInvokeRequest,
        cancel: CancellationToken,
        events: mpsc::Sender<AdapterEvent>,
    ) -> Result<AdapterInvokeResult, AdapterError> {
        if cancel.is_cancelled() {
            return Err(AdapterError::Cancelled(
                "cancelled prior to OpenAI-compatible HTTP request".to_owned(),
            ));
        }

        validate_worktree_path(&req.worktree_path).map_err(|err| {
            AdapterError::BackendFailure(format!("invalid adapter worktree: {}", err.message))
        })?;

        let session_handle = req
            .session_handle
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("oai_{}", new_uuid_v7()));

        let history = self.load_session_history(&session_handle).await?;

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

        let payload = json!({
            "model": self.model_id,
            "messages": messages,
            "stream": true,
            "stream_options": { "include_usage": true },
        });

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
                res.map_err(|err| AdapterError::BackendFailure(format!("HTTP request failed: {err}")))?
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

        let mut acc = OpenAiStreamAccumulator::default();

        if content_type.contains("text/event-stream") {
            let mut stream = response.bytes_stream();
            let mut raw_buf: Vec<u8> = Vec::with_capacity(4096);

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
                        if raw_buf.len().saturating_add(bytes.len()) > MAX_SSE_LINE_BYTES {
                            return Err(AdapterError::ParseError(format!(
                                "SSE line buffer exceeded {MAX_SSE_LINE_BYTES} bytes"
                            )));
                        }
                        raw_buf.extend_from_slice(&bytes);

                        while let Some(nl_pos) = raw_buf.iter().position(|&b| b == b'\n') {
                            let mut line_bytes: Vec<u8> = raw_buf.drain(..=nl_pos).collect();
                            while matches!(line_bytes.last(), Some(b'\n' | b'\r')) {
                                line_bytes.pop();
                            }
                            let line = String::from_utf8_lossy(&line_bytes);
                            if let Some(data) = line.strip_prefix("data:") {
                                acc.handle_sse_data(data, &events).await?;
                                if acc.saw_done {
                                    break;
                                }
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
                        if !raw_buf.is_empty() {
                            let line = String::from_utf8_lossy(&raw_buf);
                            if let Some(data) = line.strip_prefix("data:") {
                                acc.handle_sse_data(data, &events).await?;
                            }
                        }
                        break;
                    }
                }
            }
            acc.finish(&events).await;
        } else {
            // Non-streaming JSON fallback (`application/json`), with lenient SSE fallback if a
            // proxy stripped `Content-Type: text/event-stream`.
            let body_bytes = read_bounded_response_bytes(
                response,
                MAX_NON_STREAMING_BODY_BYTES,
                false,
                &cancel,
                deadline,
                req.timeout,
            )
            .await?;
            let body_text = String::from_utf8_lossy(&body_bytes);
            if body_text.trim_start().starts_with("data:") {
                for line in body_text.lines() {
                    if let Some(data) = line.strip_prefix("data:") {
                        acc.handle_sse_data(data, &events).await?;
                        if acc.saw_done {
                            break;
                        }
                    }
                }
                acc.finish(&events).await;
            } else {
                let val: Value = serde_json::from_slice(&body_bytes).map_err(|err| {
                    AdapterError::ParseError(format!(
                        "invalid JSON chat completion response: {err}"
                    ))
                })?;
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
                        acc.reasoning_text.push_str(reasoning);
                        emit_event(&events, AdapterEvent::ReasoningDelta(reasoning.to_owned()))
                            .await;
                    }
                }
                if let Some(content) = message.get("content").and_then(Value::as_str) {
                    acc.push_content_chunk(content, &events).await;
                    acc.finish(&events).await;
                }
            }
        }

        let final_text = acc.final_text;
        let reasoning_text = (!acc.reasoning_text.is_empty()).then_some(acc.reasoning_text);
        let context_metric = acc
            .usage
            .and_then(|u| exact_context_metric(u.input_tokens, self.context_window_tokens))
            .unwrap_or_else(|| {
                self.estimator
                    .record_turn(req.generation, prompt_bytes, final_text.len())
            });

        // Commit turn to session history ONLY after the invocation succeeded cleanly.
        self.save_session_turn(&session_handle, &req.prompt, &final_text)
            .await?;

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
    use super::{ThinkChunk, ThinkTagSplitter, build_chat_completions_url};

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

        // Feed byte-by-byte / tiny slices across `<think>` and `</think>`.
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
}
