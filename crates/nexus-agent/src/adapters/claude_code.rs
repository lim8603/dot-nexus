//! Claude Code CLI adapter (`ADR-003`, `interface_contract.md` §5, `B1`, `REQ-052 R2/R4/R7`).
//!
//! Invokes `claude -p --output-format stream-json --verbose --include-partial-messages`
//! with prompt piped via stdin (immediately closed for EOF), `--permission-mode plan`
//! in `ExecutionMode::ReadOnlyPlan`, and `--resume <session_id>` for session continuity.
//!
//! Context percentage (`REQ-052 R7`):
//! - Uses `ContextMetric::Exact` ONLY when BOTH:
//!   1. Last-call token usage is proved by `usage.iterations[-1]` or the last `assistant.message.usage`
//!      (NEVER falling back to top-level cumulative `result.usage` or `modelUsage` totals), AND
//!   2. The matching model's `contextWindow` is unambiguously resolved (via `last_assistant_model`,
//!      explicit `--model`, a uniform/single `modelUsage` window, or `context_window_override`).
//! - Otherwise falls back cleanly to `ContextMetric::Estimated`.

use std::collections::HashSet;
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use nexus_protocol::{AdapterKind, DomainError, ExecutionMode, TokenUsage};
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::adapter::{
    AdapterError, AdapterEvent, AdapterInvokeRequest, AdapterInvokeResult, AgentAdapter,
};
use crate::adapters::{
    EstimatedContextTracker, MAX_ADAPTER_FINAL_TEXT_BYTES, MAX_ADAPTER_REASONING_BYTES,
    append_bounded, compose_cli_prompt, emit_event, exact_context_metric, non_zero_exit_error,
    validate_vendor_extra_args,
};
use crate::process::{DEFAULT_MAX_STDOUT_TOTAL_BYTES, ManagedProcessSpec, run_managed_process};

/// Default placeholder model identifier reported when no `--model` override is configured.
pub const DEFAULT_CLAUDE_MODEL_ID: &str = "claude-default";

/// Provider-specific environment variables safe to inherit for Claude Code CLI.
const CLAUDE_ALLOWED_ENV_KEYS: &[&str] = &[
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_BASE_URL",
    "ANTHROPIC_MODEL",
    "CLAUDE_CONFIG_DIR",
    "CLAUDE_CODE_USE_BEDROCK",
    "CLAUDE_CODE_USE_VERTEX",
    "CLAUDE_CODE_OAUTH_TOKEN",
    "CLAUDE_CODE_GIT_BASH_PATH",
];

/// CLI flags managed by [`ClaudeCodeAdapter`] that must not be overridden via `--adapter-arg`
/// (`REQ-052 R2`, `REQ-076 R3`).
const CLAUDE_FORBIDDEN_EXTRA_ARGS: &[&str] = &[
    "--permission-mode",
    "--dangerously-skip-permissions",
    "--allow-dangerously-skip-permissions",
    "--output-format",
    "--resume",
    "-r",
    "--continue",
    "-c",
    "--model",
    "--no-session-persistence",
];

/// Configuration for [`ClaudeCodeAdapter`].
#[derive(Debug, Clone)]
pub struct ClaudeCodeConfig {
    /// Executable name or path (default: `claude`).
    pub binary: PathBuf,
    /// Immutable model identifier reported to the hub.
    pub model_id: String,
    /// Whether to forward `--model <model_id>` to the CLI (false when using default alias).
    pub pass_model_flag: bool,
    /// Optional fallback context window size when `modelUsage.<model>.contextWindow` is absent.
    pub context_window_override: Option<u64>,
    /// Additional fixed CLI arguments appended after standard flags.
    pub extra_args: Vec<String>,
    /// Maximum accumulated `final_text` bytes per run (defaults to `256 KiB`).
    pub max_final_text_bytes: usize,
    /// Maximum accumulated `reasoning_text` bytes per run (defaults to `256 KiB`).
    pub max_reasoning_bytes: usize,
    /// Maximum cumulative stdout bytes per run (defaults to `8 MiB`).
    pub max_stdout_total_bytes: usize,
}

impl Default for ClaudeCodeConfig {
    fn default() -> Self {
        Self {
            binary: PathBuf::from("claude"),
            model_id: DEFAULT_CLAUDE_MODEL_ID.to_owned(),
            pass_model_flag: false,
            context_window_override: None,
            extra_args: Vec::new(),
            max_final_text_bytes: MAX_ADAPTER_FINAL_TEXT_BYTES,
            max_reasoning_bytes: MAX_ADAPTER_REASONING_BYTES,
            max_stdout_total_bytes: DEFAULT_MAX_STDOUT_TOTAL_BYTES,
        }
    }
}

/// Concrete [`AgentAdapter`] implementation for Anthropic's Claude Code CLI.
#[derive(Debug)]
pub struct ClaudeCodeAdapter {
    config: ClaudeCodeConfig,
    estimator: Arc<EstimatedContextTracker>,
}

impl ClaudeCodeAdapter {
    /// Validates `extra_args` against conflicting policy flags and constructs a
    /// [`ClaudeCodeAdapter`] (`REQ-052 R2`).
    pub fn try_new(config: ClaudeCodeConfig) -> Result<Self, DomainError> {
        validate_vendor_extra_args("claude", &config.extra_args, CLAUDE_FORBIDDEN_EXTRA_ARGS)?;
        Ok(Self {
            config,
            estimator: Arc::new(EstimatedContextTracker::new_default()),
        })
    }

    /// Creates a new [`ClaudeCodeAdapter`] assuming default/trusted configuration.
    #[must_use]
    pub fn new(config: ClaudeCodeConfig) -> Self {
        Self {
            config,
            estimator: Arc::new(EstimatedContextTracker::new_default()),
        }
    }

    /// Builds the CLI argument vector for a single invocation.
    #[must_use]
    pub fn build_args(&self, req: &AdapterInvokeRequest) -> Vec<OsString> {
        let mut args = vec![
            OsString::from("-p"),
            OsString::from("--output-format"),
            OsString::from("stream-json"),
            OsString::from("--verbose"),
            OsString::from("--include-partial-messages"),
        ];

        if req.execution_mode == ExecutionMode::ReadOnlyPlan {
            args.push(OsString::from("--permission-mode"));
            args.push(OsString::from("plan"));
        }

        if let Some(handle) = req
            .session_handle
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            args.push(OsString::from("--resume"));
            args.push(OsString::from(handle));
        }

        if self.config.pass_model_flag && !self.config.model_id.trim().is_empty() {
            args.push(OsString::from("--model"));
            args.push(OsString::from(&self.config.model_id));
        }

        for extra in &self.config.extra_args {
            args.push(OsString::from(extra));
        }

        args
    }
}

/// Atomic per-LLM-call metadata pairing (`REQ-053 R6`) so a newer call's `model` can never be
/// combined with an earlier call's `usage`.
#[derive(Debug, Clone, Default)]
struct ClaudeCallSnapshot {
    message_id: Option<String>,
    model: Option<String>,
    usage: Option<TokenUsage>,
}

#[derive(Debug)]
struct ClaudeStreamAccumulator {
    max_final_text_bytes: usize,
    max_reasoning_bytes: usize,
    session_id: Option<String>,
    streamed_text: String,
    streamed_reasoning: String,
    assistant_text: String,
    assistant_reasoning: String,
    result_text: Option<String>,
    result_is_error: bool,
    result_error_message: Option<String>,
    saw_stream_text_delta: bool,
    saw_stream_reasoning_delta: bool,
    last_call: Option<ClaudeCallSnapshot>,
    final_iteration_usage: Option<TokenUsage>,
    final_iteration_model: Option<String>,
    context_window: Option<u64>,
    parsed_json_events: usize,
}

impl Default for ClaudeStreamAccumulator {
    fn default() -> Self {
        Self {
            max_final_text_bytes: MAX_ADAPTER_FINAL_TEXT_BYTES,
            max_reasoning_bytes: MAX_ADAPTER_REASONING_BYTES,
            session_id: None,
            streamed_text: String::new(),
            streamed_reasoning: String::new(),
            assistant_text: String::new(),
            assistant_reasoning: String::new(),
            result_text: None,
            result_is_error: false,
            result_error_message: None,
            saw_stream_text_delta: false,
            saw_stream_reasoning_delta: false,
            last_call: None,
            final_iteration_usage: None,
            final_iteration_model: None,
            context_window: None,
            parsed_json_events: 0,
        }
    }
}

impl ClaudeStreamAccumulator {
    fn with_limits(max_final_text_bytes: usize, max_reasoning_bytes: usize) -> Self {
        Self {
            max_final_text_bytes: max_final_text_bytes.max(1),
            max_reasoning_bytes: max_reasoning_bytes.max(1),
            ..Self::default()
        }
    }

    fn handle_line(
        &mut self,
        line: &str,
        model_hint: &str,
    ) -> Result<Vec<AdapterEvent>, AdapterError> {
        let mut emitted = Vec::new();
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return Ok(emitted);
        }
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            tracing::debug!("ignoring non-JSON line from claude stdout");
            return Ok(emitted);
        };
        self.parsed_json_events += 1;

        if let Some(sid) = val
            .get("session_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            self.session_id = Some(sid.to_owned());
        }

        let Some(event_type) = val.get("type").and_then(Value::as_str) else {
            return Ok(emitted);
        };

        match event_type {
            "stream_event" => {
                self.handle_stream_event(&val, &mut emitted)?;
            }
            "assistant" => {
                self.handle_assistant_event(&val, &mut emitted)?;
            }
            "result" => {
                self.handle_result_event(&val, model_hint)?;
            }
            "error" => {
                self.result_is_error = true;
                if let Some(msg) = extract_error_string(&val) {
                    self.result_error_message = Some(msg);
                }
            }
            _ => {}
        }
        Ok(emitted)
    }

    fn record_call_message(&mut self, msg: &Value) {
        let msg_id = msg
            .get("id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let model = msg
            .get("model")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let usage = msg.get("usage").and_then(parse_claude_usage);

        // Merge ONLY when `message.id` is present and matches the active call's `message.id`;
        // any new call replaces `last_call` atomically so fields never bleed across calls
        // (`REQ-053 R6`).
        let same_call = msg_id.is_some()
            && self
                .last_call
                .as_ref()
                .and_then(|c| c.message_id.as_deref())
                == msg_id.as_deref();
        if same_call {
            if let Some(call) = self.last_call.as_mut() {
                if model.is_some() {
                    call.model = model;
                }
                if usage.is_some() {
                    call.usage = usage;
                }
            }
        } else {
            self.last_call = Some(ClaudeCallSnapshot {
                message_id: msg_id,
                model,
                usage,
            });
        }
    }

    fn handle_stream_event(
        &mut self,
        val: &Value,
        emitted: &mut Vec<AdapterEvent>,
    ) -> Result<(), AdapterError> {
        let Some(inner) = val.get("event") else {
            return Ok(());
        };
        match inner.get("type").and_then(Value::as_str) {
            Some("content_block_delta") => {
                let Some(delta) = inner.get("delta") else {
                    return Ok(());
                };
                match delta.get("type").and_then(Value::as_str) {
                    Some("text_delta") => {
                        if let Some(text) = delta.get("text").and_then(Value::as_str) {
                            if !text.is_empty() {
                                append_bounded(
                                    &mut self.streamed_text,
                                    text,
                                    self.max_final_text_bytes,
                                    "final_text",
                                )?;
                                self.saw_stream_text_delta = true;
                                emitted.push(AdapterEvent::OutputDelta(text.to_owned()));
                            }
                        }
                    }
                    Some("thinking_delta") => {
                        if let Some(thinking) = delta.get("thinking").and_then(Value::as_str) {
                            if !thinking.is_empty() {
                                append_bounded(
                                    &mut self.streamed_reasoning,
                                    thinking,
                                    self.max_reasoning_bytes,
                                    "reasoning_text",
                                )?;
                                self.saw_stream_reasoning_delta = true;
                                emitted.push(AdapterEvent::ReasoningDelta(thinking.to_owned()));
                            }
                        }
                    }
                    _ => {}
                }
            }
            Some("message_start") => {
                if let Some(msg) = inner.get("message") {
                    self.record_call_message(msg);
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn handle_assistant_event(
        &mut self,
        val: &Value,
        emitted: &mut Vec<AdapterEvent>,
    ) -> Result<(), AdapterError> {
        let Some(msg) = val.get("message") else {
            return Ok(());
        };
        self.record_call_message(msg);
        if let Some(blocks) = msg.get("content").and_then(Value::as_array) {
            for block in blocks {
                match block.get("type").and_then(Value::as_str) {
                    Some("text") => {
                        if let Some(text) = block.get("text").and_then(Value::as_str) {
                            if !text.is_empty() {
                                append_bounded(
                                    &mut self.assistant_text,
                                    text,
                                    self.max_final_text_bytes,
                                    "final_text",
                                )?;
                                if !self.saw_stream_text_delta {
                                    emitted.push(AdapterEvent::OutputDelta(text.to_owned()));
                                }
                            }
                        }
                    }
                    Some("thinking") => {
                        if let Some(thinking) = block.get("thinking").and_then(Value::as_str) {
                            if !thinking.is_empty() {
                                append_bounded(
                                    &mut self.assistant_reasoning,
                                    thinking,
                                    self.max_reasoning_bytes,
                                    "reasoning_text",
                                )?;
                                if !self.saw_stream_reasoning_delta {
                                    emitted.push(AdapterEvent::ReasoningDelta(thinking.to_owned()));
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
        Ok(())
    }

    fn handle_result_event(&mut self, val: &Value, model_hint: &str) -> Result<(), AdapterError> {
        if val
            .get("is_error")
            .and_then(Value::as_bool)
            .unwrap_or(false)
            || val
                .get("subtype")
                .and_then(Value::as_str)
                .is_some_and(|s| s.starts_with("error"))
        {
            self.result_is_error = true;
            if let Some(msg) = extract_error_string(val) {
                self.result_error_message = Some(msg);
            }
        }

        if let Some(res_text) = val.get("result").and_then(Value::as_str) {
            if res_text.len() > self.max_final_text_bytes {
                return Err(AdapterError::ParseError(format!(
                    "adapter final_text exceeded maximum limit of {} bytes",
                    self.max_final_text_bytes
                )));
            }
            self.result_text = Some(res_text.to_owned());
        }

        // CRITICAL (`B1`, `ADR-003`, `REQ-052 R7`, `REQ-053 R6`, `REQ-054 R4`): Extract ONLY the
        // LAST LLM iteration's usage (`usage.iterations[-1]`) paired with its own proven model (or
        // the active call snapshot's paired `(model, usage)`). Never link `last_call.model` to a
        // model-less `iteration` unless an explicit call/message ID proves they are the same call;
        // never promote top-level `result.usage` as an `Exact` numerator.
        let mut final_iteration_message_id: Option<String> = None;
        if let Some(last_iter_val) = val
            .get("usage")
            .and_then(|u| u.get("iterations"))
            .and_then(Value::as_array)
            .and_then(|arr| arr.last())
        {
            if let Some(last_iter) = parse_claude_usage(last_iter_val) {
                self.final_iteration_usage = Some(last_iter);
                self.final_iteration_model = last_iter_val
                    .get("model")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                final_iteration_message_id = last_iter_val
                    .get("message_id")
                    .or_else(|| last_iter_val.get("id"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
            }
        }

        let paired_model = if self.final_iteration_usage.is_some() {
            self.final_iteration_model.as_deref().or_else(|| {
                let iter_id = final_iteration_message_id.as_deref()?;
                self.last_call
                    .as_ref()
                    .filter(|c| c.message_id.as_deref() == Some(iter_id))
                    .and_then(|c| c.model.as_deref())
            })
        } else {
            // Only use `last_call.model` when that SAME call also supplied `usage` (`REQ-053 R6`).
            self.last_call
                .as_ref()
                .filter(|c| c.usage.is_some())
                .and_then(|c| c.model.as_deref())
        };

        self.context_window = extract_claude_context_window(val, paired_model, model_hint);
        Ok(())
    }
}

fn parse_claude_usage(val: &Value) -> Option<TokenUsage> {
    let obj = val.as_object()?;
    let input_tokens = obj.get("input_tokens").and_then(Value::as_u64).unwrap_or(0);
    let output_tokens = obj
        .get("output_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cache_creation_input_tokens = obj
        .get("cache_creation_input_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cache_read_input_tokens = obj
        .get("cache_read_input_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    if input_tokens == 0
        && output_tokens == 0
        && cache_creation_input_tokens == 0
        && cache_read_input_tokens == 0
    {
        return None;
    }
    Some(TokenUsage {
        input_tokens,
        output_tokens,
        cache_creation_input_tokens,
        cache_read_input_tokens,
    })
}

/// Resolves an unambiguous `contextWindow` for the last LLM call (`REQ-052 R7`).
/// Returns `None` (triggering `Estimated` fallback) if multiple models with distinct context
/// windows are present and the active call's model cannot be uniquely identified.
fn extract_claude_context_window(
    val: &Value,
    last_assistant_model: Option<&str>,
    model_hint: &str,
) -> Option<u64> {
    if let Some(direct) = val
        .get("contextWindow")
        .or_else(|| val.get("context_window"))
        .and_then(Value::as_u64)
        .filter(|&w| w > 0)
    {
        return Some(direct);
    }

    let model_usage = val
        .get("modelUsage")
        .or_else(|| val.get("model_usage"))
        .and_then(Value::as_object)?;

    let entries: Vec<(&str, u64)> = model_usage
        .iter()
        .filter_map(|(k, entry)| {
            entry
                .get("contextWindow")
                .or_else(|| entry.get("context_window"))
                .and_then(Value::as_u64)
                .filter(|&w| w > 0)
                .map(|w| (k.as_str(), w))
        })
        .collect();

    if entries.is_empty() {
        return None;
    }

    // 1. Exact or unambiguous match against the last observed `assistant.message.model`.
    if let Some(model) = last_assistant_model.filter(|s| !s.is_empty()) {
        if let Some(win) = match_unique_model_window(&entries, model) {
            return Some(win);
        }
    }

    // 2. Exact or unambiguous match against explicit `--model` override.
    if !model_hint.is_empty() && model_hint != DEFAULT_CLAUDE_MODEL_ID {
        if let Some(win) = match_unique_model_window(&entries, model_hint) {
            return Some(win);
        }
    }

    // 3. Unambiguous when all reported models share the exact same positive `contextWindow`.
    let distinct: HashSet<u64> = entries.iter().map(|&(_, w)| w).collect();
    if distinct.len() == 1 {
        return distinct.into_iter().next();
    }

    // Multiple models with differing context windows and no proven active model -> fall back to
    // `Estimated` instead of guessing the max window (`REQ-052 R7`).
    None
}

fn match_unique_model_window(entries: &[(&str, u64)], needle: &str) -> Option<u64> {
    if let Some(&(_, w)) = entries.iter().find(|&&(k, _)| k == needle) {
        return Some(w);
    }
    let partial: HashSet<u64> = entries
        .iter()
        .filter(|&&(k, _)| k.contains(needle) || needle.contains(k))
        .map(|&(_, w)| w)
        .collect();
    if partial.len() == 1 {
        return partial.into_iter().next();
    }
    None
}

fn extract_error_string(val: &Value) -> Option<String> {
    if let Some(s) = val
        .get("result")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        return Some(s.to_owned());
    }
    if let Some(s) = val
        .get("error")
        .and_then(|e| {
            e.as_str()
                .or_else(|| e.get("message").and_then(Value::as_str))
        })
        .filter(|s| !s.trim().is_empty())
    {
        return Some(s.to_owned());
    }
    if let Some(arr) = val.get("errors").and_then(Value::as_array) {
        let joined: Vec<&str> = arr.iter().filter_map(Value::as_str).collect();
        if !joined.is_empty() {
            return Some(joined.join("; "));
        }
    }
    None
}

#[async_trait]
impl AgentAdapter for ClaudeCodeAdapter {
    fn kind(&self) -> AdapterKind {
        AdapterKind::ClaudeCode
    }

    fn model_id(&self) -> &str {
        &self.config.model_id
    }

    fn supports_enforced_readonly_plan(&self) -> bool {
        true
    }

    fn persists_sessions_durably(&self) -> bool {
        // Claude Code CLI persists conversation sessions on disk and resumes via `--resume`.
        true
    }

    async fn invoke(
        &self,
        req: AdapterInvokeRequest,
        cancel: CancellationToken,
        events: mpsc::Sender<AdapterEvent>,
    ) -> Result<AdapterInvokeResult, AdapterError> {
        let args = self.build_args(&req);
        let prompt_text = compose_cli_prompt(
            req.system_skills_block.as_deref(),
            req.execution_mode,
            &req.prompt,
        );
        let prompt_bytes = prompt_text.len();

        let spec = ManagedProcessSpec {
            program: self.config.binary.clone().into_os_string(),
            args,
            worktree_path: req.worktree_path.clone(),
            stdin_bytes: Some(prompt_text.into_bytes()),
            extra_allowed_env_keys: CLAUDE_ALLOWED_ENV_KEYS.to_vec(),
            extra_env: Vec::new(),
            timeout: req.timeout,
            max_stdout_line_bytes: None,
            max_stdout_total_bytes: Some(self.config.max_stdout_total_bytes),
        };

        let mut acc = ClaudeStreamAccumulator::with_limits(
            self.config.max_final_text_bytes,
            self.config.max_reasoning_bytes,
        );
        let model_hint = self.config.model_id.clone();

        let outcome = run_managed_process(spec, cancel, &events, |line| {
            acc.handle_line(&line, &model_hint)
        })
        .await?;

        if acc.result_is_error {
            let detail = acc
                .result_error_message
                .unwrap_or_else(|| "Claude Code reported is_error=true".to_owned());
            return Err(AdapterError::BackendFailure(detail));
        }

        if !outcome.status.success() {
            return Err(non_zero_exit_error(
                "claude",
                outcome.status,
                &outcome.stderr_excerpt,
            ));
        }

        let final_text = if let Some(res_text) = acc.result_text.filter(|s| !s.is_empty()) {
            if !acc.saw_stream_text_delta && acc.assistant_text.is_empty() {
                emit_event(&events, AdapterEvent::OutputDelta(res_text.clone())).await;
            }
            res_text
        } else if !acc.streamed_text.is_empty() {
            acc.streamed_text
        } else {
            acc.assistant_text
        };

        if acc.parsed_json_events == 0 && final_text.is_empty() {
            return Err(AdapterError::ParseError(
                "Claude Code produced no parseable stream-json output".to_owned(),
            ));
        }

        let reasoning_text = if !acc.streamed_reasoning.is_empty() {
            Some(acc.streamed_reasoning)
        } else if !acc.assistant_reasoning.is_empty() {
            Some(acc.assistant_reasoning)
        } else {
            None
        };

        let last_usage = acc
            .final_iteration_usage
            .or_else(|| acc.last_call.as_ref().and_then(|c| c.usage));
        let context_window = acc.context_window.or(self.config.context_window_override);
        let context_metric = last_usage
            .and_then(|u| {
                let numerator = u
                    .input_tokens
                    .saturating_add(u.cache_creation_input_tokens)
                    .saturating_add(u.cache_read_input_tokens);
                context_window.and_then(|win| exact_context_metric(numerator, win))
            })
            .unwrap_or_else(|| {
                self.estimator
                    .record_turn(req.generation, prompt_bytes, final_text.len())
            });

        let session_handle = acc.session_id.or(req.session_handle);

        Ok(AdapterInvokeResult {
            final_text,
            reasoning_text,
            session_handle,
            usage: last_usage,
            context_metric,
        })
    }
}

#[cfg(test)]
mod tests {
    use nexus_protocol::{ContextMetric, TokenUsage};

    use super::{
        ClaudeCodeAdapter, ClaudeCodeConfig, ClaudeStreamAccumulator, DEFAULT_CLAUDE_MODEL_ID,
    };
    use crate::adapter::AdapterEvent;
    use crate::adapters::exact_context_metric;

    #[test]
    fn claude_uses_last_iteration_not_cumulative_model_usage() {
        let mut acc = ClaudeStreamAccumulator::default();
        let mut deltas = Vec::new();

        let lines = [
            r#"{"type":"system","subtype":"init","session_id":"sess-claude-42"}"#,
            r#"{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":"plan..."}}}"#,
            r#"{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"Hello "}}}"#,
            r#"{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"world!"}}}"#,
            r#"{"type":"result","subtype":"success","is_error":false,"session_id":"sess-claude-42","result":"Hello world!","usage":{"input_tokens":50000,"cache_creation_input_tokens":100000,"cache_read_input_tokens":200000,"output_tokens":500,"iterations":[{"input_tokens":1000,"cache_creation_input_tokens":2000,"cache_read_input_tokens":7000,"output_tokens":100},{"input_tokens":2000,"cache_creation_input_tokens":3000,"cache_read_input_tokens":15000,"output_tokens":400}]},"modelUsage":{"claude-sonnet-4-5":{"inputTokens":999999,"contextWindow":200000}}}"#,
        ];

        for line in lines {
            deltas.extend(
                acc.handle_line(line, DEFAULT_CLAUDE_MODEL_ID)
                    .expect("line ok"),
            );
        }

        assert_eq!(acc.session_id.as_deref(), Some("sess-claude-42"));
        assert_eq!(acc.result_text.as_deref(), Some("Hello world!"));
        assert_eq!(acc.streamed_reasoning, "plan...");
        assert_eq!(
            deltas,
            vec![
                AdapterEvent::ReasoningDelta("plan...".to_owned()),
                AdapterEvent::OutputDelta("Hello ".to_owned()),
                AdapterEvent::OutputDelta("world!".to_owned()),
            ]
        );

        let usage = acc.final_iteration_usage.expect("last iteration usage");
        assert_eq!(
            usage,
            TokenUsage {
                input_tokens: 2000,
                output_tokens: 400,
                cache_creation_input_tokens: 3000,
                cache_read_input_tokens: 15000,
            }
        );
        let metric = exact_context_metric(
            usage.input_tokens + usage.cache_creation_input_tokens + usage.cache_read_input_tokens,
            acc.context_window.expect("contextWindow"),
        )
        .expect("exact metric");
        assert_eq!(metric, ContextMetric::Exact { pct: 10.0 });
    }

    #[test]
    fn claude_falls_back_to_estimated_when_top_level_usage_or_multi_model_window_ambiguous() {
        // 1. Top-level `result.usage` without `iterations` or `assistant.message.usage` must NOT
        //    produce an exact numerator (`REQ-052 R7`).
        let mut acc1 = ClaudeStreamAccumulator::default();
        acc1.handle_line(
            r#"{"type":"result","subtype":"success","is_error":false,"result":"Done","usage":{"input_tokens":90000,"output_tokens":200},"modelUsage":{"claude-sonnet":{"contextWindow":200000}}}"#,
            DEFAULT_CLAUDE_MODEL_ID,
        )
        .expect("line ok");
        assert!(acc1.final_iteration_usage.is_none());
        assert!(acc1.last_call.as_ref().and_then(|c| c.usage).is_none());

        // 2. Multiple models with different contextWindow sizes and no proven active model must
        //    yield `context_window == None` (`REQ-052 R7`).
        let mut acc2 = ClaudeStreamAccumulator::default();
        acc2.handle_line(
            r#"{"type":"result","subtype":"success","is_error":false,"result":"Done","usage":{"iterations":[{"input_tokens":20000,"output_tokens":100}]},"modelUsage":{"claude-haiku":{"contextWindow":200000},"claude-opus-1m":{"contextWindow":1000000}}}"#,
            DEFAULT_CLAUDE_MODEL_ID,
        )
        .expect("line ok");
        assert!(acc2.final_iteration_usage.is_some());
        assert!(acc2.context_window.is_none());

        // 3. When `assistant.message.model` and `usage` come from the SAME call, that model's
        //    exact contextWindow is selected even when multiple models exist.
        let mut acc3 = ClaudeStreamAccumulator::default();
        acc3.handle_line(
            r#"{"type":"assistant","message":{"id":"msg_1","model":"claude-haiku","content":[{"type":"text","text":"ok"}],"usage":{"input_tokens":20000,"output_tokens":10}}}"#,
            DEFAULT_CLAUDE_MODEL_ID,
        )
        .expect("assistant ok");
        acc3.handle_line(
            r#"{"type":"result","subtype":"success","is_error":false,"result":"ok","modelUsage":{"claude-haiku":{"contextWindow":200000},"claude-opus-1m":{"contextWindow":1000000}}}"#,
            DEFAULT_CLAUDE_MODEL_ID,
        )
        .expect("result ok");
        assert_eq!(acc3.context_window, Some(200_000));

        // 4. R6 regression: Call 1 provides `usage` and Call 2 provides only `model` (no usage,
        //    no iterations) -> MUST NOT mix Call 1's usage with Call 2's model window!
        let mut acc4 = ClaudeStreamAccumulator::default();
        acc4.handle_line(
            r#"{"type":"assistant","message":{"id":"msg_1","model":"claude-haiku","content":[{"type":"text","text":"step1"}],"usage":{"input_tokens":20000,"output_tokens":10}}}"#,
            DEFAULT_CLAUDE_MODEL_ID,
        )
        .expect("call 1 ok");
        acc4.handle_line(
            r#"{"type":"assistant","message":{"id":"msg_2","model":"claude-opus-1m","content":[{"type":"text","text":"step2"}]}}"#,
            DEFAULT_CLAUDE_MODEL_ID,
        )
        .expect("call 2 ok");
        acc4.handle_line(
            r#"{"type":"result","subtype":"success","is_error":false,"result":"step2","modelUsage":{"claude-haiku":{"contextWindow":200000},"claude-opus-1m":{"contextWindow":1000000}}}"#,
            DEFAULT_CLAUDE_MODEL_ID,
        )
        .expect("result ok");
        assert!(
            acc4.last_call.as_ref().and_then(|c| c.usage).is_none(),
            "Call 2 without usage must clear Call 1's usage"
        );
        assert!(
            acc4.context_window.is_none(),
            "Call 2 without paired usage must not bind a mismatched model window"
        );

        // 5. REQ-054 R4 regression: Multi-model result where `iterations[-1]` has usage ONLY (no
        //    `model` and no `message_id`/`id` linking it to the earlier `assistant` event) -> MUST
        //    NOT bind `last_call.model` across distinct windows; falls back to `Estimated`.
        let mut acc5 = ClaudeStreamAccumulator::default();
        acc5.handle_line(
            r#"{"type":"assistant","message":{"id":"msg_earlier","model":"claude-haiku","content":[{"type":"text","text":"step1"}],"usage":{"input_tokens":5000,"output_tokens":10}}}"#,
            DEFAULT_CLAUDE_MODEL_ID,
        )
        .expect("assistant ok");
        acc5.handle_line(
            r#"{"type":"result","subtype":"success","is_error":false,"result":"done","usage":{"iterations":[{"input_tokens":5000,"output_tokens":10},{"input_tokens":50000,"output_tokens":20}]},"modelUsage":{"claude-haiku":{"contextWindow":200000},"claude-opus-1m":{"contextWindow":1000000}}}"#,
            DEFAULT_CLAUDE_MODEL_ID,
        )
        .expect("result ok");
        assert!(acc5.final_iteration_usage.is_some());
        assert!(
            acc5.context_window.is_none(),
            "unlinked model-less last iteration across distinct multi-model windows must fall back to Estimated"
        );

        // 6. REQ-054 R4 positive case: When `iterations[-1]` explicitly carries matching
        //    `message_id` (linking it to `last_call`) OR explicit `model`, the proven window is used.
        let mut acc6 = ClaudeStreamAccumulator::default();
        acc6.handle_line(
            r#"{"type":"assistant","message":{"id":"msg_linked","model":"claude-haiku","content":[{"type":"text","text":"done"}]}}"#,
            DEFAULT_CLAUDE_MODEL_ID,
        )
        .expect("assistant ok");
        acc6.handle_line(
            r#"{"type":"result","subtype":"success","is_error":false,"result":"done","usage":{"iterations":[{"message_id":"msg_linked","input_tokens":20000,"output_tokens":10}]},"modelUsage":{"claude-haiku":{"contextWindow":200000},"claude-opus-1m":{"contextWindow":1000000}}}"#,
            DEFAULT_CLAUDE_MODEL_ID,
        )
        .expect("result ok");
        assert_eq!(acc6.context_window, Some(200_000));
    }

    #[test]
    fn claude_rejects_conflicting_policy_extra_args() {
        let bad = ClaudeCodeConfig {
            extra_args: vec!["--dangerously-skip-permissions".to_owned()],
            ..ClaudeCodeConfig::default()
        };
        assert!(ClaudeCodeAdapter::try_new(bad).is_err());

        let bad2 = ClaudeCodeConfig {
            extra_args: vec!["--permission-mode=bypassPermissions".to_owned()],
            ..ClaudeCodeConfig::default()
        };
        assert!(ClaudeCodeAdapter::try_new(bad2).is_err());

        // REQ-076 R3: disabling disk session persistence violates `persists_sessions_durably()`.
        let bad_ephemeral = ClaudeCodeConfig {
            extra_args: vec!["--no-session-persistence".to_owned()],
            ..ClaudeCodeConfig::default()
        };
        assert!(ClaudeCodeAdapter::try_new(bad_ephemeral).is_err());

        let bad_ephemeral_eq = ClaudeCodeConfig {
            extra_args: vec!["--no-session-persistence=true".to_owned()],
            ..ClaudeCodeConfig::default()
        };
        assert!(ClaudeCodeAdapter::try_new(bad_ephemeral_eq).is_err());
    }
}
