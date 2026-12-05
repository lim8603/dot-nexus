//! Claude Code CLI adapter (`ADR-003`, `interface_contract.md` §5, `B1`).
//!
//! Invokes `claude -p --output-format stream-json --verbose --include-partial-messages`
//! with prompt piped via stdin (immediately closed for EOF), `--permission-mode plan`
//! in `ExecutionMode::ReadOnlyPlan`, and `--resume <session_id>` for session continuity.
//!
//! Context percentage strictly uses the last LLM call's token usage (`usage.iterations[-1]`,
//! falling back to the last per-turn `assistant.message.usage` or single-turn `usage`)
//! divided by `modelUsage.<model>.contextWindow` — NEVER the cumulative session `modelUsage`
//! sum (`knowledge_base.md` anti-pattern #2).

use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use nexus_protocol::{AdapterKind, ExecutionMode, TokenUsage};
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::adapter::{
    AdapterError, AdapterEvent, AdapterInvokeRequest, AdapterInvokeResult, AgentAdapter,
};
use crate::adapters::{
    EstimatedContextTracker, compose_cli_prompt, emit_event, exact_context_metric,
    non_zero_exit_error,
};
use crate::process::{ManagedProcessSpec, run_managed_process};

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
}

impl Default for ClaudeCodeConfig {
    fn default() -> Self {
        Self {
            binary: PathBuf::from("claude"),
            model_id: DEFAULT_CLAUDE_MODEL_ID.to_owned(),
            pass_model_flag: false,
            context_window_override: None,
            extra_args: Vec::new(),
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
    /// Creates a new [`ClaudeCodeAdapter`] with the given configuration.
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

#[derive(Debug, Default)]
struct ClaudeStreamAccumulator {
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
    last_turn_usage: Option<TokenUsage>,
    final_iteration_usage: Option<TokenUsage>,
    context_window: Option<u64>,
    parsed_json_events: usize,
}

impl ClaudeStreamAccumulator {
    fn handle_line(&mut self, line: &str, model_hint: &str) -> Vec<AdapterEvent> {
        let mut emitted = Vec::new();
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return emitted;
        }
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            tracing::debug!("ignoring non-JSON line from claude stdout");
            return emitted;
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
            return emitted;
        };

        match event_type {
            "stream_event" => {
                self.handle_stream_event(&val, &mut emitted);
            }
            "assistant" => {
                self.handle_assistant_event(&val, &mut emitted);
            }
            "result" => {
                self.handle_result_event(&val, model_hint);
            }
            "error" => {
                self.result_is_error = true;
                if let Some(msg) = extract_error_string(&val) {
                    self.result_error_message = Some(msg);
                }
            }
            _ => {}
        }
        emitted
    }

    fn handle_stream_event(&mut self, val: &Value, emitted: &mut Vec<AdapterEvent>) {
        let Some(inner) = val.get("event") else {
            return;
        };
        match inner.get("type").and_then(Value::as_str) {
            Some("content_block_delta") => {
                let Some(delta) = inner.get("delta") else {
                    return;
                };
                match delta.get("type").and_then(Value::as_str) {
                    Some("text_delta") => {
                        if let Some(text) = delta.get("text").and_then(Value::as_str) {
                            if !text.is_empty() {
                                self.saw_stream_text_delta = true;
                                self.streamed_text.push_str(text);
                                emitted.push(AdapterEvent::OutputDelta(text.to_owned()));
                            }
                        }
                    }
                    Some("thinking_delta") => {
                        if let Some(thinking) = delta.get("thinking").and_then(Value::as_str) {
                            if !thinking.is_empty() {
                                self.saw_stream_reasoning_delta = true;
                                self.streamed_reasoning.push_str(thinking);
                                emitted.push(AdapterEvent::ReasoningDelta(thinking.to_owned()));
                            }
                        }
                    }
                    _ => {}
                }
            }
            Some("message_start") => {
                if let Some(usage) = inner
                    .get("message")
                    .and_then(|m| m.get("usage"))
                    .and_then(parse_claude_usage)
                {
                    self.last_turn_usage = Some(usage);
                }
            }
            _ => {}
        }
    }

    fn handle_assistant_event(&mut self, val: &Value, emitted: &mut Vec<AdapterEvent>) {
        let Some(msg) = val.get("message") else {
            return;
        };
        if let Some(usage) = msg.get("usage").and_then(parse_claude_usage) {
            self.last_turn_usage = Some(usage);
        }
        if let Some(blocks) = msg.get("content").and_then(Value::as_array) {
            for block in blocks {
                match block.get("type").and_then(Value::as_str) {
                    Some("text") => {
                        if let Some(text) = block.get("text").and_then(Value::as_str) {
                            if !text.is_empty() {
                                self.assistant_text.push_str(text);
                                if !self.saw_stream_text_delta {
                                    emitted.push(AdapterEvent::OutputDelta(text.to_owned()));
                                }
                            }
                        }
                    }
                    Some("thinking") => {
                        if let Some(thinking) = block.get("thinking").and_then(Value::as_str) {
                            if !thinking.is_empty() {
                                self.assistant_reasoning.push_str(thinking);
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
    }

    fn handle_result_event(&mut self, val: &Value, model_hint: &str) {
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
            self.result_text = Some(res_text.to_owned());
        }

        // CRITICAL (`B1`, `ADR-003`): Extract the LAST LLM iteration's usage (`usage.iterations[-1]`),
        // never summing across iterations or reading cumulative `modelUsage` totals as numerator.
        if let Some(usage_obj) = val.get("usage") {
            if let Some(last_iter) = usage_obj
                .get("iterations")
                .and_then(Value::as_array)
                .and_then(|arr| arr.last())
                .and_then(parse_claude_usage)
            {
                self.final_iteration_usage = Some(last_iter);
            } else if self.last_turn_usage.is_none() {
                // Only fall back to top-level `usage` when no per-turn assistant usage was seen.
                if let Some(top_usage) = parse_claude_usage(usage_obj) {
                    self.final_iteration_usage = Some(top_usage);
                }
            }
        }

        if let Some(window) = extract_claude_context_window(val, model_hint) {
            self.context_window = Some(window);
        }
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

fn extract_claude_context_window(val: &Value, model_hint: &str) -> Option<u64> {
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

    // Prefer exact or substring match against `model_hint`, otherwise pick the first positive entry.
    let mut fallback: Option<u64> = None;
    for (model_key, entry) in model_usage {
        let Some(window) = entry
            .get("contextWindow")
            .or_else(|| entry.get("context_window"))
            .and_then(Value::as_u64)
            .filter(|&w| w > 0)
        else {
            continue;
        };
        if !model_hint.is_empty()
            && model_hint != DEFAULT_CLAUDE_MODEL_ID
            && (model_key == model_hint || model_key.contains(model_hint))
        {
            return Some(window);
        }
        fallback = Some(fallback.map_or(window, |prev| prev.max(window)));
    }
    fallback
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
        };

        let mut acc = ClaudeStreamAccumulator::default();
        let model_hint = self.config.model_id.clone();

        let outcome = run_managed_process(spec, cancel, &events, |line| {
            Ok(acc.handle_line(&line, &model_hint))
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

        let last_usage = acc.final_iteration_usage.or(acc.last_turn_usage);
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

    use super::{ClaudeStreamAccumulator, DEFAULT_CLAUDE_MODEL_ID};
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
            deltas.extend(acc.handle_line(line, DEFAULT_CLAUDE_MODEL_ID));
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

        // Last iteration = 2000 + 3000 + 15000 = 20,000 / 200,000 = 10.0%
        // (NOT cumulative 350,000 or modelUsage 999,999!)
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
}
