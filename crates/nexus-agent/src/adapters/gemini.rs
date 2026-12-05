//! Google Gemini CLI adapter (`ADR-003`, `interface_contract.md` §5, `B1`).
//!
//! Invokes `gemini -p "" --output-format stream-json [--approval-mode plan] [--resume <id>]`
//! with prompt piped via stdin (immediately closed for EOF). Live device verification is
//! tracked under `T1`; CLI invocation and NDJSON parsing are verified via deterministic
//! fixtures and mock CLI scripts.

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
    EstimatedContextTracker, compose_cli_prompt, exact_context_metric, non_zero_exit_error,
};
use crate::process::{ManagedProcessSpec, run_managed_process};

/// Default placeholder model identifier reported when no `--model` override is configured.
pub const DEFAULT_GEMINI_MODEL_ID: &str = "gemini-default";

/// Provider-specific environment variables safe to inherit for Gemini CLI.
const GEMINI_ALLOWED_ENV_KEYS: &[&str] = &[
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "GOOGLE_CLOUD_PROJECT",
    "GOOGLE_APPLICATION_CREDENTIALS",
    "GEMINI_CLI_HOME",
];

/// Configuration for [`GeminiAdapter`].
#[derive(Debug, Clone)]
pub struct GeminiConfig {
    /// Executable name or path (default: `gemini`).
    pub binary: PathBuf,
    /// Immutable model identifier reported to the hub.
    pub model_id: String,
    /// Whether to forward `--model <model_id>` to the CLI.
    pub pass_model_flag: bool,
    /// Optional configured context window size for `ContextMetric::Exact`.
    pub context_window_tokens: Option<u64>,
    /// Additional fixed CLI arguments.
    pub extra_args: Vec<String>,
}

impl Default for GeminiConfig {
    fn default() -> Self {
        Self {
            binary: PathBuf::from("gemini"),
            model_id: DEFAULT_GEMINI_MODEL_ID.to_owned(),
            pass_model_flag: false,
            context_window_tokens: None,
            extra_args: Vec::new(),
        }
    }
}

/// Concrete [`AgentAdapter`] implementation for Google Gemini CLI.
#[derive(Debug)]
pub struct GeminiAdapter {
    config: GeminiConfig,
    estimator: Arc<EstimatedContextTracker>,
}

impl GeminiAdapter {
    /// Creates a new [`GeminiAdapter`] with the given configuration.
    #[must_use]
    pub fn new(config: GeminiConfig) -> Self {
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
            OsString::from(""),
            OsString::from("--output-format"),
            OsString::from("stream-json"),
        ];

        if req.execution_mode == ExecutionMode::ReadOnlyPlan {
            args.push(OsString::from("--approval-mode"));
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
struct GeminiStreamAccumulator {
    session_id: Option<String>,
    streamed_text: String,
    final_message_text: String,
    reasoning_text: String,
    saw_text_delta: bool,
    usage: Option<TokenUsage>,
    context_window: Option<u64>,
    error_message: Option<String>,
    parsed_json_events: usize,
}

impl GeminiStreamAccumulator {
    fn handle_line(&mut self, line: &str) -> Vec<AdapterEvent> {
        let mut emitted = Vec::new();
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return emitted;
        }
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            tracing::debug!("ignoring non-JSON line from gemini stdout");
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
            "message" => {
                let role = val.get("role").and_then(Value::as_str).unwrap_or("");
                if matches!(role, "assistant" | "model") {
                    if let Some(content) = val.get("content").and_then(Value::as_str) {
                        if !content.is_empty() {
                            if val.get("delta").and_then(Value::as_bool).unwrap_or(false) {
                                self.saw_text_delta = true;
                                self.streamed_text.push_str(content);
                                emitted.push(AdapterEvent::OutputDelta(content.to_owned()));
                            } else {
                                self.final_message_text.push_str(content);
                                if !self.saw_text_delta {
                                    emitted.push(AdapterEvent::OutputDelta(content.to_owned()));
                                }
                            }
                        }
                    }
                }
            }
            "thought" | "reasoning" => {
                if let Some(content) = val
                    .get("content")
                    .or_else(|| val.get("text"))
                    .and_then(Value::as_str)
                {
                    if !content.is_empty() {
                        self.reasoning_text.push_str(content);
                        emitted.push(AdapterEvent::ReasoningDelta(content.to_owned()));
                    }
                }
            }
            "result" => {
                if val.get("status").and_then(Value::as_str) == Some("error") {
                    let msg = val
                        .get("error")
                        .and_then(|e| {
                            e.get("message")
                                .and_then(Value::as_str)
                                .or_else(|| e.as_str())
                        })
                        .unwrap_or("Gemini CLI reported status=error");
                    self.error_message = Some(msg.to_owned());
                }
                if let Some(stats) = val.get("stats") {
                    if let Some(u) = parse_gemini_stats(stats) {
                        self.usage = Some(u);
                    }
                    if let Some(win) = stats
                        .get("context_window")
                        .and_then(Value::as_u64)
                        .filter(|&w| w > 0)
                    {
                        self.context_window = Some(win);
                    }
                }
            }
            "error" => {
                let msg = val
                    .get("message")
                    .or_else(|| val.get("error"))
                    .and_then(Value::as_str)
                    .unwrap_or("Gemini CLI reported error event");
                self.error_message = Some(msg.to_owned());
            }
            _ => {}
        }
        emitted
    }
}

fn parse_gemini_stats(stats: &Value) -> Option<TokenUsage> {
    let obj = stats.as_object()?;
    let input_tokens = obj
        .get("input_tokens")
        .or_else(|| obj.get("prompt_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let output_tokens = obj
        .get("output_tokens")
        .or_else(|| obj.get("candidates_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cached = obj
        .get("cached")
        .or_else(|| obj.get("cached_tokens"))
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

#[async_trait]
impl AgentAdapter for GeminiAdapter {
    fn kind(&self) -> AdapterKind {
        AdapterKind::Gemini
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
            extra_allowed_env_keys: GEMINI_ALLOWED_ENV_KEYS.to_vec(),
            extra_env: Vec::new(),
            timeout: req.timeout,
        };

        let mut acc = GeminiStreamAccumulator::default();
        let outcome =
            run_managed_process(spec, cancel, &events, |line| Ok(acc.handle_line(&line))).await?;

        if let Some(err_msg) = acc.error_message {
            return Err(AdapterError::BackendFailure(err_msg));
        }

        if !outcome.status.success() {
            return Err(non_zero_exit_error(
                "gemini",
                outcome.status,
                &outcome.stderr_excerpt,
            ));
        }

        let final_text = if !acc.streamed_text.is_empty() {
            acc.streamed_text
        } else {
            acc.final_message_text
        };

        if acc.parsed_json_events == 0 && final_text.is_empty() {
            return Err(AdapterError::ParseError(
                "Gemini CLI produced no parseable stream-json output".to_owned(),
            ));
        }

        let reasoning_text = (!acc.reasoning_text.is_empty()).then_some(acc.reasoning_text);
        let context_window = acc.context_window.or(self.config.context_window_tokens);
        let context_metric = acc
            .usage
            .and_then(|u| {
                let used = u.input_tokens.max(u.cache_read_input_tokens);
                context_window.and_then(|win| exact_context_metric(used, win))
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
            usage: acc.usage,
            context_metric,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::time::Duration;

    use nexus_protocol::{ContextMetric, ExecutionMode, TokenUsage};

    use super::{GeminiAdapter, GeminiConfig, GeminiStreamAccumulator};
    use crate::adapter::{AdapterEvent, AdapterInvokeRequest};
    use crate::adapters::exact_context_metric;

    #[test]
    fn gemini_args_enforce_plan_approval_mode_and_resume() {
        let adapter = GeminiAdapter::new(GeminiConfig {
            model_id: "gemini-2.5-pro".to_owned(),
            pass_model_flag: true,
            ..GeminiConfig::default()
        });
        let req = AdapterInvokeRequest {
            run_id: "run-1".to_owned(),
            generation: 1,
            execution_mode: ExecutionMode::ReadOnlyPlan,
            prompt: "draft".to_owned(),
            system_skills_block: None,
            session_handle: Some("gem-sess-9".to_owned()),
            worktree_path: PathBuf::from("."),
            timeout: Duration::from_secs(30),
        };
        let args: Vec<String> = adapter
            .build_args(&req)
            .into_iter()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            args,
            vec![
                "-p",
                "",
                "--output-format",
                "stream-json",
                "--approval-mode",
                "plan",
                "--resume",
                "gem-sess-9",
                "--model",
                "gemini-2.5-pro",
            ]
        );
    }

    #[test]
    fn gemini_parses_stream_json_deltas_and_stats() {
        let mut acc = GeminiStreamAccumulator::default();
        let mut events = Vec::new();
        let fixture = [
            r#"{"type":"init","session_id":"gem-01","model":"gemini-2.5-pro"}"#,
            r#"{"type":"thought","content":"evaluating options"}"#,
            r#"{"type":"message","role":"assistant","content":"Part 1 ","delta":true}"#,
            r#"{"type":"message","role":"assistant","content":"Part 2","delta":true}"#,
            r#"{"type":"result","status":"success","stats":{"input_tokens":50000,"output_tokens":120,"cached":10000,"context_window":1000000}}"#,
        ];

        for line in fixture {
            events.extend(acc.handle_line(line));
        }

        assert_eq!(acc.session_id.as_deref(), Some("gem-01"));
        assert_eq!(acc.streamed_text, "Part 1 Part 2");
        assert_eq!(acc.reasoning_text, "evaluating options");
        assert_eq!(
            events,
            vec![
                AdapterEvent::ReasoningDelta("evaluating options".to_owned()),
                AdapterEvent::OutputDelta("Part 1 ".to_owned()),
                AdapterEvent::OutputDelta("Part 2".to_owned()),
            ]
        );
        assert_eq!(
            acc.usage,
            Some(TokenUsage {
                input_tokens: 50000,
                output_tokens: 120,
                cache_creation_input_tokens: 0,
                cache_read_input_tokens: 10000,
            })
        );
        assert_eq!(
            exact_context_metric(50000, acc.context_window.expect("window")),
            Some(ContextMetric::Exact { pct: 5.0 })
        );
    }
}
