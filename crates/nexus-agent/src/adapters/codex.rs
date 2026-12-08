//! OpenAI Codex CLI adapter (`ADR-003`, `interface_contract.md` §5, `B1`, `REQ-052 R2/R4`).
//!
//! Invokes `codex exec --json -` (or `codex exec resume --json <id> -`) with stdin piped
//! and immediately closed for EOF, and `--sandbox read-only` under `ExecutionMode::ReadOnlyPlan`.
//! Live device verification is tracked under `T1`; protocol/CLI parsing is verified with
//! deterministic JSONL fixtures and mock CLI executables.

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
    append_bounded, compose_cli_prompt, exact_context_metric, non_zero_exit_error,
    validate_vendor_extra_args,
};
use crate::process::{DEFAULT_MAX_STDOUT_TOTAL_BYTES, ManagedProcessSpec, run_managed_process};

/// Default placeholder model identifier reported when no `--model` override is configured.
pub const DEFAULT_CODEX_MODEL_ID: &str = "codex-default";

/// Provider-specific environment variables safe to inherit for Codex CLI.
const CODEX_ALLOWED_ENV_KEYS: &[&str] = &[
    "OPENAI_API_KEY",
    "OPENAI_BASE_URL",
    "CODEX_HOME",
    "CODEX_API_KEY",
];

/// CLI flags managed by [`CodexAdapter`] that must not be overridden via `--adapter-arg`
/// (`REQ-052 R2`, `REQ-076 R3`).
const CODEX_FORBIDDEN_EXTRA_ARGS: &[&str] = &[
    "--sandbox",
    "-s",
    "--ask-for-approval",
    "-a",
    "--full-auto",
    "--dangerously-bypass-approvals-and-sandbox",
    "--json",
    "--model",
    "-m",
    "--ephemeral",
];

/// Configuration for [`CodexAdapter`].
#[derive(Debug, Clone)]
pub struct CodexConfig {
    /// Executable name or path (default: `codex`).
    pub binary: PathBuf,
    /// Immutable model identifier reported to the hub.
    pub model_id: String,
    /// Whether to forward `--model <model_id>` to the CLI.
    pub pass_model_flag: bool,
    /// Optional configured context window size for `ContextMetric::Exact`.
    pub context_window_tokens: Option<u64>,
    /// Additional fixed CLI arguments.
    pub extra_args: Vec<String>,
    /// Maximum accumulated `final_text` bytes per run (defaults to `256 KiB`).
    pub max_final_text_bytes: usize,
    /// Maximum accumulated `reasoning_text` bytes per run (defaults to `256 KiB`).
    pub max_reasoning_bytes: usize,
    /// Maximum cumulative stdout bytes per run (defaults to `8 MiB`).
    pub max_stdout_total_bytes: usize,
}

impl Default for CodexConfig {
    fn default() -> Self {
        Self {
            binary: PathBuf::from("codex"),
            model_id: DEFAULT_CODEX_MODEL_ID.to_owned(),
            pass_model_flag: false,
            context_window_tokens: None,
            extra_args: Vec::new(),
            max_final_text_bytes: MAX_ADAPTER_FINAL_TEXT_BYTES,
            max_reasoning_bytes: MAX_ADAPTER_REASONING_BYTES,
            max_stdout_total_bytes: DEFAULT_MAX_STDOUT_TOTAL_BYTES,
        }
    }
}

/// Concrete [`AgentAdapter`] implementation for OpenAI Codex CLI.
#[derive(Debug)]
pub struct CodexAdapter {
    config: CodexConfig,
    estimator: Arc<EstimatedContextTracker>,
}

impl CodexAdapter {
    /// Validates `extra_args` against conflicting policy flags and constructs a [`CodexAdapter`]
    /// (`REQ-052 R2`).
    pub fn try_new(config: CodexConfig) -> Result<Self, DomainError> {
        validate_vendor_extra_args("codex", &config.extra_args, CODEX_FORBIDDEN_EXTRA_ARGS)?;
        Ok(Self {
            config,
            estimator: Arc::new(EstimatedContextTracker::new_default()),
        })
    }

    /// Creates a new [`CodexAdapter`] with the given configuration.
    #[must_use]
    pub fn new(config: CodexConfig) -> Self {
        Self {
            config,
            estimator: Arc::new(EstimatedContextTracker::new_default()),
        }
    }

    /// Builds the CLI argument vector for a single invocation.
    #[must_use]
    pub fn build_args(&self, req: &AdapterInvokeRequest) -> Vec<OsString> {
        let mut args = vec![OsString::from("exec")];

        if req.execution_mode == ExecutionMode::ReadOnlyPlan {
            args.push(OsString::from("--sandbox"));
            args.push(OsString::from("read-only"));
        }

        if self.config.pass_model_flag && !self.config.model_id.trim().is_empty() {
            args.push(OsString::from("--model"));
            args.push(OsString::from(&self.config.model_id));
        }

        for extra in &self.config.extra_args {
            args.push(OsString::from(extra));
        }

        if let Some(handle) = req
            .session_handle
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            args.push(OsString::from("resume"));
            args.push(OsString::from("--json"));
            args.push(OsString::from(handle));
            args.push(OsString::from("-"));
        } else {
            args.push(OsString::from("--json"));
            args.push(OsString::from("-"));
        }

        args
    }
}

#[derive(Debug)]
struct CodexStreamAccumulator {
    max_final_text_bytes: usize,
    max_reasoning_bytes: usize,
    thread_id: Option<String>,
    streamed_text: String,
    streamed_reasoning: String,
    completed_text: String,
    completed_reasoning: String,
    saw_text_delta: bool,
    saw_reasoning_delta: bool,
    usage: Option<TokenUsage>,
    context_window: Option<u64>,
    error_message: Option<String>,
    parsed_json_events: usize,
}

impl Default for CodexStreamAccumulator {
    fn default() -> Self {
        Self {
            max_final_text_bytes: MAX_ADAPTER_FINAL_TEXT_BYTES,
            max_reasoning_bytes: MAX_ADAPTER_REASONING_BYTES,
            thread_id: None,
            streamed_text: String::new(),
            streamed_reasoning: String::new(),
            completed_text: String::new(),
            completed_reasoning: String::new(),
            saw_text_delta: false,
            saw_reasoning_delta: false,
            usage: None,
            context_window: None,
            error_message: None,
            parsed_json_events: 0,
        }
    }
}

impl CodexStreamAccumulator {
    fn with_limits(max_final_text_bytes: usize, max_reasoning_bytes: usize) -> Self {
        Self {
            max_final_text_bytes: max_final_text_bytes.max(1),
            max_reasoning_bytes: max_reasoning_bytes.max(1),
            ..Self::default()
        }
    }

    fn handle_line(&mut self, line: &str) -> Result<Vec<AdapterEvent>, AdapterError> {
        let mut emitted = Vec::new();
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return Ok(emitted);
        }
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            tracing::debug!("ignoring non-JSON line from codex stdout");
            return Ok(emitted);
        };
        self.parsed_json_events += 1;

        if let Some(tid) = val
            .get("thread_id")
            .or_else(|| val.get("session_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            self.thread_id = Some(tid.to_owned());
        }

        let Some(event_type) = val.get("type").and_then(Value::as_str) else {
            return Ok(emitted);
        };

        match event_type {
            "item.delta" | "agent_message.delta" => {
                if let Some(delta) = val
                    .get("delta")
                    .or_else(|| val.get("text"))
                    .and_then(Value::as_str)
                {
                    if !delta.is_empty() {
                        append_bounded(
                            &mut self.streamed_text,
                            delta,
                            self.max_final_text_bytes,
                            "final_text",
                        )?;
                        self.saw_text_delta = true;
                        emitted.push(AdapterEvent::OutputDelta(delta.to_owned()));
                    }
                }
            }
            "reasoning.delta" => {
                if let Some(delta) = val
                    .get("delta")
                    .or_else(|| val.get("text"))
                    .and_then(Value::as_str)
                {
                    if !delta.is_empty() {
                        append_bounded(
                            &mut self.streamed_reasoning,
                            delta,
                            self.max_reasoning_bytes,
                            "reasoning_text",
                        )?;
                        self.saw_reasoning_delta = true;
                        emitted.push(AdapterEvent::ReasoningDelta(delta.to_owned()));
                    }
                }
            }
            "item.completed" => {
                if let Some(item) = val.get("item") {
                    match item.get("type").and_then(Value::as_str) {
                        Some("agent_message" | "message") => {
                            if let Some(text) = extract_codex_item_text(item) {
                                if !text.is_empty() {
                                    if !self.completed_text.is_empty() {
                                        append_bounded(
                                            &mut self.completed_text,
                                            "\n",
                                            self.max_final_text_bytes,
                                            "final_text",
                                        )?;
                                    }
                                    append_bounded(
                                        &mut self.completed_text,
                                        &text,
                                        self.max_final_text_bytes,
                                        "final_text",
                                    )?;
                                    if !self.saw_text_delta {
                                        emitted.push(AdapterEvent::OutputDelta(text));
                                    }
                                }
                            }
                        }
                        Some("reasoning") => {
                            if let Some(text) = extract_codex_item_text(item) {
                                if !text.is_empty() {
                                    if !self.completed_reasoning.is_empty() {
                                        append_bounded(
                                            &mut self.completed_reasoning,
                                            "\n",
                                            self.max_reasoning_bytes,
                                            "reasoning_text",
                                        )?;
                                    }
                                    append_bounded(
                                        &mut self.completed_reasoning,
                                        &text,
                                        self.max_reasoning_bytes,
                                        "reasoning_text",
                                    )?;
                                    if !self.saw_reasoning_delta {
                                        emitted.push(AdapterEvent::ReasoningDelta(text));
                                    }
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
            "turn.completed" => {
                if let Some(usage_val) = val.get("usage") {
                    if let Some(usage) = parse_codex_usage(usage_val) {
                        self.usage = Some(usage);
                    }
                    if let Some(win) = usage_val
                        .get("context_window")
                        .and_then(Value::as_u64)
                        .filter(|&w| w > 0)
                    {
                        self.context_window = Some(win);
                    }
                }
                if let Some(win) = val
                    .get("context_window")
                    .and_then(Value::as_u64)
                    .filter(|&w| w > 0)
                {
                    self.context_window = Some(win);
                }
            }
            "turn.failed" | "error" => {
                let msg = val
                    .get("error")
                    .and_then(|e| {
                        e.get("message")
                            .and_then(Value::as_str)
                            .or_else(|| e.as_str())
                    })
                    .or_else(|| val.get("message").and_then(Value::as_str))
                    .unwrap_or("Codex CLI reported turn failure");
                self.error_message = Some(msg.to_owned());
            }
            _ => {}
        }
        Ok(emitted)
    }
}

fn extract_codex_item_text(item: &Value) -> Option<String> {
    if let Some(text) = item.get("text").and_then(Value::as_str) {
        return Some(text.to_owned());
    }
    if let Some(content) = item.get("content").and_then(Value::as_str) {
        return Some(content.to_owned());
    }
    if let Some(arr) = item.get("content").and_then(Value::as_array) {
        let mut out = String::new();
        for part in arr {
            if let Some(t) = part.get("text").and_then(Value::as_str) {
                out.push_str(t);
            }
        }
        if !out.is_empty() {
            return Some(out);
        }
    }
    None
}

fn parse_codex_usage(val: &Value) -> Option<TokenUsage> {
    let obj = val.as_object()?;
    let input_tokens = obj.get("input_tokens").and_then(Value::as_u64).unwrap_or(0);
    let output_tokens = obj
        .get("output_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cached = obj
        .get("cached_input_tokens")
        .or_else(|| obj.get("cache_read_input_tokens"))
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
impl AgentAdapter for CodexAdapter {
    fn kind(&self) -> AdapterKind {
        AdapterKind::Codex
    }

    fn model_id(&self) -> &str {
        &self.config.model_id
    }

    fn supports_enforced_readonly_plan(&self) -> bool {
        true
    }

    fn persists_sessions_durably(&self) -> bool {
        // Codex CLI persists thread state on disk and resumes via `codex exec resume`.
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
            extra_allowed_env_keys: CODEX_ALLOWED_ENV_KEYS.to_vec(),
            extra_env: Vec::new(),
            timeout: req.timeout,
            max_stdout_line_bytes: None,
            max_stdout_total_bytes: Some(self.config.max_stdout_total_bytes),
        };

        let mut acc = CodexStreamAccumulator::with_limits(
            self.config.max_final_text_bytes,
            self.config.max_reasoning_bytes,
        );
        let outcome =
            run_managed_process(spec, cancel, &events, |line| acc.handle_line(&line)).await?;

        if let Some(err_msg) = acc.error_message {
            return Err(AdapterError::BackendFailure(err_msg));
        }

        if !outcome.status.success() {
            return Err(non_zero_exit_error(
                "codex",
                outcome.status,
                &outcome.stderr_excerpt,
            ));
        }

        let final_text = if !acc.completed_text.is_empty() {
            acc.completed_text
        } else {
            acc.streamed_text
        };

        if acc.parsed_json_events == 0 && final_text.is_empty() {
            return Err(AdapterError::ParseError(
                "Codex CLI produced no parseable JSONL output".to_owned(),
            ));
        }

        let reasoning_text = if !acc.completed_reasoning.is_empty() {
            Some(acc.completed_reasoning)
        } else if !acc.streamed_reasoning.is_empty() {
            Some(acc.streamed_reasoning)
        } else {
            None
        };

        let context_window = acc.context_window.or(self.config.context_window_tokens);
        let context_metric = acc
            .usage
            .and_then(|u| {
                // In OpenAI/Codex responses `cached_input_tokens` is a subset of `input_tokens`.
                let used = u.input_tokens.max(u.cache_read_input_tokens);
                context_window.and_then(|win| exact_context_metric(used, win))
            })
            .unwrap_or_else(|| {
                self.estimator
                    .record_turn(req.generation, prompt_bytes, final_text.len())
            });

        let session_handle = acc.thread_id.or(req.session_handle);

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

    use super::{CodexAdapter, CodexConfig, CodexStreamAccumulator};
    use crate::adapter::{AdapterEvent, AdapterInvokeRequest};
    use crate::adapters::exact_context_metric;

    #[test]
    fn codex_args_enforce_readonly_sandbox_and_resume() {
        let adapter = CodexAdapter::new(CodexConfig {
            model_id: "o4-mini".to_owned(),
            pass_model_flag: true,
            ..CodexConfig::default()
        });

        let req = AdapterInvokeRequest {
            run_id: "run-1".to_owned(),
            generation: 1,
            execution_mode: ExecutionMode::ReadOnlyPlan,
            prompt: "plan".to_owned(),
            system_skills_block: None,
            session_handle: Some("thread-abc".to_owned()),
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
                "exec",
                "--sandbox",
                "read-only",
                "--model",
                "o4-mini",
                "resume",
                "--json",
                "thread-abc",
                "-",
            ]
        );
    }

    #[test]
    fn codex_parses_jsonl_fixture_with_thread_id_and_usage() {
        let mut acc = CodexStreamAccumulator::default();
        let mut events = Vec::new();
        let fixture = [
            r#"{"type":"thread.started","thread_id":"thr_0195a"}"#,
            r#"{"type":"item.completed","item":{"id":"i1","type":"reasoning","text":"checking files"}}"#,
            r#"{"type":"item.completed","item":{"id":"i2","type":"agent_message","text":"All checks passed."}}"#,
            r#"{"type":"turn.completed","usage":{"input_tokens":12000,"cached_input_tokens":8000,"output_tokens":320,"context_window":120000}}"#,
        ];

        for line in fixture {
            events.extend(acc.handle_line(line).expect("line ok"));
        }

        assert_eq!(acc.thread_id.as_deref(), Some("thr_0195a"));
        assert_eq!(acc.completed_text, "All checks passed.");
        assert_eq!(acc.completed_reasoning, "checking files");
        assert_eq!(
            events,
            vec![
                AdapterEvent::ReasoningDelta("checking files".to_owned()),
                AdapterEvent::OutputDelta("All checks passed.".to_owned()),
            ]
        );
        assert_eq!(
            acc.usage,
            Some(TokenUsage {
                input_tokens: 12000,
                output_tokens: 320,
                cache_creation_input_tokens: 0,
                cache_read_input_tokens: 8000,
            })
        );
        assert_eq!(
            exact_context_metric(12000, acc.context_window.expect("window")),
            Some(ContextMetric::Exact { pct: 10.0 })
        );
    }

    #[test]
    fn codex_rejects_conflicting_policy_extra_args() {
        let bad = CodexConfig {
            extra_args: vec!["--dangerously-bypass-approvals-and-sandbox".to_owned()],
            ..CodexConfig::default()
        };
        assert!(CodexAdapter::try_new(bad).is_err());

        let bad2 = CodexConfig {
            extra_args: vec!["--sandbox=danger-full-access".to_owned()],
            ..CodexConfig::default()
        };
        assert!(CodexAdapter::try_new(bad2).is_err());

        // REQ-076 R3: `--ephemeral` disables disk session persistence and must be rejected.
        let bad_ephemeral = CodexConfig {
            extra_args: vec!["--ephemeral".to_owned()],
            ..CodexConfig::default()
        };
        assert!(CodexAdapter::try_new(bad_ephemeral).is_err());

        let bad_ephemeral_eq = CodexConfig {
            extra_args: vec!["--ephemeral=true".to_owned()],
            ..CodexConfig::default()
        };
        assert!(CodexAdapter::try_new(bad_ephemeral_eq).is_err());
    }
}
