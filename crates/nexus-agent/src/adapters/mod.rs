//! Concrete `AgentAdapter` implementations and shared utilities (`ADR-003`, `TASK-010`).

pub mod claude_code;
pub mod codex;
pub mod gemini;
pub mod generic_command;
pub mod openai_compatible;

use std::path::PathBuf;
use std::process::ExitStatus;
use std::sync::{Arc, Mutex};

use nexus_protocol::{AdapterKind, ContextMetric, DomainError, ExecutionMode};
use tokio::sync::mpsc;

use crate::adapter::{AdapterError, AdapterEvent, AgentAdapter};
use crate::daemon::AgentDaemonConfig;

pub use claude_code::{ClaudeCodeAdapter, ClaudeCodeConfig, DEFAULT_CLAUDE_MODEL_ID};
pub use codex::{CodexAdapter, CodexConfig, DEFAULT_CODEX_MODEL_ID};
pub use gemini::{DEFAULT_GEMINI_MODEL_ID, GeminiAdapter, GeminiConfig};
pub use generic_command::{
    DEFAULT_GENERIC_MODEL_ID, GenericCommandAdapter, GenericCommandConfig, GenericStdinMode,
};
pub use openai_compatible::{
    DEFAULT_OPENAI_COMPAT_MODEL_ID, DEFAULT_OPENAI_CONTEXT_WINDOW_TOKENS, OpenAiCompatibleAdapter,
    OpenAiCompatibleConfig, SseLineParser, ThinkChunk, ThinkTagSplitter,
    build_chat_completions_url,
};

/// Default heuristic context window byte budget (~128k tokens at 4 bytes/token) used when an
/// adapter does not report exact token accounting (`ASM-003`).
pub const DEFAULT_ESTIMATED_CONTEXT_WINDOW_BYTES: usize = 512 * 1024;

/// Maximum UTF-8 byte length permitted for an adapter's accumulated final reply (`256 KiB`,
/// matching hub `MAX_MESSAGE_BYTES`, `REQ-052 R4`).
pub const MAX_ADAPTER_FINAL_TEXT_BYTES: usize = 256 * 1024;

/// Maximum UTF-8 byte length permitted for an adapter's accumulated reasoning trace (`256 KiB`,
/// `REQ-052 R4`).
pub const MAX_ADAPTER_REASONING_BYTES: usize = 256 * 1024;

/// Maximum stderr diagnostic excerpt length included in `AdapterError::BackendFailure`.
const MAX_STDERR_ERROR_CHARS: usize = 1024;

/// Appends `chunk` into `buf` ONLY if the resulting byte length stays within `limit`
/// (`REQ-052 R4`). Returns `AdapterError::ParseError` BEFORE mutating `buf` when exceeded.
pub fn append_bounded(
    buf: &mut String,
    chunk: &str,
    limit: usize,
    field_name: &str,
) -> Result<(), AdapterError> {
    if buf.len().saturating_add(chunk.len()) > limit {
        return Err(AdapterError::ParseError(format!(
            "adapter {field_name} exceeded maximum limit of {limit} bytes"
        )));
    }
    buf.push_str(chunk);
    Ok(())
}

/// Validates vendor CLI `extra_args` against flags that conflict with enforced read-only planning,
/// output wire framing, or session resume control (`REQ-052 R2`).
pub fn validate_vendor_extra_args(
    vendor: &str,
    extra_args: &[String],
    forbidden_flags: &[&str],
) -> Result<(), DomainError> {
    for arg in extra_args {
        let trimmed = arg.trim();
        for &flag in forbidden_flags {
            let exact = trimmed == flag;
            let assigned = trimmed
                .strip_prefix(flag)
                .is_some_and(|rest| rest.starts_with('='));
            if exact || assigned {
                return Err(DomainError::validation(format!(
                    "--adapter-arg '{trimmed}' conflicts with managed {vendor} policy flag '{flag}'."
                )));
            }
        }
    }
    Ok(())
}

#[derive(Debug)]
struct EstimatedState {
    generation: u64,
    cumulative_bytes: usize,
    turns: u32,
}

/// Thread-safe heuristic context usage estimator for adapters lacking exact token counters.
#[derive(Debug)]
pub struct EstimatedContextTracker {
    window_bytes: usize,
    state: Mutex<EstimatedState>,
}

impl EstimatedContextTracker {
    /// Creates an estimator with [`DEFAULT_ESTIMATED_CONTEXT_WINDOW_BYTES`].
    #[must_use]
    pub fn new_default() -> Self {
        Self::new(DEFAULT_ESTIMATED_CONTEXT_WINDOW_BYTES)
    }

    /// Creates an estimator with a custom byte window budget.
    #[must_use]
    pub fn new(window_bytes: usize) -> Self {
        Self {
            window_bytes: window_bytes.max(1),
            state: Mutex::new(EstimatedState {
                generation: 0,
                cumulative_bytes: 0,
                turns: 0,
            }),
        }
    }

    /// Records one completed turn in `generation` and returns the updated `Estimated` metric.
    /// Automatically resets counters when `generation` advances (e.g., after a handoff).
    #[must_use]
    pub fn record_turn(
        &self,
        generation: u64,
        prompt_bytes: usize,
        output_bytes: usize,
    ) -> ContextMetric {
        let Ok(mut guard) = self.state.lock() else {
            return ContextMetric::Estimated { pct: 0.0, turns: 1 };
        };
        if guard.generation != generation {
            guard.generation = generation;
            guard.cumulative_bytes = 0;
            guard.turns = 0;
        }
        guard.cumulative_bytes = guard
            .cumulative_bytes
            .saturating_add(prompt_bytes)
            .saturating_add(output_bytes);
        guard.turns = guard.turns.saturating_add(1);
        let pct = ((guard.cumulative_bytes as f64 / self.window_bytes as f64) * 100.0)
            .clamp(0.0, 100.0) as f32;
        ContextMetric::Estimated {
            pct,
            turns: guard.turns,
        }
    }
}

/// Computes a finite, clamped `ContextMetric::Exact` from `used_tokens / context_window`.
#[must_use]
pub fn exact_context_metric(used_tokens: u64, context_window: u64) -> Option<ContextMetric> {
    if context_window == 0 {
        return None;
    }
    let raw = (used_tokens as f64 / context_window as f64) * 100.0;
    if !raw.is_finite() {
        return None;
    }
    Some(ContextMetric::Exact {
        pct: raw.clamp(0.0, 100.0) as f32,
    })
}

/// Composes the stdin prompt passed to CLI adapters, injecting SHA-256-verified skills and
/// read-only planning reminders without hitting Windows 32 KiB command-line length limits.
#[must_use]
pub fn compose_cli_prompt(
    system_skills_block: Option<&str>,
    execution_mode: ExecutionMode,
    prompt: &str,
) -> String {
    let mut sections = Vec::new();
    if let Some(skills) = system_skills_block.map(str::trim).filter(|s| !s.is_empty()) {
        sections.push(format!("### Assigned Skills (SHA-256 Verified)\n{skills}"));
    }
    if execution_mode == ExecutionMode::ReadOnlyPlan {
        sections.push(
            "### Execution Mode: READ_ONLY_PLAN\nEnforced read-only planning phase. Do not mutate files or run destructive shell commands."
                .to_owned(),
        );
    }
    sections.push(prompt.to_owned());
    sections.join("\n\n")
}

/// Best-effort async send of an [`AdapterEvent`] without failing if the consumer dropped early.
pub async fn emit_event(tx: &mpsc::Sender<AdapterEvent>, event: AdapterEvent) {
    let _ = tx.send(event).await;
}

/// Formats a structured [`AdapterError::BackendFailure`] for a non-zero child exit status.
#[must_use]
pub fn non_zero_exit_error(
    adapter_name: &str,
    status: ExitStatus,
    stderr_excerpt: &str,
) -> AdapterError {
    let code_str = status
        .code()
        .map_or_else(|| "signal".to_owned(), |c| c.to_string());
    let trimmed = stderr_excerpt.trim();
    if trimmed.is_empty() {
        AdapterError::BackendFailure(format!("{adapter_name} exited with status {code_str}"))
    } else {
        let excerpt: String = trimmed.chars().take(MAX_STDERR_ERROR_CHARS).collect();
        AdapterError::BackendFailure(format!(
            "{adapter_name} exited with status {code_str}: {excerpt}"
        ))
    }
}

/// Constructs the concrete [`AgentAdapter`] specified by [`AgentDaemonConfig`] (`ADR-003`).
pub fn build_adapter(config: &AgentDaemonConfig) -> Result<Arc<dyn AgentAdapter>, DomainError> {
    let explicit_model = config
        .model_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    match config.adapter_kind {
        AdapterKind::ClaudeCode => {
            let pass_model_flag = explicit_model.is_some();
            let model_id = explicit_model.unwrap_or_else(|| DEFAULT_CLAUDE_MODEL_ID.to_owned());
            let binary = config
                .adapter_binary
                .clone()
                .unwrap_or_else(|| PathBuf::from("claude"));
            let adapter = ClaudeCodeAdapter::try_new(ClaudeCodeConfig {
                binary,
                model_id,
                pass_model_flag,
                context_window_override: config.context_window_tokens,
                extra_args: config.adapter_args.clone(),
                ..ClaudeCodeConfig::default()
            })?;
            Ok(Arc::new(adapter))
        }
        AdapterKind::Codex => {
            let pass_model_flag = explicit_model.is_some();
            let model_id = explicit_model.unwrap_or_else(|| DEFAULT_CODEX_MODEL_ID.to_owned());
            let binary = config
                .adapter_binary
                .clone()
                .unwrap_or_else(|| PathBuf::from("codex"));
            let adapter = CodexAdapter::try_new(CodexConfig {
                binary,
                model_id,
                pass_model_flag,
                context_window_tokens: config.context_window_tokens,
                extra_args: config.adapter_args.clone(),
                ..CodexConfig::default()
            })?;
            Ok(Arc::new(adapter))
        }
        AdapterKind::Gemini => {
            let pass_model_flag = explicit_model.is_some();
            let model_id = explicit_model.unwrap_or_else(|| DEFAULT_GEMINI_MODEL_ID.to_owned());
            let binary = config
                .adapter_binary
                .clone()
                .unwrap_or_else(|| PathBuf::from("gemini"));
            let adapter = GeminiAdapter::try_new(GeminiConfig {
                binary,
                model_id,
                pass_model_flag,
                context_window_tokens: config.context_window_tokens,
                extra_args: config.adapter_args.clone(),
                ..GeminiConfig::default()
            })?;
            Ok(Arc::new(adapter))
        }
        AdapterKind::OpenAiCompatible => {
            let base_url = config.base_url.clone().ok_or_else(|| {
                DomainError::validation(
                    "--base-url is required when --adapter open-ai-compatible is selected.",
                )
            })?;
            let model_id =
                explicit_model.unwrap_or_else(|| DEFAULT_OPENAI_COMPAT_MODEL_ID.to_owned());
            let adapter = OpenAiCompatibleAdapter::try_new(OpenAiCompatibleConfig {
                base_url,
                model_id,
                api_key: config.openai_api_key.clone(),
                context_window_tokens: config
                    .context_window_tokens
                    .unwrap_or(DEFAULT_OPENAI_CONTEXT_WINDOW_TOKENS),
                tls_ca: config.tls_ca.clone(),
                session_store_dir: config.session_store_dir.clone(),
                ..OpenAiCompatibleConfig::new("", "")
            })?;
            Ok(Arc::new(adapter))
        }
        AdapterKind::GenericCommand => {
            let program = config.adapter_binary.clone().ok_or_else(|| {
                DomainError::validation(
                    "--adapter-bin is required when --adapter generic-command is selected.",
                )
            })?;
            let model_id = explicit_model.unwrap_or_else(|| DEFAULT_GENERIC_MODEL_ID.to_owned());
            let readonly_sandbox_command = (!config.readonly_sandbox_command.is_empty())
                .then(|| config.readonly_sandbox_command.clone());
            let stdin_mode = if config.generic_json_stdin {
                GenericStdinMode::JsonEnvelope
            } else {
                GenericStdinMode::PromptText
            };
            let adapter = GenericCommandAdapter::try_new(GenericCommandConfig {
                program,
                args: config.adapter_args.clone(),
                model_id,
                stdin_mode,
                readonly_sandbox_command,
                extra_env: Vec::new(),
                ..GenericCommandConfig::new("", Vec::new())
            })?;
            Ok(Arc::new(adapter))
        }
    }
}

#[cfg(test)]
mod tests {
    use nexus_protocol::ContextMetric;

    use super::{
        EstimatedContextTracker, append_bounded, exact_context_metric, validate_vendor_extra_args,
    };

    #[test]
    fn estimated_tracker_accumulates_and_resets_on_new_generation() {
        let tracker = EstimatedContextTracker::new(1000);
        let m1 = tracker.record_turn(1, 100, 150);
        assert_eq!(
            m1,
            ContextMetric::Estimated {
                pct: 25.0,
                turns: 1
            }
        );

        let m2 = tracker.record_turn(1, 200, 50);
        assert_eq!(
            m2,
            ContextMetric::Estimated {
                pct: 50.0,
                turns: 2
            }
        );

        let m3 = tracker.record_turn(2, 100, 0);
        assert_eq!(
            m3,
            ContextMetric::Estimated {
                pct: 10.0,
                turns: 1
            }
        );
    }

    #[test]
    fn exact_metric_clamps_and_rejects_zero_window() {
        assert_eq!(exact_context_metric(50, 0), None);
        assert_eq!(
            exact_context_metric(250, 1000),
            Some(ContextMetric::Exact { pct: 25.0 })
        );
        assert_eq!(
            exact_context_metric(2000, 1000),
            Some(ContextMetric::Exact { pct: 100.0 })
        );
    }

    #[test]
    fn append_bounded_enforces_limit_before_mutation() {
        let mut buf = "hello".to_owned();
        append_bounded(&mut buf, "!", 6, "final_text").expect("fits");
        assert_eq!(buf, "hello!");
        let err = append_bounded(&mut buf, "x", 6, "final_text").expect_err("exceeds");
        assert!(err.to_string().contains("final_text"));
        assert_eq!(buf, "hello!");
    }

    #[test]
    fn validate_vendor_extra_args_blocks_exact_and_equals_flags() {
        assert!(
            validate_vendor_extra_args(
                "claude",
                &["--max-turns".to_owned()],
                &["--permission-mode"]
            )
            .is_ok()
        );
        assert!(
            validate_vendor_extra_args(
                "claude",
                &[
                    "--permission-mode".to_owned(),
                    "bypassPermissions".to_owned()
                ],
                &["--permission-mode"],
            )
            .is_err()
        );
        assert!(
            validate_vendor_extra_args(
                "claude",
                &["--permission-mode=bypassPermissions".to_owned()],
                &["--permission-mode"],
            )
            .is_err()
        );
    }
}
