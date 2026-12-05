//! Generic Command adapter (`ADR-003`, `interface_contract.md` §5, `REQ-003 R1`).
//!
//! Executes a configured local executable + argv list with prompt piped over stdin (and
//! immediately closed for EOF). Supports both plain-text streaming stdout and optional
//! structured JSON metadata output (`{"final_text": ..., "session_handle": ..., "context_pct": ...}`).
//!
//! Security boundary (`REQ-003 R1`):
//! - `supports_enforced_readonly_plan()` returns `false` by default.
//! - Only when an explicit OS-enforced read-only sandbox wrapper (`readonly_sandbox_command`,
//!   e.g. `["bwrap", "--ro-bind", "/", "/", "--"]`) is configured does it return `true` and wrap
//!   `ExecutionMode::ReadOnlyPlan` invocations inside that sandbox.
//! - Unsandboxed `ExecutionMode::ReadOnlyPlan` invocations are rejected immediately with
//!   [`AdapterError::ReadOnlyPlanUnsupported`] without spawning any child process.

use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use nexus_protocol::{AdapterKind, DomainError, ExecutionMode, TokenUsage};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::adapter::{
    AdapterError, AdapterEvent, AdapterInvokeRequest, AdapterInvokeResult, AgentAdapter,
};
use crate::adapters::{
    EstimatedContextTracker, compose_cli_prompt, emit_event, non_zero_exit_error,
};
use crate::process::{
    ManagedProcessSpec, contains_forbidden_token_value, is_forbidden_env_key, run_managed_process,
};

/// Default model identifier reported for generic command workers.
pub const DEFAULT_GENERIC_MODEL_ID: &str = "generic-command";

/// How prompts are delivered over stdin to a [`GenericCommandAdapter`] child process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GenericStdinMode {
    /// Writes plain composed prompt text to stdin and closes EOF.
    #[default]
    PromptText,
    /// Writes a structured JSON envelope (`run_id`, `generation`, `execution_mode`,
    /// `prompt`, `system_skills_block`, `session_handle`, `worktree_path`) to stdin and closes EOF.
    JsonEnvelope,
}

/// Configuration for [`GenericCommandAdapter`].
#[derive(Debug, Clone)]
pub struct GenericCommandConfig {
    /// Executable program path or name (never passed through a shell).
    pub program: PathBuf,
    /// Fixed argv entries passed to `program`.
    pub args: Vec<String>,
    /// Model identifier reported to the hub.
    pub model_id: String,
    /// Stdin wire format (`PromptText` or `JsonEnvelope`).
    pub stdin_mode: GenericStdinMode,
    /// Optional OS-enforced read-only sandbox command prefix (e.g. `bwrap --ro-bind / / --`).
    /// When `None`, `supports_enforced_readonly_plan()` returns `false` (`REQ-003 R1`).
    pub readonly_sandbox_command: Option<Vec<String>>,
    /// Explicit additional environment pairs validated by Clean Env (`R1`).
    pub extra_env: Vec<(String, String)>,
}

impl GenericCommandConfig {
    /// Creates a minimal configuration for running `program` with `args`.
    #[must_use]
    pub fn new(program: impl Into<PathBuf>, args: Vec<String>) -> Self {
        Self {
            program: program.into(),
            args,
            model_id: DEFAULT_GENERIC_MODEL_ID.to_owned(),
            stdin_mode: GenericStdinMode::PromptText,
            readonly_sandbox_command: None,
            extra_env: Vec::new(),
        }
    }
}

/// Optional structured JSON output schema recognized on stdout from generic wrappers.
#[derive(Debug, Deserialize)]
struct GenericJsonOutput {
    final_text: String,
    #[serde(default)]
    reasoning_text: Option<String>,
    #[serde(default)]
    session_handle: Option<String>,
    #[serde(default)]
    usage: Option<TokenUsage>,
    #[serde(default)]
    context_pct: Option<f32>,
}

/// Concrete [`AgentAdapter`] for custom scripts, air-gapped CLI wrappers, and E2E test harnesses.
#[derive(Debug)]
pub struct GenericCommandAdapter {
    config: GenericCommandConfig,
    estimator: Arc<EstimatedContextTracker>,
}

impl GenericCommandAdapter {
    /// Validates configuration and creates a [`GenericCommandAdapter`].
    pub fn try_new(config: GenericCommandConfig) -> Result<Self, DomainError> {
        if config.program.as_os_str().is_empty() {
            return Err(DomainError::validation(
                "GenericCommandAdapter requires a non-empty --adapter-bin executable path.",
            ));
        }
        if let Some(sandbox) = config.readonly_sandbox_command.as_ref() {
            if sandbox.is_empty() || sandbox[0].trim().is_empty() {
                return Err(DomainError::validation(
                    "--readonly-sandbox-cmd must start with a non-empty sandbox executable.",
                ));
            }
        }
        for (k, v) in &config.extra_env {
            if is_forbidden_env_key(k) {
                return Err(DomainError::validation(format!(
                    "GenericCommandAdapter extra_env cannot set forbidden hub variable '{k}'."
                )));
            }
            if contains_forbidden_token_value(v) {
                return Err(DomainError::validation(format!(
                    "GenericCommandAdapter extra_env variable '{k}' cannot contain a dot-nexus token."
                )));
            }
        }
        Ok(Self {
            config,
            estimator: Arc::new(EstimatedContextTracker::new_default()),
        })
    }

    /// Resolves `(program, args)` for a single invocation, prepending the configured read-only
    /// sandbox wrapper when `execution_mode == ExecutionMode::ReadOnlyPlan`.
    pub fn resolve_command(
        &self,
        execution_mode: ExecutionMode,
    ) -> Result<(OsString, Vec<OsString>), AdapterError> {
        if execution_mode == ExecutionMode::ReadOnlyPlan {
            let Some(sandbox) = self
                .config
                .readonly_sandbox_command
                .as_ref()
                .filter(|v| !v.is_empty())
            else {
                return Err(AdapterError::ReadOnlyPlanUnsupported(
                    AdapterKind::GenericCommand,
                ));
            };
            let program = OsString::from(&sandbox[0]);
            let mut args: Vec<OsString> = sandbox[1..].iter().map(OsString::from).collect();
            args.push(self.config.program.clone().into_os_string());
            args.extend(self.config.args.iter().map(OsString::from));
            return Ok((program, args));
        }

        let program = self.config.program.clone().into_os_string();
        let args = self.config.args.iter().map(OsString::from).collect();
        Ok((program, args))
    }
}

#[async_trait]
impl AgentAdapter for GenericCommandAdapter {
    fn kind(&self) -> AdapterKind {
        AdapterKind::GenericCommand
    }

    fn model_id(&self) -> &str {
        &self.config.model_id
    }

    fn supports_enforced_readonly_plan(&self) -> bool {
        self.config
            .readonly_sandbox_command
            .as_ref()
            .is_some_and(|v| !v.is_empty() && !v[0].trim().is_empty())
    }

    async fn invoke(
        &self,
        req: AdapterInvokeRequest,
        cancel: CancellationToken,
        events: mpsc::Sender<AdapterEvent>,
    ) -> Result<AdapterInvokeResult, AdapterError> {
        // Reject unsandboxed `ReadOnlyPlan` BEFORE touching process execution (`REQ-003 R1`).
        let (program, args) = self.resolve_command(req.execution_mode)?;

        let stdin_bytes = match self.config.stdin_mode {
            GenericStdinMode::PromptText => compose_cli_prompt(
                req.system_skills_block.as_deref(),
                req.execution_mode,
                &req.prompt,
            )
            .into_bytes(),
            GenericStdinMode::JsonEnvelope => {
                let envelope = json!({
                    "run_id": req.run_id,
                    "generation": req.generation,
                    "execution_mode": req.execution_mode,
                    "prompt": req.prompt,
                    "system_skills_block": req.system_skills_block,
                    "session_handle": req.session_handle,
                    "worktree_path": req.worktree_path.to_string_lossy(),
                });
                serde_json::to_vec(&envelope).map_err(|err| {
                    AdapterError::BackendFailure(format!(
                        "failed to encode generic adapter JSON stdin envelope: {err}"
                    ))
                })?
            }
        };
        let prompt_bytes = stdin_bytes.len();

        let spec = ManagedProcessSpec {
            program,
            args,
            worktree_path: req.worktree_path.clone(),
            stdin_bytes: Some(stdin_bytes),
            extra_allowed_env_keys: Vec::new(),
            extra_env: self.config.extra_env.clone(),
            timeout: req.timeout,
        };

        let mut lines: Vec<String> = Vec::new();
        let mut streamed_plain = false;
        let mut maybe_json_document = false;

        let outcome = run_managed_process(spec, cancel, &events, |line| {
            let mut emitted = Vec::new();
            if lines.is_empty() && line.trim_start().starts_with('{') {
                maybe_json_document = true;
            }
            if !maybe_json_document {
                let delta = if lines.is_empty() {
                    line.clone()
                } else {
                    format!("\n{line}")
                };
                if !delta.is_empty() {
                    streamed_plain = true;
                    emitted.push(AdapterEvent::OutputDelta(delta));
                }
            }
            lines.push(line);
            Ok(emitted)
        })
        .await?;

        if !outcome.status.success() {
            return Err(non_zero_exit_error(
                "generic-command",
                outcome.status,
                &outcome.stderr_excerpt,
            ));
        }

        let joined = lines.join("\n");
        let trimmed = joined.trim();

        if maybe_json_document {
            if let Ok(parsed) = serde_json::from_str::<GenericJsonOutput>(trimmed) {
                if let Some(reasoning) = parsed.reasoning_text.as_deref().filter(|s| !s.is_empty())
                {
                    emit_event(&events, AdapterEvent::ReasoningDelta(reasoning.to_owned())).await;
                }
                if !parsed.final_text.is_empty() {
                    emit_event(
                        &events,
                        AdapterEvent::OutputDelta(parsed.final_text.clone()),
                    )
                    .await;
                }
                let context_metric = parsed
                    .context_pct
                    .filter(|pct| pct.is_finite() && (0.0..=100.0).contains(pct))
                    .map(|pct| nexus_protocol::ContextMetric::Exact { pct })
                    .unwrap_or_else(|| {
                        self.estimator.record_turn(
                            req.generation,
                            prompt_bytes,
                            parsed.final_text.len(),
                        )
                    });
                return Ok(AdapterInvokeResult {
                    final_text: parsed.final_text,
                    reasoning_text: parsed.reasoning_text,
                    session_handle: parsed.session_handle.or(req.session_handle),
                    usage: parsed.usage,
                    context_metric,
                });
            }
            // Started with `{` but wasn't a structured GenericJsonOutput — emit plain text delta.
            if !streamed_plain && !joined.is_empty() {
                emit_event(&events, AdapterEvent::OutputDelta(joined.clone())).await;
            }
        }

        let context_metric = self
            .estimator
            .record_turn(req.generation, prompt_bytes, joined.len());

        Ok(AdapterInvokeResult {
            final_text: joined,
            reasoning_text: None,
            session_handle: req.session_handle,
            usage: None,
            context_metric,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::time::Duration;

    use nexus_protocol::{AdapterKind, ExecutionMode};
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    use super::{GenericCommandAdapter, GenericCommandConfig};
    use crate::adapter::{AdapterError, AdapterInvokeRequest, AgentAdapter};

    #[tokio::test]
    async fn generic_adapter_rejects_readonly_plan_without_sandbox() {
        let adapter = GenericCommandAdapter::try_new(GenericCommandConfig::new("echo", vec![]))
            .expect("valid config");
        assert!(!adapter.supports_enforced_readonly_plan());

        let (tx, mut rx) = mpsc::channel(4);
        let req = AdapterInvokeRequest {
            run_id: "run-ro".to_owned(),
            generation: 1,
            execution_mode: ExecutionMode::ReadOnlyPlan,
            prompt: "draft plan".to_owned(),
            system_skills_block: None,
            session_handle: None,
            worktree_path: std::env::temp_dir(),
            timeout: Duration::from_secs(5),
        };
        let err = adapter
            .invoke(req, CancellationToken::new(), tx)
            .await
            .expect_err("unsandboxed generic adapter must reject ReadOnlyPlan");
        assert!(matches!(
            err,
            AdapterError::ReadOnlyPlanUnsupported(AdapterKind::GenericCommand)
        ));
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn generic_adapter_wraps_sandbox_command_when_configured() {
        let mut cfg = GenericCommandConfig::new("my-agent", vec!["--flag".to_owned()]);
        cfg.readonly_sandbox_command = Some(vec![
            "bwrap".to_owned(),
            "--ro-bind".to_owned(),
            "/".to_owned(),
            "/".to_owned(),
            "--".to_owned(),
        ]);
        let adapter = GenericCommandAdapter::try_new(cfg).expect("valid sandboxed config");
        assert!(adapter.supports_enforced_readonly_plan());

        let (prog, args) = adapter
            .resolve_command(ExecutionMode::ReadOnlyPlan)
            .expect("sandboxed command");
        assert_eq!(prog.to_string_lossy(), "bwrap");
        let args_str: Vec<String> = args
            .into_iter()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            args_str,
            vec!["--ro-bind", "/", "/", "--", "my-agent", "--flag"]
        );

        let (norm_prog, norm_args) = adapter
            .resolve_command(ExecutionMode::Normal)
            .expect("normal command");
        assert_eq!(norm_prog, PathBuf::from("my-agent").into_os_string());
        assert_eq!(norm_args.len(), 1);
    }
}
