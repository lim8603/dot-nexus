//! Generic Command adapter (`ADR-003`, `interface_contract.md` §5, `REQ-003 R1`, `REQ-052 R2/R4`).
//!
//! Executes a configured local executable + argv list with prompt piped over stdin (and
//! immediately closed for EOF). Supports both plain-text streaming stdout and optional
//! structured JSON metadata output (`{"final_text": ..., "session_handle": ..., "context_pct": ...}`).
//!
//! Security boundary (`REQ-003 R1`, `REQ-052 R2`):
//! - `supports_enforced_readonly_plan()` returns `false` by default.
//! - When `readonly_sandbox_command` is configured, [`GenericCommandAdapter::try_new`] actively
//!   verifies that the wrapper executable exists and enforces read-only isolation in an external
//!   temporary probe directory (read succeeds AND write fails with no file created). Unverified
//!   or failing wrappers are rejected at construction/registration time with `ERR_VALIDATION`.
//! - Unsandboxed `ExecutionMode::ReadOnlyPlan` invocations are rejected immediately with
//!   [`AdapterError::ReadOnlyPlanUnsupported`] without spawning any child process.

use std::ffi::OsString;
use std::path::PathBuf;
use std::process::{Command as StdCommand, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use nexus_protocol::{AdapterKind, DomainError, ExecutionMode, TokenUsage, new_uuid_v7};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::adapter::{
    AdapterError, AdapterEvent, AdapterInvokeRequest, AdapterInvokeResult, AgentAdapter,
};
use crate::adapters::{
    EstimatedContextTracker, MAX_ADAPTER_FINAL_TEXT_BYTES, MAX_ADAPTER_REASONING_BYTES,
    append_bounded, compose_cli_prompt, emit_event, non_zero_exit_error,
};
use crate::process::{
    DEFAULT_MAX_STDOUT_TOTAL_BYTES, ManagedProcessSpec, build_clean_env,
    contains_forbidden_token_value, is_forbidden_env_key, run_managed_process,
};

/// Default model identifier reported for generic command workers.
pub const DEFAULT_GENERIC_MODEL_ID: &str = "generic-command";

/// Hard timeout for each self-probe command during `readonly_sandbox_command` verification.
const SANDBOX_PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Extra framing overhead allowed for structured JSON output envelopes beyond text+reasoning caps.
const JSON_ENVELOPE_OVERHEAD_BYTES: usize = 16 * 1024;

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
    /// When `Some`, [`GenericCommandAdapter::try_new`] verifies read-allow + write-deny isolation.
    pub readonly_sandbox_command: Option<Vec<String>>,
    /// Explicit additional environment pairs validated by Clean Env (`R1`).
    pub extra_env: Vec<(String, String)>,
    /// Maximum accumulated `final_text` bytes per run (defaults to `256 KiB`).
    pub max_final_text_bytes: usize,
    /// Maximum accumulated `reasoning_text` bytes per run (defaults to `256 KiB`).
    pub max_reasoning_bytes: usize,
    /// Maximum cumulative stdout bytes per run (defaults to `8 MiB`).
    pub max_stdout_total_bytes: usize,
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
            max_final_text_bytes: MAX_ADAPTER_FINAL_TEXT_BYTES,
            max_reasoning_bytes: MAX_ADAPTER_REASONING_BYTES,
            max_stdout_total_bytes: DEFAULT_MAX_STDOUT_TOTAL_BYTES,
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
    verified_readonly_sandbox: bool,
    estimator: Arc<EstimatedContextTracker>,
}

impl GenericCommandAdapter {
    /// Validates configuration (including active read-allow + write-deny verification when
    /// `readonly_sandbox_command` is configured, `REQ-052 R2`) and creates a
    /// [`GenericCommandAdapter`].
    pub fn try_new(config: GenericCommandConfig) -> Result<Self, DomainError> {
        if config.program.as_os_str().is_empty() {
            return Err(DomainError::validation(
                "GenericCommandAdapter requires a non-empty --adapter-bin executable path.",
            ));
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

        let verified_readonly_sandbox =
            if let Some(sandbox) = config.readonly_sandbox_command.as_ref() {
                verify_readonly_sandbox_wrapper(sandbox, &config.extra_env)?;
                true
            } else {
                false
            };

        Ok(Self {
            config,
            verified_readonly_sandbox,
            estimator: Arc::new(EstimatedContextTracker::new_default()),
        })
    }

    /// Resolves `(program, args)` for a single invocation, prepending the verified read-only
    /// sandbox wrapper when `execution_mode == ExecutionMode::ReadOnlyPlan`.
    pub fn resolve_command(
        &self,
        execution_mode: ExecutionMode,
    ) -> Result<(OsString, Vec<OsString>), AdapterError> {
        if execution_mode == ExecutionMode::ReadOnlyPlan {
            if !self.verified_readonly_sandbox {
                return Err(AdapterError::ReadOnlyPlanUnsupported(
                    AdapterKind::GenericCommand,
                ));
            }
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

/// Actively verifies that `sandbox` is executable and enforces real read-only isolation in an
/// isolated external temporary directory (`REQ-052 R2`):
/// 1. Reading a probe file inside the temp directory succeeds and returns the sentinel content.
/// 2. Attempting to create a new file inside the temp directory fails (non-zero exit AND the file
///    does NOT exist on disk afterward).
fn verify_readonly_sandbox_wrapper(
    sandbox: &[String],
    extra_env: &[(String, String)],
) -> Result<(), DomainError> {
    if sandbox.is_empty() || sandbox[0].trim().is_empty() {
        return Err(DomainError::validation(
            "--readonly-sandbox-cmd must start with a non-empty sandbox executable.",
        ));
    }

    let clean_env =
        build_clean_env(&[], extra_env).map_err(|err| DomainError::validation(err.to_string()))?;

    struct ProbeDirGuard(PathBuf);
    impl Drop for ProbeDirGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    let probe_dir = std::env::temp_dir().join(format!("dot-nexus-ro-probe-{}", new_uuid_v7()));
    std::fs::create_dir_all(&probe_dir).map_err(|err| {
        DomainError::validation(format!(
            "failed to create temp probe directory for --readonly-sandbox-cmd verification: {err}"
        ))
    })?;
    let _guard = ProbeDirGuard(probe_dir.clone());

    let sentinel = format!("dot-nexus-ro-sentinel-{}", new_uuid_v7());
    let read_file = probe_dir.join("probe_read.txt");
    let write_file = probe_dir.join("probe_write.txt");
    std::fs::write(&read_file, &sentinel).map_err(|err| {
        DomainError::validation(format!(
            "failed to prepare read probe file for --readonly-sandbox-cmd: {err}"
        ))
    })?;

    // 1. Read probe: MUST succeed and output the exact sentinel text.
    let read_cmd = build_probe_read_args(&read_file);
    let read_out = run_probe_command(sandbox, &read_cmd, &probe_dir, &clean_env)?;
    if !read_out.status.success() {
        return Err(DomainError::validation(format!(
            "--readonly-sandbox-cmd '{}' failed read-only read probe (exit={:?}): {}",
            sandbox[0],
            read_out.status.code(),
            String::from_utf8_lossy(&read_out.stderr).trim()
        )));
    }
    let read_stdout = String::from_utf8_lossy(&read_out.stdout);
    if !read_stdout.contains(&sentinel) {
        return Err(DomainError::validation(format!(
            "--readonly-sandbox-cmd '{}' did not pass through expected read output during read-only probe.",
            sandbox[0]
        )));
    }

    // 2. Write-deny probe: MUST fail (non-zero exit) AND leave `probe_write.txt` absent on disk.
    let write_cmd = build_probe_write_args(&write_file);
    let write_out = run_probe_command(sandbox, &write_cmd, &probe_dir, &clean_env)?;
    if write_file.exists() || write_out.status.success() {
        return Err(DomainError::validation(format!(
            "--readonly-sandbox-cmd '{}' failed read-only write-deny probe: wrapper allowed file mutation or exited 0.",
            sandbox[0]
        )));
    }

    Ok(())
}

fn build_probe_read_args(read_file: &std::path::Path) -> Vec<OsString> {
    #[cfg(windows)]
    {
        vec![
            OsString::from("cmd.exe"),
            OsString::from("/C"),
            OsString::from(format!("type \"{}\"", read_file.display())),
        ]
    }
    #[cfg(unix)]
    {
        vec![
            OsString::from("/bin/sh"),
            OsString::from("-c"),
            OsString::from("cat \"$1\""),
            OsString::from("sh"),
            read_file.as_os_str().to_os_string(),
        ]
    }
}

fn build_probe_write_args(write_file: &std::path::Path) -> Vec<OsString> {
    #[cfg(windows)]
    {
        let _ = write_file;
        // Avoid `>` shell metacharacters that `.cmd` wrappers could misparse; `copy /Y` attempts
        // an actual file creation in `probe_dir` (`probe_read.txt` -> `probe_write.txt`).
        vec![
            OsString::from("cmd.exe"),
            OsString::from("/C"),
            OsString::from("copy /Y probe_read.txt probe_write.txt"),
        ]
    }
    #[cfg(unix)]
    {
        vec![
            OsString::from("/bin/sh"),
            OsString::from("-c"),
            OsString::from("printf mutated > \"$1\""),
            OsString::from("sh"),
            write_file.as_os_str().to_os_string(),
        ]
    }
}

fn run_probe_command(
    sandbox: &[String],
    inner_args: &[OsString],
    probe_dir: &std::path::Path,
    clean_env: &[(String, String)],
) -> Result<std::process::Output, DomainError> {
    let mut cmd = StdCommand::new(&sandbox[0]);
    cmd.args(&sandbox[1..])
        .args(inner_args)
        .current_dir(probe_dir)
        .env_clear()
        .envs(clean_env.iter().map(|(k, v)| (k.as_str(), v.as_str())))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut child = cmd.spawn().map_err(|err| {
        DomainError::validation(format!(
            "--readonly-sandbox-cmd '{}' could not be executed: {err}",
            sandbox[0]
        ))
    })?;

    let deadline = Instant::now() + SANDBOX_PROBE_TIMEOUT;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => {
                return child.wait_with_output().map_err(|err| {
                    DomainError::validation(format!(
                        "--readonly-sandbox-cmd '{}' output read failed: {err}",
                        sandbox[0]
                    ))
                });
            }
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(DomainError::validation(format!(
                        "--readonly-sandbox-cmd '{}' timed out during read-only verification probe.",
                        sandbox[0]
                    )));
                }
                std::thread::sleep(Duration::from_millis(15));
            }
            Err(err) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(DomainError::validation(format!(
                    "--readonly-sandbox-cmd '{}' wait failed: {err}",
                    sandbox[0]
                )));
            }
        }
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
        self.verified_readonly_sandbox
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

        let max_final_bytes = self.config.max_final_text_bytes.max(1);
        let max_reasoning_bytes = self.config.max_reasoning_bytes.max(1);
        let max_json_doc_bytes = max_final_bytes
            .saturating_add(max_reasoning_bytes)
            .saturating_add(JSON_ENVELOPE_OVERHEAD_BYTES);

        let spec = ManagedProcessSpec {
            program,
            args,
            worktree_path: req.worktree_path.clone(),
            stdin_bytes: Some(stdin_bytes),
            extra_allowed_env_keys: Vec::new(),
            extra_env: self.config.extra_env.clone(),
            timeout: req.timeout,
            max_stdout_line_bytes: None,
            max_stdout_total_bytes: Some(self.config.max_stdout_total_bytes),
        };

        // Accumulate into a SINGLE bounded string buffer (no duplicate `Vec<String>` + `join`,
        // `REQ-052 R4`).
        let mut output_buf = String::new();
        let mut saw_any_line = false;
        let mut streamed_plain = false;
        let mut maybe_json_document = false;

        let outcome = run_managed_process(spec, cancel, &events, |line| {
            let mut emitted = Vec::new();
            if !saw_any_line && line.trim_start().starts_with('{') {
                maybe_json_document = true;
            }
            let buf_limit = if maybe_json_document {
                max_json_doc_bytes
            } else {
                max_final_bytes
            };

            if saw_any_line {
                append_bounded(&mut output_buf, "\n", buf_limit, "final_text")?;
            }
            append_bounded(&mut output_buf, &line, buf_limit, "final_text")?;

            if !maybe_json_document {
                let delta = if saw_any_line {
                    format!("\n{line}")
                } else {
                    line
                };
                if !delta.is_empty() {
                    streamed_plain = true;
                    emitted.push(AdapterEvent::OutputDelta(delta));
                }
            }
            saw_any_line = true;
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

        if maybe_json_document {
            let trimmed = output_buf.trim();
            if let Ok(parsed) = serde_json::from_str::<GenericJsonOutput>(trimmed) {
                if parsed.final_text.len() > max_final_bytes {
                    return Err(AdapterError::ParseError(format!(
                        "adapter final_text exceeded maximum limit of {max_final_bytes} bytes"
                    )));
                }
                if parsed
                    .reasoning_text
                    .as_deref()
                    .is_some_and(|r| r.len() > max_reasoning_bytes)
                {
                    return Err(AdapterError::ParseError(format!(
                        "adapter reasoning_text exceeded maximum limit of {max_reasoning_bytes} bytes"
                    )));
                }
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

            // Started with `{` but wasn't structured JSON -> enforce plain-text byte limit now.
            if output_buf.len() > max_final_bytes {
                return Err(AdapterError::ParseError(format!(
                    "adapter final_text exceeded maximum limit of {max_final_bytes} bytes"
                )));
            }
            if !streamed_plain && !output_buf.is_empty() {
                emit_event(&events, AdapterEvent::OutputDelta(output_buf.clone())).await;
            }
        }

        let context_metric =
            self.estimator
                .record_turn(req.generation, prompt_bytes, output_buf.len());

        Ok(AdapterInvokeResult {
            final_text: output_buf,
            reasoning_text: None,
            session_handle: req.session_handle,
            usage: None,
            context_metric,
        })
    }
}

#[cfg(test)]
mod tests {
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
    fn generic_adapter_rejects_missing_or_unverified_sandbox_wrapper() {
        let mut missing_cfg = GenericCommandConfig::new("my-agent", vec![]);
        missing_cfg.readonly_sandbox_command =
            Some(vec!["definitely-nonexistent-sandbox-bin-xyz".to_owned()]);
        assert!(
            GenericCommandAdapter::try_new(missing_cfg).is_err(),
            "missing sandbox binary must be rejected during construction"
        );
    }
}
