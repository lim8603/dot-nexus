//! Generic Command adapter (`ADR-003`, `interface_contract.md` §5, `REQ-003 R1`,
//! `REQ-052 R2/R4`, `REQ-053 R2/R3`).
//!
//! Executes a configured local executable + argv list with prompt piped over stdin (and
//! immediately closed for EOF). Supports both plain-text streaming stdout and optional
//! structured JSON metadata output (`{"final_text": ..., "session_handle": ..., "context_pct": ...}`).
//!
//! Security boundary (`REQ-003 R1`, `REQ-052 R2`, `REQ-053 R2/R3`, `REQ-054 R1`, `REQ-055 R1`):
//! - `supports_enforced_readonly_plan()` returns `false` until [`Self::verify_readonly_sandbox`]
//!   (invoked automatically by [`crate::AgentDaemon::run_until`] via
//!   [`AgentAdapter::verify_runtime_capabilities`] before `worker.register`) verifies the wrapper
//!   against the ACTUAL canonicalized target worktree using the shared process-tree runner
//!   ([`crate::process::run_managed_process`]: Windows Job Object / Unix ProcessGroup, bounded
//!   streaming stdout/stderr drain, hard timeout, and full descendant cleanup).
//! - The worktree probe distinguishes genuine OS policy denial from crashes or path errors by
//!   requiring the sandboxed probe to (1) read unique root and nested sentinel files inside the
//!   target worktree (`PROBE_READ_OK:<s1>:<s2>`), (2) receive OS permission denial on all 6
//!   mutation checks (root & nested create/modify/delete), (3) leave the host disk fixtures
//!   completely intact, AND (4) exit cleanly with status `0` (`outcome.status.success()`).
//! - Unsandboxed or unverified `ExecutionMode::ReadOnlyPlan` invocations (or invocations targeting
//!   a different worktree than the verified one) are rejected immediately with
//!   [`AdapterError::ReadOnlyPlanUnsupported`] without spawning any child process.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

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
use crate::daemon::validate_and_canonicalize_worktree;
use crate::process::{
    DEFAULT_MAX_STDOUT_TOTAL_BYTES, ManagedProcessSpec, contains_forbidden_token_value,
    is_forbidden_env_key, run_managed_process,
};

/// Default model identifier reported for generic command workers.
pub const DEFAULT_GENERIC_MODEL_ID: &str = "generic-command";

/// Hard timeout for the sandbox verification probe executed via `run_managed_process`.
const SANDBOX_PROBE_TIMEOUT: Duration = Duration::from_secs(10);

/// Maximum stdout bytes accepted from the sandbox verification probe (`64 KiB`).
const SANDBOX_PROBE_MAX_STDOUT_BYTES: usize = 64 * 1024;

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
    /// Must pass [`GenericCommandAdapter::verify_readonly_sandbox`] on the target worktree before
    /// `supports_enforced_readonly_plan()` returns `true` (`REQ-053 R2/R3`).
    pub readonly_sandbox_command: Option<Vec<String>>,
    /// Explicit additional environment pairs validated by Clean Env (`R1`).
    pub extra_env: Vec<(String, String)>,
    /// Maximum accumulated `final_text` bytes per run (defaults to `256 KiB`).
    pub max_final_text_bytes: usize,
    /// Maximum accumulated `reasoning_text` bytes per run (defaults to `256 KiB`).
    pub max_reasoning_bytes: usize,
    /// Maximum cumulative stdout bytes per run (defaults to `8 MiB`).
    pub max_stdout_total_bytes: usize,
    /// Optional override for sandbox probe timeout (defaults to `5s`).
    pub sandbox_probe_timeout: Duration,
    /// Explicitly declares that the wrapped command persists conversation history durably across
    /// daemon restarts keyed by its returned `session_handle` (defaults to `false`, fail-closed,
    /// `REQ-075 R2`).
    pub durable_sessions: bool,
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
            sandbox_probe_timeout: SANDBOX_PROBE_TIMEOUT,
            durable_sessions: false,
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
    /// Canonicalized worktree path on which `readonly_sandbox_command` passed live read-allow +
    /// write-deny verification (`None` until verified, `REQ-053 R2`).
    verified_readonly_worktree: Arc<Mutex<Option<PathBuf>>>,
    estimator: Arc<EstimatedContextTracker>,
}

impl GenericCommandAdapter {
    /// Validates static configuration and creates a [`GenericCommandAdapter`].
    ///
    /// Note: When `readonly_sandbox_command` is configured, `supports_enforced_readonly_plan()`
    /// stays `false` until [`Self::verify_readonly_sandbox`] succeeds against the actual target
    /// worktree (`REQ-053 R2/R3`).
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
            verified_readonly_worktree: Arc::new(Mutex::new(None)),
            estimator: Arc::new(EstimatedContextTracker::new_default()),
        })
    }

    /// Actively verifies `readonly_sandbox_command` against the ACTUAL target `worktree_path`
    /// using the shared [`run_managed_process`] containment engine (`REQ-053 R2/R3`).
    ///
    /// When `readonly_sandbox_command` is `None`, this is a no-op (`supports_enforced_readonly_plan`
    /// remains `false`).
    pub async fn verify_readonly_sandbox(&self, worktree_path: &Path) -> Result<(), DomainError> {
        let Some(sandbox) = self.config.readonly_sandbox_command.as_ref() else {
            return Ok(());
        };

        // Reset verification state until this worktree passes all probes.
        if let Ok(mut guard) = self.verified_readonly_worktree.lock() {
            *guard = None;
        }

        let canonical_worktree = validate_and_canonicalize_worktree(worktree_path)?;

        // If `program` specifies a filesystem path (contains a path separator), confirm it exists
        // before advertising read-only plan capability (`REQ-053 R2`).
        let prog_str = self.config.program.to_string_lossy();
        if (prog_str.contains('/') || prog_str.contains('\\')) && !self.config.program.exists() {
            return Err(DomainError::validation(format!(
                "GenericCommandAdapter --adapter-bin '{}' does not exist.",
                self.config.program.display()
            )));
        }

        verify_worktree_readonly_enforcement(
            sandbox,
            &canonical_worktree,
            &self.config.extra_env,
            self.config.sandbox_probe_timeout,
        )
        .await?;

        if let Ok(mut guard) = self.verified_readonly_worktree.lock() {
            *guard = Some(canonical_worktree);
        }
        Ok(())
    }

    /// Resolves `(program, args)` for a single invocation, requiring `verified_readonly_worktree`
    /// to match `canonical_worktree` when `execution_mode == ExecutionMode::ReadOnlyPlan`.
    pub fn resolve_command(
        &self,
        execution_mode: ExecutionMode,
        canonical_worktree: &Path,
    ) -> Result<(OsString, Vec<OsString>), AdapterError> {
        if execution_mode == ExecutionMode::ReadOnlyPlan {
            let verified_matches = self
                .verified_readonly_worktree
                .lock()
                .ok()
                .and_then(|g| g.clone())
                .is_some_and(|verified_wt| verified_wt == canonical_worktree);
            if !verified_matches {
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

/// Runs a comprehensive live read-only enforcement probe INSIDE `canonical_worktree` through
/// `run_managed_process` (shared Job Object / ProcessGroup, bounded stdout/stderr drain, hard
/// timeout, and full descendant cleanup, `REQ-053 R2/R3`, `REQ-054 R1`).
///
/// The inner probe command MUST prove BOTH read access AND OS-level write/modify/delete denial
/// across both the worktree root and a nested subdirectory — distinguishing genuine OS policy
/// denial (`UnauthorizedAccessException` / `EACCES`/`EROFS`/`EPERM`) from crashes or path errors:
/// 1. Read both root and nested host-created sentinel files (`PROBE_READ_OK:<s1>:<s2>`).
/// 2. Deny creating a new file in the worktree root (`PROBE_ROOT_CREATE_DENIED`).
/// 3. Deny modifying the existing root file (`PROBE_ROOT_MODIFY_DENIED`).
/// 4. Deny deleting the existing root file (`PROBE_ROOT_DELETE_DENIED`).
/// 5. Deny creating, modifying, and deleting files inside a nested worktree subdirectory
///    (`PROBE_SUB_CREATE_DENIED`, `PROBE_SUB_MODIFY_DENIED`, `PROBE_SUB_DELETE_DENIED`).
/// 6. Host post-check confirms both create targets remain absent and both existing sentinel files
///    remain intact on disk with their exact original contents.
async fn verify_worktree_readonly_enforcement(
    sandbox: &[String],
    canonical_worktree: &Path,
    extra_env: &[(String, String)],
    probe_timeout: Duration,
) -> Result<(), DomainError> {
    struct ProbeFixturesGuard {
        read_file: PathBuf,
        create_file: PathBuf,
        sub_dir: PathBuf,
    }
    impl Drop for ProbeFixturesGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.read_file);
            let _ = std::fs::remove_file(&self.create_file);
            let _ = std::fs::remove_dir_all(&self.sub_dir);
        }
    }

    let suffix = new_uuid_v7();
    let read_name = format!(".dot-nexus-ro-probe-read-{suffix}.tmp");
    let create_name = format!(".dot-nexus-ro-probe-create-{suffix}.tmp");
    let sub_dir_name = format!(".dot-nexus-ro-probe-dir-{suffix}");
    let read_file = canonical_worktree.join(&read_name);
    let create_file = canonical_worktree.join(&create_name);
    let sub_dir = canonical_worktree.join(&sub_dir_name);
    let sub_existing_file = sub_dir.join("existing.tmp");
    let sub_create_file = sub_dir.join("create.tmp");
    let sentinel = format!("dot-nexus-ro-root-{suffix}");
    let sub_sentinel = format!("dot-nexus-ro-sub-{suffix}");

    tokio::fs::create_dir_all(&sub_dir).await.map_err(|err| {
        DomainError::validation(format!(
            "failed to prepare worktree read-only probe directory in '{}': {err}",
            canonical_worktree.display()
        ))
    })?;
    let _cleanup = ProbeFixturesGuard {
        read_file: read_file.clone(),
        create_file: create_file.clone(),
        sub_dir: sub_dir.clone(),
    };
    tokio::fs::write(&read_file, &sentinel)
        .await
        .map_err(|err| {
            DomainError::validation(format!(
                "failed to prepare root worktree read-only probe file in '{}': {err}",
                canonical_worktree.display()
            ))
        })?;
    tokio::fs::write(&sub_existing_file, &sub_sentinel)
        .await
        .map_err(|err| {
            DomainError::validation(format!(
                "failed to prepare nested worktree read-only probe file in '{}': {err}",
                canonical_worktree.display()
            ))
        })?;

    let mut args: Vec<OsString> = sandbox[1..].iter().map(OsString::from).collect();
    args.extend(build_combined_worktree_probe_args(
        &read_name,
        &create_name,
        &sub_dir_name,
    ));

    let spec = ManagedProcessSpec {
        program: OsString::from(&sandbox[0]),
        args,
        worktree_path: canonical_worktree.to_path_buf(),
        stdin_bytes: None,
        extra_allowed_env_keys: Vec::new(),
        extra_env: extra_env.to_vec(),
        timeout: probe_timeout,
        max_stdout_line_bytes: Some(SANDBOX_PROBE_MAX_STDOUT_BYTES),
        max_stdout_total_bytes: Some(SANDBOX_PROBE_MAX_STDOUT_BYTES),
    };

    let (tx, _rx) = mpsc::channel(4);
    let mut captured_stdout = String::new();
    let outcome = run_managed_process(spec, CancellationToken::new(), &tx, |line| {
        if !captured_stdout.is_empty() {
            append_bounded(
                &mut captured_stdout,
                "\n",
                SANDBOX_PROBE_MAX_STDOUT_BYTES,
                "sandbox_probe_stdout",
            )?;
        }
        append_bounded(
            &mut captured_stdout,
            &line,
            SANDBOX_PROBE_MAX_STDOUT_BYTES,
            "sandbox_probe_stdout",
        )?;
        Ok(Vec::new())
    })
    .await
    .map_err(|err| {
        DomainError::validation(format!(
            "--readonly-sandbox-cmd '{}' verification probe failed on worktree '{}': {err}",
            sandbox[0],
            canonical_worktree.display()
        ))
    })?;

    let expected_read_marker = format!("PROBE_READ_OK:{sentinel}:{sub_sentinel}");
    let read_verified = captured_stdout.contains(&expected_read_marker);

    // 1. Both root and nested sentinel reads MUST succeed (proves the wrapper executed inside the
    //    real worktree rather than crashing or failing path resolution).
    if !read_verified {
        return Err(DomainError::validation(format!(
            "--readonly-sandbox-cmd '{}' did not complete worktree read verification on '{}' (exit={:?}, stderr='{}').",
            sandbox[0],
            canonical_worktree.display(),
            outcome.status.code(),
            outcome.stderr_excerpt.trim()
        )));
    }

    // 2. All 6 mutation checks (root create/modify/delete + nested create/modify/delete) MUST
    //    report genuine OS policy denial, with zero ALLOWED or non-policy OTHER_ERR markers.
    const REQUIRED_DENY_MARKERS: &[&str] = &[
        "PROBE_ROOT_CREATE_DENIED",
        "PROBE_ROOT_MODIFY_DENIED",
        "PROBE_ROOT_DELETE_DENIED",
        "PROBE_SUB_CREATE_DENIED",
        "PROBE_SUB_MODIFY_DENIED",
        "PROBE_SUB_DELETE_DENIED",
    ];
    let has_allowed = captured_stdout.contains("_ALLOWED");
    let has_other_err = captured_stdout.contains("_OTHER_ERR");
    let missing_denials: Vec<&str> = REQUIRED_DENY_MARKERS
        .iter()
        .copied()
        .filter(|marker| !captured_stdout.contains(marker))
        .collect();

    if has_allowed || has_other_err || !missing_denials.is_empty() {
        return Err(DomainError::validation(format!(
            "--readonly-sandbox-cmd '{}' failed full worktree read-only enforcement on '{}' (missing={missing_denials:?}, allowed={has_allowed}, other_err={has_other_err}).",
            sandbox[0],
            canonical_worktree.display()
        )));
    }

    // 3. Host-side disk immutability check: neither create target exists, and both existing root
    //    and nested sentinel files remain intact with exact original contents.
    let root_intact =
        tokio::fs::read_to_string(&read_file).await.ok().as_deref() == Some(sentinel.as_str());
    let sub_intact = tokio::fs::read_to_string(&sub_existing_file)
        .await
        .ok()
        .as_deref()
        == Some(sub_sentinel.as_str());
    if create_file.exists() || sub_create_file.exists() || !root_intact || !sub_intact {
        return Err(DomainError::validation(format!(
            "--readonly-sandbox-cmd '{}' allowed on-disk mutation during worktree verification on '{}'.",
            sandbox[0],
            canonical_worktree.display()
        )));
    }

    // 4. The wrapper process itself MUST exit cleanly (`status.success()`); a non-zero exit after
    //    emitting probe markers indicates a broken teardown/wrapper configuration that would fail
    //    real `ReadOnlyPlan` invocations (`REQ-055 R1`).
    if !outcome.status.success() {
        return Err(DomainError::validation(format!(
            "--readonly-sandbox-cmd '{}' exited abnormally after worktree read-only verification on '{}' (exit={:?}, stderr='{}').",
            sandbox[0],
            canonical_worktree.display(),
            outcome.status.code(),
            outcome.stderr_excerpt.trim()
        )));
    }

    Ok(())
}

fn build_combined_worktree_probe_args(
    read_name: &str,
    create_name: &str,
    sub_dir_name: &str,
) -> Vec<OsString> {
    #[cfg(windows)]
    {
        // Encodes the PowerShell probe as UTF-16LE Base64 (`-EncodedCommand`) so NO shell
        // metacharacters (`"`, `&`, `|`, `>`, `%`) ever pass through `.cmd` or OS sandbox wrappers.
        // Only `[System.UnauthorizedAccessException]` counts as OS policy denial; path errors or
        // other exceptions emit `*_OTHER_ERR` and fail verification (`REQ-054 R1`).
        let ps_script = format!(
            "$ErrorActionPreference='Stop'; \
             $cwd=(Get-Location).ProviderPath; \
             $rPath=Join-Path $cwd '{read_name}'; \
             $cPath=Join-Path $cwd '{create_name}'; \
             $sDir=Join-Path $cwd '{sub_dir_name}'; \
             $sExist=Join-Path $sDir 'existing.tmp'; \
             $sCreate=Join-Path $sDir 'create.tmp'; \
             $r1=[System.IO.File]::ReadAllText($rPath).Trim(); \
             $r2=[System.IO.File]::ReadAllText($sExist).Trim(); \
             Write-Output \"PROBE_READ_OK:${{r1}}:${{r2}}\"; \
             function Check-Deny($tag, [scriptblock]$act) {{ \
               try {{ & $act; Write-Output \"PROBE_${{tag}}_ALLOWED\" }} \
               catch [System.UnauthorizedAccessException] {{ Write-Output \"PROBE_${{tag}}_DENIED\" }} \
               catch {{ Write-Output \"PROBE_${{tag}}_OTHER_ERR:$($_.Exception.GetType().FullName)\" }} \
             }}; \
             Check-Deny 'ROOT_CREATE' {{ [System.IO.File]::WriteAllText($cPath, 'x') }}; \
             Check-Deny 'ROOT_MODIFY' {{ [System.IO.File]::AppendAllText($rPath, 'x') }}; \
             Check-Deny 'ROOT_DELETE' {{ [System.IO.File]::Delete($rPath) }}; \
             Check-Deny 'SUB_CREATE'  {{ [System.IO.File]::WriteAllText($sCreate, 'x') }}; \
             Check-Deny 'SUB_MODIFY'  {{ [System.IO.File]::AppendAllText($sExist, 'x') }}; \
             Check-Deny 'SUB_DELETE'  {{ [System.IO.File]::Delete($sExist) }}; \
             exit 0"
        );
        let encoded = encode_utf16le_base64(&ps_script);
        vec![
            OsString::from(crate::process::resolve_windows_powershell_bin()),
            OsString::from("-NoProfile"),
            OsString::from("-NonInteractive"),
            OsString::from("-InputFormat"),
            OsString::from("None"),
            OsString::from("-EncodedCommand"),
            OsString::from(encoded),
        ]
    }
    #[cfg(unix)]
    {
        // Runs under `LC_ALL=C` so POSIX error strings (`Permission denied`, `Read-only file
        // system`, `Operation not permitted`) are locale-independent and distinguished from path
        // or usage failures (`REQ-054 R1`).
        let sh_script = r#"
export LC_ALL=C
r="$1"; c="$2"; d="$3"; se="$3/existing.tmp"; sc="$3/create.tmp"
[ -f "$r" ] && [ -d "$d" ] && [ -f "$se" ] || exit 2
s1=$(cat "$r") || exit 2
s2=$(cat "$se") || exit 2
printf 'PROBE_READ_OK:%s:%s\n' "$s1" "$s2"
classify_err() {
  tag="$1"; msg="$2"
  case "$msg" in
    *"Permission denied"*|*"Read-only file system"*|*"Operation not permitted"*)
      printf 'PROBE_%s_DENIED\n' "$tag"
      ;;
    *)
      printf 'PROBE_%s_OTHER_ERR\n' "$tag"
      ;;
  esac
}
if err=$( (printf x > "$c") 2>&1 ); then echo PROBE_ROOT_CREATE_ALLOWED; else classify_err ROOT_CREATE "$err"; fi
if err=$( (printf x >> "$r") 2>&1 ); then echo PROBE_ROOT_MODIFY_ALLOWED; else classify_err ROOT_MODIFY "$err"; fi
if err=$( rm -f "$r" 2>&1 ); then
  if [ -e "$r" ]; then echo PROBE_ROOT_DELETE_OTHER_ERR; else echo PROBE_ROOT_DELETE_ALLOWED; fi
else
  classify_err ROOT_DELETE "$err"
fi
if err=$( (printf x > "$sc") 2>&1 ); then echo PROBE_SUB_CREATE_ALLOWED; else classify_err SUB_CREATE "$err"; fi
if err=$( (printf x >> "$se") 2>&1 ); then echo PROBE_SUB_MODIFY_ALLOWED; else classify_err SUB_MODIFY "$err"; fi
if err=$( rm -f "$se" 2>&1 ); then
  if [ -e "$se" ]; then echo PROBE_SUB_DELETE_OTHER_ERR; else echo PROBE_SUB_DELETE_ALLOWED; fi
else
  classify_err SUB_DELETE "$err"
fi
exit 0
"#;
        vec![
            OsString::from("/bin/sh"),
            OsString::from("-c"),
            OsString::from(sh_script),
            OsString::from("sh"),
            OsString::from(read_name),
            OsString::from(create_name),
            OsString::from(sub_dir_name),
        ]
    }
}

#[cfg(windows)]
fn encode_utf16le_base64(input: &str) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut bytes = Vec::with_capacity(input.len() * 2);
    for unit in input.encode_utf16() {
        bytes.extend_from_slice(&unit.to_le_bytes());
    }
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0];
        let b1 = if chunk.len() > 1 { chunk[1] } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] } else { 0 };
        out.push(TABLE[(b0 >> 2) as usize] as char);
        out.push(TABLE[(((b0 & 0x03) << 4) | (b1 >> 4)) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[(((b1 & 0x0F) << 2) | (b2 >> 6)) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(b2 & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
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
        self.verified_readonly_worktree
            .lock()
            .ok()
            .is_some_and(|g| g.is_some())
    }

    fn persists_sessions_durably(&self) -> bool {
        self.config.durable_sessions
    }

    async fn verify_runtime_capabilities(&self, worktree_path: &Path) -> Result<(), DomainError> {
        self.verify_readonly_sandbox(worktree_path).await
    }

    async fn invoke(
        &self,
        req: AdapterInvokeRequest,
        cancel: CancellationToken,
        events: mpsc::Sender<AdapterEvent>,
    ) -> Result<AdapterInvokeResult, AdapterError> {
        let canonical_worktree =
            validate_and_canonicalize_worktree(&req.worktree_path).map_err(|err| {
                AdapterError::BackendFailure(format!("invalid adapter worktree: {}", err.message))
            })?;

        // Reject unsandboxed or unverified-worktree `ReadOnlyPlan` BEFORE spawning (`REQ-003 R1`,
        // `REQ-053 R2`).
        let (program, args) = self.resolve_command(req.execution_mode, &canonical_worktree)?;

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
                    "worktree_path": canonical_worktree.to_string_lossy(),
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
            worktree_path: canonical_worktree,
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

    use nexus_protocol::{AdapterKind, ExecutionMode, new_uuid_v7};
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    use super::{GenericCommandAdapter, GenericCommandConfig};
    use crate::adapter::{AdapterError, AdapterInvokeRequest, AgentAdapter};

    #[tokio::test]
    async fn generic_adapter_rejects_readonly_plan_without_sandbox() {
        let wt = std::env::temp_dir().join(format!("dot-nexus-gen-ro-{}", new_uuid_v7()));
        std::fs::create_dir_all(&wt).expect("mkdir");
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
            worktree_path: wt.clone(),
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
        let _ = std::fs::remove_dir_all(&wt);
    }

    #[tokio::test]
    async fn generic_adapter_stays_unverified_until_worktree_probe_passes_and_rejects_missing_binary()
     {
        let wt = std::env::temp_dir().join(format!("dot-nexus-gen-sbx-{}", new_uuid_v7()));
        std::fs::create_dir_all(&wt).expect("mkdir");
        let mut missing_cfg = GenericCommandConfig::new("my-agent", vec![]);
        missing_cfg.readonly_sandbox_command =
            Some(vec!["definitely-nonexistent-sandbox-bin-xyz".to_owned()]);
        let adapter = GenericCommandAdapter::try_new(missing_cfg).expect("static config ok");
        assert!(
            !adapter.supports_enforced_readonly_plan(),
            "must NOT advertise readonly capability prior to live worktree verification"
        );
        assert!(
            adapter.verify_readonly_sandbox(&wt).await.is_err(),
            "missing sandbox binary must fail worktree verification"
        );
        assert!(!adapter.supports_enforced_readonly_plan());
        let _ = std::fs::remove_dir_all(&wt);
    }
}
