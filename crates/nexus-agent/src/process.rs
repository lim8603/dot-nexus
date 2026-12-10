//! Safe child-process execution, Clean Env isolation, canonical worktree validation,
//! stdin EOF closing, bounded streaming output, and process-tree cancellation
//! (`ADR-003`, `interface_contract.md` §5, `R1`, `R7`, `REQ-052 R1/R3/R4`).

use std::collections::HashSet;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::time::Duration;

#[cfg(windows)]
use process_wrap::tokio::JobObject;
#[cfg(unix)]
use process_wrap::tokio::ProcessGroup;
use process_wrap::tokio::{KillOnDrop, TokioChildWrapper, TokioCommandWrap};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::adapter::{AdapterError, AdapterEvent};
use crate::daemon::validate_and_canonicalize_worktree;

/// Maximum stderr bytes retained for diagnostic failure messages (`64 KiB`).
const MAX_CAPTURED_STDERR_BYTES: usize = 64 * 1024;

/// Default maximum single stdout line length accepted during streaming reads (`2 MiB`).
pub const DEFAULT_MAX_STDOUT_LINE_BYTES: usize = 2 * 1024 * 1024;

/// Default maximum cumulative stdout bytes accepted per single process run (`8 MiB`, `REQ-052 R4`).
pub const DEFAULT_MAX_STDOUT_TOTAL_BYTES: usize = 8 * 1024 * 1024;

/// Maximum time to wait for graceful `SIGTERM` exit on Unix before escalating to `SIGKILL`.
#[cfg(unix)]
const UNIX_SIGTERM_GRACE: Duration = Duration::from_millis(300);

/// Common OS environment variables safe to inherit by default across adapters (`R1`).
const BASE_SAFE_ENV_KEYS: &[&str] = &[
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "TERM",
    "TZ",
    "TMPDIR",
    "TEMP",
    "TMP",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_CACHE_HOME",
    "XDG_STATE_HOME",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "NO_PROXY",
    "no_proxy",
    #[cfg(windows)]
    "SystemRoot",
    #[cfg(windows)]
    "SYSTEMROOT",
    #[cfg(windows)]
    "SystemDrive",
    #[cfg(windows)]
    "SYSTEMDRIVE",
    #[cfg(windows)]
    "WINDIR",
    #[cfg(windows)]
    "COMSPEC",
    #[cfg(windows)]
    "PATHEXT",
    #[cfg(windows)]
    "USERPROFILE",
    #[cfg(windows)]
    "HOMEDRIVE",
    #[cfg(windows)]
    "HOMEPATH",
    #[cfg(windows)]
    "APPDATA",
    #[cfg(windows)]
    "LOCALAPPDATA",
    #[cfg(windows)]
    "ALLUSERSPROFILE",
    #[cfg(windows)]
    "PUBLIC",
    #[cfg(windows)]
    "PROGRAMDATA",
    #[cfg(windows)]
    "PROGRAMFILES",
    #[cfg(windows)]
    "PROGRAMFILES(X86)",
    #[cfg(windows)]
    "COMMONPROGRAMFILES",
    #[cfg(windows)]
    "NUMBER_OF_PROCESSORS",
    #[cfg(windows)]
    "PROCESSOR_ARCHITECTURE",
    #[cfg(windows)]
    "OS",
    #[cfg(windows)]
    "COMPUTERNAME",
    #[cfg(windows)]
    "USERNAME",
];

/// Hub-secret prefixes and names that must NEVER leak into child adapter processes (`R1`).
const FORBIDDEN_ENV_KEY_PREFIXES: &[&str] = &["NEXUS_", "DOT_NEXUS_", "DNX_"];

/// Hub token prefixes that must NEVER appear inside child process environment values (`R1`).
const FORBIDDEN_TOKEN_VALUE_PREFIXES: &[&str] = &["dnx_h_", "dnx_w_", "dnx_c_", "dnx_t_"];

/// Specification for executing an isolated child CLI process.
#[derive(Debug, Clone)]
pub struct ManagedProcessSpec {
    /// Executable program name or path.
    pub program: OsString,
    /// Explicit argv entries (no shell interpolation).
    pub args: Vec<OsString>,
    /// Isolated working directory outside `.nexus/` (canonicalized before spawn).
    pub worktree_path: PathBuf,
    /// Optional bytes written to stdin, immediately followed by EOF drop.
    pub stdin_bytes: Option<Vec<u8>>,
    /// Additional provider-specific env var names allowed to inherit from parent.
    pub extra_allowed_env_keys: Vec<&'static str>,
    /// Explicit `(key, value)` environment pairs to inject after Clean Env validation.
    pub extra_env: Vec<(String, String)>,
    /// Hard wall-clock timeout for the entire invocation.
    pub timeout: Duration,
    /// Optional override for maximum single stdout line bytes (defaults to `2 MiB`).
    pub max_stdout_line_bytes: Option<usize>,
    /// Optional override for maximum cumulative stdout bytes across the run (defaults to `8 MiB`).
    pub max_stdout_total_bytes: Option<usize>,
}

/// Exit summary returned by [`run_managed_process`].
#[derive(Debug, Clone)]
pub struct ManagedProcessOutcome {
    /// Child process exit status.
    pub status: ExitStatus,
    /// Truncated UTF-8 stderr excerpt for failure diagnostics.
    pub stderr_excerpt: String,
    /// Whether stderr exceeded [`MAX_CAPTURED_STDERR_BYTES`].
    pub stderr_truncated: bool,
}

/// Returns `true` if `key` is a forbidden hub-internal environment variable name.
#[must_use]
pub fn is_forbidden_env_key(key: &str) -> bool {
    let upper = key.trim().to_ascii_uppercase();
    if upper.is_empty() {
        return true;
    }
    if FORBIDDEN_ENV_KEY_PREFIXES
        .iter()
        .any(|prefix| upper.starts_with(prefix))
    {
        return true;
    }
    matches!(
        upper.as_str(),
        "HUMAN_TOKEN" | "WORKER_TOKEN" | "CONN_TOKEN" | "TAKEOVER_TICKET"
    )
}

/// Returns `true` if `value` contains any `dot-nexus` token prefix.
#[must_use]
pub fn contains_forbidden_token_value(value: &str) -> bool {
    FORBIDDEN_TOKEN_VALUE_PREFIXES
        .iter()
        .any(|prefix| value.contains(prefix))
}

/// Builds a minimal, sanitized environment map (`Clean Env`, `R1`) from the current process
/// environment plus explicit overrides.
pub fn build_clean_env(
    extra_allowed_keys: &[&str],
    extra_env: &[(String, String)],
) -> Result<Vec<(String, String)>, AdapterError> {
    let mut env_pairs = Vec::new();
    let mut seen_keys = HashSet::new();

    for &key in BASE_SAFE_ENV_KEYS.iter().chain(extra_allowed_keys.iter()) {
        if is_forbidden_env_key(key) {
            continue;
        }
        let dedup_key = canonical_env_key(key);
        if !seen_keys.insert(dedup_key) {
            continue;
        }
        if let Ok(val) = std::env::var(key) {
            if !contains_forbidden_token_value(&val) {
                env_pairs.push((key.to_owned(), val));
            }
        }
    }

    for (key, val) in extra_env {
        if is_forbidden_env_key(key) {
            return Err(AdapterError::BackendFailure(format!(
                "refusing to pass forbidden hub environment variable '{key}' to child process"
            )));
        }
        if contains_forbidden_token_value(val) {
            return Err(AdapterError::BackendFailure(format!(
                "refusing to pass dot-nexus token secret in environment variable '{key}'"
            )));
        }
        let dedup_key = canonical_env_key(key);
        if let Some(existing) = env_pairs
            .iter_mut()
            .find(|(k, _)| canonical_env_key(k) == dedup_key)
        {
            existing.1 = val.clone();
        } else {
            seen_keys.insert(dedup_key);
            env_pairs.push((key.clone(), val.clone()));
        }
    }

    Ok(env_pairs)
}

fn canonical_env_key(key: &str) -> String {
    if cfg!(windows) {
        key.to_ascii_uppercase()
    } else {
        key.to_owned()
    }
}

/// Drop guard ensuring the ENTIRE OS process tree (Unix process group via `killpg(SIGKILL)` /
/// Windows Job Object via `TerminateJobObject`) is synchronously signalled if the owning future
/// is ever dropped before explicit cleanup completes (`REQ-052 R1`).
struct ManagedChildGuard {
    child: Box<dyn TokioChildWrapper>,
    stdin_task: Option<tokio::task::JoinHandle<()>>,
    stderr_task: Option<tokio::task::JoinHandle<(String, bool)>>,
    cleaned_up: bool,
}

impl ManagedChildGuard {
    fn new(child: Box<dyn TokioChildWrapper>) -> Self {
        Self {
            child,
            stdin_task: None,
            stderr_task: None,
            cleaned_up: false,
        }
    }

    async fn cleanup(&mut self) {
        if let Some(task) = self.stdin_task.take() {
            task.abort();
        }
        terminate_child_tree(&mut self.child).await;
        if let Some(task) = self.stderr_task.take() {
            task.abort();
        }
        self.cleaned_up = true;
    }
}

impl Drop for ManagedChildGuard {
    fn drop(&mut self) {
        if !self.cleaned_up {
            if let Some(task) = self.stdin_task.take() {
                task.abort();
            }
            // Calls `ProcessGroupChild::start_kill()` (`killpg(-pgid, SIGKILL)`) on Unix
            // and `JobObjectChild::start_kill()` (`TerminateJobObject`) on Windows.
            let _ = self.child.start_kill();
            if let Some(task) = self.stderr_task.take() {
                task.abort();
            }
            self.cleaned_up = true;
        }
    }
}

/// Spawns a child process inside an OS process-tree containment boundary (Windows Job Object /
/// Unix process group), writes stdin and immediately closes EOF, streams bounded stdout
/// line-by-line, and terminates the entire process tree on cancellation, timeout, limit
/// violation, or drop (`REQ-052 R1/R3/R4`).
pub async fn run_managed_process<F>(
    spec: ManagedProcessSpec,
    cancel: CancellationToken,
    events: &mpsc::Sender<AdapterEvent>,
    mut on_stdout_line: F,
) -> Result<ManagedProcessOutcome, AdapterError>
where
    F: FnMut(String) -> Result<Vec<AdapterEvent>, AdapterError>,
{
    if cancel.is_cancelled() {
        return Err(AdapterError::Cancelled(
            "cancelled prior to child spawn".to_owned(),
        ));
    }

    // Validate and canonicalize the worktree path, using the verified physical directory as `cwd`
    // (`REQ-052 R3`).
    let canonical_worktree =
        validate_and_canonicalize_worktree(&spec.worktree_path).map_err(|err| {
            AdapterError::BackendFailure(format!("invalid adapter worktree: {}", err.message))
        })?;
    let process_cwd = to_process_cwd(&canonical_worktree);

    let clean_env = build_clean_env(&spec.extra_allowed_env_keys, &spec.extra_env)?;
    let has_stdin = spec.stdin_bytes.is_some();
    let max_line_bytes = spec
        .max_stdout_line_bytes
        .unwrap_or(DEFAULT_MAX_STDOUT_LINE_BYTES)
        .max(1);
    let max_total_bytes = spec
        .max_stdout_total_bytes
        .unwrap_or(DEFAULT_MAX_STDOUT_TOTAL_BYTES)
        .max(1);

    let mut wrapped = TokioCommandWrap::with_new(&spec.program, |cmd| {
        cmd.args(&spec.args)
            .current_dir(&process_cwd)
            .env_clear()
            .envs(clean_env.iter().map(|(k, v)| (k.as_str(), v.as_str())))
            .stdin(if has_stdin {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
    });

    #[cfg(windows)]
    {
        wrapped.wrap(JobObject);
    }
    #[cfg(unix)]
    {
        wrapped.wrap(ProcessGroup::leader());
    }
    wrapped.wrap(KillOnDrop);

    let child = wrapped.spawn().map_err(|err| {
        AdapterError::BackendFailure(format!(
            "failed to spawn '{}': {err}",
            spec.program.to_string_lossy()
        ))
    })?;
    let mut guard = ManagedChildGuard::new(child);

    // Write prompt to stdin and drop immediately to close EOF (prevents Claude 3s stdin stall).
    if let Some(bytes) = spec.stdin_bytes {
        guard.stdin_task = guard.child.stdin().take().map(|mut stdin| {
            tokio::spawn(async move {
                let _ = stdin.write_all(&bytes).await;
                let _ = stdin.flush().await;
                let _ = stdin.shutdown().await;
                drop(stdin);
            })
        });
    }

    // Drain stderr continuously while retaining up to `MAX_CAPTURED_STDERR_BYTES`.
    guard.stderr_task = guard.child.stderr().take().map(|mut stderr| {
        tokio::spawn(async move {
            let mut captured = Vec::new();
            let mut truncated = false;
            let mut buf = [0u8; 4096];
            loop {
                match stderr.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if captured.len() < MAX_CAPTURED_STDERR_BYTES {
                            let remaining = MAX_CAPTURED_STDERR_BYTES - captured.len();
                            let take = n.min(remaining);
                            captured.extend_from_slice(&buf[..take]);
                            if take < n {
                                truncated = true;
                            }
                        } else {
                            truncated = true;
                        }
                    }
                }
            }
            (String::from_utf8_lossy(&captured).into_owned(), truncated)
        })
    });

    let stdout = match guard.child.stdout().take() {
        Some(stdout) => stdout,
        None => {
            guard.cleanup().await;
            return Err(AdapterError::BackendFailure(
                "spawned child process missing piped stdout".to_owned(),
            ));
        }
    };
    let mut reader = BufReader::new(stdout);
    let mut line_buf = Vec::with_capacity(4096);
    let mut total_stdout_bytes = 0usize;
    let deadline = tokio::time::Instant::now() + spec.timeout;

    // Stream stdout lines while enforcing per-line and cumulative per-run byte limits,
    // cancellation, and hard timeout (`REQ-052 R1/R4`).
    loop {
        line_buf.clear();
        let remaining_total = max_total_bytes.saturating_sub(total_stdout_bytes);
        let read_result = tokio::select! {
            biased;
            () = cancel.cancelled() => {
                guard.cleanup().await;
                return Err(AdapterError::Cancelled("cancelled while reading adapter stdout".to_owned()));
            }
            () = tokio::time::sleep_until(deadline) => {
                guard.cleanup().await;
                return Err(AdapterError::TimedOut(spec.timeout));
            }
            res = read_bounded_line(&mut reader, &mut line_buf, max_line_bytes, remaining_total, max_total_bytes) => res,
        };

        match read_result {
            Ok(0) => break,
            Ok(n) => {
                total_stdout_bytes = total_stdout_bytes.saturating_add(n);
                while matches!(line_buf.last(), Some(b'\n' | b'\r')) {
                    line_buf.pop();
                }
                let line = String::from_utf8_lossy(&line_buf).into_owned();
                match on_stdout_line(line) {
                    Ok(emitted) => {
                        for ev in emitted {
                            tokio::select! {
                                biased;
                                () = cancel.cancelled() => {
                                    guard.cleanup().await;
                                    return Err(AdapterError::Cancelled("cancelled while forwarding adapter event".to_owned()));
                                }
                                () = tokio::time::sleep_until(deadline) => {
                                    guard.cleanup().await;
                                    return Err(AdapterError::TimedOut(spec.timeout));
                                }
                                _ = events.send(ev) => {}
                            }
                        }
                    }
                    Err(err) => {
                        guard.cleanup().await;
                        return Err(err);
                    }
                }
            }
            Err(err) => {
                guard.cleanup().await;
                return Err(err);
            }
        }
    }

    // Wait for child exit while still honoring cancellation and timeout.
    let status = tokio::select! {
        biased;
        () = cancel.cancelled() => {
            guard.cleanup().await;
            return Err(AdapterError::Cancelled("cancelled while waiting for adapter exit".to_owned()));
        }
        () = tokio::time::sleep_until(deadline) => {
            guard.cleanup().await;
            return Err(AdapterError::TimedOut(spec.timeout));
        }
        wait_res = Box::into_pin(guard.child.wait()) => {
            match wait_res {
                Ok(status) => status,
                Err(err) => {
                    guard.cleanup().await;
                    return Err(AdapterError::BackendFailure(format!(
                        "failed waiting for child process: {err}"
                    )));
                }
            }
        }
    };

    // Wait for stdin and stderr drain tasks under the SAME cancellation and deadline guard
    // (`REQ-052 R1`) so an orphaned descendant holding stderr open cannot hang indefinitely.
    if let Some(mut stdin_task) = guard.stdin_task.take() {
        tokio::select! {
            biased;
            () = cancel.cancelled() => {
                stdin_task.abort();
                guard.cleanup().await;
                return Err(AdapterError::Cancelled("cancelled while flushing adapter stdin".to_owned()));
            }
            () = tokio::time::sleep_until(deadline) => {
                stdin_task.abort();
                guard.cleanup().await;
                return Err(AdapterError::TimedOut(spec.timeout));
            }
            _ = &mut stdin_task => {}
        }
    }

    let (stderr_excerpt, stderr_truncated) = if let Some(mut stderr_task) = guard.stderr_task.take()
    {
        tokio::select! {
            biased;
            () = cancel.cancelled() => {
                stderr_task.abort();
                guard.cleanup().await;
                return Err(AdapterError::Cancelled("cancelled while draining adapter stderr".to_owned()));
            }
            () = tokio::time::sleep_until(deadline) => {
                stderr_task.abort();
                guard.cleanup().await;
                return Err(AdapterError::TimedOut(spec.timeout));
            }
            res = &mut stderr_task => res.unwrap_or_default(),
        }
    } else {
        (String::new(), false)
    };

    // On Unix, send one final `SIGKILL` to the process group even after leader wait returns so
    // any reparented/detached descendants sharing the pgid are guaranteed terminated (`REQ-052 R1`).
    #[cfg(unix)]
    {
        let _ = guard.child.start_kill();
    }
    guard.cleaned_up = true;

    Ok(ManagedProcessOutcome {
        status,
        stderr_excerpt,
        stderr_truncated,
    })
}

async fn read_bounded_line<R: AsyncBufReadExt + Unpin>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    max_line_bytes: usize,
    remaining_total_bytes: usize,
    max_total_bytes: usize,
) -> Result<usize, AdapterError> {
    let mut total = 0usize;
    loop {
        let available = reader
            .fill_buf()
            .await
            .map_err(|err| AdapterError::BackendFailure(format!("stdout read failed: {err}")))?;
        if available.is_empty() {
            return Ok(total);
        }
        let newline_pos = available.iter().position(|&b| b == b'\n');
        let consume_len = match newline_pos {
            Some(pos) => pos + 1,
            None => available.len(),
        };
        if total.saturating_add(consume_len) > max_line_bytes {
            return Err(AdapterError::ParseError(format!(
                "adapter stdout line exceeded maximum limit of {max_line_bytes} bytes"
            )));
        }
        if total.saturating_add(consume_len) > remaining_total_bytes {
            return Err(AdapterError::ParseError(format!(
                "adapter stdout exceeded maximum cumulative limit of {max_total_bytes} bytes"
            )));
        }
        buf.extend_from_slice(&available[..consume_len]);
        reader.consume(consume_len);
        total += consume_len;
        if newline_pos.is_some() {
            return Ok(total);
        }
    }
}

/// Terminates the entire child process tree (Windows Job Object / Unix process group).
async fn terminate_child_tree(child: &mut Box<dyn TokioChildWrapper>) {
    #[cfg(unix)]
    {
        // Send SIGTERM to the entire process group first (`killpg(-pgid, SIGTERM)`).
        let _ = child.signal(15);
        let graceful_ok = matches!(
            tokio::time::timeout(UNIX_SIGTERM_GRACE, Box::into_pin(child.wait())).await,
            Ok(Ok(_))
        );
        if graceful_ok {
            // Even if the leader exited cleanly, force-kill any surviving reparented descendants
            // still belonging to the process group (`REQ-052 R1`).
            let _ = child.start_kill();
            return;
        }
        // Grace period expired or `wait()` failed: escalate to `killpg(-pgid, SIGKILL)` + reap.
        let _ = Box::into_pin(child.kill()).await;
        let _ = child.start_kill();
    }
    #[cfg(not(unix))]
    {
        let _ = Box::into_pin(child.kill()).await;
    }
}

/// Prefers `pwsh.exe` (PowerShell 7+) when present on `PATH` and falls back to Windows
/// PowerShell 5.1 (`powershell.exe`), avoiding legacy Windows Server 2025 console/JobObject
/// initialization hangs in headless CI runners.
#[cfg(windows)]
#[must_use]
pub(crate) fn resolve_windows_powershell_bin() -> &'static str {
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            if dir.join("pwsh.exe").is_file() {
                return "pwsh.exe";
            }
        }
    }
    "powershell.exe"
}

/// Converts an OS-canonicalized physical worktree path into a child-process-friendly working
/// directory. On Windows, `std::fs::canonicalize` adds a `\\?\` verbatim prefix that `cmd.exe`
/// and Windows PowerShell 5.1 reject or misresolve as a current directory (falling back to
/// `C:\Windows`). Stripping the verbatim prefix for standard-length physical drive/UNC paths
/// preserves the already-resolved canonical target while keeping child shells in the real worktree.
fn to_process_cwd(canonical: &Path) -> PathBuf {
    #[cfg(windows)]
    {
        if let Some(raw) = canonical.to_str() {
            if let Some(unc_rest) = raw.strip_prefix(r"\\?\UNC\") {
                let candidate = format!(r"\\{unc_rest}");
                if candidate.len() < 248 {
                    return PathBuf::from(candidate);
                }
            } else if let Some(drive_rest) = raw.strip_prefix(r"\\?\") {
                let bytes = drive_rest.as_bytes();
                if bytes.len() >= 3
                    && bytes[0].is_ascii_alphabetic()
                    && bytes[1] == b':'
                    && bytes[2] == b'\\'
                    && drive_rest.len() < 248
                {
                    return PathBuf::from(drive_rest);
                }
            }
        }
    }
    canonical.to_path_buf()
}

#[cfg(test)]
mod tests {
    #[cfg(windows)]
    use super::to_process_cwd;
    use super::{build_clean_env, contains_forbidden_token_value, is_forbidden_env_key};
    #[cfg(windows)]
    use std::path::Path;

    #[test]
    fn clean_env_blocks_hub_secrets_and_token_prefixes() {
        assert!(is_forbidden_env_key("DOT_NEXUS_TOKEN"));
        assert!(is_forbidden_env_key("nexus_human_token"));
        assert!(is_forbidden_env_key("DNX_SECRET"));
        assert!(is_forbidden_env_key("HUMAN_TOKEN"));
        assert!(!is_forbidden_env_key("ANTHROPIC_API_KEY"));

        assert!(contains_forbidden_token_value("dnx_h_admin_abc123"));
        assert!(contains_forbidden_token_value("Bearer dnx_w_xyz"));
        assert!(contains_forbidden_token_value("dnx_c_ephemeral"));
        assert!(contains_forbidden_token_value("dnx_t_takeover"));
        assert!(!contains_forbidden_token_value("sk-ant-api03-example"));

        let err = build_clean_env(&[], &[("DOT_NEXUS_ADMIN".to_owned(), "x".to_owned())])
            .expect_err("forbidden key must be rejected");
        assert!(err.to_string().contains("forbidden"));

        let err = build_clean_env(
            &[],
            &[("SAFE_KEY".to_owned(), "dnx_h_admin_secret".to_owned())],
        )
        .expect_err("hub token value must be rejected");
        assert!(err.to_string().contains("secret"));

        let clean = build_clean_env(&[], &[("CUSTOM_OK".to_owned(), "hello".to_owned())])
            .expect("safe override allowed");
        assert!(clean.iter().any(|(k, v)| k == "CUSTOM_OK" && v == "hello"));
        assert!(!clean.iter().any(|(k, _)| is_forbidden_env_key(k)));
    }

    #[cfg(windows)]
    #[test]
    fn to_process_cwd_strips_verbatim_prefix_for_standard_windows_paths() {
        assert_eq!(
            to_process_cwd(Path::new(r"\\?\C:\Users\dev\repo")),
            Path::new(r"C:\Users\dev\repo")
        );
        assert_eq!(
            to_process_cwd(Path::new(r"\\?\UNC\server\share\repo")),
            Path::new(r"\\server\share\repo")
        );
        let long_path = format!(r"\\?\C:\{}", "a".repeat(250));
        assert_eq!(to_process_cwd(Path::new(&long_path)), Path::new(&long_path));
    }

    #[tokio::test]
    async fn managed_process_executes_minimal_shell_command() {
        use super::{ManagedProcessSpec, run_managed_process};
        use std::ffi::OsString;
        use std::time::Duration;
        use tokio::sync::mpsc;
        use tokio_util::sync::CancellationToken;

        let wt = std::env::temp_dir().join(format!(
            "dot-nexus-proc-smoke-{}",
            nexus_protocol::new_uuid_v7()
        ));
        std::fs::create_dir_all(&wt).expect("create temp worktree");

        #[cfg(windows)]
        {
            // Step A: bare tokio::process::Command (no JobObject)
            let bare = tokio::time::timeout(
                Duration::from_secs(5),
                tokio::process::Command::new("cmd.exe")
                    .args(["/C", "echo", "STEP_A_OK"])
                    .current_dir(&wt)
                    .output(),
            )
            .await
            .expect("Step A bare cmd.exe timed out")
            .expect("Step A bare cmd.exe spawn failed");
            assert!(bare.status.success(), "Step A status={:?}", bare.status);

            // Step B: run_managed_process with cmd.exe (JobObject + Clean Env, piped stdin)
            let (tx_b, _rx_b) = mpsc::channel(8);
            let mut lines_b = Vec::new();
            let out_b = run_managed_process(
                ManagedProcessSpec {
                    program: OsString::from("cmd.exe"),
                    args: vec![
                        OsString::from("/C"),
                        OsString::from("echo"),
                        OsString::from("STEP_B_OK"),
                    ],
                    worktree_path: wt.clone(),
                    stdin_bytes: Some(b"hello\n".to_vec()),
                    extra_allowed_env_keys: Vec::new(),
                    extra_env: Vec::new(),
                    timeout: Duration::from_secs(10),
                    max_stdout_line_bytes: None,
                    max_stdout_total_bytes: None,
                },
                CancellationToken::new(),
                &tx_b,
                |line| {
                    lines_b.push(line);
                    Ok(Vec::new())
                },
            )
            .await
            .expect("Step B JobObject cmd.exe must succeed");
            assert!(
                out_b.status.success(),
                "Step B stderr={}",
                out_b.stderr_excerpt
            );
            assert!(
                lines_b.iter().any(|l| l.contains("STEP_B_OK")),
                "Step B lines={lines_b:?}"
            );

            // Step C: run_managed_process with PowerShell (`pwsh.exe` if available, else `powershell.exe`)
            let ps_bin = super::resolve_windows_powershell_bin();
            let (tx_c, _rx_c) = mpsc::channel(8);
            let mut lines_c = Vec::new();
            let out_c = run_managed_process(
                ManagedProcessSpec {
                    program: OsString::from(ps_bin),
                    args: vec![
                        OsString::from("-NoProfile"),
                        OsString::from("-NonInteractive"),
                        OsString::from("-InputFormat"),
                        OsString::from("None"),
                        OsString::from("-Command"),
                        OsString::from("Write-Output STEP_C_OK"),
                    ],
                    worktree_path: wt.clone(),
                    stdin_bytes: Some(b"hello\n".to_vec()),
                    extra_allowed_env_keys: Vec::new(),
                    extra_env: Vec::new(),
                    timeout: Duration::from_secs(15),
                    max_stdout_line_bytes: None,
                    max_stdout_total_bytes: None,
                },
                CancellationToken::new(),
                &tx_c,
                |line| {
                    lines_c.push(line);
                    Ok(Vec::new())
                },
            )
            .await
            .unwrap_or_else(|e| panic!("Step C JobObject {ps_bin} must succeed: {e:?}"));
            assert!(
                out_c.status.success(),
                "Step C stderr={}",
                out_c.stderr_excerpt
            );
            assert!(
                lines_c.iter().any(|l| l.contains("STEP_C_OK")),
                "Step C lines={lines_c:?}"
            );
        }

        #[cfg(unix)]
        {
            let (tx, _rx) = mpsc::channel(8);
            let mut lines = Vec::new();
            let out = run_managed_process(
                ManagedProcessSpec {
                    program: OsString::from("/bin/sh"),
                    args: vec![OsString::from("-c"), OsString::from("echo STEP_UNIX_OK")],
                    worktree_path: wt.clone(),
                    stdin_bytes: Some(b"hello\n".to_vec()),
                    extra_allowed_env_keys: Vec::new(),
                    extra_env: Vec::new(),
                    timeout: Duration::from_secs(10),
                    max_stdout_line_bytes: None,
                    max_stdout_total_bytes: None,
                },
                CancellationToken::new(),
                &tx,
                |line| {
                    lines.push(line);
                    Ok(Vec::new())
                },
            )
            .await
            .expect("Unix managed process smoke must succeed");
            assert!(out.status.success(), "Unix stderr={}", out.stderr_excerpt);
            assert!(lines.iter().any(|l| l.contains("STEP_UNIX_OK")));
        }

        let _ = std::fs::remove_dir_all(&wt);
    }
}
