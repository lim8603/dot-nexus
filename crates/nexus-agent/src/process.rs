//! Safe child-process execution, Clean Env isolation, stdin EOF closing, and
//! process-tree cancellation (`ADR-003`, `interface_contract.md` §5, `R1`, `R7`).

use std::collections::HashSet;
use std::ffi::OsString;
use std::path::PathBuf;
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
use crate::daemon::validate_worktree_path;

/// Maximum stderr bytes retained for diagnostic failure messages (`64 KiB`).
const MAX_CAPTURED_STDERR_BYTES: usize = 64 * 1024;

/// Maximum single stdout line length accepted during streaming reads (`2 MiB`).
const MAX_STDOUT_LINE_BYTES: usize = 2 * 1024 * 1024;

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
    /// Isolated working directory outside `.nexus/`.
    pub worktree_path: PathBuf,
    /// Optional bytes written to stdin, immediately followed by EOF drop.
    pub stdin_bytes: Option<Vec<u8>>,
    /// Additional provider-specific env var names allowed to inherit from parent.
    pub extra_allowed_env_keys: Vec<&'static str>,
    /// Explicit `(key, value)` environment pairs to inject after Clean Env validation.
    pub extra_env: Vec<(String, String)>,
    /// Hard wall-clock timeout for the entire invocation.
    pub timeout: Duration,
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

/// Spawns a child process inside an OS process-tree containment boundary (Windows Job Object /
/// Unix process group), writes stdin and immediately closes EOF, streams stdout line-by-line,
/// and terminates the entire process tree on cancellation or timeout.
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

    validate_worktree_path(&spec.worktree_path).map_err(|err| {
        AdapterError::BackendFailure(format!("invalid adapter worktree: {}", err.message))
    })?;

    let clean_env = build_clean_env(&spec.extra_allowed_env_keys, &spec.extra_env)?;
    let has_stdin = spec.stdin_bytes.is_some();

    let mut wrapped = TokioCommandWrap::with_new(&spec.program, |cmd| {
        cmd.args(&spec.args)
            .current_dir(&spec.worktree_path)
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

    let mut child = wrapped.spawn().map_err(|err| {
        AdapterError::BackendFailure(format!(
            "failed to spawn '{}': {err}",
            spec.program.to_string_lossy()
        ))
    })?;

    // Write prompt to stdin and drop immediately to close EOF (prevents Claude 3s stdin stall).
    let stdin_task = if let Some(bytes) = spec.stdin_bytes {
        child.stdin().take().map(|mut stdin| {
            tokio::spawn(async move {
                let _ = stdin.write_all(&bytes).await;
                let _ = stdin.flush().await;
                let _ = stdin.shutdown().await;
                drop(stdin);
            })
        })
    } else {
        None
    };

    // Drain stderr continuously while retaining up to `MAX_CAPTURED_STDERR_BYTES`.
    let stderr_task = child.stderr().take().map(|mut stderr| {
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

    let stdout = child.stdout().take().ok_or_else(|| {
        AdapterError::BackendFailure("spawned child process missing piped stdout".to_owned())
    })?;
    let mut reader = BufReader::new(stdout);
    let mut line_buf = Vec::with_capacity(4096);
    let deadline = tokio::time::Instant::now() + spec.timeout;

    // Stream stdout lines while racing against cancellation and hard timeout.
    loop {
        line_buf.clear();
        let read_result = tokio::select! {
            biased;
            () = cancel.cancelled() => {
                cleanup_child_and_tasks(&mut child, stdin_task, stderr_task).await;
                return Err(AdapterError::Cancelled("cancelled while reading adapter stdout".to_owned()));
            }
            () = tokio::time::sleep_until(deadline) => {
                cleanup_child_and_tasks(&mut child, stdin_task, stderr_task).await;
                return Err(AdapterError::TimedOut(spec.timeout));
            }
            res = read_bounded_line(&mut reader, &mut line_buf, MAX_STDOUT_LINE_BYTES) => res,
        };

        match read_result {
            Ok(0) => break,
            Ok(_) => {
                // Trim trailing `\n` and `\r`.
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
                                    cleanup_child_and_tasks(&mut child, stdin_task, stderr_task).await;
                                    return Err(AdapterError::Cancelled("cancelled while forwarding adapter event".to_owned()));
                                }
                                () = tokio::time::sleep_until(deadline) => {
                                    cleanup_child_and_tasks(&mut child, stdin_task, stderr_task).await;
                                    return Err(AdapterError::TimedOut(spec.timeout));
                                }
                                _ = events.send(ev) => {}
                            }
                        }
                    }
                    Err(err) => {
                        cleanup_child_and_tasks(&mut child, stdin_task, stderr_task).await;
                        return Err(err);
                    }
                }
            }
            Err(err) => {
                cleanup_child_and_tasks(&mut child, stdin_task, stderr_task).await;
                return Err(err);
            }
        }
    }

    // Wait for child exit while still honoring cancellation and timeout.
    let status = tokio::select! {
        biased;
        () = cancel.cancelled() => {
            cleanup_child_and_tasks(&mut child, stdin_task, stderr_task).await;
            return Err(AdapterError::Cancelled("cancelled while waiting for adapter exit".to_owned()));
        }
        () = tokio::time::sleep_until(deadline) => {
            cleanup_child_and_tasks(&mut child, stdin_task, stderr_task).await;
            return Err(AdapterError::TimedOut(spec.timeout));
        }
        wait_res = Box::into_pin(child.wait()) => {
            wait_res.map_err(|err| AdapterError::BackendFailure(format!("failed waiting for child process: {err}")))?
        }
    };

    if let Some(task) = stdin_task {
        let _ = task.await;
    }
    let (stderr_excerpt, stderr_truncated) = match stderr_task {
        Some(task) => task.await.unwrap_or_default(),
        None => (String::new(), false),
    };

    Ok(ManagedProcessOutcome {
        status,
        stderr_excerpt,
        stderr_truncated,
    })
}

async fn read_bounded_line<R: AsyncBufReadExt + Unpin>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    max_bytes: usize,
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
        if total.saturating_add(consume_len) > max_bytes {
            return Err(AdapterError::ParseError(format!(
                "adapter stdout line exceeded maximum limit of {max_bytes} bytes"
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

async fn cleanup_child_and_tasks(
    child: &mut Box<dyn TokioChildWrapper>,
    stdin_task: Option<tokio::task::JoinHandle<()>>,
    stderr_task: Option<tokio::task::JoinHandle<(String, bool)>>,
) {
    if let Some(task) = stdin_task {
        task.abort();
    }
    terminate_child_tree(child).await;
    if let Some(task) = stderr_task {
        task.abort();
    }
}

/// Terminates the entire child process tree (Windows Job Object / Unix process group).
async fn terminate_child_tree(child: &mut Box<dyn TokioChildWrapper>) {
    #[cfg(unix)]
    {
        // Send SIGTERM to the entire process group first, then escalate to SIGKILL.
        let _ = child.signal(15);
        if tokio::time::timeout(UNIX_SIGTERM_GRACE, Box::into_pin(child.wait()))
            .await
            .is_ok()
        {
            return;
        }
    }
    let _ = Box::into_pin(child.kill()).await;
}

#[cfg(test)]
mod tests {
    use super::{build_clean_env, contains_forbidden_token_value, is_forbidden_env_key};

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
}
