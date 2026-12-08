//! Concrete `AgentAdapter` implementations and shared utilities (`ADR-003`, `TASK-010`).

pub mod claude_code;
pub mod codex;
pub mod gemini;
pub mod generic_command;
pub mod openai_compatible;

use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::sync::{Arc, Mutex};

use nexus_protocol::{AdapterKind, ContextMetric, DomainError, ExecutionMode};
use sha2::{Digest, Sha256};
use tokio::sync::mpsc;

use crate::adapter::{AdapterError, AdapterEvent, AgentAdapter};
use crate::daemon::AgentDaemonConfig;

/// Resolves a deterministic, durable default session store directory for `OpenAiCompatibleAdapter`
/// strictly outside both `.nexus/` and `--worktree`, keyed by `(worker_id, canonical_worktree)`
/// so daemon restarts recover Phase 2 bootstrap history automatically even when
/// `--session-store-dir` is omitted (`REQ-074 R1`, `REQ-075 R5`).
///
/// Validates the resolved path (canonicalizing the nearest existing ancestor) against
/// `worktree_path` and `.nexus/`. If every platform candidate state root overlaps with the
/// worktree or `.nexus/`, returns a validation error instructing the operator to pass an
/// isolated `--session-store-dir`.
pub fn default_openai_session_store_dir(
    worker_id: &str,
    worktree_path: &Path,
) -> Result<PathBuf, DomainError> {
    let roots = default_local_agent_state_roots();
    resolve_default_openai_session_store_dir_with_roots(worker_id, worktree_path, &roots)
}

/// Deterministic helper accepting explicit candidate state roots for testing and platform
/// fallback selection (`REQ-075 R5`).
pub fn resolve_default_openai_session_store_dir_with_roots(
    worker_id: &str,
    worktree_path: &Path,
    candidate_roots: &[PathBuf],
) -> Result<PathBuf, DomainError> {
    let canonical_wt = canonicalize_best_effort(worktree_path);
    let canonical_key = canonical_wt.to_string_lossy().into_owned();
    let digest = Sha256::digest(canonical_key.as_bytes());
    let short_hash: String = digest.iter().take(8).map(|b| format!("{b:02x}")).collect();
    let safe_worker: String = worker_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let dir_name = if safe_worker.is_empty() {
        format!("worker-{short_hash}")
    } else {
        format!("{safe_worker}-{short_hash}")
    };

    for root in candidate_roots {
        if root.as_os_str().is_empty() {
            continue;
        }
        let candidate = root.join("agent_sessions").join(&dir_name);
        if is_session_store_outside_worktree_and_nexus(&candidate, &canonical_wt) {
            return Ok(candidate);
        }
    }

    Err(DomainError::validation(format!(
        "Cannot place default OpenAI session store outside worktree '{}' and '.nexus/': every default state root overlaps with the worktree. Specify an isolated --session-store-dir explicitly.",
        worktree_path.display()
    )))
}

/// Returns `true` ONLY when `candidate` (canonicalized via its nearest existing ancestor) is
/// strictly outside `worktree_path` (neither inside nor an ancestor of it) and contains no
/// `.nexus` path component (`REQ-075 R5`).
#[must_use]
pub fn is_session_store_outside_worktree_and_nexus(candidate: &Path, worktree_path: &Path) -> bool {
    let cand_canon = canonicalize_best_effort(candidate);
    let wt_canon = canonicalize_best_effort(worktree_path);
    if path_starts_with_os(&cand_canon, &wt_canon) || path_starts_with_os(&wt_canon, &cand_canon) {
        return false;
    }
    if cand_canon.components().any(|c| {
        c.as_os_str()
            .to_string_lossy()
            .eq_ignore_ascii_case(".nexus")
    }) {
        return false;
    }
    true
}

fn canonicalize_best_effort(path: &Path) -> PathBuf {
    let abs = if path.is_relative() {
        std::env::current_dir()
            .map(|cwd| cwd.join(path))
            .unwrap_or_else(|_| path.to_path_buf())
    } else {
        path.to_path_buf()
    };
    let mut cur = abs.as_path();
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    loop {
        if let Ok(canon) = std::fs::canonicalize(cur) {
            let mut out = canon;
            for part in tail.into_iter().rev() {
                out.push(part);
            }
            return out;
        }
        let Some(name) = cur.file_name() else {
            return abs;
        };
        tail.push(name.to_os_string());
        let Some(parent) = cur.parent() else {
            return abs;
        };
        cur = parent;
    }
}

fn path_starts_with_os(child: &Path, parent: &Path) -> bool {
    let mut child_comps = child.components();
    for p_comp in parent.components() {
        let Some(c_comp) = child_comps.next() else {
            return false;
        };
        #[cfg(windows)]
        {
            if !c_comp
                .as_os_str()
                .to_string_lossy()
                .eq_ignore_ascii_case(&p_comp.as_os_str().to_string_lossy())
            {
                return false;
            }
        }
        #[cfg(not(windows))]
        {
            if c_comp != p_comp {
                return false;
            }
        }
    }
    true
}

fn default_local_agent_state_roots() -> Vec<PathBuf> {
    // Only per-account persistent state roots are permitted; shared world-accessible temp paths
    // (`/var/tmp`, `temp_dir()`) are intentionally excluded so conversation history is never
    // placed in a multi-user shared directory (`REQ-076 R4`). If no isolated per-account root is
    // available outside `--worktree` and `.nexus/`, resolution fails closed with a clear
    // validation error asking for an explicit `--session-store-dir`.
    let mut roots = Vec::new();
    #[cfg(windows)]
    {
        if let Some(local_app_data) = std::env::var_os("LOCALAPPDATA") {
            if !local_app_data.is_empty() {
                roots.push(PathBuf::from(local_app_data).join("dot-nexus"));
            }
        }
        if let Some(app_data) = std::env::var_os("APPDATA") {
            if !app_data.is_empty() {
                roots.push(PathBuf::from(app_data).join("dot-nexus"));
            }
        }
    }
    #[cfg(not(windows))]
    {
        if let Some(xdg_state) = std::env::var_os("XDG_STATE_HOME") {
            if !xdg_state.is_empty() {
                roots.push(PathBuf::from(xdg_state).join("dot-nexus"));
            }
        }
        if let Some(home) = std::env::var_os("HOME") {
            if !home.is_empty() {
                roots.push(
                    PathBuf::from(home)
                        .join(".local")
                        .join("state")
                        .join("dot-nexus"),
                );
            }
        }
    }
    roots
}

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
            let session_store_dir = match config.session_store_dir.clone() {
                Some(explicit) => {
                    if !is_session_store_outside_worktree_and_nexus(
                        &explicit,
                        &config.worktree_path,
                    ) {
                        return Err(DomainError::validation(format!(
                            "--session-store-dir '{}' must be strictly outside --worktree '{}' and '.nexus/'.",
                            explicit.display(),
                            config.worktree_path.display()
                        )));
                    }
                    explicit
                }
                None => default_openai_session_store_dir(&config.worker_id, &config.worktree_path)?,
            };
            let adapter = OpenAiCompatibleAdapter::try_new(OpenAiCompatibleConfig {
                base_url,
                model_id,
                api_key: config.openai_api_key.clone(),
                context_window_tokens: config
                    .context_window_tokens
                    .unwrap_or(DEFAULT_OPENAI_CONTEXT_WINDOW_TOKENS),
                tls_ca: config.tls_ca.clone(),
                session_store_dir: Some(session_store_dir),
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
                durable_sessions: config.generic_durable_sessions,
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

    #[test]
    fn default_openai_session_store_dir_enforces_isolation_outside_worktree_and_nexus_r5() {
        let base = std::env::temp_dir().join(format!(
            "dnx-r5-store-iso-{}",
            nexus_protocol::new_uuid_v7()
        ));
        let worktree = base.join("wt");
        let overlapping_root = worktree.join(".local").join("state").join("dot-nexus");
        let nexus_root = base.join(".nexus").join("state");
        let isolated_root = base.join("isolated-state").join("dot-nexus");
        std::fs::create_dir_all(&worktree).expect("create worktree");
        std::fs::create_dir_all(&isolated_root).expect("create isolated root");

        // 1. Overlapping root inside worktree and `.nexus` root are both skipped in favor of
        //    the isolated root; non-existent subdirectories under `worktree` still canonicalize
        //    via nearest existing ancestor (`REQ-075 R5`).
        let chosen = super::resolve_default_openai_session_store_dir_with_roots(
            "w-oai-r5",
            &worktree,
            &[
                overlapping_root.clone(),
                nexus_root.clone(),
                isolated_root.clone(),
            ],
        )
        .expect("should pick isolated root");
        assert!(chosen.starts_with(&isolated_root));
        assert!(super::is_session_store_outside_worktree_and_nexus(
            &chosen, &worktree
        ));

        // 2. When every candidate root overlaps with the worktree or `.nexus/`, fail closed with
        //    a clear validation error instead of writing history into the worktree.
        let err = super::resolve_default_openai_session_store_dir_with_roots(
            "w-oai-r5",
            &worktree,
            &[overlapping_root, nexus_root, worktree.clone()],
        )
        .expect_err("must reject overlapping roots");
        assert_eq!(err.code, nexus_protocol::ErrorCode::ErrValidation);

        // 3. REQ-076 R4: default candidate roots MUST NOT include shared world-accessible temp
        //    directories (`/var/tmp` or `std::env::temp_dir()`).
        let default_roots = super::default_local_agent_state_roots();
        let shared_tmp = std::env::temp_dir().join("dot-nexus-agent-state");
        assert!(
            !default_roots.contains(&shared_tmp),
            "default roots must not fall back to shared temp_dir: {default_roots:?}"
        );
        #[cfg(unix)]
        {
            assert!(
                !default_roots
                    .iter()
                    .any(|p| p.starts_with(std::path::Path::new("/var/tmp"))),
                "default roots must not fall back to shared /var/tmp: {default_roots:?}"
            );
        }

        let _ = std::fs::remove_dir_all(&base);
    }
}
