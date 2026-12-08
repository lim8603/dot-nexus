//! Two-phase atomic context handoff runner helpers for `dot-nexus agent`
//! (`ADR-005`, `US-006`, `OQ-004`, `TASK-012`).
//!
//! Responsibilities:
//! - Detect `.cowork/` presence inside the canonicalized worktree (`OQ-004`, `US-006 AC-4`).
//! - Compose Phase 1 structured 5-section summary prompts (with optional `.cowork/` sync hint
//!   and lightweight `boundary` phrasing) and deterministic fallback summaries from the latest
//!   30 room messages + previous handoff snapshot (`ADR-005`, `US-006 AC-3`).
//! - Enforce presence of all 5 required sections (`Goal`, `Confirmed Decisions`,
//!   `Changed Files & State`, `Open Tasks`, `Next Action`) in persisted summaries.
//! - Compose Phase 2 fresh-session bootstrap prompts injecting the saved summary and recent room
//!   context without reusing the prior backend `session_handle`.
//! - Automatically renew shared resource locks held by this worker while a handoff is in progress
//!   (`ADR-005` §2).

use std::path::Path;
use std::time::Duration;

use nexus_protocol::{
    ContextMetricKind, DomainError, ErrorCode, HandoffTriggerKind, LockListResponse,
    MessageListResponse, RenewLockRequest, SecretToken,
};
use serde_json::Value;

use crate::adapter::AdapterInvokeResult;
use crate::tls::{build_hub_http_url, build_rustls_client_config};

/// Maximum UTF-8 byte length allowed for a backend session handle (`REQ-073 R4`).
pub const MAX_HANDOFF_SESSION_HANDLE_BYTES: usize = 512;

/// Explicit machine-parseable readiness prefix required on Phase 2 bootstrap replies (`REQ-074 R5`).
pub const HANDOFF_READY_MARKER: &str = "HANDOFF_READY";

/// Explicit failure prefix a Phase 2 bootstrap session emits when it could not load context (`REQ-074 R5`).
pub const HANDOFF_NOT_READY_MARKER: &str = "HANDOFF_NOT_READY";

/// Default automatic handoff context window utilization threshold (`80%`, `ADR-005` §1).
pub const DEFAULT_HANDOFF_CONTEXT_THRESHOLD_PCT: f32 = 80.0;

/// Default automatic handoff turn threshold when exact context % is unavailable (`20` turns, `ADR-005` §1).
pub const DEFAULT_HANDOFF_TURN_THRESHOLD: u32 = 20;

/// Default interval for renewing owned shared resource locks during an active handoff (`ADR-005` §2).
pub const DEFAULT_HANDOFF_LOCK_RENEW_INTERVAL: Duration = Duration::from_secs(30);

/// Default timeout waiting for hub `handoff.phase1_acked` / `handoff.committed` before idempotent retry.
pub const DEFAULT_HANDOFF_ACK_TIMEOUT: Duration = Duration::from_secs(2);

/// Required 5 structured sections guaranteed in every `.nexus/handoffs/` summary (`ADR-005`, `US-006`).
pub const REQUIRED_SUMMARY_SECTIONS: [&str; 5] = [
    "Goal",
    "Confirmed Decisions",
    "Changed Files & State",
    "Open Tasks",
    "Next Action",
];

/// Maximum number of recent room messages included in fallback/bootstrap context (`ADR-005`).
pub const HANDOFF_RECENT_CONTEXT_LIMIT: usize = 30;

/// Detects whether the worker's canonicalized worktree contains a real `.cowork/` directory
/// (rejecting symlinks to avoid escaping the worktree, `OQ-004`, `US-006 AC-4`).
#[must_use]
pub fn detect_cowork_workspace(worktree_path: &Path) -> bool {
    let candidate = worktree_path.join(".cowork");
    std::fs::symlink_metadata(&candidate)
        .is_ok_and(|meta| meta.is_dir() && !meta.file_type().is_symlink())
}

/// Evaluates whether the daemon should initiate an automatic threshold-based handoff (`ADR-005` §1).
#[must_use]
pub fn should_trigger_threshold_handoff(
    context_pct: Option<f32>,
    context_metric_kind: Option<ContextMetricKind>,
    turn_count_in_gen: u32,
    pct_threshold: f32,
    turn_threshold: u32,
) -> bool {
    let pct_reached = pct_threshold.is_finite()
        && pct_threshold > 0.0
        && context_pct.is_some_and(|pct| pct.is_finite() && pct >= pct_threshold);
    match context_metric_kind {
        Some(ContextMetricKind::Exact) => pct_reached,
        Some(ContextMetricKind::Estimated) | None => {
            pct_reached || (turn_threshold > 0 && turn_count_in_gen >= turn_threshold)
        }
    }
}

/// Composes the Phase 1 prompt sent to the existing LLM session (`generation #N`) to produce a
/// structured 5-section handoff summary (`ADR-005`, `US-006 AC-2/AC-4`).
#[must_use]
pub fn build_phase1_summary_prompt(
    worker_id: &str,
    from_generation: u64,
    trigger_kind: HandoffTriggerKind,
    note: Option<&str>,
    cowork_linked: bool,
    recent_context: &[Value],
    previous_summary_md: Option<&str>,
) -> String {
    let mut out = String::new();
    let mode_desc = match trigger_kind {
        HandoffTriggerKind::Boundary => {
            "Task boundary context reset requested (concise summary is sufficient)."
        }
        HandoffTriggerKind::Threshold => {
            "Context utilization threshold reached; full structured handoff summary required."
        }
        HandoffTriggerKind::Manual => {
            "Manual context handoff requested; full structured handoff summary required."
        }
    };

    out.push_str(&format!(
        "[Context Handoff Phase 1 — @{worker_id}, Generation #{from_generation} -> #{}]\n",
        from_generation.saturating_add(1)
    ));
    out.push_str(mode_desc);
    out.push_str("\n\nProduce a clean Markdown handoff summary containing ALL five required headings verbatim:\n");
    for heading in REQUIRED_SUMMARY_SECTIONS {
        out.push_str(&format!("## {heading}\n"));
    }

    if let Some(note_text) = note.map(str::trim).filter(|s| !s.is_empty()) {
        out.push_str("\n### Operator / Leader Note\n");
        out.push_str(note_text);
        out.push('\n');
    }

    if cowork_linked {
        out.push_str(
            "\n### Workspace `.cowork/` Sync Hint\n\
             A `.cowork/` collaboration workspace was detected in this worktree. \
             Reflect any active task status, confirmed decisions, or follow-up updates needed in \
             `.cowork/06_evolution/project_state.md` (and member state docs) under \
             `## Changed Files & State`, `## Open Tasks`, and `## Next Action`.\n",
        );
    }

    if let Some(prev) = previous_summary_md.map(str::trim).filter(|s| !s.is_empty()) {
        out.push_str("\n### Previous Handoff Snapshot (for continuity)\n");
        out.push_str(&truncate_utf8_clean(prev, 16 * 1024));
        out.push('\n');
    }

    if !recent_context.is_empty() {
        out.push_str("\n### Recent Room Context\n");
        out.push_str(&format_recent_context_lines(recent_context));
    }

    out.push_str("\nReturn ONLY the Markdown summary with the 5 required sections.");
    out
}

/// Ensures the Phase 1 summary contains all 5 required Markdown section headings and fits within
/// `max_bytes` (`ADR-005`, `US-006 AC-2`, `REQ-073 R9`).
///
/// Even when an early section (such as `## Goal`) approaches `max_bytes`, byte space for all 5
/// required headings is reserved first and remaining capacity is allocated across sections using
/// iterative water-filling so no trailing required heading is ever clipped off.
#[must_use]
pub fn normalize_handoff_summary(raw: &str, max_bytes: usize) -> String {
    let trimmed = raw.trim();
    if !trimmed.is_empty()
        && trimmed.len() <= max_bytes
        && REQUIRED_SUMMARY_SECTIONS
            .iter()
            .all(|heading| has_markdown_section(trimmed, heading))
    {
        return trimmed.to_owned();
    }

    let source = if trimmed.is_empty() {
        "_No summary text returned by source session._"
    } else {
        trimmed
    };

    let (preamble, parsed_sections) = parse_required_sections(source);
    let mut bodies: [String; 5] = std::array::from_fn(|idx| {
        parsed_sections[idx]
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| "- (None noted)".to_owned())
    });

    // If the raw response had no recognized required headings at all, carry the raw text under
    // `## Goal` rather than losing it in an untitled preamble when space is tight.
    let preamble_trimmed = preamble.trim();
    let effective_preamble =
        if parsed_sections.iter().all(Option::is_none) && !preamble_trimmed.is_empty() {
            bodies[0] = preamble_trimmed.to_owned();
            ""
        } else {
            preamble_trimmed
        };

    // Reserve fixed heading scaffolding for all 5 required sections first.
    let mut fixed_headings_bytes = 0usize;
    for (idx, heading) in REQUIRED_SUMMARY_SECTIONS.iter().enumerate() {
        if idx > 0 {
            fixed_headings_bytes += 2; // "\n\n"
        }
        fixed_headings_bytes += 3 + heading.len() + 1; // "## " + heading + "\n"
    }

    if max_bytes <= fixed_headings_bytes {
        let mut minimal = String::new();
        for (idx, heading) in REQUIRED_SUMMARY_SECTIONS.iter().enumerate() {
            if idx > 0 {
                minimal.push_str("\n\n");
            }
            minimal.push_str("## ");
            minimal.push_str(heading);
            minimal.push('\n');
        }
        return truncate_utf8_clean(&minimal, max_bytes);
    }

    let mut remaining_budget = max_bytes - fixed_headings_bytes;
    let total_section_bytes: usize = bodies.iter().map(String::len).sum();

    // Keep preamble only if it fits comfortably without starving sections.
    let preamble_out = if !effective_preamble.is_empty() && remaining_budget > 2 {
        let preamble_cap = if total_section_bytes + effective_preamble.len() + 2 <= remaining_budget
        {
            effective_preamble.len()
        } else {
            (remaining_budget / 10).saturating_sub(2)
        };
        if preamble_cap > 0 {
            let clipped = truncate_utf8_clean(effective_preamble, preamble_cap);
            if !clipped.is_empty() {
                remaining_budget = remaining_budget.saturating_sub(clipped.len() + 2);
                Some(clipped)
            } else {
                None
            }
        } else {
            None
        }
    } else {
        None
    };

    // Water-filling allocation across the 5 section bodies so short sections keep 100% of their
    // content and oversized sections are clipped cleanly on UTF-8 boundaries.
    let mut allocated = [0usize; 5];
    let mut done = [false; 5];
    let mut budget_left = remaining_budget;
    loop {
        let active: Vec<usize> = (0..5).filter(|&i| !done[i]).collect();
        if active.is_empty() || budget_left == 0 {
            break;
        }
        let share = budget_left / active.len();
        let mut progressed = false;
        for &idx in &active {
            if bodies[idx].len() <= share {
                allocated[idx] = bodies[idx].len();
                budget_left = budget_left.saturating_sub(bodies[idx].len());
                done[idx] = true;
                progressed = true;
            }
        }
        if !progressed {
            let base = budget_left / active.len();
            let mut rem = budget_left % active.len();
            for &idx in &active {
                let extra = usize::from(rem > 0);
                rem = rem.saturating_sub(1);
                allocated[idx] = base + extra;
                done[idx] = true;
            }
            break;
        }
    }

    let mut out = String::with_capacity(max_bytes.min(64 * 1024));
    if let Some(pre) = preamble_out {
        out.push_str(&pre);
        out.push_str("\n\n");
    }
    for (idx, heading) in REQUIRED_SUMMARY_SECTIONS.iter().enumerate() {
        if idx > 0 {
            out.push_str("\n\n");
        }
        out.push_str("## ");
        out.push_str(heading);
        out.push('\n');
        let clipped = truncate_utf8_clean(&bodies[idx], allocated[idx]);
        out.push_str(clipped.trim_end());
    }
    out
}

/// Validates a Phase 2 bootstrap adapter invocation result before persisting or committing it
/// (`REQ-073 R4`, `REQ-074 R5`):
/// - requires an explicit machine-parseable `HANDOFF_READY` acknowledgement on the first non-empty
///   line (rejecting empty output, `HANDOFF_NOT_READY`, and unconfirmed freeform/failure replies),
/// - requires a non-empty resumable `session_handle` (`<= 512` bytes, no control characters),
/// - forbids reusing the previous generation's `session_handle`.
pub fn validate_phase2_bootstrap_result(
    res: &AdapterInvokeResult,
    previous_session_handle: Option<&str>,
) -> Result<String, String> {
    parse_phase2_readiness_ack(&res.final_text)?;
    let Some(raw_handle) = res.session_handle.as_deref() else {
        return Err(
            "Phase 2 bootstrap did not return a resumable session_handle (cannot guarantee generation continuity)."
                .to_owned(),
        );
    };
    let trimmed = raw_handle.trim();
    if trimmed.is_empty() {
        return Err("Phase 2 bootstrap returned an empty session_handle.".to_owned());
    }
    if trimmed.len() > MAX_HANDOFF_SESSION_HANDLE_BYTES {
        return Err(format!(
            "Phase 2 bootstrap session_handle exceeds maximum size of {MAX_HANDOFF_SESSION_HANDLE_BYTES} bytes."
        ));
    }
    if trimmed.chars().any(char::is_control) {
        return Err("Phase 2 bootstrap session_handle contains control characters.".to_owned());
    }
    if previous_session_handle
        .map(str::trim)
        .filter(|s| !s.is_empty())
        == Some(trimmed)
    {
        return Err(
            "Phase 2 bootstrap reused the previous generation's session_handle instead of starting a fresh session."
                .to_owned(),
        );
    }
    Ok(trimmed.to_owned())
}

fn parse_phase2_readiness_ack(final_text: &str) -> Result<(), String> {
    let Some(first_line) = final_text.lines().map(str::trim).find(|l| !l.is_empty()) else {
        return Err("Phase 2 bootstrap returned an empty acknowledgement body.".to_owned());
    };
    // Strip harmless leading markdown list/bold/code wrappers (e.g., `**HANDOFF_READY**: ...`).
    let normalized = first_line.trim_start_matches(['`', '*', '_', '>', '-', ' ']);

    if has_marker_prefix(normalized, HANDOFF_NOT_READY_MARKER) {
        return Err(format!(
            "Phase 2 bootstrap explicitly reported not ready: {}",
            truncate_utf8_clean(first_line, 240)
        ));
    }
    if !has_marker_prefix(normalized, HANDOFF_READY_MARKER) {
        return Err(format!(
            "Phase 2 bootstrap reply did not begin with explicit `{HANDOFF_READY_MARKER}` confirmation: {}",
            truncate_utf8_clean(first_line, 240)
        ));
    }
    Ok(())
}

fn has_marker_prefix(line: &str, marker: &str) -> bool {
    let Some(rest) = line.strip_prefix(marker) else {
        return false;
    };
    let rest = rest.trim_start_matches(['`', '*', '_']);
    match rest.chars().next() {
        None => true,
        Some(c) => c.is_whitespace() || matches!(c, ':' | '-' | '.' | '!' | ',' | ';'),
    }
}

fn match_required_heading_index(line: &str) -> Option<usize> {
    let trimmed = line.trim_start();
    let hashes = trimmed.bytes().take_while(|&b| b == b'#').count();
    if !(1..=6).contains(&hashes) {
        return None;
    }
    let rest = trimmed[hashes..].trim();
    REQUIRED_SUMMARY_SECTIONS
        .iter()
        .position(|heading| rest.eq_ignore_ascii_case(heading))
}

fn parse_required_sections(input: &str) -> (String, [Option<String>; 5]) {
    let mut preamble = String::new();
    let mut sections: [Option<String>; 5] = Default::default();
    let mut current: Option<usize> = None;

    for line in input.lines() {
        if let Some(idx) = match_required_heading_index(line) {
            current = Some(idx);
            let slot = sections[idx].get_or_insert_with(String::new);
            if !slot.is_empty() {
                slot.push('\n');
            }
            continue;
        }
        match current {
            None => {
                if !preamble.is_empty() {
                    preamble.push('\n');
                }
                preamble.push_str(line);
            }
            Some(idx) => {
                let slot = sections[idx].get_or_insert_with(String::new);
                if !slot.is_empty() {
                    slot.push('\n');
                }
                slot.push_str(line);
            }
        }
    }

    (preamble, sections)
}

/// Builds a deterministic 5-section fallback summary from the latest 30 room messages and previous
/// handoff snapshot when the existing LLM session fails or overflows during Phase 1 (`ADR-005`,
/// `US-006 AC-3`).
#[must_use]
#[allow(clippy::too_many_arguments)]
pub fn build_fallback_summary(
    worker_id: &str,
    from_generation: u64,
    trigger_kind: HandoffTriggerKind,
    note: Option<&str>,
    cowork_linked: bool,
    recent_context: &[Value],
    previous_summary_md: Option<&str>,
    failure_reason: &str,
    max_bytes: usize,
) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "# Handoff Fallback Summary (@{worker_id}, gen #{from_generation} -> #{})\n\n",
        from_generation.saturating_add(1)
    ));
    out.push_str(&format!(
        "_Source session summary failed (`{}`); generated deterministic fallback from recent room context ({} messages) and prior snapshot._\n\n",
        truncate_utf8_clean(failure_reason.trim(), 256),
        recent_context.len().min(HANDOFF_RECENT_CONTEXT_LIMIT)
    ));

    out.push_str("## Goal\n");
    if let Some(note_text) = note.map(str::trim).filter(|s| !s.is_empty()) {
        out.push_str(&format!(
            "- Handoff trigger ({}): {note_text}\n",
            trigger_kind.as_str()
        ));
    } else {
        out.push_str(&format!(
            "- Continue ongoing work for @{worker_id} after {} context handoff.\n",
            trigger_kind.as_str()
        ));
    }

    out.push_str("\n## Confirmed Decisions\n");
    if let Some(prev) = previous_summary_md.map(str::trim).filter(|s| !s.is_empty()) {
        out.push_str("### Carried Over From Previous Handoff Snapshot\n");
        out.push_str(&truncate_utf8_clean(prev, 24 * 1024));
        out.push('\n');
    } else {
        out.push_str("- Review recent room messages below for confirmed decisions.\n");
    }

    out.push_str("\n## Changed Files & State\n");
    if cowork_linked {
        out.push_str("- `.cowork/` workspace detected: verify `.cowork/06_evolution/project_state.md` synchronization.\n");
    } else {
        out.push_str("- Inspect local git worktree state before making new edits.\n");
    }

    out.push_str("\n## Open Tasks\n");
    if recent_context.is_empty() {
        out.push_str("- No recent room messages were available at fallback time.\n");
    } else {
        out.push_str("### Recent Room Messages (up to 30)\n");
        out.push_str(&format_recent_context_lines(recent_context));
    }

    out.push_str("\n## Next Action\n");
    out.push_str("- Confirm understanding of the goal, decisions, and open tasks above, then resume the next requested task.\n");

    normalize_handoff_summary(&out, max_bytes)
}

/// Composes the Phase 2 bootstrap prompt sent to a brand-new LLM session (`session_handle = None`,
/// `generation = #N+1`) injecting the saved summary and recent room context (`ADR-005`, `US-006`).
#[must_use]
pub fn build_phase2_bootstrap_prompt(
    worker_id: &str,
    to_generation: u64,
    summary_md: &str,
    cowork_linked: bool,
    recent_context: &[Value],
) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "[Context Handoff Phase 2 Bootstrap — @{worker_id}, Generation #{to_generation}]\n\
         You are starting a fresh LLM session for worker @{worker_id}. \
         Internalize the persisted handoff summary and recent room context below so you can answer \
         follow-up questions and continue work seamlessly.\n\n\
         ### Persisted Handoff Summary\n"
    ));
    out.push_str(summary_md.trim());
    out.push('\n');

    if cowork_linked {
        out.push_str(
            "\n### Workspace `.cowork/` Context\n\
             This worktree uses `.cowork/` documentation. Keep `.cowork/06_evolution/project_state.md` \
             and related status files aligned when completing tasks.\n",
        );
    }

    if !recent_context.is_empty() {
        out.push_str("\n### Recent Room Context\n");
        out.push_str(&format_recent_context_lines(recent_context));
    }

    out.push_str(
        "\nIf you have successfully loaded this handoff context and are ready to continue, \
         start your reply with the exact token `HANDOFF_READY` (for example: \
         `HANDOFF_READY: loaded handoff summary`). \
         If you could not load the context or are not ready, start your reply with \
         `HANDOFF_NOT_READY: <reason>`.",
    );
    out
}

/// Builds a `reqwest::Client` matching the daemon's `--tls-ca` / `--tls-pin` settings so REST
/// helpers (lock renewal and recent room context fetch) work identically over HTTP and LAN HTTPS.
pub fn build_daemon_http_client(
    hub_url: &str,
    allow_insecure_http: bool,
    tls_ca: Option<&Path>,
    tls_pin: Option<&str>,
) -> Result<(String, reqwest::Client), DomainError> {
    let (http_base, is_tls) = build_hub_http_url(hub_url, allow_insecure_http)?;
    let mut builder = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .connect_timeout(Duration::from_secs(5));
    if is_tls {
        if let Some(rustls_cfg) = build_rustls_client_config(tls_ca, tls_pin)? {
            builder = builder.use_preconfigured_tls((*rustls_cfg).clone());
        }
    }
    let client = builder.build().map_err(|err| {
        DomainError::new(
            ErrorCode::ErrInternal,
            format!("Failed to construct daemon HTTP client: {err}"),
        )
    })?;
    Ok((http_base, client))
}

/// Renews all active shared resource locks currently owned by `worker_id` using the active
/// connection token (`dnx_c_...`) so locks never expire while a handoff is executing (`ADR-005` §2).
///
/// Returns the number of locks successfully renewed.
pub async fn renew_owned_locks_once(
    http_client: &reqwest::Client,
    hub_http_base: &str,
    conn_token: &SecretToken,
    worker_id: &str,
) -> usize {
    let list_url = format!("{hub_http_base}/api/v1/locks");
    let auth_header = format!("Bearer {}", conn_token.expose());

    let list_res = match http_client
        .get(&list_url)
        .header("Authorization", &auth_header)
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => match resp.json::<LockListResponse>().await {
            Ok(parsed) => parsed,
            Err(err) => {
                tracing::debug!(worker_id = %worker_id, error = %err, "failed to parse lock list during handoff renewal");
                return 0;
            }
        },
        Ok(resp) => {
            tracing::debug!(worker_id = %worker_id, status = %resp.status(), "lock list request returned non-success during handoff renewal");
            return 0;
        }
        Err(err) => {
            tracing::debug!(worker_id = %worker_id, error = %err, "lock list request failed during handoff renewal");
            return 0;
        }
    };

    let mut renewed = 0usize;
    for lock in list_res
        .locks
        .into_iter()
        .filter(|l| l.owner_worker_id == worker_id)
    {
        let renew_url = format!("{hub_http_base}/api/v1/locks/{}/renew", lock.resource_name);
        let body = RenewLockRequest {
            lease_id: lock.lease_id,
            ttl_sec: None,
        };
        match http_client
            .post(&renew_url)
            .header("Authorization", &auth_header)
            .json(&body)
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => {
                renewed = renewed.saturating_add(1);
            }
            Ok(resp) => {
                tracing::debug!(
                    worker_id = %worker_id,
                    resource = %lock.resource_name,
                    lease_id = lock.lease_id,
                    status = %resp.status(),
                    "lock renew during handoff returned non-success"
                );
            }
            Err(err) => {
                tracing::debug!(
                    worker_id = %worker_id,
                    resource = %lock.resource_name,
                    lease_id = lock.lease_id,
                    error = %err,
                    "lock renew during handoff failed"
                );
            }
        }
    }
    renewed
}

/// Fetches up to `limit` recent messages from `room_id` via `GET /api/v1/rooms/{room_id}/messages`
/// for daemon-initiated automatic threshold handoffs. Returns an empty Vec on any transient error.
pub async fn fetch_recent_room_messages(
    http_client: &reqwest::Client,
    hub_http_base: &str,
    conn_token: &SecretToken,
    room_id: &str,
    limit: usize,
) -> Vec<Value> {
    let clamped = limit.clamp(1, HANDOFF_RECENT_CONTEXT_LIMIT);
    let url = format!("{hub_http_base}/api/v1/rooms/{room_id}/messages?limit={clamped}");
    let auth_header = format!("Bearer {}", conn_token.expose());
    let Ok(resp) = http_client
        .get(&url)
        .header("Authorization", &auth_header)
        .send()
        .await
    else {
        return Vec::new();
    };
    if !resp.status().is_success() {
        return Vec::new();
    }
    let Ok(list) = resp.json::<MessageListResponse>().await else {
        return Vec::new();
    };
    list.messages
        .into_iter()
        .filter_map(|m| serde_json::to_value(m).ok())
        .collect()
}

fn has_markdown_section(doc: &str, heading: &str) -> bool {
    let target = heading.to_ascii_lowercase();
    doc.lines().any(|line| {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix('#') {
            let cleaned = rest.trim_start_matches('#').trim().trim_end_matches(':');
            cleaned.eq_ignore_ascii_case(&target)
        } else {
            false
        }
    })
}

fn format_recent_context_lines(recent_context: &[Value]) -> String {
    let mut out = String::new();
    for msg in recent_context.iter().take(HANDOFF_RECENT_CONTEXT_LIMIT) {
        let sender = msg
            .get("sender_display_name")
            .or_else(|| msg.get("sender_id"))
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        let body = msg
            .get("body_md")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if !body.is_empty() {
            out.push_str(&format!("- {sender}: {}\n", truncate_utf8_clean(body, 600)));
        }
    }
    out
}

fn truncate_utf8_clean(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        return input.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    input[..end].to_owned()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        REQUIRED_SUMMARY_SECTIONS, build_fallback_summary, build_phase1_summary_prompt,
        build_phase2_bootstrap_prompt, detect_cowork_workspace, normalize_handoff_summary,
        should_trigger_threshold_handoff,
    };
    use nexus_protocol::{ContextMetricKind, HandoffTriggerKind};

    #[test]
    fn threshold_policy_respects_exact_vs_estimated_metrics() {
        assert!(should_trigger_threshold_handoff(
            Some(80.0),
            Some(ContextMetricKind::Exact),
            2,
            80.0,
            20
        ));
        assert!(!should_trigger_threshold_handoff(
            Some(79.9),
            Some(ContextMetricKind::Exact),
            25,
            80.0,
            20
        ));
        assert!(should_trigger_threshold_handoff(
            Some(40.0),
            Some(ContextMetricKind::Estimated),
            20,
            80.0,
            20
        ));
        assert!(should_trigger_threshold_handoff(
            Some(82.0),
            Some(ContextMetricKind::Estimated),
            3,
            80.0,
            20
        ));
        assert!(!should_trigger_threshold_handoff(
            Some(40.0),
            Some(ContextMetricKind::Estimated),
            19,
            80.0,
            20
        ));
    }

    #[test]
    fn cowork_prompt_hint_is_strictly_conditional() {
        let without = build_phase1_summary_prompt(
            "w1",
            1,
            HandoffTriggerKind::Manual,
            None,
            false,
            &[],
            None,
        );
        assert!(!without.contains(".cowork/"));

        let with = build_phase1_summary_prompt(
            "w1",
            1,
            HandoffTriggerKind::Manual,
            Some("preserve lock"),
            true,
            &[],
            None,
        );
        assert!(with.contains(".cowork/"));
        assert!(with.contains("preserve lock"));
    }

    #[test]
    fn normalize_and_fallback_guarantee_five_required_sections() {
        let partial = "## Goal\nBuild handoff\n## Next Action\nRun tests";
        let normalized = normalize_handoff_summary(partial, 64 * 1024);
        for sec in REQUIRED_SUMMARY_SECTIONS {
            assert!(normalized.contains(&format!("## {sec}")), "missing {sec}");
        }

        let fallback = build_fallback_summary(
            "w1",
            2,
            HandoffTriggerKind::Threshold,
            Some("context full"),
            false,
            &[json!({"sender_display_name": "Alice", "body_md": "Decision: use port 7700"})],
            Some("## Confirmed Decisions\n- Previous decision X"),
            "context window exceeded",
            64 * 1024,
        );
        for sec in REQUIRED_SUMMARY_SECTIONS {
            assert!(fallback.contains(&format!("## {sec}")), "missing {sec}");
        }
        assert!(fallback.contains("Decision: use port 7700"));
        assert!(fallback.contains("Previous decision X"));

        let bootstrap = build_phase2_bootstrap_prompt("w1", 3, &fallback, false, &[]);
        assert!(bootstrap.contains("Generation #3"));
        assert!(bootstrap.contains("Previous decision X"));
    }

    #[test]
    fn detect_cowork_workspace_requires_real_directory() {
        let tmp =
            std::env::temp_dir().join(format!("dnx-cowork-test-{}", nexus_protocol::new_uuid_v7()));
        std::fs::create_dir_all(&tmp).expect("mkdir tmp");
        assert!(!detect_cowork_workspace(&tmp));
        std::fs::create_dir_all(tmp.join(".cowork")).expect("mkdir .cowork");
        assert!(detect_cowork_workspace(&tmp));
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn normalize_preserves_all_five_headings_when_early_section_exceeds_budget_r9() {
        let max_bytes = 512;
        // `## Goal` alone exceeds `max_bytes`, plus multibyte UTF-8 text in `## Confirmed Decisions`.
        let huge_goal = "G".repeat(max_bytes + 200);
        let korean_decisions = "결정사항: 포트 7700 유지 ".repeat(40);
        let raw = format!(
            "## Goal\n{huge_goal}\n\n\
             ## Confirmed Decisions\n{korean_decisions}\n\n\
             ## Changed Files & State\n- handoff.rs\n\n\
             ## Open Tasks\n- Run full gates\n\n\
             ## Next Action\nContinue TASK-012 verification"
        );
        let out = normalize_handoff_summary(&raw, max_bytes);
        assert!(
            out.len() <= max_bytes,
            "normalized summary {} bytes exceeded max_bytes {max_bytes}",
            out.len()
        );
        for sec in REQUIRED_SUMMARY_SECTIONS {
            assert!(
                out.contains(&format!("## {sec}")),
                "required heading `## {sec}` was clipped by truncation:\n{out}"
            );
        }
        assert!(out.contains("Continue TASK-012 verification"));
    }

    #[test]
    fn validate_phase2_bootstrap_result_enforces_ack_and_fresh_handle_r4() {
        use crate::adapter::AdapterInvokeResult;
        use nexus_protocol::ContextMetric;

        let make = |text: &str, handle: Option<&str>| AdapterInvokeResult {
            final_text: text.to_owned(),
            reasoning_text: None,
            session_handle: handle.map(str::to_owned),
            usage: None,
            context_metric: ContextMetric::Exact { pct: 5.0 },
        };

        assert!(
            super::validate_phase2_bootstrap_result(&make("", Some("sess-2")), Some("sess-1"))
                .is_err()
        );
        assert!(
            super::validate_phase2_bootstrap_result(&make("   \n", Some("sess-2")), Some("sess-1"))
                .is_err()
        );
        assert!(
            super::validate_phase2_bootstrap_result(
                &make("HANDOFF_READY: ok", None),
                Some("sess-1")
            )
            .is_err()
        );
        assert!(
            super::validate_phase2_bootstrap_result(
                &make("HANDOFF_READY: ok", Some("   ")),
                Some("sess-1")
            )
            .is_err()
        );
        assert!(
            super::validate_phase2_bootstrap_result(
                &make("HANDOFF_READY: ok", Some("sess-1")),
                Some("sess-1")
            )
            .is_err()
        );
        assert!(
            super::validate_phase2_bootstrap_result(
                &make("HANDOFF_READY: ok", Some("bad\nhandle")),
                Some("sess-1")
            )
            .is_err()
        );
        let oversized = "x".repeat(513);
        assert!(
            super::validate_phase2_bootstrap_result(
                &make("HANDOFF_READY: ok", Some(&oversized)),
                Some("sess-1")
            )
            .is_err()
        );
        // R5: explicit not-ready, failure prose, or unconfirmed freeform text MUST be rejected
        // even when a valid fresh session_handle is returned.
        assert!(
            super::validate_phase2_bootstrap_result(
                &make("HANDOFF_NOT_READY: summary unreadable", Some("sess-2")),
                Some("sess-1")
            )
            .is_err()
        );
        assert!(
            super::validate_phase2_bootstrap_result(
                &make("요약을 읽을 수 없어 준비되지 않았습니다.", Some("sess-2")),
                Some("sess-1")
            )
            .is_err()
        );
        assert!(
            super::validate_phase2_bootstrap_result(
                &make("I am not HANDOFF_READY yet", Some("sess-2")),
                Some("sess-1")
            )
            .is_err()
        );
        assert!(
            super::validate_phase2_bootstrap_result(
                &make("HANDOFF_READY_FALSE", Some("sess-2")),
                Some("sess-1")
            )
            .is_err()
        );
        assert_eq!(
            super::validate_phase2_bootstrap_result(
                &make("HANDOFF_READY: loaded gen #2", Some("  sess-2  ")),
                Some("sess-1")
            )
            .expect("valid explicit HANDOFF_READY result"),
            "sess-2"
        );
        assert_eq!(
            super::validate_phase2_bootstrap_result(
                &make("**HANDOFF_READY** - context loaded", Some("sess-3")),
                Some("sess-2")
            )
            .expect("markdown-wrapped HANDOFF_READY"),
            "sess-3"
        );
    }
}
