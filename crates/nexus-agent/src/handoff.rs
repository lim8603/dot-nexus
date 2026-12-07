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

use crate::tls::{build_hub_http_url, build_rustls_client_config};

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
/// `max_bytes` (`ADR-005`, `US-006 AC-2`).
#[must_use]
pub fn normalize_handoff_summary(raw: &str, max_bytes: usize) -> String {
    let mut normalized = raw.trim().to_owned();
    if normalized.is_empty() {
        normalized = String::from("_No summary text returned by source session._");
    }

    let missing: Vec<&str> = REQUIRED_SUMMARY_SECTIONS
        .iter()
        .copied()
        .filter(|heading| !has_markdown_section(&normalized, heading))
        .collect();

    if !missing.is_empty() {
        let mut suffix = String::new();
        for heading in missing {
            suffix.push_str(&format!("\n\n## {heading}\n- (None noted)\n"));
        }
        let budget_for_body = max_bytes.saturating_sub(suffix.len());
        let mut combined = truncate_utf8_clean(&normalized, budget_for_body);
        combined.push_str(&suffix);
        return truncate_utf8_clean(&combined, max_bytes);
    }

    truncate_utf8_clean(&normalized, max_bytes)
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
        "\nReply with a concise acknowledgement confirming you have loaded this handoff context and are ready.",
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
}
