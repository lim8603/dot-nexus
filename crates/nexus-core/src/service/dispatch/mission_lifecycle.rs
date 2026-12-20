//! Planning results and timer transitions for autonomous missions.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use nexus_protocol::ws::CancelReason;
use nexus_protocol::{
    DomainError, ErrorCode, InternalReasonCode, MissionTaskStatus, ThreadSummary, new_uuid_v7,
};
use rusqlite::{Connection, params};
use serde::Deserialize;

use super::{DispatchService, record_cancelled_runs};
use crate::domain::model::DomainEvent;
use crate::domain::state_machine::mission_regular_turn_cap;
use crate::infra::orchestration::{query_mission_tasks, query_thread_summary};
use crate::infra::store::{format_utc_ts, map_sqlite_error as sql};
use crate::service::mission::{
    append_plan_message, exhaust_plan_budget, valid_mission_task_content,
};
use crate::service::mission_completion::parse_fenced_json;

#[derive(Deserialize)]
struct Plan {
    expected_plan_version: Option<u32>,
    tasks: Vec<PlanTask>,
}

#[derive(Deserialize)]
struct PlanTask {
    task_id: Option<String>,
    title: String,
    #[serde(default)]
    description: String,
    assignee_worker_id: Option<String>,
}

fn parse_plan(raw: &str) -> Option<Plan> {
    let plan: Plan = parse_fenced_json(raw, "nexus-plan")?;
    (!plan.tasks.is_empty()).then_some(plan)
}

pub(crate) fn stale_planning_run(
    conn: &Connection,
    run_id: &str,
    stamp: &str,
) -> Result<bool, DomainError> {
    conn.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM worker_runs r JOIN threads t USING(thread_id)
            JOIN workers w USING(worker_id)
            WHERE r.run_id=?1 AND r.trigger_kind='mission' AND r.mission_phase='planning'
              AND (t.status!='planning' OR t.deadline_at IS NULL OR t.deadline_at<=?2
                   OR t.moderator_id IS NOT r.worker_id OR w.mode!='daemon'
                   OR w.supports_readonly_plan=0))",
        params![run_id, stamp],
        |row| row.get(0),
    )
    .map_err(sql)
}

fn store_plan(
    conn: &Connection,
    thread: &ThreadSummary,
    plan: Plan,
    stamp: &str,
) -> Result<bool, DomainError> {
    let thread_id = &thread.thread_id;
    let existing = query_mission_tasks(conn, thread_id)?;
    let by_id: HashMap<_, _> = existing
        .iter()
        .map(|task| (task.task_id.as_str(), task))
        .collect();
    let mut stmt = conn
        .prepare("SELECT worker_id FROM thread_participants WHERE thread_id=?1")
        .map_err(sql)?;
    let participants = stmt
        .query_map([thread_id], |row| row.get::<_, String>(0))
        .map_err(sql)?
        .collect::<Result<HashSet<_>, _>>()
        .map_err(sql)?;
    let mut retained = HashSet::new();
    let mut seq = existing
        .iter()
        .filter(|task| task.status == MissionTaskStatus::Done)
        .map(|task| task.seq)
        .max()
        .unwrap_or(0);
    let mut changes = Vec::new();
    let mut edits = 0u32;
    for task in &plan.tasks {
        if !valid_mission_task_content(&task.title, &task.description)
            || task
                .assignee_worker_id
                .as_ref()
                .is_some_and(|id| !participants.contains(id))
        {
            return Ok(false);
        }
        let previous = if let Some(id) = task.task_id.as_deref() {
            let Some(previous) = by_id.get(id) else {
                return Ok(false);
            };
            let changed = scope_changed(previous, task);
            if !retained.insert(id)
                || (changed
                    && (previous.status == MissionTaskStatus::Done
                        || previous.task_revision == u32::MAX))
            {
                return Ok(false);
            }
            if previous.status == MissionTaskStatus::Done {
                continue;
            }
            Some((*previous, changed))
        } else {
            None
        };
        let Some(next_seq) = seq.checked_add(1) else {
            return Ok(false);
        };
        seq = next_seq;
        if previous.is_none_or(|(previous, changed)| changed || previous.seq != seq) {
            edits += 1;
            changes.push((task, previous, seq));
        }
    }

    let removed = existing.iter().filter(|task| {
        task.status != MissionTaskStatus::Done && !retained.contains(task.task_id.as_str())
    });
    let version = u32::try_from(removed.clone().count())
        .ok()
        .and_then(|removed| edits.checked_add(removed))
        .and_then(|edits| thread.plan_version.checked_add(edits));
    let Some(version) = version else {
        return Ok(false);
    };
    for previous in removed {
        conn.execute(
            "DELETE FROM mission_tasks WHERE task_id=?1",
            [&previous.task_id],
        )
        .map_err(sql)?;
    }
    for (task, previous, seq) in changes {
        if let Some((previous, changed)) = previous {
            conn.execute(
                "UPDATE mission_tasks SET seq=?1, task_revision=task_revision+?2, title=?3,
                        description=?4, assignee_worker_id=?5, updated_at=?6 WHERE task_id=?7",
                params![
                    seq,
                    changed,
                    task.title.trim(),
                    task.description,
                    task.assignee_worker_id,
                    stamp,
                    previous.task_id
                ],
            )
            .map_err(sql)?;
        } else {
            conn.execute(
                "INSERT INTO mission_tasks(task_id,thread_id,seq,title,description,assignee_worker_id,created_at,updated_at)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?7)",
                params![new_uuid_v7(), thread_id, seq, task.title.trim(), task.description, task.assignee_worker_id, stamp],
            ).map_err(sql)?;
        }
    }
    conn.execute(
        "UPDATE threads SET plan_version=?1 WHERE thread_id=?2",
        params![version, thread_id],
    )
    .map_err(sql)?;
    Ok(true)
}

fn scope_changed(previous: &nexus_protocol::MissionTaskDto, task: &PlanTask) -> bool {
    previous.title.trim() != task.title.trim()
        || previous.description != task.description
        || previous.assignee_worker_id != task.assignee_worker_id
}

pub(crate) fn finish_planning_run(
    conn: &Connection,
    thread_id: &str,
    now: DateTime<Utc>,
    outcome: Result<&str, &str>,
) -> Result<Vec<DomainEvent>, DomainError> {
    let (thread, deadline, gated) = read_planning(conn, thread_id)?;
    let stamp = format_utc_ts(now);
    let mut events = Vec::new();
    let parsed = outcome.ok().and_then(parse_plan);
    let stale = parsed
        .as_ref()
        .is_some_and(|plan| plan.expected_plan_version.unwrap_or(0) != thread.plan_version);
    let stored = match parsed {
        Some(plan) if !stale => store_plan(conn, &thread, plan, &stamp)?,
        _ => false,
    };
    if stored {
        events.push(DomainEvent::MissionTasksUpdated {
            thread_id: thread_id.to_owned(),
        });
    }
    conn.execute(
        "UPDATE thread_participants SET response_status=?1 WHERE thread_id=?2 AND role='moderator'",
        params![
            if outcome.is_ok() {
                "responded"
            } else {
                "failed"
            },
            thread_id
        ],
    )
    .map_err(sql)?;
    if !stored {
        let (reason, text) = if stale {
            (
                ErrorCode::ErrPlanVersionMismatch.as_str(),
                "ERR_PLAN_VERSION_MISMATCH: The checklist changed during planning. Review the current checklist and correct or retry the plan.".to_owned(),
            )
        } else if let Err(details) = outcome {
            (
                "planning_run_failed",
                format!(
                    "Planning was paused because the moderator run failed: {details}\n\nCorrect or retry the plan."
                ),
            )
        } else {
            (
                InternalReasonCode::ErrPlanParseFailed.as_str(),
                "ERR_PLAN_PARSE_FAILED: The plan was paused. Review the worker response and correct or retry the plan.".to_owned(),
            )
        };
        pause(conn, thread_id, &deadline, now, reason)?;
        events.push(DomainEvent::MessagePosted(append_plan_message(
            conn, &thread, None, text, now,
        )?));
    } else if thread.used_turns >= mission_regular_turn_cap(thread.max_turns) {
        events.push(DomainEvent::MessagePosted(exhaust_plan_budget(
            conn, &thread, now,
        )?));
    } else if gated {
        conn.execute(
            "UPDATE threads SET status='awaiting_approval', deadline_at=NULL, remaining_time_sec=?1,
                paused_from_status=NULL, pause_reason=NULL, updated_at=?2 WHERE thread_id=?3",
            params![remaining_seconds(&deadline, now)?, stamp, thread_id],
        ).map_err(sql)?;
    } else {
        conn.execute(
            "UPDATE threads SET status='executing', paused_from_status=NULL, pause_reason=NULL,
                updated_at=?1 WHERE thread_id=?2",
            params![stamp, thread_id],
        )
        .map_err(sql)?;
    }
    events.push(DomainEvent::ThreadStateChanged(thread_summary(
        conn, thread_id,
    )?));
    Ok(events)
}

fn thread_summary(conn: &Connection, id: &str) -> Result<ThreadSummary, DomainError> {
    query_thread_summary(conn, id)?
        .ok_or_else(|| DomainError::not_found("Mission thread was not found."))
}

fn read_planning(
    conn: &Connection,
    id: &str,
) -> Result<(ThreadSummary, String, bool), DomainError> {
    let (deadline, gated) = conn.query_row(
        "SELECT deadline_at,require_plan_approval FROM threads WHERE thread_id=?1 AND status='planning'",
        [id], |row| Ok((row.get(0)?, row.get(1)?)),
    ).map_err(sql)?;
    Ok((thread_summary(conn, id)?, deadline, gated))
}

pub(super) fn remaining_seconds(deadline: &str, now: DateTime<Utc>) -> Result<i64, DomainError> {
    let deadline = DateTime::parse_from_rfc3339(deadline)
        .map_err(|_| DomainError::new(ErrorCode::ErrInternal, "Invalid mission deadline."))?;
    Ok((deadline
        .signed_duration_since(now)
        .num_milliseconds()
        .max(0)
        + 999)
        / 1000)
}

fn pause(
    conn: &Connection,
    id: &str,
    deadline: &str,
    now: DateTime<Utc>,
    reason: &str,
) -> Result<(), DomainError> {
    conn.execute(
        "UPDATE threads SET status='paused', paused_from_status='planning', pause_reason=?1,
            remaining_time_sec=?2, deadline_at=NULL, updated_at=?3 WHERE thread_id=?4",
        params![
            reason,
            remaining_seconds(deadline, now)?,
            format_utc_ts(now),
            id
        ],
    )
    .map_err(sql)?;
    Ok(())
}

fn due_plans(conn: &Connection, now: &str) -> Result<Vec<String>, DomainError> {
    let mut stmt = conn
        .prepare(
            "SELECT t.thread_id FROM threads t
         WHERE t.kind='mission' AND t.status='planning' AND t.deadline_at IS NOT NULL
           AND (t.deadline_at<=?1 OR NOT EXISTS(
                SELECT 1 FROM worker_runs r JOIN workers w USING(worker_id)
                WHERE r.thread_id=t.thread_id AND r.mission_phase='planning'
                  AND r.status IN ('queued','running') AND w.worker_id=t.moderator_id
                  AND w.mode='daemon' AND w.supports_readonly_plan=1
                  AND w.status!='offline' AND w.connection_id IS NOT NULL))
         ORDER BY t.deadline_at,t.thread_id",
        )
        .map_err(sql)?;
    stmt.query_map([now], |row| row.get(0))
        .map_err(sql)?
        .collect::<Result<_, _>>()
        .map_err(sql)
}

impl DispatchService {
    pub(super) async fn poll_mission_plans(&self) -> Result<bool, DomainError> {
        let stamp = format_utc_ts(self.clock.now_utc());
        let (active, due) = self.store.read(move |conn| {
            let active = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM threads WHERE kind='mission' AND status='planning' AND deadline_at IS NOT NULL)",
                [], |row| row.get::<_, bool>(0),
            ).map_err(sql)?;
            Ok((active, active && !due_plans(conn, &stamp)?.is_empty()))
        }).await?;
        if !due {
            return Ok(active);
        }

        let svc = self.clone();
        tokio::spawn(async move {
            let _fence = svc.dispatch_fence.write().await;
            let clock = Arc::clone(&svc.clock);
            let publisher = Arc::clone(&svc.events);
            let (cancellations, _) = svc.store.write_with_post_commit(move |tx| {
                let now = clock.now_utc();
                let stamp = format_utc_ts(now);
                let mut cancellations = Vec::new();
                let mut events = Vec::new();
                for id in due_plans(tx, &stamp)? {
                    let (thread, deadline, _) = read_planning(tx, &id)?;
                    let cancelled = tx.prepare(
                        "SELECT worker_id,run_id,status='running' FROM worker_runs
                         WHERE thread_id=?1 AND mission_phase='planning' AND status IN ('queued','running')",
                    ).map_err(sql)?.query_map([&id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                        .map_err(sql)?.collect::<Result<Vec<_>, _>>().map_err(sql)?;
                    let reason = if deadline <= stamp { CancelReason::Timeout } else { CancelReason::ThreadCancelled };
                    let (runs, workers) = record_cancelled_runs(tx, &cancelled, reason, &stamp)?;
                    if reason == CancelReason::Timeout {
                        tx.execute("UPDATE threads SET status='timed_out', deadline_at=NULL,
                            remaining_time_sec=0, updated_at=?1 WHERE thread_id=?2", params![stamp,id]).map_err(sql)?;
                        events.push(DomainEvent::MessagePosted(append_plan_message(tx, &thread, None,
                            "The mission reached its time limit before the plan was ready. The saved checklist remains available.".into(), now)?));
                    } else {
                        pause(tx, &id, &deadline, now, "moderator_unavailable")?;
                        events.push(DomainEvent::MessagePosted(append_plan_message(tx, &thread, None,
                            "Planning was paused because the moderator or its run is unavailable.".into(), now)?));
                    }
                    tx.execute("UPDATE thread_participants SET response_status=?1
                        WHERE thread_id=?2 AND role='moderator' AND response_status='pending'",
                        params![if reason == CancelReason::Timeout { "cancelled" } else { "failed" }, id]).map_err(sql)?;
                    events.extend(runs.into_iter().map(|run| DomainEvent::WorkerRunUpdated(Box::new(run))));
                    events.extend(workers.into_iter().map(DomainEvent::WorkerPresenceChanged));
                    events.push(DomainEvent::ThreadStateChanged(thread_summary(tx, &id)?));
                    cancellations.push((cancelled, reason));
                }
                Ok((cancellations, events))
            }, move |(_, events)| {
                for event in events {
                    publisher.publish(event.clone());
                }
            }).await?;
            for (cancelled, reason) in cancellations {
                svc.send_committed_cancellations(&cancelled, reason).await;
            }
            Ok(true)
        }).await.map_err(|err| DomainError::new(ErrorCode::ErrInternal, format!("Mission timer task failed: {err}")))?
    }
}

#[cfg(test)]
mod tests {
    use super::parse_plan;

    #[test]
    fn plan_fence_accepts_trailing_space_and_common_line_endings() {
        for newline in ["\n", "\r\n", "\r"] {
            let plan = [
                "Planning notes",
                "```nexus-plan \t",
                r#"{"tasks":[{"title":"Check output"}]}"#,
                "```",
                "End of plan",
            ]
            .join(newline);
            assert_eq!(parse_plan(&plan).unwrap().tasks[0].title, "Check output");
        }
    }
}
