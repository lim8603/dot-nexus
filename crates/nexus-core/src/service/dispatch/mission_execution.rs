//! Assignment and turn accounting for approved mission work.

use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use nexus_protocol::ws::CancelReason;
use nexus_protocol::{DomainError, ErrorCode, ThreadSummary, WorkerRunDto, new_uuid_v7};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use super::mission_lifecycle::remaining_seconds;
use super::mission_summary::{consume_conclusion_turn, reserve_conclusion};
use super::{DispatchService, record_cancelled_runs};
use crate::domain::model::{DEFAULT_DISCONNECT_GRACE_SEC, DomainEvent};
use crate::domain::state_machine::mission_regular_turn_cap;
use crate::infra::orchestration::{query_thread_summary, query_worker_run_dto_in_tx};
use crate::infra::store::{format_utc_ts, map_sqlite_error as sql};
use crate::service::mission::append_plan_message;

pub(crate) type CancelledRun = (String, String, bool);

const STALE_ASSIGNMENT: &str = "t.status!='executing' OR t.deadline_at IS NULL
    OR (t.require_plan_approval=1 AND t.approved_plan_version IS NOT t.plan_version)
    OR NOT EXISTS (SELECT 1 FROM mission_tasks m JOIN workers w ON w.worker_id=r.worker_id
        WHERE m.thread_id=r.thread_id AND m.task_id=r.mission_task_id
          AND m.task_revision=r.mission_task_revision AND m.status IN ('todo','in_progress')
          AND (m.assignee_worker_id=r.worker_id OR (m.assignee_worker_id IS NULL AND (
              r.worker_id=t.moderator_id OR EXISTS (SELECT 1 FROM thread_participants p
                  WHERE p.thread_id=t.thread_id AND p.worker_id=r.worker_id))))
          AND w.mode='daemon' AND w.status!='offline' AND w.connection_id IS NOT NULL)";

pub(super) fn stale_execution_run(
    conn: &Connection,
    run_id: &str,
    now: &str,
) -> Result<bool, DomainError> {
    conn.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM worker_runs r JOIN threads t USING(thread_id)
                  WHERE r.run_id=?1 AND r.mission_phase='executing'
                    AND ({STALE_ASSIGNMENT} OR t.deadline_at<=?2))"
        ),
        params![run_id, now],
        |row| row.get(0),
    )
    .map_err(sql)
}

pub(crate) fn execution_prompt(
    conn: &Connection,
    thread_id: &str,
    task_id: &str,
    revision: u32,
    goal: &str,
) -> Result<String, DomainError> {
    let (title, description, criteria): (String, String, Option<String>) = conn
        .query_row(
            "SELECT m.title, m.description, t.completion_criteria FROM mission_tasks m
         JOIN threads t USING(thread_id)
         WHERE m.thread_id=?1 AND m.task_id=?2 AND m.task_revision=?3",
            params![thread_id, task_id, revision],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .map_err(sql)?;
    let example = serde_json::json!({
        "task_id": task_id, "task_revision": revision, "outcome": "done", "summary_md": "..."
    });
    Ok(format!(
        "Execute only the assigned mission task. Report its result in a fenced nexus-task-result \
         block. Use outcome done, in_progress, or blocked. Preserve the task ID and revision.\n\n\
         ```nexus-task-result\n{example}\n```\n\n\
         Mission goal:\n{goal}\n\nCompletion criteria:\n{}\n\nAssigned task: {title}\n{description}",
        criteria.as_deref().unwrap_or("None specified."),
    ))
}

pub(super) fn bind_execution_model(tx: &Transaction<'_>, run_id: &str) -> Result<(), DomainError> {
    // A worker may re-register while the assignment waits. Freeze the model used at dispatch.
    tx.execute(
        "UPDATE worker_runs SET (adapter_kind, model_id)=(
             SELECT w.adapter_kind,w.model_id FROM workers w WHERE w.worker_id=worker_runs.worker_id
         ) WHERE run_id=?1 AND mission_phase='executing' AND status='running'",
        [run_id],
    )
    .map_err(sql)?;
    Ok(())
}

struct Assignment {
    task_id: String,
    revision: u32,
    worker_id: String,
}

enum Advance {
    Wait,
    Assign(Assignment),
    Pause {
        deadline: String,
        reason: ExecutionPause,
    },
    Summarize,
    Timeout,
    Exhausted,
}

enum ExecutionPause {
    ModeratorUnavailable,
    EmptyChecklist,
}

fn execution_threads(conn: &Connection) -> Result<Vec<String>, DomainError> {
    let mut stmt = conn
        .prepare(
            "SELECT thread_id FROM threads WHERE kind='mission' AND status='executing'
         AND deadline_at IS NOT NULL ORDER BY deadline_at,thread_id",
        )
        .map_err(sql)?;
    stmt.query_map([], |row| row.get(0))
        .map_err(sql)?
        .collect::<Result<_, _>>()
        .map_err(sql)
}

fn stale_queued(conn: &Connection) -> Result<Vec<CancelledRun>, DomainError> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT r.worker_id, r.run_id, 0 FROM worker_runs r JOIN threads t USING(thread_id)
         WHERE r.mission_phase='executing' AND r.status='queued' AND ({STALE_ASSIGNMENT})
         ORDER BY r.worker_id,r.run_id",
        ))
        .map_err(sql)?;
    stmt.query_map([], cancelled_row)
        .map_err(sql)?
        .collect::<Result<_, _>>()
        .map_err(sql)
}

fn cancelled_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<CancelledRun> {
    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
}

#[derive(Default)]
struct DetachedRuns {
    reconnecting: bool,
    timed_out: Vec<CancelledRun>,
    disconnected: Vec<CancelledRun>,
}

fn detached_runs(conn: &Connection, now: DateTime<Utc>) -> Result<DetachedRuns, DomainError> {
    let cutoff = now - Duration::seconds(DEFAULT_DISCONNECT_GRACE_SEC as i64);
    let mut stmt = conn.prepare(
        "SELECT r.worker_id,r.run_id,1,t.deadline_at IS NOT NULL AND t.deadline_at<=?1,
                w.updated_at<=?2
         FROM worker_runs r JOIN workers w USING(worker_id) JOIN threads t USING(thread_id)
         WHERE r.mission_phase='executing' AND r.status='running'
           AND (w.status='offline' OR w.connection_id IS NULL OR w.connection_id IS NOT r.connection_id)
         ORDER BY r.worker_id,r.run_id",
    ).map_err(sql)?;
    let rows = stmt
        .query_map(params![format_utc_ts(now), format_utc_ts(cutoff)], |row| {
            Ok((
                cancelled_row(row)?,
                row.get::<_, bool>(3)?,
                row.get::<_, bool>(4)?,
            ))
        })
        .map_err(sql)?;
    let mut runs = DetachedRuns::default();
    for row in rows {
        let (run, past_deadline, past_grace) = row.map_err(sql)?;
        if past_deadline {
            runs.timed_out.push(run);
        } else if past_grace {
            runs.disconnected.push(run);
        } else {
            runs.reconnecting = true;
        }
    }
    Ok(runs)
}

fn inspect(conn: &Connection, id: &str, now: &str) -> Result<Advance, DomainError> {
    struct State {
        deadline: String,
        max_turns: u32,
        used_turns: u32,
        authorized: bool,
        stopped: bool,
        moderator_online: bool,
        active: bool,
        running: bool,
    }
    let state = conn
        .query_row(
            "SELECT t.deadline_at, t.max_turns, t.used_turns,
                t.require_plan_approval=0 OR t.approved_plan_version IS t.plan_version,
                rooms.kill_switch OR hub_state.global_kill_switch,
                EXISTS(SELECT 1 FROM workers w WHERE w.worker_id=t.moderator_id
                    AND w.status!='offline' AND w.connection_id IS NOT NULL),
                EXISTS(SELECT 1 FROM worker_runs r WHERE r.thread_id=t.thread_id
                    AND r.mission_phase='executing' AND r.status IN ('queued','running')),
                EXISTS(SELECT 1 FROM worker_runs r WHERE r.thread_id=t.thread_id
                    AND r.mission_phase='executing' AND r.status='running')
         FROM threads t JOIN rooms USING(room_id) CROSS JOIN hub_state
         WHERE t.thread_id=?1 AND t.status='executing' AND hub_state.id=1",
            [id],
            |row| {
                Ok(State {
                    deadline: row.get(0)?,
                    max_turns: row.get(1)?,
                    used_turns: row.get(2)?,
                    authorized: row.get(3)?,
                    stopped: row.get(4)?,
                    moderator_online: row.get(5)?,
                    active: row.get(6)?,
                    running: row.get(7)?,
                })
            },
        )
        .map_err(sql)?;
    if state.stopped {
        return Ok(Advance::Wait);
    }
    if state.deadline.as_str() <= now {
        // The in-flight general turn may finish its run history without advancing the checklist.
        return Ok(if state.running {
            Advance::Wait
        } else {
            Advance::Timeout
        });
    }
    if !state.authorized {
        return Ok(Advance::Wait);
    }
    if !state.active {
        let checklist = checklist_counts(conn, id)?;
        if checklist.total > 0 && checklist.done + checklist.cancelled == checklist.total {
            return Ok(Advance::Summarize);
        }
        if state.used_turns >= mission_regular_turn_cap(state.max_turns) {
            return Ok(Advance::Exhausted);
        }
        if checklist.total == 0 {
            return Ok(Advance::Pause {
                deadline: state.deadline,
                reason: ExecutionPause::EmptyChecklist,
            });
        }
    }
    if !state.moderator_online {
        return Ok(Advance::Pause {
            deadline: state.deadline,
            reason: ExecutionPause::ModeratorUnavailable,
        });
    }
    if state.active {
        return Ok(Advance::Wait);
    }

    // Give untouched tasks their first turn before retrying a prior incomplete result.
    let next = conn
        .query_row(
            "SELECT m.task_id, m.task_revision, w.worker_id
         FROM mission_tasks m JOIN threads t USING(thread_id)
         JOIN workers w ON w.worker_id=COALESCE(m.assignee_worker_id,
             (SELECT lead.worker_id FROM workers lead WHERE lead.worker_id=t.moderator_id
                AND lead.mode='daemon' AND lead.status!='offline' AND lead.connection_id IS NOT NULL),
             (SELECT min(candidate.worker_id) FROM thread_participants p
                JOIN workers candidate USING(worker_id) WHERE p.thread_id=t.thread_id
                  AND candidate.mode='daemon' AND candidate.status!='offline'
                  AND candidate.connection_id IS NOT NULL))
         WHERE m.thread_id=?1 AND m.status IN ('todo','in_progress')
           AND w.mode='daemon' AND w.status!='offline' AND w.connection_id IS NOT NULL
         ORDER BY (SELECT max(r.rowid) FROM worker_runs r
                   WHERE r.thread_id=m.thread_id AND r.mission_task_id=m.task_id
                     AND r.mission_task_revision=m.task_revision), m.seq, m.task_id LIMIT 1",
            [id],
            |row| {
                Ok(Assignment {
                    task_id: row.get(0)?,
                    revision: row.get(1)?,
                    worker_id: row.get(2)?,
                })
            },
        )
        .optional()
        .map_err(sql)?;
    Ok(next.map_or(Advance::Wait, Advance::Assign))
}

struct ChecklistCounts {
    done: i64,
    cancelled: i64,
    total: i64,
}

fn checklist_counts(conn: &Connection, id: &str) -> Result<ChecklistCounts, DomainError> {
    conn.query_row(
        "SELECT count(CASE WHEN status='done' THEN 1 END),
                count(CASE WHEN status='cancelled' THEN 1 END), count(*)
         FROM mission_tasks WHERE thread_id=?1",
        [id],
        |row| {
            Ok(ChecklistCounts {
                done: row.get(0)?,
                cancelled: row.get(1)?,
                total: row.get(2)?,
            })
        },
    )
    .map_err(sql)
}

/// A mission that just entered `summarizing` and the chair run reserved for its conclusion.
pub(crate) struct SummaryEntry {
    pub(crate) thread: ThreadSummary,
    pub(crate) run: Option<WorkerRunDto>,
}

impl SummaryEntry {
    pub(crate) fn into_events(self) -> Vec<DomainEvent> {
        let mut events = vec![DomainEvent::ThreadStateChanged(self.thread)];
        events.extend(
            self.run
                .map(|run| DomainEvent::WorkerRunUpdated(Box::new(run))),
        );
        events
    }
}

/// Advances a fully executed checklist, spends the reserved last turn and reserves the chair's run.
pub(crate) fn enter_summary_if_ready(
    conn: &Connection,
    id: &str,
    now: DateTime<Utc>,
) -> Result<Option<SummaryEntry>, DomainError> {
    let changed = conn
        .execute(
            "UPDATE threads SET status='summarizing',updated_at=?2
         WHERE thread_id=?1 AND kind='mission' AND status='executing' AND deadline_at>?2
           AND (require_plan_approval=0 OR approved_plan_version=plan_version)
           AND EXISTS(SELECT 1 FROM mission_tasks WHERE thread_id=?1)
           AND NOT EXISTS(SELECT 1 FROM mission_tasks WHERE thread_id=?1 AND status NOT IN ('done','cancelled'))
           AND NOT EXISTS(SELECT 1 FROM worker_runs WHERE thread_id=?1
               AND mission_phase='executing' AND status='running')",
            params![id, format_utc_ts(now)],
        )
        .map_err(sql)?;
    if changed == 0 {
        return Ok(None);
    }
    consume_conclusion_turn(conn, id)?;
    let run = reserve_conclusion(conn, id, now)?;
    Ok(query_thread_summary(conn, id)?.map(|thread| SummaryEntry { thread, run }))
}

fn reserve_task(
    tx: &Transaction<'_>,
    id: &str,
    assignment: Assignment,
    stamp: &str,
    events: &mut Vec<DomainEvent>,
) -> Result<(), DomainError> {
    let run_id = new_uuid_v7();
    tx.execute(
        "INSERT INTO worker_runs (run_id, worker_id, generation, adapter_kind, model_id,
             room_id, thread_id, trigger_message_id, trigger_kind, mission_phase, mission_task_id,
             mission_task_revision, origin_actor_type, status, prompt_preview, created_at)
         SELECT ?2, w.worker_id, w.active_generation, w.adapter_kind, w.model_id,
             t.room_id, t.thread_id, t.root_message_id, 'mission', 'executing', m.task_id,
             m.task_revision, 'orchestrator', 'queued', substr(m.title,1,240), ?6
         FROM threads t JOIN mission_tasks m USING(thread_id) JOIN workers w ON w.worker_id=?3
         WHERE t.thread_id=?1 AND m.task_id=?4 AND m.task_revision=?5",
        params![
            id,
            run_id,
            assignment.worker_id,
            assignment.task_id,
            assignment.revision,
            stamp
        ],
    )
    .map_err(sql)?;
    let run = query_worker_run_dto_in_tx(tx, &run_id)?.ok_or_else(|| {
        DomainError::new(
            ErrorCode::ErrInternal,
            "Mission assignment was not reserved.",
        )
    })?;
    tx.execute(
        "UPDATE threads SET used_turns=used_turns+1,updated_at=?2 WHERE thread_id=?1",
        params![id, stamp],
    )
    .map_err(sql)?;
    let changed = tx
        .execute(
            "UPDATE mission_tasks SET status='in_progress',updated_at=?2
         WHERE task_id=?1 AND status='todo'",
            params![assignment.task_id, stamp],
        )
        .map_err(sql)?;
    if changed != 0 {
        events.push(DomainEvent::MissionTasksUpdated {
            thread_id: id.to_owned(),
        });
    }
    events.push(DomainEvent::WorkerRunUpdated(Box::new(run)));
    Ok(())
}

#[derive(Default)]
struct TickChanges {
    events: Vec<DomainEvent>,
    cancellations: Vec<(Vec<CancelledRun>, CancelReason)>,
}

impl TickChanges {
    fn cancel(
        &mut self,
        tx: &Transaction<'_>,
        runs: Vec<CancelledRun>,
        reason: CancelReason,
        stamp: &str,
    ) -> Result<(), DomainError> {
        if !runs.is_empty() {
            let (updated, workers) = record_cancelled_runs(tx, &runs, reason, stamp)?;
            self.events.extend(
                updated
                    .into_iter()
                    .map(|run| DomainEvent::WorkerRunUpdated(Box::new(run))),
            );
            self.events
                .extend(workers.into_iter().map(DomainEvent::WorkerPresenceChanged));
            self.cancellations.push((runs, reason));
        }
        Ok(())
    }
}

fn advance(
    tx: &Transaction<'_>,
    id: &str,
    now: DateTime<Utc>,
    stamp: &str,
    changes: &mut TickChanges,
) -> Result<(), DomainError> {
    let report = match inspect(tx, id, stamp)? {
        Advance::Wait => return Ok(()),
        Advance::Assign(assignment) => {
            reserve_task(tx, id, assignment, stamp, &mut changes.events)?;
            None
        }
        Advance::Pause { deadline, reason } => {
            let (paused_from, reason, report) = match reason {
                ExecutionPause::ModeratorUnavailable => (
                    "executing",
                    "moderator_unavailable",
                    "Mission execution was paused because the moderator disconnected.",
                ),
                ExecutionPause::EmptyChecklist => (
                    "planning",
                    "empty_checklist",
                    "Mission execution was paused because the checklist is empty. Add tasks to the plan to continue.",
                ),
            };
            tx.execute(
                "UPDATE threads SET status='paused',paused_from_status=?4,
                pause_reason=?5,remaining_time_sec=?2,deadline_at=NULL,updated_at=?3
                WHERE thread_id=?1",
                params![
                    id,
                    remaining_seconds(&deadline, now)?,
                    stamp,
                    paused_from,
                    reason
                ],
            )
            .map_err(sql)?;
            Some(report)
        }
        Advance::Summarize => {
            if let Some(entry) = enter_summary_if_ready(tx, id, now)? {
                changes.events.extend(entry.into_events());
            }
            return Ok(());
        }
        Advance::Timeout => {
            let mut stmt = tx.prepare("SELECT worker_id,run_id,status='running' FROM worker_runs
                WHERE thread_id=?1 AND mission_phase='executing' AND status IN ('queued','running')").map_err(sql)?;
            let runs = stmt
                .query_map([id], cancelled_row)
                .map_err(sql)?
                .collect::<Result<_, _>>()
                .map_err(sql)?;
            changes.cancel(tx, runs, CancelReason::Timeout, stamp)?;
            finish_execution(tx, id, "timed_out", stamp)?;
            Some("Mission execution reached its time limit.")
        }
        Advance::Exhausted => {
            finish_execution(tx, id, "budget_exhausted", stamp)?;
            Some("Mission execution reached its regular turn limit.")
        }
    };
    let thread = query_thread_summary(tx, id)?
        .ok_or_else(|| DomainError::not_found("Mission thread was not found."))?;
    if let Some(text) = report {
        let checklist = checklist_counts(tx, id)?;
        let mut body = format!(
            "{text} {} of {} checklist tasks are complete.",
            checklist.done,
            checklist.total - checklist.cancelled
        );
        if checklist.cancelled != 0 {
            body.push_str(&format!(" Cancelled tasks: {}.", checklist.cancelled));
        }
        changes
            .events
            .push(DomainEvent::MessagePosted(append_plan_message(
                tx, &thread, None, body, now,
            )?));
    }
    changes.events.push(DomainEvent::ThreadStateChanged(thread));
    Ok(())
}

fn finish_execution(
    tx: &Transaction<'_>,
    id: &str,
    status: &str,
    stamp: &str,
) -> Result<(), DomainError> {
    tx.execute(
        "UPDATE threads SET status=?2,deadline_at=NULL,remaining_time_sec=0,updated_at=?3
         WHERE thread_id=?1",
        params![id, status, stamp],
    )
    .map_err(sql)?;
    Ok(())
}

impl DispatchService {
    /// Keeps plan changes ordered with queued-run promotion and outbound delivery.
    pub(crate) async fn serialize_mission_task_edit<F, T>(
        &self,
        operation: F,
    ) -> Result<T, DomainError>
    where
        F: Future<Output = Result<T, DomainError>> + Send + 'static,
        T: Send + 'static,
    {
        self.serialize_mission_transition(async move {
            operation.await.map(|result| (result, Vec::new()))
        })
        .await
    }

    /// Keeps the committed mission transition and its outbound cancellations ordered with dispatch.
    pub(crate) async fn serialize_mission_transition<F, T>(
        &self,
        operation: F,
    ) -> Result<T, DomainError>
    where
        F: Future<Output = Result<(T, Vec<CancelledRun>), DomainError>> + Send + 'static,
        T: Send + 'static,
    {
        let svc = self.clone();
        tokio::spawn(async move {
            let _fence = svc.dispatch_fence.write().await;
            let (result, cancelled) = operation.await?;
            svc.send_committed_cancellations(&cancelled, CancelReason::ThreadCancelled)
                .await;
            Ok(result)
        })
        .await
        .map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("Mission write failed: {err}"),
            )
        })?
    }

    pub(super) async fn poll_mission_execution(&self) -> Result<bool, DomainError> {
        let now = self.clock.now_utc();
        let stamp = format_utc_ts(now);
        let (active, work) = self
            .store
            .read(move |conn| {
                let ids = execution_threads(conn)?;
                for id in &ids {
                    if !matches!(inspect(conn, id, &stamp)?, Advance::Wait) {
                        return Ok((true, true));
                    }
                }
                let detached = detached_runs(conn, now)?;
                let work = !detached.timed_out.is_empty()
                    || !detached.disconnected.is_empty()
                    || !stale_queued(conn)?.is_empty();
                Ok((!ids.is_empty() || detached.reconnecting, work))
            })
            .await?;
        if !work {
            return Ok(active);
        }

        let svc = self.clone();
        tokio::spawn(async move {
            let _fence = svc.dispatch_fence.write().await;
            let clock = Arc::clone(&svc.clock);
            let publisher = Arc::clone(&svc.events);
            let changes = svc
                .store
                .write_with_post_commit(
                    move |tx| {
                        let now = clock.now_utc();
                        let stamp = format_utc_ts(now);
                        let mut changes = TickChanges::default();
                        let detached = detached_runs(tx, now)?;
                        changes.cancel(tx, detached.timed_out, CancelReason::Timeout, &stamp)?;
                        changes.cancel(
                            tx,
                            detached.disconnected,
                            CancelReason::ThreadCancelled,
                            &stamp,
                        )?;
                        changes.cancel(
                            tx,
                            stale_queued(tx)?,
                            CancelReason::ThreadCancelled,
                            &stamp,
                        )?;
                        for id in execution_threads(tx)? {
                            advance(tx, &id, now, &stamp, &mut changes)?;
                        }
                        changes.cancel(
                            tx,
                            stale_queued(tx)?,
                            CancelReason::ThreadCancelled,
                            &stamp,
                        )?;
                        Ok(changes)
                    },
                    move |changes| {
                        for event in &changes.events {
                            publisher.publish(event.clone());
                        }
                    },
                )
                .await?;
            for (runs, reason) in changes.cancellations {
                svc.send_committed_cancellations(&runs, reason).await;
            }
            Ok(true)
        })
        .await
        .map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("Mission execution tick failed: {err}"),
            )
        })?
    }
}
