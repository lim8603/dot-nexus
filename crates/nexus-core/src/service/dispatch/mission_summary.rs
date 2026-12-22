//! Conclusion slot, hub fallback and deadline priority for mission summarization.
//!
//! Entering `summarizing` reserves exactly one chair run (the reserved last turn). The thread then
//! ends in one of three mutually exclusive ways, evaluated in this order:
//! Kill Switch (`cancelled`, handled by the Kill Switch coordinator) > absolute deadline
//! (`timed_out`, late conclusions discarded) > conclusion (`completed`, hub fallback when the chair
//! cannot deliver within the 60 second slot). The timer and the REST/MCP conclusion run under the
//! dispatch write fence; the daemon result path commits through one store transaction. All three
//! guard the final write with `status='summarizing' AND conclusion_message_id IS NULL`, so at most
//! one conclusion message is ever pinned per mission.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use nexus_protocol::ws::CancelReason;
use nexus_protocol::{
    DomainError, ErrorCode, MessageDto, MissionTaskStatus, SenderType, ThreadKind, ThreadStatus,
    ThreadSummary, WorkerRunDto, new_uuid_v7,
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use super::debate::{SLOT_SECONDS, parse_conclusion, parse_request, unstructured_report};
use super::mission_execution::CancelledRun;
use super::{DispatchService, record_cancelled_runs};
use crate::domain::model::{ActorContext, DomainEvent, MAX_MESSAGE_BYTES};
use crate::infra::orchestration::{
    query_mission_tasks, query_thread_summary, query_worker_run_dto_in_tx,
};
use crate::infra::store::{format_utc_ts, map_sqlite_error as sql};
use crate::service::mission::append_plan_message;
use crate::service::room::{query_worker_by_id, verify_active_worker_connection_in_tx};

/// Spends the reserved last turn when the mission enters `summarizing`, whoever concludes.
///
/// Planning and execution stop at `max_turns - 1`, so the turn is always free. A failed guarded
/// update means the accounting was broken elsewhere; it is reported instead of being masked.
pub(crate) fn consume_conclusion_turn(
    conn: &Connection,
    thread_id: &str,
) -> Result<(), DomainError> {
    let changed = conn
        .execute(
            "UPDATE threads SET used_turns=used_turns+1 WHERE thread_id=?1 AND used_turns<max_turns",
            [thread_id],
        )
        .map_err(sql)?;
    if changed == 0 {
        tracing::warn!(thread_id, "mission conclusion turn would exceed max_turns");
        debug_assert!(
            false,
            "the reserved conclusion turn must always be available"
        );
    }
    Ok(())
}

/// Reserves the single conclusion run for the chair when the mission enters `summarizing`.
///
/// Nothing is reserved when the chair cannot be dispatched to (offline or not a daemon): the
/// mission then waits within the slot for an MCP/REST conclusion, the timer reserves the run once
/// a daemon chair is online, and the hub falls back when the slot ends. The turn itself is spent
/// by [`consume_conclusion_turn`] on every path.
pub(crate) fn reserve_conclusion(
    conn: &Connection,
    thread_id: &str,
    now: DateTime<Utc>,
) -> Result<Option<WorkerRunDto>, DomainError> {
    let stamp = format_utc_ts(now);
    let run_id = new_uuid_v7();
    let inserted = conn
        .execute(
            "INSERT INTO worker_runs (run_id, worker_id, generation, adapter_kind, model_id,
                 room_id, thread_id, trigger_message_id, trigger_kind, mission_phase,
                 origin_actor_type, status, prompt_preview, created_at)
             SELECT ?2, w.worker_id, w.active_generation, w.adapter_kind, w.model_id,
                 t.room_id, t.thread_id, t.root_message_id, 'mission', 'summarizing',
                 'orchestrator', 'queued', COALESCE(substr(m.body_md,1,240),''), ?3
             FROM threads t JOIN workers w ON w.worker_id=t.moderator_id
             LEFT JOIN messages m ON m.message_id=t.root_message_id
             WHERE t.thread_id=?1 AND t.kind='mission' AND t.status='summarizing'
               AND t.moderator_type='worker' AND w.mode='daemon'
               AND w.status!='offline' AND w.connection_id IS NOT NULL
               AND NOT EXISTS (SELECT 1 FROM worker_runs r
                   WHERE r.thread_id=t.thread_id AND r.mission_phase='summarizing')",
            params![thread_id, run_id, stamp],
        )
        .map_err(sql)?;
    if inserted == 0 {
        return Ok(None);
    }
    query_worker_run_dto_in_tx(conn, &run_id)
}

/// True when a queued or running conclusion run may no longer be sent or accepted.
pub(crate) fn stale_summary_run(
    conn: &Connection,
    run_id: &str,
    now: &str,
) -> Result<bool, DomainError> {
    conn.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM worker_runs r JOIN threads t USING(thread_id)
                WHERE r.run_id=?1 AND r.trigger_kind='mission' AND r.mission_phase='summarizing'
                  AND (t.status!='summarizing' OR t.deadline_at IS NULL OR t.deadline_at<=?2
                       OR t.moderator_id IS NOT r.worker_id
                       OR strftime('%Y-%m-%dT%H:%M:%fZ',t.updated_at,'+{SLOT_SECONDS} seconds')<=?2))"
        ),
        params![run_id, now],
        |row| row.get(0),
    )
    .map_err(sql)
}

/// The summarizing mission whose chair owns the live conclusion run `run_id`, if any.
fn summary_run_thread(conn: &Connection, run_id: &str) -> Result<Option<String>, DomainError> {
    conn.query_row(
        "SELECT t.thread_id FROM worker_runs r JOIN threads t USING(thread_id)
         WHERE r.run_id=?1 AND r.trigger_kind='mission' AND r.mission_phase='summarizing'
           AND t.kind='mission' AND t.status='summarizing' AND t.moderator_id=r.worker_id",
        [run_id],
        |row| row.get(0),
    )
    .optional()
    .map_err(sql)
}

/// True when `run_id` is the chair's live conclusion run of a summarizing mission.
pub(crate) fn is_summary_run(conn: &Connection, run_id: &str) -> Result<bool, DomainError> {
    Ok(summary_run_thread(conn, run_id)?.is_some())
}

/// Converts the chair's reply into a conclusion body and whether the hub had to fall back.
///
/// An unparsable reply is kept as raw text; an empty one becomes the deterministic hub report.
pub(crate) fn moderator_report(
    conn: &Connection,
    run_id: &str,
    raw: &str,
) -> Result<Option<(String, bool)>, DomainError> {
    let Some(thread_id) = summary_run_thread(conn, run_id)? else {
        return Ok(None);
    };
    Ok(Some(if let Some(report) = parse_conclusion(raw) {
        (report, false)
    } else if raw.trim().is_empty() {
        (
            progress_report(conn, &thread_id, EMPTY_REPLY_HEADING)?,
            true,
        )
    } else {
        (unstructured_report(raw), true)
    }))
}

const FALLBACK_HEADING: &str =
    "Warning: moderator unavailable or unable to conclude. Hub progress report.";
const EMPTY_REPLY_HEADING: &str =
    "Warning: the moderator returned an empty response. Hub progress report.";

/// Fixes the conclusion message and completes the mission. The first commit wins.
pub(crate) fn pin_conclusion(
    tx: &Transaction<'_>,
    thread_id: &str,
    message_id: &str,
    fallback: bool,
    now: &str,
) -> Result<ThreadSummary, DomainError> {
    let changed = tx
        .execute(
            "UPDATE threads SET status='completed',conclusion_message_id=?2,conclusion_fallback=?3,
                deadline_at=NULL,remaining_time_sec=0,updated_at=?4
             WHERE thread_id=?1 AND status='summarizing' AND conclusion_message_id IS NULL",
            params![thread_id, message_id, fallback, now],
        )
        .map_err(sql)?;
    if changed == 0 {
        return Err(DomainError::new(
            ErrorCode::ErrPlanLocked,
            "The mission is no longer waiting for a conclusion.",
        ));
    }
    thread_summary(tx, thread_id)
}

/// Prompt for the chair's single conclusion run.
pub(crate) fn prompt(
    conn: &Connection,
    thread_id: &str,
    goal_md: &str,
) -> Result<String, DomainError> {
    let criteria: Option<String> = conn
        .query_row(
            "SELECT completion_criteria FROM threads WHERE thread_id=?1 AND kind='mission'",
            [thread_id],
            |row| row.get(0),
        )
        .map_err(sql)?;
    let checklist = query_mission_tasks(conn, thread_id)?
        .iter()
        .map(|task| format!("- [{}] {}", status_label(task.status), task.title))
        .collect::<Vec<_>>()
        .join("\n");
    let example = serde_json::json!({
        "summary_md": "...", "consensus_md": "...", "conclusion_md": "..."
    });
    Ok(format!(
        "You are the mission lead. Every checklist task has finished. Write the final report. \
         Return exactly one fenced nexus-conclude block with JSON string fields summary_md, \
         consensus_md (agreements, open issues and disagreements) and conclusion_md. \
         Do not modify any files.\n\n```nexus-conclude\n{example}\n```\n\n\
         Mission goal:\n{goal_md}\n\nCompletion criteria:\n{}\n\nChecklist:\n{checklist}",
        criteria.as_deref().unwrap_or("None specified."),
    ))
}

const fn status_label(status: MissionTaskStatus) -> &'static str {
    match status {
        MissionTaskStatus::Todo => "todo",
        MissionTaskStatus::InProgress => "in_progress",
        MissionTaskStatus::Done => "done",
        MissionTaskStatus::Blocked => "blocked",
        MissionTaskStatus::Cancelled => "cancelled",
    }
}

fn thread_summary(conn: &Connection, id: &str) -> Result<ThreadSummary, DomainError> {
    query_thread_summary(conn, id)?
        .ok_or_else(|| DomainError::not_found("Mission thread was not found."))
}

/// Deterministic hub report: checklist completion followed by one line per task.
fn progress_report(conn: &Connection, id: &str, heading: &str) -> Result<String, DomainError> {
    let tasks = query_mission_tasks(conn, id)?;
    let count =
        |wanted: MissionTaskStatus| tasks.iter().filter(|task| task.status == wanted).count();
    let (done, cancelled) = (
        count(MissionTaskStatus::Done),
        count(MissionTaskStatus::Cancelled),
    );
    let mut report = format!(
        "{heading}\n\n{done} of {} checklist tasks are complete.",
        tasks.len() - cancelled
    );
    if cancelled != 0 {
        report.push_str(&format!(" Cancelled tasks: {cancelled}."));
    }
    for task in &tasks {
        report.push_str(&format!(
            "\n- [{}] {}",
            status_label(task.status),
            task.title
        ));
    }
    if report.len() > MAX_MESSAGE_BYTES {
        let mut end = MAX_MESSAGE_BYTES;
        while !report.is_char_boundary(end) {
            end -= 1;
        }
        report.truncate(end);
    }
    Ok(report)
}

#[derive(Default)]
struct Changes {
    events: Vec<DomainEvent>,
    cancelled: Vec<(Vec<CancelledRun>, CancelReason)>,
}

impl Changes {
    fn cancel_open_runs(
        &mut self,
        tx: &Transaction<'_>,
        id: &str,
        reason: CancelReason,
        stamp: &str,
        note: Option<&str>,
    ) -> Result<(), DomainError> {
        let open: Vec<CancelledRun> = tx
            .prepare(
                "SELECT worker_id,run_id,status='running' FROM worker_runs
                 WHERE thread_id=?1 AND status IN ('queued','running') ORDER BY worker_id,run_id",
            )
            .map_err(sql)?
            .query_map([id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .map_err(sql)?
            .collect::<Result<_, _>>()
            .map_err(sql)?;
        if open.is_empty() {
            return Ok(());
        }
        let (mut runs, workers) = record_cancelled_runs(tx, &open, reason, stamp)?;
        if let Some(note) = note {
            // The mission itself did not stop, so say why the run was closed.
            runs.clear();
            for (_, run_id, _) in &open {
                tx.execute(
                    "UPDATE worker_runs SET error_message=?2 WHERE run_id=?1 AND status='cancelled'",
                    params![run_id, note],
                )
                .map_err(sql)?;
                runs.extend(query_worker_run_dto_in_tx(tx, run_id)?);
            }
        }
        self.events.extend(
            runs.into_iter()
                .map(|run| DomainEvent::WorkerRunUpdated(Box::new(run))),
        );
        self.events
            .extend(workers.into_iter().map(DomainEvent::WorkerPresenceChanged));
        self.cancelled.push((open, reason));
        Ok(())
    }

    /// Stores the conclusion message and completes the mission in the same transaction.
    fn conclude(
        &mut self,
        tx: &Transaction<'_>,
        thread: &ThreadSummary,
        author: Option<&ActorContext>,
        body_md: String,
        fallback: bool,
        now: DateTime<Utc>,
    ) -> Result<String, DomainError> {
        let message_id = new_uuid_v7();
        let stamp = format_utc_ts(now);
        let (sender_type, sender_sql, sender_id, display) = match author {
            Some(ActorContext::Human {
                human_id,
                display_name,
                ..
            }) => (
                SenderType::Human,
                "human",
                human_id.clone(),
                display_name.clone(),
            ),
            Some(ActorContext::Worker { worker_id, .. }) => {
                let display = query_worker_by_id(tx, worker_id)?
                    .map_or_else(|| worker_id.clone(), |worker| worker.display_name);
                (SenderType::Worker, "worker", worker_id.clone(), display)
            }
            None => (SenderType::System, "system", "hub".into(), "Hub".into()),
        };
        tx.execute(
            "INSERT INTO messages(message_id,room_id,thread_id,sender_type,sender_id,kind,body_md,created_at)
             VALUES (?1,?2,?3,?4,?5,'conclusion',?6,?7)",
            params![message_id, thread.room_id, thread.thread_id, sender_sql, sender_id, body_md, stamp],
        )
        .map_err(sql)?;
        let seq_id = tx.last_insert_rowid();
        pin_conclusion(tx, &thread.thread_id, &message_id, fallback, &stamp)?;
        self.events.push(DomainEvent::MessagePosted(MessageDto {
            is_interjection: false,
            message_id: message_id.clone(),
            room_id: thread.room_id.clone(),
            thread_id: Some(thread.thread_id.clone()),
            seq_id,
            sender_type,
            sender_id,
            sender_display_name: display,
            body_md,
            attachments: Vec::new(),
            created_at: now,
        }));
        Ok(message_id)
    }
}

/// Observed inputs of the termination decision for one summarizing mission.
struct State {
    deadline: Option<String>,
    slot_expired: bool,
    stopped: bool,
    chair_online: bool,
    chair_daemon_online: bool,
    /// A conclusion run was reserved at some point (the slot is used once).
    has_run: bool,
    spent_run: bool,
}

/// How a summarizing mission ends without the chair's submission. `None` means keep waiting.
enum Ending {
    Timeout,
    Fallback(CancelReason),
}

impl State {
    fn read(conn: &Connection, id: &str, now: DateTime<Utc>) -> Result<Option<Self>, DomainError> {
        let cutoff = format_utc_ts(now - chrono::Duration::seconds(SLOT_SECONDS));
        conn.query_row(
            "SELECT t.deadline_at, t.updated_at<=?2, rooms.kill_switch OR hub_state.global_kill_switch,
                EXISTS(SELECT 1 FROM workers w WHERE w.worker_id=t.moderator_id
                    AND w.status!='offline' AND w.connection_id IS NOT NULL),
                EXISTS(SELECT 1 FROM workers w WHERE w.worker_id=t.moderator_id AND w.mode='daemon'
                    AND w.status!='offline' AND w.connection_id IS NOT NULL),
                EXISTS(SELECT 1 FROM worker_runs r WHERE r.thread_id=t.thread_id
                    AND r.mission_phase='summarizing'),
                EXISTS(SELECT 1 FROM worker_runs r WHERE r.thread_id=t.thread_id
                    AND r.mission_phase='summarizing' AND r.status NOT IN ('queued','running'))
             FROM threads t JOIN rooms USING(room_id) CROSS JOIN hub_state
             WHERE t.thread_id=?1 AND t.kind='mission' AND t.status='summarizing' AND hub_state.id=1",
            params![id, cutoff],
            |row| {
                Ok(Self {
                    deadline: row.get(0)?,
                    slot_expired: row.get(1)?,
                    stopped: row.get(2)?,
                    chair_online: row.get(3)?,
                    chair_daemon_online: row.get(4)?,
                    has_run: row.get(5)?,
                    spent_run: row.get(6)?,
                })
            },
        )
        .optional()
        .map_err(sql)
    }

    fn deadline_passed(&self, stamp: &str) -> bool {
        self.deadline
            .as_deref()
            .is_none_or(|deadline| deadline <= stamp)
    }

    /// Deadline and slot expiry, which no submission may outrun.
    fn expiry(&self, stamp: &str) -> Option<Ending> {
        if self.deadline_passed(stamp) {
            Some(Ending::Timeout)
        } else if self.slot_expired {
            Some(Ending::Fallback(CancelReason::Timeout))
        } else {
            None
        }
    }

    fn ending(&self, stamp: &str) -> Option<Ending> {
        if self.stopped {
            // Currently unreachable: the Kill Switch cancels summarizing missions in the same
            // transaction that raises it. Should that change, the Kill Switch still suppresses
            // the hub fallback, but a mission must never outlive its absolute deadline.
            return self.deadline_passed(stamp).then_some(Ending::Timeout);
        }
        // Without a reserved run the chair may still arrive or a Human may conclude within the
        // slot. Once the run exists, losing the chair or the run ends the wait at once.
        self.expiry(stamp).or_else(|| {
            (self.has_run && (!self.chair_online || self.spent_run))
                .then_some(Ending::Fallback(CancelReason::ThreadCancelled))
        })
    }

    /// The mission entered `summarizing` without a dispatchable chair that has since arrived.
    fn needs_reservation(&self) -> bool {
        !self.stopped && !self.has_run && self.chair_daemon_online
    }
}

/// Ends the mission with the deadline report or the deterministic hub fallback.
fn finish_without_chair(
    tx: &Transaction<'_>,
    id: &str,
    ending: &Ending,
    now: DateTime<Utc>,
    changes: &mut Changes,
) -> Result<(), DomainError> {
    let thread = thread_summary(tx, id)?;
    let stamp = format_utc_ts(now);
    match ending {
        Ending::Timeout => {
            changes.cancel_open_runs(tx, id, CancelReason::Timeout, &stamp, None)?;
            let text = progress_report(
                tx,
                id,
                "Mission reached its time limit while the conclusion was pending. No further calls were made.",
            )?;
            changes
                .events
                .push(DomainEvent::MessagePosted(append_plan_message(
                    tx, &thread, None, text, now,
                )?));
            tx.execute(
                "UPDATE threads SET status='timed_out',conclusion_message_id=NULL,
                    conclusion_fallback=0,deadline_at=NULL,remaining_time_sec=0,updated_at=?2
                 WHERE thread_id=?1 AND status='summarizing'",
                params![id, stamp],
            )
            .map_err(sql)?;
        }
        Ending::Fallback(reason) => {
            let note =
                (*reason == CancelReason::ThreadCancelled).then_some("hub_fallback_conclusion");
            changes.cancel_open_runs(tx, id, *reason, &stamp, note)?;
            let text = progress_report(tx, id, FALLBACK_HEADING)?;
            changes.conclude(tx, &thread, None, text, true, now)?;
        }
    }
    changes
        .events
        .push(DomainEvent::ThreadStateChanged(thread_summary(tx, id)?));
    Ok(())
}

fn summary_threads(conn: &Connection) -> Result<Vec<String>, DomainError> {
    conn.prepare(
        "SELECT thread_id FROM threads WHERE kind='mission' AND status='summarizing'
         ORDER BY updated_at,thread_id",
    )
    .map_err(sql)?
    .query_map([], |row| row.get(0))
    .map_err(sql)?
    .collect::<Result<_, _>>()
    .map_err(sql)
}

fn authorize(
    tx: &Transaction<'_>,
    thread: &ThreadSummary,
    actor: &ActorContext,
) -> Result<(), DomainError> {
    match actor {
        ActorContext::Human { .. } => actor.require_owner_or_admin(&thread.created_by),
        ActorContext::Worker {
            worker_id,
            connection_id,
            conn_epoch,
        } => {
            verify_active_worker_connection_in_tx(tx, worker_id, connection_id, *conn_epoch)?;
            if thread.moderator_id.as_ref() != Some(worker_id) {
                return Err(DomainError::new(
                    ErrorCode::ErrNotLeader,
                    "Only the mission moderator may conclude this mission.",
                ));
            }
            Ok(())
        }
    }
}

fn kill_switch_active(conn: &Connection, thread_id: &str) -> Result<bool, DomainError> {
    conn.query_row(
        "SELECT rooms.kill_switch OR hub_state.global_kill_switch
         FROM threads t JOIN rooms USING(room_id) CROSS JOIN hub_state
         WHERE t.thread_id=?1 AND hub_state.id=1",
        [thread_id],
        |row| row.get(0),
    )
    .map_err(sql)
}

fn conclude_in_tx(
    tx: &Transaction<'_>,
    id: &str,
    actor: &ActorContext,
    body: &[u8],
    now: DateTime<Utc>,
) -> Result<(ThreadSummary, Changes), DomainError> {
    let thread = query_thread_summary(tx, id)?
        .filter(|thread| thread.kind == ThreadKind::Mission)
        .ok_or_else(|| DomainError::not_found("Mission thread was not found."))?;
    authorize(tx, &thread, actor)?;
    let invalid = || {
        DomainError::validation(
            "A mission conclusion requires non-empty summary_md and conclusion_md within the message size limit.",
        )
    };
    // Validate the body before any state branch so REST and MCP reject the same input.
    let body_md = parse_request(body)
        .map_err(|_| invalid())?
        .ok_or_else(invalid)?
        .render()
        .map_err(|_| invalid())?;
    if kill_switch_active(tx, id)? {
        return Err(DomainError::new(
            ErrorCode::ErrKillSwitchActive,
            "The Kill Switch is active.",
        ));
    }
    match thread.status {
        ThreadStatus::Summarizing => {}
        // A finished mission keeps its first outcome; the late input is discarded.
        ThreadStatus::Completed
        | ThreadStatus::TimedOut
        | ThreadStatus::Cancelled
        | ThreadStatus::BudgetExhausted => return Ok((thread, Changes::default())),
        _ => {
            return Err(DomainError::new(
                ErrorCode::ErrPlanLocked,
                "A mission accepts a conclusion only while it is summarizing.",
            ));
        }
    }

    let stamp = format_utc_ts(now);
    let mut changes = Changes::default();
    // Use the timer's own judgement so a recorded run failure, a lost chair or an expired
    // slot ends the mission the same way whichever of the two observes it first.
    if let Some(ending) = State::read(tx, id, now)?.and_then(|state| state.ending(&stamp)) {
        // A late submission is discarded and the mission ends as the timer would end it.
        finish_without_chair(tx, id, &ending, now, &mut changes)?;
    } else {
        changes.conclude(tx, &thread, Some(actor), body_md, false, now)?;
        changes.cancel_open_runs(
            tx,
            id,
            CancelReason::ThreadCancelled,
            &stamp,
            Some("mission_concluded"),
        )?;
        changes
            .events
            .push(DomainEvent::ThreadStateChanged(thread_summary(tx, id)?));
    }
    Ok((thread_summary(tx, id)?, changes))
}

impl DispatchService {
    /// Accepts a structured conclusion from the mission chair or an Owner/Admin Human.
    pub(super) async fn conclude_mission(
        &self,
        actor: &ActorContext,
        id: &str,
        body: &[u8],
    ) -> Result<ThreadSummary, DomainError> {
        let (actor, id, body) = (actor.clone(), id.to_owned(), body.to_vec());
        let svc = self.clone();
        tokio::spawn(async move {
            let _fence = svc.dispatch_fence.write().await;
            let clock = Arc::clone(&svc.clock);
            let publisher = Arc::clone(&svc.events);
            let (summary, changes) = svc
                .store
                .write_with_post_commit(
                    move |tx| conclude_in_tx(tx, &id, &actor, &body, clock.now_utc()),
                    move |(_, changes)| {
                        for event in &changes.events {
                            publisher.publish(event.clone());
                        }
                    },
                )
                .await?;
            for (runs, reason) in &changes.cancelled {
                svc.send_committed_cancellations(runs, *reason).await;
            }
            Ok(summary)
        })
        .await
        .map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("Mission conclusion failed: {err}"),
            )
        })?
    }

    /// Advances summarizing missions whose slot, deadline or chair state requires a hub decision.
    pub(super) async fn poll_mission_summaries(&self) -> Result<bool, DomainError> {
        let now = self.clock.now_utc();
        let (active, work) = self
            .store
            .read(move |conn| stale_summary_work(conn, now))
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
                        let mut changes = Changes::default();
                        for id in summary_threads(tx)? {
                            let Some(state) = State::read(tx, &id, now)? else {
                                continue;
                            };
                            if let Some(ending) = state.ending(&stamp) {
                                finish_without_chair(tx, &id, &ending, now, &mut changes)?;
                            } else if state.needs_reservation() {
                                // The turn was spent on entry; only the single run is missing.
                                if let Some(run) = reserve_conclusion(tx, &id, now)? {
                                    changes
                                        .events
                                        .push(DomainEvent::WorkerRunUpdated(Box::new(run)));
                                }
                            }
                        }
                        Ok(changes)
                    },
                    move |changes| {
                        for event in &changes.events {
                            publisher.publish(event.clone());
                        }
                    },
                )
                .await?;
            for (runs, reason) in &changes.cancelled {
                svc.send_committed_cancellations(runs, *reason).await;
            }
            Ok(true)
        })
        .await
        .map_err(|err| {
            DomainError::new(
                ErrorCode::ErrInternal,
                format!("Mission conclusion tick failed: {err}"),
            )
        })?
    }
}

/// Returns `(any summarizing mission, any mission needing a hub decision now)`.
fn stale_summary_work(conn: &Connection, now: DateTime<Utc>) -> Result<(bool, bool), DomainError> {
    let stamp = format_utc_ts(now);
    let ids = summary_threads(conn)?;
    for id in &ids {
        if State::read(conn, id, now)?
            .is_some_and(|state| state.ending(&stamp).is_some() || state.needs_reservation())
        {
            return Ok((true, true));
        }
    }
    Ok((!ids.is_empty(), false))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::stale_summary_run;
    use crate::AppState;
    use crate::domain::model::HubConfig;
    use crate::infra::store::{HubStore, map_sqlite_error};
    use crate::ports::{FixedClock, RecordingEventPublisher};

    const ENTERED: &str = "2026-12-19T00:00:00.000Z";
    const DEADLINE: &str = "2026-12-19T00:30:00.000Z";

    async fn seeded_run() -> (AppState, String) {
        let state = AppState::new(
            HubConfig::default(),
            Arc::new(HubStore::in_memory().unwrap()),
            Arc::new(FixedClock::now_fixed_millis_123()),
            Arc::new(RecordingEventPublisher::new()),
        );
        state.auth.bootstrap().await.unwrap();
        state
            .store
            .write(|tx| {
                tx.execute_batch(&format!(
                    "INSERT INTO workers(worker_id,display_name,mode,adapter_kind,model_id,host_name,os_arch,
                         status,connection_id,last_heartbeat_at,updated_at)
                     VALUES ('chair','chair','daemon','openai_compatible','m','h','a','idle','c','now','now'),
                            ('other','other','daemon','openai_compatible','m','h','a','idle','c2','now','now');
                     INSERT INTO threads(thread_id,room_id,kind,status,moderator_type,moderator_id,max_turns,
                         used_turns,deadline_at,created_by,created_at,updated_at)
                     SELECT 'mission','general','mission','summarizing','worker','chair',5,3,'{DEADLINE}',
                         human_id,'{ENTERED}','{ENTERED}' FROM humans WHERE role='admin';
                     INSERT INTO worker_runs(run_id,worker_id,generation,adapter_kind,model_id,room_id,thread_id,
                         trigger_kind,mission_phase,origin_actor_type,status,created_at)
                     VALUES ('run','chair',1,'openai_compatible','m','general','mission','mission',
                         'summarizing','orchestrator','queued','{ENTERED}');"
                ))
                .map_err(map_sqlite_error)
            })
            .await
            .unwrap();
        (state, "run".to_owned())
    }

    async fn stale(state: &AppState, run: &str, now: &'static str) -> bool {
        let run = run.to_owned();
        state
            .store
            .read(move |conn| stale_summary_run(conn, &run, now))
            .await
            .unwrap()
    }

    async fn update(state: &AppState, sql: &'static str) {
        state
            .store
            .write(move |tx| tx.execute(sql, []).map_err(map_sqlite_error))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_conclusion_run_is_stale_after_the_deadline_the_slot_or_a_chair_change() {
        let (state, run) = seeded_run().await;
        assert!(!stale(&state, &run, "2026-12-19T00:00:59.999Z").await);
        // The 60 second slot starts when the mission entered summarizing.
        assert!(stale(&state, &run, "2026-12-19T00:01:00.000Z").await);

        // The deadline, when earlier than the slot, wins over the slot.
        update(
            &state,
            "UPDATE threads SET deadline_at='2026-12-19T00:00:30.000Z'",
        )
        .await;
        assert!(!stale(&state, &run, "2026-12-19T00:00:29.999Z").await);
        assert!(stale(&state, &run, "2026-12-19T00:00:30.000Z").await);

        update(
            &state,
            "UPDATE threads SET deadline_at='2026-12-19T00:30:00.000Z'",
        )
        .await;
        assert!(!stale(&state, &run, "2026-12-19T00:00:10.000Z").await);
        update(&state, "UPDATE threads SET moderator_id='other'").await;
        assert!(stale(&state, &run, "2026-12-19T00:00:10.000Z").await);
        update(&state, "UPDATE threads SET moderator_id='chair'").await;
        assert!(!stale(&state, &run, "2026-12-19T00:00:10.000Z").await);
        update(&state, "UPDATE threads SET status='completed'").await;
        assert!(stale(&state, &run, "2026-12-19T00:00:10.000Z").await);
        assert!(!stale(&state, "missing", "2026-12-19T00:00:10.000Z").await);
    }
}
