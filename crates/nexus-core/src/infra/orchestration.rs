//! Persistence projections for worker runs and thread transitions.

use chrono::{DateTime, Utc};
use nexus_protocol::{
    AdapterKind, DomainError, MissionPhase, MissionTaskOutcome, RunTriggerKind, ThreadKind,
    ThreadStatus, ThreadSummary, WorkerRunDto, WorkerRunStatus,
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use crate::domain::model::DomainEvent;
use crate::infra::store::map_sqlite_error;

pub(crate) fn query_worker_run_dto_in_tx(
    tx: &Transaction<'_>,
    run_id: &str,
) -> Result<Option<WorkerRunDto>, DomainError> {
    let row = tx
        .query_row(
            "SELECT run_id, worker_id, generation, room_id, thread_id, trigger_kind,
                    mission_phase, mission_task_id, mission_task_revision, mission_task_outcome,
                    suppressed_no_reply, status, adapter_kind, model_id
             FROM worker_runs
             WHERE run_id = ?1",
            params![run_id],
            |r| {
                let generation_i: i64 = r.get(2)?;
                let trigger_s: String = r.get(5)?;
                let phase_s: Option<String> = r.get(6)?;
                let rev_i: Option<i64> = r.get(8)?;
                let outcome_s: Option<String> = r.get(9)?;
                let suppressed_i: i64 = r.get(10)?;
                let status_s: String = r.get(11)?;
                let adapter_s: String = r.get(12)?;
                Ok(WorkerRunDto {
                    run_id: r.get(0)?,
                    worker_id: r.get(1)?,
                    generation: u64::try_from(generation_i).unwrap_or(1),
                    room_id: r.get(3)?,
                    thread_id: r.get(4)?,
                    trigger_kind: parse_trigger_kind(&trigger_s),
                    mission_phase: phase_s.as_deref().and_then(parse_mission_phase),
                    mission_task_id: r.get(7)?,
                    mission_task_revision: rev_i.and_then(|v| u32::try_from(v).ok()),
                    mission_task_outcome: outcome_s.as_deref().and_then(parse_mission_outcome),
                    suppressed_no_reply: suppressed_i != 0,
                    status: parse_run_status(&status_s),
                    adapter_kind: parse_adapter_kind(&adapter_s),
                    model_id: r.get(13)?,
                })
            },
        )
        .optional()
        .map_err(map_sqlite_error)?;
    Ok(row)
}

pub(crate) fn query_thread_summary(
    tx: &Connection,
    thread_id: &str,
) -> Result<Option<ThreadSummary>, DomainError> {
    let row = tx
        .query_row(
            "SELECT t.thread_id, t.room_id, t.kind, t.status, t.created_by, t.moderator_id,
                    t.plan_version, t.approved_plan_version, t.approved_by_human_id,
                    h.display_name, t.approved_at, t.max_turns, t.used_turns
             FROM threads t
             LEFT JOIN humans h ON h.human_id = t.approved_by_human_id
             WHERE t.thread_id = ?1",
            params![thread_id],
            |r| {
                let kind_s: String = r.get(2)?;
                let status_s: String = r.get(3)?;
                let plan_ver: i64 = r.get(6)?;
                let app_ver: Option<i64> = r.get(7)?;
                let app_at: Option<String> = r.get(10)?;
                let max_turns: Option<i64> = r.get(11)?;
                let used_turns: i64 = r.get(12)?;
                Ok(ThreadSummary {
                    thread_id: r.get(0)?,
                    room_id: r.get(1)?,
                    kind: parse_thread_kind(&kind_s),
                    status: parse_thread_status(&status_s),
                    created_by: r.get(4)?,
                    moderator_id: r.get(5)?,
                    plan_version: u32::try_from(plan_ver).unwrap_or(0),
                    approved_plan_version: app_ver.and_then(|v| u32::try_from(v).ok()),
                    approved_by_human_id: r.get(8)?,
                    approved_by_display_name: r.get(9)?,
                    approved_at: app_at
                        .as_deref()
                        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                        .map(|dt| dt.with_timezone(&Utc)),
                    max_turns: max_turns.and_then(|v| u32::try_from(v).ok()).unwrap_or(0),
                    used_turns: u32::try_from(used_turns).unwrap_or(0),
                })
            },
        )
        .optional()
        .map_err(map_sqlite_error)?;
    Ok(row)
}

fn parse_trigger_kind(raw: &str) -> RunTriggerKind {
    match raw {
        "parallel_ask" => RunTriggerKind::ParallelAsk,
        "debate" => RunTriggerKind::Debate,
        "mission" => RunTriggerKind::Mission,
        "handoff" => RunTriggerKind::Handoff,
        "ambient" => RunTriggerKind::Ambient,
        _ => RunTriggerKind::Mention,
    }
}

fn parse_mission_phase(raw: &str) -> Option<MissionPhase> {
    match raw {
        "planning" => Some(MissionPhase::Planning),
        "executing" => Some(MissionPhase::Executing),
        "summarizing" => Some(MissionPhase::Summarizing),
        _ => None,
    }
}

fn parse_mission_outcome(raw: &str) -> Option<MissionTaskOutcome> {
    match raw {
        "done" => Some(MissionTaskOutcome::Done),
        "in_progress" => Some(MissionTaskOutcome::InProgress),
        "blocked" => Some(MissionTaskOutcome::Blocked),
        "invalid" => Some(MissionTaskOutcome::Invalid),
        _ => None,
    }
}

fn parse_run_status(raw: &str) -> WorkerRunStatus {
    match raw {
        "queued" => WorkerRunStatus::Queued,
        "running" => WorkerRunStatus::Running,
        "succeeded" => WorkerRunStatus::Succeeded,
        "failed" => WorkerRunStatus::Failed,
        "blocked_budget" => WorkerRunStatus::BlockedBudget,
        _ => WorkerRunStatus::Cancelled,
    }
}

fn parse_adapter_kind(raw: &str) -> AdapterKind {
    match raw {
        "claude_code" => AdapterKind::ClaudeCode,
        "codex" => AdapterKind::Codex,
        "gemini" => AdapterKind::Gemini,
        "openai_compatible" => AdapterKind::OpenAiCompatible,
        _ => AdapterKind::GenericCommand,
    }
}

fn parse_thread_kind(raw: &str) -> ThreadKind {
    match raw {
        "parallel_ask" => ThreadKind::ParallelAsk,
        "debate" => ThreadKind::Debate,
        "mission" => ThreadKind::Mission,
        _ => ThreadKind::Chat,
    }
}

fn parse_thread_status(raw: &str) -> ThreadStatus {
    match raw {
        "open" => ThreadStatus::Open,
        "planning" => ThreadStatus::Planning,
        "awaiting_approval" => ThreadStatus::AwaitingApproval,
        "executing" => ThreadStatus::Executing,
        "paused" => ThreadStatus::Paused,
        "summarizing" => ThreadStatus::Summarizing,
        "completed" => ThreadStatus::Completed,
        "budget_exhausted" => ThreadStatus::BudgetExhausted,
        "timed_out" => ThreadStatus::TimedOut,
        _ => ThreadStatus::Cancelled,
    }
}

// TEMP triggers are local to the hub's single SQLite writer. Committing or rolling back
// a write applies the recorded IDs together with the corresponding persistent changes.
pub(super) fn track_parallel_ask_changes(conn: &Connection) -> Result<(), DomainError> {
    conn.execute_batch(
        "CREATE TEMP TABLE parallel_ask_changes (
             entity INTEGER NOT NULL,
             id TEXT NOT NULL,
             PRIMARY KEY (entity, id)
         );
         CREATE TEMP TRIGGER track_parallel_ask_worker_offline
         BEFORE UPDATE OF status ON main.workers
         WHEN OLD.status != 'offline' AND NEW.status = 'offline'
         BEGIN
             INSERT OR IGNORE INTO parallel_ask_changes (entity, id)
             SELECT 0, run_id FROM worker_runs
             WHERE worker_id = OLD.worker_id AND trigger_kind = 'parallel_ask'
               AND status IN ('queued', 'running');
         END;
         CREATE TEMP TRIGGER track_parallel_ask_thread_completed
         AFTER UPDATE OF status ON main.threads
         WHEN NEW.kind = 'parallel_ask' AND OLD.status = 'open' AND NEW.status = 'completed'
         BEGIN
             INSERT OR IGNORE INTO parallel_ask_changes (entity, id)
             VALUES (1, NEW.thread_id);
         END;",
    )
    .map_err(map_sqlite_error)
}

pub(super) fn take_parallel_ask_changes(
    tx: &Transaction<'_>,
    subscribed: bool,
) -> Result<Vec<DomainEvent>, DomainError> {
    let mut stmt = tx
        .prepare_cached("SELECT entity, id FROM parallel_ask_changes ORDER BY entity, id")
        .map_err(map_sqlite_error)?;
    let rows = stmt
        .query_map([], |row| {
            Ok((row.get::<_, u8>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(map_sqlite_error)?;
    let mut events = Vec::new();
    let mut changed = false;
    for row in rows {
        let (entity, id) = row.map_err(map_sqlite_error)?;
        changed = true;
        if !subscribed {
            continue;
        }
        if entity == 0 {
            if let Some(run) = query_worker_run_dto_in_tx(tx, &id)?
                .filter(|run| run.status == WorkerRunStatus::Failed)
            {
                events.push(DomainEvent::WorkerRunUpdated(run));
            }
        } else if let Some(thread) =
            query_thread_summary(tx, &id)?.filter(|thread| thread.status == ThreadStatus::Completed)
        {
            events.push(DomainEvent::ThreadStateChanged(thread));
        }
    }
    if changed {
        tx.execute("DELETE FROM parallel_ask_changes", [])
            .map_err(map_sqlite_error)?;
    }
    Ok(events)
}
