//! Persistence projections for worker runs and thread transitions.

use chrono::{DateTime, Utc};
use nexus_protocol::{
    AdapterKind, DomainError, MissionPhase, MissionTaskDto, MissionTaskOutcome, MissionTaskStatus,
    RunTriggerKind, ThreadKind, ThreadStatus, ThreadSummary, WorkerRunDto, WorkerRunStatus,
};
use rusqlite::{Connection, OptionalExtension, Row, Transaction, params, types::Value};

use crate::domain::model::DomainEvent;
use crate::infra::store::map_sqlite_error;

const WORKER_RUN_SELECT_COLUMNS: &str =
    "wr.run_id, wr.worker_id, wr.generation, wr.room_id, wr.thread_id,
    wr.trigger_message_id, tm.seq_id, wr.result_message_id, rm.seq_id,
    wr.trigger_kind, wr.mission_phase, wr.mission_task_id, wr.mission_task_revision,
    wr.mission_task_outcome, wr.origin_actor_type, wr.suppressed_no_reply, wr.status,
    wr.adapter_kind, wr.model_id, wr.prompt_preview, wr.started_at, wr.finished_at,
    wr.duration_ms, wr.input_tokens, wr.output_tokens, wr.error_message, wr.created_at";

fn parse_rfc3339_utc(raw: Option<String>) -> Option<DateTime<Utc>> {
    raw.as_deref()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&Utc))
}

fn map_worker_run_row(r: &Row<'_>) -> rusqlite::Result<WorkerRunDto> {
    let generation_i: i64 = r.get(2)?;
    let trigger_s: String = r.get(9)?;
    let phase_s: Option<String> = r.get(10)?;
    let rev_i: Option<i64> = r.get(12)?;
    let outcome_s: Option<String> = r.get(13)?;
    let suppressed_i: i64 = r.get(15)?;
    let status_s: String = r.get(16)?;
    let adapter_s: String = r.get(17)?;
    let started_s: Option<String> = r.get(20)?;
    let finished_s: Option<String> = r.get(21)?;
    let duration_i: Option<i64> = r.get(22)?;
    let input_i: Option<i64> = r.get(23)?;
    let output_i: Option<i64> = r.get(24)?;
    let created_s: String = r.get(26)?;

    Ok(WorkerRunDto {
        run_id: r.get(0)?,
        worker_id: r.get(1)?,
        generation: u64::try_from(generation_i).unwrap_or(1),
        room_id: r.get(3)?,
        thread_id: r.get(4)?,
        trigger_message_id: r.get(5)?,
        trigger_message_seq_id: r.get(6)?,
        result_message_id: r.get(7)?,
        result_message_seq_id: r.get(8)?,
        trigger_kind: parse_trigger_kind(&trigger_s),
        mission_phase: phase_s.as_deref().and_then(parse_mission_phase),
        mission_task_id: r.get(11)?,
        mission_task_revision: rev_i.and_then(|v| u32::try_from(v).ok()),
        mission_task_outcome: outcome_s.as_deref().and_then(parse_mission_outcome),
        origin_actor_type: r.get(14)?,
        suppressed_no_reply: suppressed_i != 0,
        status: parse_run_status(&status_s),
        adapter_kind: parse_adapter_kind(&adapter_s),
        model_id: r.get(18)?,
        prompt_preview: r.get(19)?,
        started_at: parse_rfc3339_utc(started_s),
        finished_at: parse_rfc3339_utc(finished_s),
        duration_ms: duration_i.and_then(|v| u64::try_from(v).ok()),
        input_tokens: input_i.and_then(|v| u64::try_from(v).ok()),
        output_tokens: output_i.and_then(|v| u64::try_from(v).ok()),
        error_message: r.get(25)?,
        created_at: parse_rfc3339_utc(Some(created_s)).unwrap_or(DateTime::UNIX_EPOCH),
    })
}

pub(crate) fn query_worker_run_dto_in_tx(
    tx: &Connection,
    run_id: &str,
) -> Result<Option<WorkerRunDto>, DomainError> {
    let sql = format!(
        "SELECT {WORKER_RUN_SELECT_COLUMNS}
         FROM worker_runs wr
         LEFT JOIN messages tm ON tm.room_id = wr.room_id AND tm.message_id = wr.trigger_message_id
         LEFT JOIN messages rm ON rm.room_id = wr.room_id AND rm.message_id = wr.result_message_id
         WHERE wr.run_id = ?1"
    );
    let row = tx
        .query_row(&sql, params![run_id], map_worker_run_row)
        .optional()
        .map_err(map_sqlite_error)?;
    Ok(row)
}

/// Filter parameters for [`query_worker_runs_page`].
pub(crate) struct WorkerRunsSqlFilter<'a> {
    pub worker_id: &'a str,
    pub status: Option<WorkerRunStatus>,
    pub room_id: Option<&'a str>,
    pub hide_no_reply: bool,
    pub before_run_id: Option<&'a str>,
    /// When `true`, hides runs belonging to open blind `parallel_ask` threads (`BlindGuard`, `R8`).
    pub hide_open_blind_parallel_ask: bool,
    pub limit: usize,
}

/// Queries a newest-first page of worker runs (`created_at DESC, run_id DESC`) with optional
/// filters, keyset cursor pagination, and `BlindGuard` isolation (`FR-016`, `R8`).
pub(crate) fn query_worker_runs_page(
    conn: &Connection,
    filter: &WorkerRunsSqlFilter<'_>,
) -> Result<(Vec<WorkerRunDto>, bool, Option<String>), DomainError> {
    let exists: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM workers WHERE worker_id = ?1",
            params![filter.worker_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(map_sqlite_error)?;
    if exists.is_none() {
        return Err(DomainError::not_found(format!(
            "Worker '@{}' was not found.",
            filter.worker_id
        )));
    }

    let cursor_ref = if let Some(before_id) = filter.before_run_id {
        let mut cursor_sql = String::from(
            "SELECT wr.created_at, wr.run_id
             FROM worker_runs wr
             WHERE wr.worker_id = ?1 AND wr.run_id = ?2",
        );
        if filter.hide_open_blind_parallel_ask {
            cursor_sql.push_str(
                " AND NOT (
                      wr.thread_id IS NOT NULL
                      AND EXISTS (
                          SELECT 1 FROM threads t
                          WHERE t.thread_id = wr.thread_id
                            AND t.room_id = wr.room_id
                            AND t.kind = 'parallel_ask'
                            AND t.blind_mode = 1
                            AND t.status = 'open'
                      )
                  )",
            );
        }
        let anchor: Option<(String, String)> = conn
            .query_row(&cursor_sql, params![filter.worker_id, before_id], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .optional()
            .map_err(map_sqlite_error)?;
        let Some(anchor) = anchor else {
            return Err(DomainError::validation(format!(
                "Cursor run_id '{before_id}' was not found for worker '@{}'.",
                filter.worker_id
            )));
        };
        Some(anchor)
    } else {
        None
    };

    let mut sql = format!(
        "SELECT {WORKER_RUN_SELECT_COLUMNS}
         FROM worker_runs wr
         LEFT JOIN messages tm ON tm.room_id = wr.room_id AND tm.message_id = wr.trigger_message_id
         LEFT JOIN messages rm ON rm.room_id = wr.room_id AND rm.message_id = wr.result_message_id
         WHERE wr.worker_id = ?1"
    );
    let mut bind_values: Vec<Value> = vec![Value::Text(filter.worker_id.to_owned())];

    if let Some(status) = filter.status {
        bind_values.push(Value::Text(status.as_str().to_owned()));
        sql.push_str(&format!(" AND wr.status = ?{}", bind_values.len()));
    }
    if let Some(room_id) = filter.room_id {
        bind_values.push(Value::Text(room_id.to_owned()));
        sql.push_str(&format!(" AND wr.room_id = ?{}", bind_values.len()));
    }
    if filter.hide_no_reply {
        sql.push_str(" AND wr.suppressed_no_reply = 0");
    }
    if filter.hide_open_blind_parallel_ask {
        sql.push_str(
            " AND NOT (
                  wr.thread_id IS NOT NULL
                  AND EXISTS (
                      SELECT 1 FROM threads t
                      WHERE t.thread_id = wr.thread_id
                        AND t.room_id = wr.room_id
                        AND t.kind = 'parallel_ask'
                        AND t.blind_mode = 1
                        AND t.status = 'open'
                  )
              )",
        );
    }
    if let Some((ref created_at, ref run_id)) = cursor_ref {
        let created_idx = bind_values.len() + 1;
        let run_idx = bind_values.len() + 2;
        bind_values.push(Value::Text(created_at.clone()));
        bind_values.push(Value::Text(run_id.clone()));
        sql.push_str(&format!(
            " AND (wr.created_at < ?{created_idx} OR (wr.created_at = ?{created_idx} AND wr.run_id < ?{run_idx}))"
        ));
    }

    let fetch_limit = i64::try_from(filter.limit.saturating_add(1)).unwrap_or(201);
    bind_values.push(Value::Integer(fetch_limit));
    sql.push_str(&format!(
        " ORDER BY wr.created_at DESC, wr.run_id DESC LIMIT ?{}",
        bind_values.len()
    ));

    let mut stmt = conn.prepare(&sql).map_err(map_sqlite_error)?;
    let rows = stmt
        .query_map(rusqlite::params_from_iter(bind_values), map_worker_run_row)
        .map_err(map_sqlite_error)?;
    let mut runs = Vec::with_capacity(filter.limit.saturating_add(1));
    for row in rows {
        runs.push(row.map_err(map_sqlite_error)?);
    }

    let has_more = runs.len() > filter.limit;
    if has_more {
        runs.truncate(filter.limit);
    }
    let next_before_run_id = if has_more {
        runs.last().map(|r| r.run_id.clone())
    } else {
        None
    };

    Ok((runs, has_more, next_before_run_id))
}

pub(crate) fn query_thread_summary(
    tx: &Connection,
    thread_id: &str,
) -> Result<Option<ThreadSummary>, DomainError> {
    let row = tx
        .query_row(
            "SELECT t.thread_id, t.room_id, t.kind, t.status, t.created_by, t.moderator_id,
                    t.plan_version, t.approved_plan_version, t.approved_by_human_id,
                    h.display_name, t.approved_at, t.max_turns, t.used_turns,
                    t.moderator_type, t.current_round, t.max_rounds, t.time_limit_sec, t.deadline_at,
                    t.completion_criteria, t.conclusion_message_id, t.conclusion_fallback,
                    CASE WHEN t.status='summarizing' THEN min(t.deadline_at, strftime('%Y-%m-%dT%H:%M:%fZ',t.updated_at,'+60 seconds')) END,
                    CASE WHEN t.status='paused' THEN t.paused_from_status END,
                    CASE WHEN t.status='paused' THEN t.pause_reason END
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
                    paused_from_status: r
                        .get::<_, Option<String>>(22)?
                        .as_deref()
                        .map(parse_thread_status),
                    pause_reason: r.get(23)?,
                    created_by: r.get(4)?,
                    moderator_id: r.get(5)?,
                    // Missions share the roundtable projection for the timer, slot and pinned conclusion.
                    debate: if matches!(kind_s.as_str(), "debate" | "mission") {
                        Some(Box::new(nexus_protocol::DebateProgress {
                            moderator_type: r.get(13)?,
                            current_round: (kind_s == "debate").then(|| r.get(14)).transpose()?,
                            max_rounds: (kind_s == "debate")
                                .then(|| r.get::<_, Option<u32>>(15))
                                .transpose()?
                                .map(|rounds| rounds.unwrap_or(3)),
                            time_limit_sec: r.get::<_, Option<u32>>(16)?.unwrap_or(300),
                            deadline_at: r.get(17)?, summary_deadline_at: r.get(21)?, completion_criteria: r.get(18)?,
                            conclusion_message_id: r.get(19)?, conclusion_fallback: r.get(20)?,
                        }))
                    } else { None },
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

pub(crate) fn query_mission_tasks(
    conn: &Connection,
    thread_id: &str,
) -> Result<Vec<MissionTaskDto>, DomainError> {
    let mut stmt = conn
        .prepare(
            "SELECT task_id, thread_id, seq, task_revision, title, description,
                    assignee_worker_id, status, result_message_id, completed_run_id,
                    completed_by_worker_id, completed_adapter_kind, completed_model_id
             FROM mission_tasks WHERE thread_id = ?1 ORDER BY seq, task_id",
        )
        .map_err(map_sqlite_error)?;
    let rows = stmt
        .query_map([thread_id], |row| {
            let status: String = row.get(7)?;
            let status = match status.as_str() {
                "todo" => MissionTaskStatus::Todo,
                "in_progress" => MissionTaskStatus::InProgress,
                "done" => MissionTaskStatus::Done,
                "blocked" => MissionTaskStatus::Blocked,
                "cancelled" => MissionTaskStatus::Cancelled,
                _ => {
                    return Err(rusqlite::Error::FromSqlConversionFailure(
                        7,
                        rusqlite::types::Type::Text,
                        format!("Unknown mission task status: {status}").into(),
                    ));
                }
            };
            Ok(MissionTaskDto {
                task_id: row.get(0)?,
                thread_id: row.get(1)?,
                seq: row.get(2)?,
                task_revision: row.get(3)?,
                title: row.get(4)?,
                description: row.get(5)?,
                assignee_worker_id: row.get(6)?,
                status,
                result_message_id: row.get(8)?,
                completed_run_id: row.get(9)?,
                completed_by_worker_id: row.get(10)?,
                completed_adapter_kind: row
                    .get::<_, Option<String>>(11)?
                    .as_deref()
                    .map(parse_adapter_kind),
                completed_model_id: row.get(12)?,
            })
        })
        .map_err(map_sqlite_error)?;
    rows.collect::<Result<_, _>>().map_err(map_sqlite_error)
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
//
// The ambient trigger fails runs that were reserved but never sent when the worker goes offline or
// another connection replaces its own. Left queued, they would answer a past conversation on the
// new connection.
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
         CREATE TEMP TRIGGER fail_queued_ambient_connection_lost
         BEFORE UPDATE OF status, connection_id ON main.workers
         WHEN (OLD.status != 'offline' AND NEW.status = 'offline')
           OR NEW.connection_id IS NOT OLD.connection_id
         BEGIN
             INSERT OR IGNORE INTO parallel_ask_changes (entity, id)
             SELECT 0, run_id FROM worker_runs
             WHERE worker_id = OLD.worker_id AND trigger_kind = 'ambient' AND status = 'queued';
             UPDATE worker_runs
             SET status = 'failed', finished_at = NEW.updated_at,
                 error_message = 'ERR_DISPATCH_SEND_FAILED'
             WHERE worker_id = OLD.worker_id AND trigger_kind = 'ambient' AND status = 'queued';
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
                events.push(DomainEvent::WorkerRunUpdated(Box::new(run)));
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
