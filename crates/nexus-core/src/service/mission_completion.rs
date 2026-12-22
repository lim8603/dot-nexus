//! Durable execution results and completion evidence for autonomous missions.

use chrono::{DateTime, Utc};
use nexus_protocol::{
    DomainError, ErrorCode, MissionPhase, MissionTaskDto, MissionTaskOutcome, MissionTaskStatus,
    RunTriggerKind, ThreadKind, ThreadSummary, WorkerRunDto, WorkerRunStatus,
};
use rusqlite::{Connection, params};
use serde::{Deserialize, de::DeserializeOwned};

use crate::domain::model::DomainEvent;
use crate::infra::orchestration::{
    query_mission_tasks, query_thread_summary, query_worker_run_dto_in_tx,
};
use crate::infra::store::{format_utc_ts, map_sqlite_error};
use crate::service::mission::append_plan_message;

#[derive(Deserialize)]
struct TaskResult {
    task_id: String,
    task_revision: u32,
    outcome: MissionTaskOutcome,
    #[serde(rename = "summary_md")]
    _summary_md: String,
}

/// Reads JSON through its exact end so fence markers in JSON strings remain data.
pub(crate) fn parse_fenced_json<T: DeserializeOwned>(raw: &str, fence: &str) -> Option<T> {
    let opening = format!("```{fence}");
    let (index, _) = raw.match_indices(opening.as_str()).find(|(index, _)| {
        (*index == 0 || matches!(raw.as_bytes()[index - 1], b'\r' | b'\n'))
            && raw[index + opening.len()..]
                .split_once(['\r', '\n'])
                .is_some_and(|(suffix, _)| suffix.trim_end_matches([' ', '\t']).is_empty())
    })?;
    let json = &raw[index + opening.len()..];
    let mut stream = serde_json::Deserializer::from_str(json).into_iter::<T>();
    let result = stream.next()?.ok()?;
    let closing = json.get(stream.byte_offset()..)?.trim_start();
    (closing.split(['\r', '\n']).next()?.trim_end() == "```").then_some(result)
}

fn mission(conn: &Connection, thread_id: &str) -> Result<Option<ThreadSummary>, DomainError> {
    Ok(query_thread_summary(conn, thread_id)?.filter(|thread| thread.kind == ThreadKind::Mission))
}

fn task_in_mission(
    conn: &Connection,
    thread_id: &str,
    task_id: &str,
) -> Result<Option<MissionTaskDto>, DomainError> {
    Ok(query_mission_tasks(conn, thread_id)?
        .into_iter()
        .find(|task| task.task_id == task_id))
}

fn load_run(conn: &Connection, run_id: &str) -> Result<WorkerRunDto, DomainError> {
    query_worker_run_dto_in_tx(conn, run_id)?
        .ok_or_else(|| DomainError::not_found("Mission task execution was not found."))
}

fn mission_accepts_completion(
    conn: &Connection,
    thread_id: &str,
    now: DateTime<Utc>,
) -> Result<bool, DomainError> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM threads WHERE thread_id=?1
            AND kind='mission' AND status='executing' AND deadline_at>?2
            AND (require_plan_approval=0 OR approved_plan_version=plan_version))",
        params![thread_id, format_utc_ts(now)],
        |row| row.get(0),
    )
    .map_err(map_sqlite_error)
}

/// Validates evidence without changing the checklist or the mission state.
pub(crate) fn validate_completion_run(
    conn: &Connection,
    thread_id: &str,
    task_id: &str,
    run_id: &str,
) -> Result<(MissionTaskDto, WorkerRunDto), DomainError> {
    let thread = mission(conn, thread_id)?
        .ok_or_else(|| DomainError::not_found("Mission thread was not found."))?;
    let task = task_in_mission(conn, thread_id, task_id)?
        .ok_or_else(|| DomainError::not_found("Mission task was not found."))?;
    let run = load_run(conn, run_id)?;
    if run.room_id != thread.room_id
        || run.thread_id.as_deref() != Some(thread_id)
        || run.trigger_kind != RunTriggerKind::Mission
        || run.mission_phase != Some(MissionPhase::Executing)
        || run.mission_task_id.as_deref() != Some(task_id)
    {
        return Err(DomainError::validation(
            "Completion requires an execution assigned to this mission task.",
        ));
    }
    if run.mission_task_revision != Some(task.task_revision) {
        return Err(DomainError::new(
            ErrorCode::ErrStaleTaskRevision,
            "The execution does not belong to the current mission task revision.",
        ));
    }
    if run.status != WorkerRunStatus::Succeeded {
        return Err(DomainError::new(
            ErrorCode::ErrRunNotSucceeded,
            "The assigned execution has not succeeded.",
        ));
    }
    if run.mission_task_outcome != Some(MissionTaskOutcome::Done) {
        return Err(DomainError::new(
            ErrorCode::ErrRunOutcomeNotDone,
            "The assigned execution did not report a completed task.",
        ));
    }
    if let Some(message_id) = &run.result_message_id {
        let belongs_to_mission: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM messages WHERE message_id=?1 AND room_id=?2 AND thread_id=?3)",
                params![message_id, thread.room_id, thread_id],
                |row| row.get(0),
            )
            .map_err(map_sqlite_error)?;
        if !belongs_to_mission {
            return Err(DomainError::new(
                ErrorCode::ErrCrossRoomReference,
                "The execution result message does not belong to this mission.",
            ));
        }
    }
    Ok((task, run))
}

/// Records verified completion using the run's immutable model and worker attribution.
pub(crate) fn complete_from_run(
    conn: &Connection,
    thread_id: &str,
    task_id: &str,
    run_id: &str,
    now: DateTime<Utc>,
) -> Result<MissionTaskDto, DomainError> {
    let (mut task, run) = validate_completion_run(conn, thread_id, task_id, run_id)?;
    if task.status == MissionTaskStatus::Done && task.completed_run_id.as_deref() == Some(run_id) {
        return Ok(task);
    }
    if matches!(
        task.status,
        MissionTaskStatus::Done | MissionTaskStatus::Cancelled
    ) || !mission_accepts_completion(conn, thread_id, now)?
    {
        return Err(DomainError::new(
            ErrorCode::ErrPlanLocked,
            "This mission task cannot accept new completion evidence.",
        ));
    }
    conn.execute(
        "UPDATE mission_tasks SET status='done', result_message_id=r.result_message_id,
            completed_run_id=r.run_id, completed_by_worker_id=r.worker_id,
            completed_adapter_kind=r.adapter_kind, completed_model_id=r.model_id,
            completed_at=?1, updated_at=?1
         FROM worker_runs r
         WHERE mission_tasks.thread_id=?2 AND mission_tasks.task_id=?3 AND r.run_id=?4",
        params![format_utc_ts(now), thread_id, task_id, run_id],
    )
    .map_err(map_sqlite_error)?;
    task.status = MissionTaskStatus::Done;
    task.result_message_id = run.result_message_id;
    task.completed_run_id = Some(run.run_id);
    task.completed_by_worker_id = Some(run.worker_id);
    task.completed_adapter_kind = Some(run.adapter_kind);
    task.completed_model_id = Some(run.model_id);
    Ok(task)
}

/// Persists a daemon's report before projecting it onto the current checklist revision.
pub(crate) fn record_daemon_task_outcome(
    conn: &Connection,
    run_id: &str,
    raw: &str,
    now: DateTime<Utc>,
) -> Result<Vec<DomainEvent>, DomainError> {
    let run = load_run(conn, run_id)?;
    let Some((task_id, revision)) = run
        .mission_task_id
        .as_deref()
        .zip(run.mission_task_revision)
    else {
        return Ok(Vec::new());
    };
    let outcome = parse_fenced_json::<TaskResult>(raw, "nexus-task-result")
        .filter(|result| result.task_id == task_id && result.task_revision == revision)
        .map_or(MissionTaskOutcome::Invalid, |result| result.outcome);
    let outcome_sql = match outcome {
        MissionTaskOutcome::Done => "done",
        MissionTaskOutcome::InProgress => "in_progress",
        MissionTaskOutcome::Blocked => "blocked",
        MissionTaskOutcome::Invalid => "invalid",
    };
    conn.execute(
        "UPDATE worker_runs SET mission_task_outcome=?1 WHERE run_id=?2 AND status='succeeded'",
        params![outcome_sql, run_id],
    )
    .map_err(map_sqlite_error)?;

    let Some(thread_id) = run.thread_id.as_deref() else {
        return Ok(Vec::new());
    };
    let Some(thread) = mission(conn, thread_id)? else {
        return Ok(Vec::new());
    };
    if outcome == MissionTaskOutcome::Invalid {
        let notice = append_plan_message(
            conn,
            &thread,
            None,
            format!(
                "Execution `{run_id}` returned an invalid mission task result. The checklist was not advanced."
            ),
            now,
        )?;
        return Ok(vec![DomainEvent::MessagePosted(notice)]);
    }
    if !mission_accepts_completion(conn, thread_id, now)? {
        return Ok(Vec::new());
    }
    let Some(task) = task_in_mission(conn, thread_id, task_id)? else {
        return Ok(Vec::new());
    };
    if task.task_revision != revision
        || matches!(
            task.status,
            MissionTaskStatus::Done | MissionTaskStatus::Cancelled
        )
    {
        return Ok(Vec::new());
    }

    if outcome == MissionTaskOutcome::Done {
        complete_from_run(conn, thread_id, task_id, run_id, now)?;
    } else {
        conn.execute(
            "UPDATE mission_tasks SET status=?1, updated_at=?2 WHERE thread_id=?3 AND task_id=?4",
            params![outcome_sql, format_utc_ts(now), thread_id, task_id],
        )
        .map_err(map_sqlite_error)?;
    }
    Ok(vec![DomainEvent::MissionTasksUpdated {
        thread_id: thread_id.to_owned(),
    }])
}

#[cfg(test)]
mod tests {
    use super::{MissionTaskOutcome, TaskResult, parse_fenced_json};

    #[test]
    fn task_result_preserves_literal_backticks_and_requires_summary() {
        let raw = "Task report\r```nexus-task-result \t\r\n\
            {\"task_id\":\"task-a\",\"task_revision\":2,\"outcome\":\"done\",\"summary_md\":\"```output```\"}\r\n```";
        let result = parse_fenced_json::<TaskResult>(raw, "nexus-task-result").unwrap();
        assert_eq!(result.task_id, "task-a");
        assert_eq!(result.task_revision, 2);
        assert_eq!(result.outcome, MissionTaskOutcome::Done);
        assert_eq!(result._summary_md, "```output```");

        let missing_summary = "```nexus-task-result\n\
            {\"task_id\":\"task-a\",\"task_revision\":2,\"outcome\":\"done\"}\n```";
        assert!(parse_fenced_json::<TaskResult>(missing_summary, "nexus-task-result").is_none());
    }
}
