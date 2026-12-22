//! Creation and planning run reservations for autonomous missions.

use std::collections::BTreeSet;

use chrono::{DateTime, Duration, Utc};
use nexus_protocol::{
    CreateThreadRequest, DomainError, ErrorCode, ThreadKind, WorkerRunDto, new_uuid_v7,
};
use rusqlite::{Connection, OptionalExtension, params};

use crate::domain::model::MAX_MESSAGE_BYTES;
use crate::domain::state_machine::{mission_regular_turn_cap, validate_thread_max_turns};
use crate::infra::fs::NexusDataDir;
use crate::infra::orchestration::{query_mission_tasks, query_worker_run_dto_in_tx};
use crate::infra::store::{format_utc_ts, map_sqlite_error as sql};

pub(crate) struct MissionCreation {
    pub(crate) max_turns: u32,
    time_limit_sec: u32,
    require_plan_approval: bool,
    moderator_id: Option<String>,
    completion_criteria: Option<String>,
}

impl MissionCreation {
    pub(crate) fn from_request(req: &CreateThreadRequest) -> Result<Self, DomainError> {
        let max_turns = req.max_turns.unwrap_or(20);
        validate_thread_max_turns(ThreadKind::Mission, max_turns)?;
        let time_limit_sec = req.debate.time_limit_sec.unwrap_or(1800);
        if !(60..=14400).contains(&time_limit_sec) {
            return Err(DomainError::validation(
                "Mission time_limit_sec must be within 60..=14400.",
            ));
        }
        if req
            .debate
            .moderator_type
            .as_deref()
            .is_some_and(|kind| kind != "worker")
        {
            return Err(DomainError::validation(
                "A mission requires a worker moderator.",
            ));
        }
        if req
            .debate
            .completion_criteria
            .as_ref()
            .is_some_and(|text| text.len() > MAX_MESSAGE_BYTES)
        {
            return Err(DomainError::validation("Completion criteria are too long."));
        }
        Ok(Self {
            max_turns,
            time_limit_sec,
            require_plan_approval: req.require_plan_approval.unwrap_or(true),
            moderator_id: req.debate.moderator_id.clone(),
            completion_criteria: req.debate.completion_criteria.clone(),
        })
    }

    pub(crate) fn moderator(
        &self,
        conn: &Connection,
        selected: Option<&BTreeSet<String>>,
    ) -> Result<String, DomainError> {
        if let Some(worker_id) = &self.moderator_id {
            validate_moderator(conn, worker_id)?;
            return Ok(worker_id.clone());
        }

        let mut stmt = conn
            .prepare(
                "SELECT w.worker_id, w.supports_readonly_plan FROM workers w
             WHERE w.mode='daemon' AND w.status!='offline' AND w.connection_id IS NOT NULL
             ORDER BY w.supports_readonly_plan DESC, w.handoff_requested OR EXISTS (
                 SELECT 1 FROM handoffs h WHERE h.worker_id=w.worker_id AND h.status='pending'
             ), w.worker_id",
            )
            .map_err(sql)?;
        let candidates = stmt
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
            })
            .map_err(sql)?;
        for candidate in candidates {
            let (worker_id, supported) = candidate.map_err(sql)?;
            if selected.is_none_or(|selected| selected.contains(&worker_id)) {
                return if supported {
                    Ok(worker_id)
                } else {
                    Err(readonly_required())
                };
            }
        }
        Err(DomainError::validation(
            "Choose an active daemon worker as mission moderator.",
        ))
    }

    pub(crate) fn configure(
        &self,
        conn: &Connection,
        thread_id: &str,
        moderator_id: &str,
        now: DateTime<Utc>,
    ) -> Result<(), DomainError> {
        let deadline = format_utc_ts(now + Duration::seconds(self.time_limit_sec.into()));
        conn.execute(
            "UPDATE threads SET moderator_type='worker', moderator_id=?2,
                 time_limit_sec=?3, deadline_at=?4, completion_criteria=?5, require_plan_approval=?6
             WHERE thread_id=?1",
            params![
                thread_id,
                moderator_id,
                self.time_limit_sec,
                deadline,
                self.completion_criteria,
                self.require_plan_approval
            ],
        )
        .map_err(sql)?;
        Ok(())
    }
}

fn readonly_required() -> DomainError {
    DomainError::new(
        ErrorCode::ErrReadonlyPlanUnsupported,
        "The mission moderator must support enforced read-only planning.",
    )
}

pub(crate) fn validate_moderator(conn: &Connection, worker_id: &str) -> Result<(), DomainError> {
    NexusDataDir::validate_single_segment(worker_id, "moderator_id")?;
    let worker: Option<(bool, bool)> = conn
        .query_row(
            "SELECT mode='daemon' AND supports_readonly_plan=1,
                 status!='offline' AND connection_id IS NOT NULL FROM workers WHERE worker_id=?1",
            [worker_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql)?;
    match worker {
        Some((true, true)) => Ok(()),
        Some((false, _)) => Err(readonly_required()),
        _ => Err(DomainError::validation(
            "Choose an active daemon worker as mission moderator.",
        )),
    }
}

/// Reserves one planning run in the transaction that put the thread in Planning.
pub(crate) fn reserve_planning(
    conn: &Connection,
    thread_id: &str,
    now: DateTime<Utc>,
) -> Result<Option<WorkerRunDto>, DomainError> {
    let timestamp = format_utc_ts(now);
    let reservation: Option<(String, u32, u32)> = conn
        .query_row(
            "SELECT t.moderator_id, t.max_turns, t.used_turns FROM threads t
         WHERE t.thread_id=?1 AND t.kind='mission' AND t.status='planning'
           AND t.moderator_type='worker' AND t.deadline_at>?2
           AND NOT EXISTS (SELECT 1 FROM worker_runs r
               WHERE r.thread_id=t.thread_id AND r.trigger_kind='mission'
                 AND r.mission_phase='planning' AND r.status IN ('queued','running'))",
            params![thread_id, timestamp],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(sql)?;
    let Some((moderator_id, max_turns, used_turns)) = reservation else {
        return Ok(None);
    };
    if used_turns >= mission_regular_turn_cap(max_turns) {
        return Ok(None);
    }
    validate_moderator(conn, &moderator_id)?;
    let handoff_active: bool = conn
        .query_row(
            "SELECT handoff_requested OR EXISTS(
                SELECT 1 FROM handoffs WHERE worker_id=?1 AND status='pending'
             ) FROM workers WHERE worker_id=?1",
            [&moderator_id],
            |row| row.get(0),
        )
        .map_err(sql)?;
    if handoff_active {
        return Err(DomainError::new(
            ErrorCode::ErrHandoffConflict,
            "The mission moderator has an active context handoff.",
        ));
    }

    let run_id = new_uuid_v7();
    conn.execute(
        "INSERT INTO worker_runs (run_id, worker_id, generation, adapter_kind, model_id,
             room_id, thread_id, trigger_message_id, trigger_kind, mission_phase,
             origin_actor_type, status, prompt_preview, created_at)
         SELECT ?2, w.worker_id, w.active_generation, w.adapter_kind, w.model_id,
             t.room_id, t.thread_id, t.root_message_id, 'mission', 'planning',
             'orchestrator', 'queued', COALESCE(substr(m.body_md,1,240),''), ?3
         FROM threads t JOIN workers w ON w.worker_id=t.moderator_id
         LEFT JOIN messages m ON m.message_id=t.root_message_id
         WHERE t.thread_id=?1",
        params![thread_id, run_id, timestamp],
    )
    .map_err(sql)?;
    conn.execute(
        "UPDATE threads SET used_turns=used_turns+1, updated_at=?2 WHERE thread_id=?1",
        params![thread_id, timestamp],
    )
    .map_err(sql)?;
    conn.execute(
        "UPDATE thread_participants SET response_status='pending' WHERE thread_id=?1 AND worker_id=?2",
        params![thread_id, moderator_id],
    )
    .map_err(sql)?;
    query_worker_run_dto_in_tx(conn, &run_id)
}

pub(crate) fn prompt(
    conn: &Connection,
    thread_id: &str,
    goal_md: &str,
) -> Result<String, DomainError> {
    let (criteria, plan_version): (Option<String>, u32) = conn
        .query_row(
            "SELECT completion_criteria, plan_version FROM threads WHERE thread_id=?1 AND kind='mission'",
            [thread_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(sql)?;
    let mut stmt = conn
        .prepare("SELECT worker_id FROM thread_participants WHERE thread_id=?1 ORDER BY worker_id")
        .map_err(sql)?;
    let workers = stmt
        .query_map([thread_id], |row| row.get::<_, String>(0))
        .map_err(sql)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(sql)?;
    let mut tasks = query_mission_tasks(conn, thread_id)?;
    // Completion attribution is for viewers; the planner only revises the checklist.
    for task in &mut tasks {
        task.completed_by_worker_id = None;
        task.completed_adapter_kind = None;
        task.completed_model_id = None;
    }
    let previous_plan = serde_json::to_string(&tasks).map_err(|_| {
        DomainError::new(ErrorCode::ErrInternal, "Could not encode the mission plan.")
    })?;
    Ok(format!(
        "You are the mission lead. Draft a plan without modifying any files or starting work. \
         Use the previous checklist and any revision requests in the thread context. \
         Return exactly one fenced nexus-plan JSON block with expected_plan_version set to {plan_version}. \
         Each task must have a title and may have \
         a description and an assignee_worker_id from the available participant IDs. \
         To keep or update a task from the previous checklist, return its existing task_id. Omit task_id for new tasks.\n\n\
         ```nexus-plan\n{{\"expected_plan_version\":{plan_version},\"tasks\":[{{\"title\":\"...\",\"description\":\"...\",\"assignee_worker_id\":null}}]}}\n```\n\n\
         Mission goal:\n{goal_md}\n\nCompletion criteria:\n{}\n\n\
         Available participant IDs: {}\n\nPrevious checklist:\n{previous_plan}",
        criteria.as_deref().unwrap_or("None specified."),
        workers.join(", "),
    ))
}
