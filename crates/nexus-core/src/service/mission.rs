//! Human approval and checklist edits for missions.

use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use nexus_protocol::ws::CancelReason;
use nexus_protocol::{
    ApprovalAction, CreateMissionTaskRequest, DecideMissionPlanRequest, DomainError, ErrorCode,
    HumanIdentity, MessageDto, MissionTaskDto, MissionTaskMutationResponse, MissionTaskStatus,
    MissionThreadResponse, ReplaceMissionModeratorRequest, SenderType, ThreadKind, ThreadStatus,
    ThreadSummary, UpdateMissionTaskRequest, WorkerRunDto, new_uuid_v7,
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use super::dispatch::mission::{reserve_planning, validate_moderator};
use super::dispatch::mission_execution::{CancelledRun, enter_summary_if_ready};
use super::dispatch::record_cancelled_runs;
use super::mission_completion::{complete_from_run, validate_completion_run};
use super::orchestrator::{OrchestratorService, read_thread_metadata};
use super::room::verify_active_worker_connection_in_tx;
use crate::domain::model::{ActorContext, DomainEvent, MAX_MESSAGE_BYTES};
use crate::domain::state_machine::mission_regular_turn_cap;
use crate::infra::fs::NexusDataDir;
use crate::infra::orchestration::{query_mission_tasks, query_thread_summary};
use crate::infra::store::{format_utc_ts, map_sqlite_error};

pub(crate) enum TaskEdit {
    Create(CreateMissionTaskRequest),
    Update(UpdateMissionTaskRequest),
    Delete(String),
}

pub(crate) enum PlanTransition {
    Ready(u32),
    Decide(DecideMissionPlanRequest),
    Resume,
    ReplaceModerator(ReplaceMissionModeratorRequest),
}

struct MissionState {
    summary: ThreadSummary,
    paused_from: Option<String>,
    remaining_seconds: Option<u32>,
    deadline_at: Option<String>,
    require_plan_approval: bool,
}

impl MissionState {
    fn read(conn: &Connection, id: &str) -> Result<Self, DomainError> {
        let summary = query_thread_summary(conn, id)?
            .filter(|thread| thread.kind == ThreadKind::Mission)
            .ok_or_else(|| DomainError::not_found("Mission thread was not found."))?;
        let (paused_from, remaining_seconds, deadline_at, require_plan_approval) = conn
            .query_row(
                "SELECT paused_from_status, remaining_time_sec, deadline_at, require_plan_approval FROM threads
                 WHERE thread_id = ?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .map_err(map_sqlite_error)?;
        Ok(Self {
            summary,
            paused_from,
            remaining_seconds,
            deadline_at,
            require_plan_approval,
        })
    }

    fn paused_planning(&self) -> bool {
        self.summary.status == ThreadStatus::Paused
            && self.paused_from.as_deref() == Some("planning")
    }

    fn paused_execution(&self) -> bool {
        self.summary.status == ThreadStatus::Paused
            && self.paused_from.as_deref() == Some("executing")
    }

    fn deadline_active(&self, stamp: &str) -> bool {
        self.deadline_at
            .as_deref()
            .is_some_and(|deadline| stamp < deadline)
    }

    fn require_approved_execution(&self) -> Result<(), DomainError> {
        if self.require_plan_approval
            && self.summary.approved_plan_version != Some(self.summary.plan_version)
        {
            return Err(DomainError::new(
                ErrorCode::ErrPlanVersionMismatch,
                "Only an approved mission plan can execute.",
            ));
        }
        Ok(())
    }

    fn freeze_for_approval(
        &self,
        conn: &Connection,
        now: DateTime<Utc>,
    ) -> Result<(), DomainError> {
        let remaining_ms = self
            .deadline_at
            .as_deref()
            .and_then(|deadline| DateTime::parse_from_rfc3339(deadline).ok())
            .ok_or_else(|| {
                DomainError::new(
                    ErrorCode::ErrInternal,
                    "Mission deadline is missing or invalid.",
                )
            })?
            .signed_duration_since(now)
            .num_milliseconds()
            .max(0);
        let remaining_seconds = remaining_ms.saturating_add(999) / 1000;
        conn.execute(
            "UPDATE threads SET status = 'awaiting_approval', remaining_time_sec = ?2,
                                deadline_at = NULL, updated_at = ?3 WHERE thread_id = ?1",
            params![
                self.summary.thread_id,
                remaining_seconds,
                format_utc_ts(now)
            ],
        )
        .map_err(map_sqlite_error)?;
        Ok(())
    }

    fn exhausted(&self) -> bool {
        self.summary.used_turns >= mission_regular_turn_cap(self.summary.max_turns)
    }

    fn require_version(&self, expected: u32) -> Result<(), DomainError> {
        if expected != self.summary.plan_version {
            return Err(DomainError::new(
                ErrorCode::ErrPlanVersionMismatch,
                "The mission plan has changed. Retrieve the current version and retry.",
            ));
        }
        Ok(())
    }

    fn restored_deadline(&self, now: DateTime<Utc>) -> Result<String, DomainError> {
        let remaining = self
            .remaining_seconds
            .filter(|seconds| *seconds > 0)
            .ok_or_else(|| plan_locked("The mission has no remaining planning time."))?;
        Ok(format_utc_ts(now + Duration::seconds(i64::from(remaining))))
    }
}

impl OrchestratorService {
    /// Versions effective checklist changes in the same transaction as the edit.
    pub(crate) async fn edit_mission_task(
        &self,
        actor: &ActorContext,
        id: &str,
        edit: TaskEdit,
    ) -> Result<MissionTaskMutationResponse, DomainError> {
        NexusDataDir::validate_single_segment(id, "thread_id")?;
        let id = id.to_owned();
        let actor = actor.clone();
        let clock = Arc::clone(self.clock());
        let events = Arc::clone(self.events());
        let wake = self.debate_wake.clone();
        let (response, _, _) = self
            .store()
            .write_with_post_commit(
                move |conn| {
                    let state = MissionState::read(conn, &id)?;
                    let now = clock.now_utc();
                    let at = format_utc_ts(now);
                    authorize_edit(conn, &state, &actor, &edit, &at)?;
                    let (task, changed, plan_changed) = match edit {
                        TaskEdit::Create(req) => {
                            require_plan_change_allowed(&state, &actor)?;
                            (Some(add_task(conn, &id, req, &at)?), true, true)
                        }
                        TaskEdit::Update(req) => edit_task(conn, &state, &actor, req, now)?,
                        TaskEdit::Delete(task_id) => {
                            require_plan_change_allowed(&state, &actor)?;
                            NexusDataDir::validate_single_segment(&task_id, "task_id")?;
                            let task = find_task(conn, &id, &task_id)?;
                            if task.status == MissionTaskStatus::Done {
                                return Err(plan_locked(
                                    "Completed mission tasks cannot be removed while planning.",
                                ));
                            }
                            let count = conn.execute(
                            "DELETE FROM mission_tasks WHERE thread_id = ?1 AND task_id = ?2",
                            params![id, task_id],
                        ).map_err(map_sqlite_error)?;
                            if count == 0 {
                                return Err(DomainError::not_found("Mission task was not found."));
                            }
                            if state.summary.status == ThreadStatus::Executing && !state.require_plan_approval {
                                require_nonempty_plan(conn, &id)?;
                            }
                            (None, true, true)
                        }
                    };
                    let mut summary = state.summary.clone();
                    let mut conclusion_run = None;
                    if changed {
                        if plan_changed {
                            summary.plan_version = summary.plan_version.checked_add(1).ok_or_else(|| {
                                DomainError::new(ErrorCode::ErrInternal, "Mission plan version overflow.")
                            })?;
                            if state.summary.status == ThreadStatus::Executing && state.require_plan_approval {
                                state.freeze_for_approval(conn, now)?;
                                summary.status = ThreadStatus::AwaitingApproval;
                            }
                        }
                        conn.execute(
                            "UPDATE threads SET plan_version = ?2, updated_at = ?3 WHERE thread_id = ?1",
                            params![id, summary.plan_version, at],
                        ).map_err(map_sqlite_error)?;
                        if summary.status == ThreadStatus::Executing
                            && (plan_changed || task.as_ref().is_some_and(|entry| {
                                matches!(entry.status, MissionTaskStatus::Done | MissionTaskStatus::Cancelled)
                            }))
                            && let Some(next) = enter_summary_if_ready(conn, &id, now)?
                        {
                            summary = next.thread;
                            conclusion_run = next.run;
                        }
                    }
                    Ok((
                        MissionTaskMutationResponse {
                            plan_version: summary.plan_version,
                            task,
                        },
                        changed.then_some(summary),
                        conclusion_run,
                    ))
                },
                move |(_, summary, conclusion_run)| {
                    if let Some(summary) = summary {
                        events.publish(DomainEvent::ThreadStateChanged(summary.clone()));
                        if let Some(run) = conclusion_run {
                            events.publish(DomainEvent::WorkerRunUpdated(Box::new(run.clone())));
                        }
                        events.publish(DomainEvent::MissionTasksUpdated {
                            thread_id: summary.thread_id.clone(),
                        });
                        wake.notify_one();
                    }
                },
            )
            .await?;
        Ok(response)
    }

    /// Applies an owner-approved plan transition with its timer and run reservation.
    pub(crate) async fn transition_mission_plan(
        &self,
        actor: &ActorContext,
        id: &str,
        transition: PlanTransition,
    ) -> Result<(MissionThreadResponse, Vec<CancelledRun>), DomainError> {
        let human = actor.human_identity()?;
        NexusDataDir::validate_single_segment(id, "thread_id")?;
        let id = id.to_owned();
        let actor = actor.clone();
        let clock = Arc::clone(self.clock());
        let events = Arc::clone(self.events());
        let wake = self.debate_wake.clone();
        let (response, effects) = self
            .store()
            .write_with_post_commit(
                move |conn| {
                    let state = MissionState::read(conn, &id)?;
                    actor.require_owner_or_admin(&state.summary.created_by)?;
                    let now = clock.now_utc();
                    let mut effects = TransitionEffects::default();
                    apply_transition(conn, &state, &human, transition, now, &mut effects)?;
                    let summary = query_thread_summary(conn, &id)?.ok_or_else(|| {
                        DomainError::new(
                            ErrorCode::ErrInternal,
                            "Mission disappeared during its transition.",
                        )
                    })?;
                    let thread = read_thread_metadata(conn, &actor, summary)?;
                    Ok((MissionThreadResponse { thread }, effects))
                },
                move |(response, effects)| {
                    if let Some(message) = &effects.message {
                        events.publish(DomainEvent::MessagePosted(message.clone()));
                    }
                    events.publish(DomainEvent::ThreadStateChanged(
                        response.thread.summary.clone(),
                    ));
                    if let Some(run) = &effects.run {
                        events.publish(DomainEvent::WorkerRunUpdated(Box::new(run.clone())));
                    }
                    for event in &effects.cancellation_events {
                        events.publish(event.clone());
                    }
                    wake.notify_one();
                },
            )
            .await?;
        Ok((response, effects.cancellations))
    }
}

fn authorize_edit(
    conn: &Connection,
    state: &MissionState,
    actor: &ActorContext,
    edit: &TaskEdit,
    at: &str,
) -> Result<(), DomainError> {
    let evidence_only = matches!(edit, TaskEdit::Update(req) if req.status == Some(MissionTaskStatus::Done) && req.completed_run_id.is_some());
    match actor {
        ActorContext::Human { .. } => actor.require_owner_or_admin(&state.summary.created_by)?,
        ActorContext::Worker {
            worker_id,
            connection_id,
            conn_epoch,
        } => {
            verify_active_worker_connection_in_tx(conn, worker_id, connection_id, *conn_epoch)?;
            if !matches!(
                state.summary.status,
                ThreadStatus::Planning | ThreadStatus::Executing
            ) && !evidence_only
            {
                return Err(plan_locked("The mission plan is not editable by workers."));
            }
            if state.summary.moderator_id.as_deref() != Some(worker_id) {
                return Err(DomainError::new(
                    ErrorCode::ErrNotLeader,
                    "Only the mission moderator may edit this plan.",
                ));
            }
        }
    }
    if state.summary.status == ThreadStatus::Executing && !evidence_only {
        state.require_approved_execution()?;
    }
    if state.paused_planning()
        || (matches!(
            state.summary.status,
            ThreadStatus::Planning | ThreadStatus::Executing
        ) && state.deadline_active(at))
        || evidence_only
    {
        Ok(())
    } else {
        Err(plan_locked(
            "The mission plan is frozen or its deadline has passed.",
        ))
    }
}

fn require_plan_change_allowed(
    state: &MissionState,
    actor: &ActorContext,
) -> Result<(), DomainError> {
    if state.summary.status == ThreadStatus::Executing
        && !state.require_plan_approval
        && matches!(actor, ActorContext::Worker { .. })
    {
        return Err(plan_locked(
            "Only a human may change the scope of an autonomous executing mission.",
        ));
    }
    Ok(())
}

fn add_task(
    conn: &Connection,
    id: &str,
    req: CreateMissionTaskRequest,
    at: &str,
) -> Result<MissionTaskDto, DomainError> {
    validate_task_fields(
        conn,
        id,
        &req.title,
        &req.description,
        req.assignee_worker_id.as_deref(),
    )?;
    let seq = match req.seq {
        Some(seq) => seq,
        None => conn
            .query_row(
                "SELECT COALESCE(MAX(seq), 0) + 1 FROM mission_tasks WHERE thread_id = ?1",
                [id],
                |r| r.get(0),
            )
            .map_err(map_sqlite_error)?,
    };
    let task = MissionTaskDto {
        task_id: new_uuid_v7(),
        thread_id: id.to_owned(),
        seq,
        task_revision: 1,
        title: req.title.trim().to_owned(),
        description: req.description,
        assignee_worker_id: req.assignee_worker_id,
        status: MissionTaskStatus::Todo,
        result_message_id: None,
        completed_run_id: None,
        completed_by_worker_id: None,
        completed_adapter_kind: None,
        completed_model_id: None,
    };
    conn.execute(
        "INSERT INTO mission_tasks (task_id, thread_id, seq, title, description,
                                     assignee_worker_id, created_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7)",
        params![
            task.task_id,
            id,
            seq,
            task.title,
            task.description,
            task.assignee_worker_id,
            at
        ],
    )
    .map_err(map_sqlite_error)?;
    Ok(task)
}

fn edit_task(
    conn: &Connection,
    state: &MissionState,
    actor: &ActorContext,
    req: UpdateMissionTaskRequest,
    now: DateTime<Utc>,
) -> Result<(Option<MissionTaskDto>, bool, bool), DomainError> {
    let id = &state.summary.thread_id;
    let at = format_utc_ts(now);
    NexusDataDir::validate_single_segment(&req.task_id, "task_id")?;
    let has_execution_fields =
        req.status.is_some() || req.result_message_id.is_some() || req.completed_run_id.is_some();
    if req.title.is_none()
        && req.description.is_none()
        && req.assignee_worker_id.is_none()
        && req.seq.is_none()
        && !has_execution_fields
    {
        return Err(DomainError::validation(
            "At least one editable task field is required.",
        ));
    }
    if req.completed_run_id.is_some() && req.status != Some(MissionTaskStatus::Done) {
        return Err(DomainError::validation(
            "Run evidence is only accepted when marking a task done.",
        ));
    }
    let original = find_task(conn, id, &req.task_id)?;
    let mut task = original.clone();
    let update_title = req.title.is_some();
    task.title = req.title.unwrap_or(task.title);
    task.description = req.description.unwrap_or(task.description);
    task.assignee_worker_id = req.assignee_worker_id.unwrap_or(task.assignee_worker_id);
    task.seq = req.seq.unwrap_or(task.seq);
    validate_task_fields(
        conn,
        id,
        &task.title,
        &task.description,
        task.assignee_worker_id.as_deref(),
    )?;
    let scope_changed = task.title.trim() != original.title.trim()
        || task.description != original.description
        || task.assignee_worker_id != original.assignee_worker_id;
    let plan_changed = scope_changed || task.seq != original.seq;
    let executing = state.summary.status == ThreadStatus::Executing && state.deadline_active(&at);

    if let Some(run_id) = req.completed_run_id.as_deref() {
        NexusDataDir::validate_single_segment(run_id, "completed_run_id")?;
        if plan_changed {
            return Err(DomainError::validation(
                "A completion report cannot also change the task plan.",
            ));
        }
        if !executing {
            validate_completion_run(conn, id, &task.task_id, run_id)?;
            if task.completed_run_id.as_deref() != Some(run_id)
                || req
                    .result_message_id
                    .as_ref()
                    .is_some_and(|message| message != &task.result_message_id)
            {
                return Err(plan_locked("The mission is not executing."));
            }
            return Ok((Some(task), false, false));
        }
        let completed = complete_from_run(conn, id, &task.task_id, run_id, now)?;
        if req
            .result_message_id
            .as_ref()
            .is_some_and(|message| message != &completed.result_message_id)
        {
            return Err(DomainError::validation(
                "The result message must match the completion run.",
            ));
        }
        let changed = completed != original;
        return Ok((Some(completed), changed, false));
    }
    if has_execution_fields && !executing {
        return Err(plan_locked(
            "Task status and results can only be changed during execution.",
        ));
    }
    if plan_changed {
        require_plan_change_allowed(state, actor)?;
    }
    if update_title {
        task.title = task.title.trim().to_owned();
    }
    task.status = req.status.unwrap_or(task.status);
    if req.status == Some(MissionTaskStatus::Done) && matches!(actor, ActorContext::Worker { .. }) {
        return Err(DomainError::validation(
            "A worker must supply completed_run_id when marking a task done.",
        ));
    }
    let reopening =
        original.status == MissionTaskStatus::Done && task.status != MissionTaskStatus::Done;
    if scope_changed && task.status == MissionTaskStatus::Done {
        return Err(plan_locked(
            "Completed task scope cannot be changed. Reopen the task first.",
        ));
    }
    if scope_changed || reopening {
        task.task_revision = task.task_revision.checked_add(1).ok_or_else(|| {
            DomainError::new(ErrorCode::ErrInternal, "Mission task revision overflow.")
        })?;
        task.result_message_id = None;
        task.completed_run_id = None;
        task.completed_by_worker_id = None;
        task.completed_adapter_kind = None;
        task.completed_model_id = None;
    }
    if let Some(message) = req.result_message_id {
        if let Some(message_id) = &message {
            validate_task_result_message(conn, state, message_id)?;
        }
        if original.status == MissionTaskStatus::Done
            && !reopening
            && message != original.result_message_id
        {
            return Err(plan_locked("A completed task's result is immutable."));
        }
        task.result_message_id = message;
    }
    let progress_changed =
        task.status != original.status || task.result_message_id != original.result_message_id;
    if !plan_changed && !progress_changed {
        return Ok((Some(original), false, false));
    }
    conn.execute(
        "UPDATE mission_tasks SET seq = ?3, title = ?4, description = ?5, assignee_worker_id = ?6,
            task_revision = ?7, updated_at = ?8, status = ?9, result_message_id = ?10,
            completed_run_id = CASE WHEN ?9 = 'done' THEN completed_run_id END,
            completed_by_worker_id = CASE WHEN ?9 = 'done' THEN completed_by_worker_id END,
            completed_adapter_kind = CASE WHEN ?9 = 'done' THEN completed_adapter_kind END,
            completed_model_id = CASE WHEN ?9 = 'done' THEN completed_model_id END,
            completed_at = CASE WHEN ?9 = 'done' THEN COALESCE(completed_at, ?8) END
         WHERE thread_id = ?1 AND task_id = ?2",
        params![
            id,
            task.task_id,
            task.seq,
            task.title,
            task.description,
            task.assignee_worker_id,
            task.task_revision,
            at,
            task_status_sql(task.status),
            task.result_message_id,
        ],
    )
    .map_err(map_sqlite_error)?;
    Ok((Some(task), true, plan_changed))
}

fn task_status_sql(status: MissionTaskStatus) -> &'static str {
    match status {
        MissionTaskStatus::Todo => "todo",
        MissionTaskStatus::InProgress => "in_progress",
        MissionTaskStatus::Done => "done",
        MissionTaskStatus::Blocked => "blocked",
        MissionTaskStatus::Cancelled => "cancelled",
    }
}

fn validate_task_result_message(
    conn: &Connection,
    state: &MissionState,
    id: &str,
) -> Result<(), DomainError> {
    NexusDataDir::validate_single_segment(id, "result_message_id")?;
    let scope = conn
        .query_row(
            "SELECT room_id,thread_id FROM messages WHERE message_id = ?1",
            [id],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
        )
        .optional()
        .map_err(map_sqlite_error)?;
    match scope {
        Some((room_id, Some(thread_id)))
            if room_id == state.summary.room_id && thread_id == state.summary.thread_id =>
        {
            Ok(())
        }
        Some(_) => Err(DomainError::new(
            ErrorCode::ErrCrossRoomReference,
            "The result message must belong to this mission.",
        )),
        None => Err(DomainError::not_found("The result message was not found.")),
    }
}

fn find_task(conn: &Connection, id: &str, task_id: &str) -> Result<MissionTaskDto, DomainError> {
    query_mission_tasks(conn, id)?
        .into_iter()
        .find(|task| task.task_id == task_id)
        .ok_or_else(|| DomainError::not_found("Mission task was not found."))
}

pub(crate) fn valid_mission_task_content(title: &str, description: &str) -> bool {
    !title.trim().is_empty()
        && title.len() <= MAX_MESSAGE_BYTES
        && description.len() <= MAX_MESSAGE_BYTES
}

fn validate_task_fields(
    conn: &Connection,
    id: &str,
    title: &str,
    description: &str,
    assignee: Option<&str>,
) -> Result<(), DomainError> {
    if !valid_mission_task_content(title, description) {
        return Err(DomainError::validation(
            "A non-empty title and a valid task description are required.",
        ));
    }
    if let Some(assignee) = assignee {
        NexusDataDir::validate_single_segment(assignee, "assignee_worker_id")?;
        let participant: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM thread_participants WHERE thread_id = ?1 AND worker_id = ?2)",
            params![id, assignee], |r| r.get(0),
        ).map_err(map_sqlite_error)?;
        if !participant {
            return Err(DomainError::new(
                ErrorCode::ErrWorkerNotParticipant,
                "The assignee is not a mission participant.",
            ));
        }
    }
    Ok(())
}

#[derive(Default)]
struct TransitionEffects {
    message: Option<MessageDto>,
    run: Option<WorkerRunDto>,
    cancellations: Vec<CancelledRun>,
    cancellation_events: Vec<DomainEvent>,
}

impl TransitionEffects {
    fn cancel_executions(
        &mut self,
        tx: &Transaction<'_>,
        thread_id: &str,
        at: &str,
    ) -> Result<(), DomainError> {
        let mut stmt = tx
            .prepare(
                "SELECT worker_id, run_id, status='running' FROM worker_runs
             WHERE thread_id=?1 AND trigger_kind='mission' AND mission_phase='executing'
               AND status IN ('queued','running') ORDER BY worker_id, run_id",
            )
            .map_err(map_sqlite_error)?;
        let cancelled = stmt
            .query_map([thread_id], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .map_err(map_sqlite_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_sqlite_error)?;
        let (runs, workers) =
            record_cancelled_runs(tx, &cancelled, CancelReason::ThreadCancelled, at)?;
        self.cancellations.extend(cancelled);
        self.cancellation_events.extend(
            runs.into_iter()
                .map(|run| DomainEvent::WorkerRunUpdated(Box::new(run))),
        );
        self.cancellation_events
            .extend(workers.into_iter().map(DomainEvent::WorkerPresenceChanged));
        Ok(())
    }

    fn exhaust(
        &mut self,
        tx: &Transaction<'_>,
        state: &MissionState,
        now: DateTime<Utc>,
    ) -> Result<(), DomainError> {
        self.cancel_executions(tx, &state.summary.thread_id, &format_utc_ts(now))?;
        self.message = Some(exhaust_plan_budget(tx, &state.summary, now)?);
        Ok(())
    }
}

fn require_nonempty_plan(conn: &Connection, thread_id: &str) -> Result<(), DomainError> {
    let has_tasks: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM mission_tasks WHERE thread_id=?1)",
            [thread_id],
            |row| row.get(0),
        )
        .map_err(map_sqlite_error)?;
    if !has_tasks {
        return Err(DomainError::validation(
            "A mission plan must contain at least one task.",
        ));
    }
    Ok(())
}

fn apply_transition(
    conn: &Transaction<'_>,
    state: &MissionState,
    human: &HumanIdentity,
    transition: PlanTransition,
    now: DateTime<Utc>,
    effects: &mut TransitionEffects,
) -> Result<(), DomainError> {
    let id = &state.summary.thread_id;
    let at = format_utc_ts(now);
    match transition {
        PlanTransition::Ready(expected) => {
            state.require_version(expected)?;
            require_paused_plan(state)?;
            if state.exhausted() {
                return effects.exhaust(conn, state, now);
            }
            require_nonempty_plan(conn, id)?;
            conn.execute(
                "UPDATE threads SET status = 'awaiting_approval', paused_from_status = NULL,
                                    pause_reason = NULL, deadline_at = NULL, updated_at = ?2
                 WHERE thread_id = ?1",
                params![id, at],
            )
            .map_err(map_sqlite_error)?;
        }
        PlanTransition::Decide(req) => {
            state.require_version(req.expected_plan_version)?;
            if state.summary.status != ThreadStatus::AwaitingApproval {
                return Err(plan_locked("The mission plan is not awaiting approval."));
            }
            match req.action {
                ApprovalAction::Approve => {
                    if state.exhausted() {
                        return effects.exhaust(conn, state, now);
                    }
                    require_nonempty_plan(conn, id)?;
                    let deadline = state.restored_deadline(now)?;
                    conn.execute(
                        "UPDATE threads SET status = 'executing', deadline_at = ?2,
                             remaining_time_sec = NULL, approved_plan_version = plan_version,
                             approved_by_human_id = ?3, approved_at = ?4, updated_at = ?4
                         WHERE thread_id = ?1",
                        params![id, deadline, human.human_id, at],
                    )
                    .map_err(map_sqlite_error)?;
                }
                ApprovalAction::Revise => {
                    let note = req.note.filter(|note| !note.trim().is_empty());
                    if let Some(note) = &note
                        && note.len() > MAX_MESSAGE_BYTES
                    {
                        return Err(DomainError::validation(
                            "The plan revision note exceeds the message size limit.",
                        ));
                    }
                    match restart_plan(conn, state, now, effects) {
                        Ok(()) => {}
                        Err(error)
                            if matches!(
                                error.code,
                                ErrorCode::ErrValidation | ErrorCode::ErrReadonlyPlanUnsupported
                            ) =>
                        {
                            // A decision to revise survives an unavailable moderator.
                            conn.execute(
                                "UPDATE threads SET status = 'paused', paused_from_status = 'planning',
                                     pause_reason = 'moderator_unavailable', deadline_at = NULL,
                                     remaining_time_sec = ?2, updated_at = ?3 WHERE thread_id = ?1",
                                params![id, state.remaining_seconds, at],
                            ).map_err(map_sqlite_error)?;
                        }
                        Err(error) => return Err(error),
                    }
                    if effects.message.is_none()
                        && let Some(note) = note
                    {
                        effects.message = Some(append_plan_message(
                            conn,
                            &state.summary,
                            Some(human),
                            note,
                            now,
                        )?);
                    }
                }
                ApprovalAction::Cancel => {
                    conn.execute(
                        "UPDATE threads SET status = 'cancelled', deadline_at = NULL, updated_at = ?2
                         WHERE thread_id = ?1",
                        params![id, at],
                    ).map_err(map_sqlite_error)?;
                    effects.cancel_executions(conn, id, &at)?;
                }
            }
        }
        PlanTransition::Resume => {
            resume_mission(conn, state, now, effects)?;
        }
        PlanTransition::ReplaceModerator(req) => {
            let editing_execution = state.paused_execution()
                || (state.summary.status == ThreadStatus::Executing && !req.resume);
            if editing_execution {
                if !state.paused_execution() && !state.deadline_active(&at) {
                    return Err(plan_locked("The mission deadline has passed."));
                }
                state.require_approved_execution()?;
                validate_execution_moderator(conn, &req.moderator_id)?;
            } else {
                require_paused_plan(state)?;
                validate_moderator(conn, &req.moderator_id)?;
            }
            conn.execute("UPDATE thread_participants SET role = 'participant' WHERE thread_id = ?1 AND role = 'moderator'", [id])
                .map_err(map_sqlite_error)?;
            conn.execute(
                "INSERT INTO thread_participants (thread_id, worker_id, role, joined_at)
                 VALUES (?1, ?2, 'moderator', ?3)
                 ON CONFLICT(thread_id, worker_id) DO UPDATE SET role = excluded.role",
                params![id, req.moderator_id, at],
            )
            .map_err(map_sqlite_error)?;
            conn.execute(
                "UPDATE threads SET moderator_id = ?2, moderator_type = 'worker', updated_at = ?3
                 WHERE thread_id = ?1",
                params![id, req.moderator_id, at],
            )
            .map_err(map_sqlite_error)?;
            if req.resume {
                resume_mission(conn, state, now, effects)?;
            }
        }
    }
    Ok(())
}

fn resume_mission(
    conn: &Transaction<'_>,
    state: &MissionState,
    now: DateTime<Utc>,
    effects: &mut TransitionEffects,
) -> Result<(), DomainError> {
    if !state.paused_execution() {
        require_paused_plan(state)?;
        return restart_plan(conn, state, now, effects);
    }
    state.require_approved_execution()?;
    require_nonempty_plan(conn, &state.summary.thread_id)?;
    let moderator_id: String = conn
        .query_row(
            "SELECT moderator_id FROM threads WHERE thread_id = ?1",
            [&state.summary.thread_id],
            |row| row.get(0),
        )
        .map_err(map_sqlite_error)?;
    validate_execution_moderator(conn, &moderator_id)?;
    let deadline = state.restored_deadline(now)?;
    conn.execute(
        "UPDATE threads SET status = 'executing', deadline_at = ?2, remaining_time_sec = NULL,
                            paused_from_status = NULL, pause_reason = NULL, updated_at = ?3
         WHERE thread_id = ?1",
        params![state.summary.thread_id, deadline, format_utc_ts(now)],
    )
    .map_err(map_sqlite_error)?;
    Ok(())
}

fn validate_execution_moderator(conn: &Connection, worker_id: &str) -> Result<(), DomainError> {
    NexusDataDir::validate_single_segment(worker_id, "moderator_id")?;
    let connected: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM workers WHERE worker_id=?1
            AND status!='offline' AND connection_id IS NOT NULL)",
            [worker_id],
            |row| row.get(0),
        )
        .map_err(map_sqlite_error)?;
    if !connected {
        return Err(DomainError::validation(
            "Choose a connected worker as mission moderator.",
        ));
    }
    Ok(())
}

fn require_paused_plan(state: &MissionState) -> Result<(), DomainError> {
    if state.paused_planning() {
        Ok(())
    } else {
        Err(plan_locked("The mission is not paused in planning."))
    }
}

fn restart_plan(
    conn: &Transaction<'_>,
    state: &MissionState,
    now: DateTime<Utc>,
    effects: &mut TransitionEffects,
) -> Result<(), DomainError> {
    if state.exhausted() {
        return effects.exhaust(conn, state, now);
    }
    let id = &state.summary.thread_id;
    let deadline = state.restored_deadline(now)?;
    let at = format_utc_ts(now);
    effects.cancel_executions(conn, id, &at)?;
    conn.execute(
        "UPDATE threads SET status = 'planning', deadline_at = ?2, remaining_time_sec = NULL,
                            paused_from_status = NULL, pause_reason = NULL, updated_at = ?3
         WHERE thread_id = ?1",
        params![id, deadline, at],
    )
    .map_err(map_sqlite_error)?;
    effects.run = Some(
        reserve_planning(conn, id, now)?
            .ok_or_else(|| plan_locked("A new planning run could not be reserved."))?,
    );
    Ok(())
}

pub(crate) fn exhaust_plan_budget(
    conn: &Connection,
    thread: &ThreadSummary,
    now: DateTime<Utc>,
) -> Result<MessageDto, DomainError> {
    conn.execute(
        "UPDATE threads SET status = 'budget_exhausted', deadline_at = NULL, remaining_time_sec = NULL,
                            paused_from_status = NULL, pause_reason = NULL, updated_at = ?2
         WHERE thread_id = ?1",
        params![thread.thread_id, format_utc_ts(now)],
    )
    .map_err(map_sqlite_error)?;
    append_plan_message(
        conn, thread, None,
        "Mission planning ended because no regular turns remain for execution. The current checklist is available in the mission details.".to_owned(),
        now,
    )
}

pub(crate) fn append_plan_message(
    conn: &Connection,
    thread: &ThreadSummary,
    human: Option<&HumanIdentity>,
    body_md: String,
    now: DateTime<Utc>,
) -> Result<MessageDto, DomainError> {
    let message_id = new_uuid_v7();
    let (sender_type, kind, sender_id, sender_display_name) = match human {
        Some(human) => (
            SenderType::Human,
            "text",
            human.human_id.as_str(),
            human.display_name.as_str(),
        ),
        None => (SenderType::System, "system_event", "hub", "Hub"),
    };
    conn.execute(
        "INSERT INTO messages (message_id, room_id, thread_id, sender_type, sender_id, kind, body_md, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![message_id, thread.room_id, thread.thread_id,
                if human.is_some() { "human" } else { "system" }, sender_id, kind, body_md, format_utc_ts(now)],
    ).map_err(map_sqlite_error)?;
    Ok(MessageDto {
        is_interjection: false,
        message_id,
        room_id: thread.room_id.clone(),
        thread_id: Some(thread.thread_id.clone()),
        seq_id: conn.last_insert_rowid(),
        sender_type,
        sender_id: sender_id.to_owned(),
        sender_display_name: sender_display_name.to_owned(),
        body_md,
        attachments: Vec::new(),
        created_at: now,
    })
}

fn plan_locked(message: &'static str) -> DomainError {
    DomainError::new(ErrorCode::ErrPlanLocked, message)
}
