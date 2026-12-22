//! Thread orchestrator service (`Parallel Ask`, `Debate`, `Mission` — `TASK-013`, `TASK-016`, `TASK-017`).

use std::collections::BTreeSet;
use std::sync::Arc;

use nexus_protocol::{
    CreateThreadRequest, CreateThreadResponse, DomainError, ErrorCode, MessageDto, SenderType,
    ThreadDetailResponse, ThreadDto, ThreadKind, ThreadListResponse, ThreadParticipantDto,
    ThreadResponseStatus, ThreadStatus, ThreadSummary, new_uuid_v7,
};
use rusqlite::{Connection, OptionalExtension, params};

use crate::domain::blind_guard::is_blind_active;
use crate::domain::model::{ActorContext, DomainEvent, MAX_MESSAGE_BYTES};
use crate::infra::fs::NexusDataDir;
use crate::infra::orchestration::{
    query_mission_tasks, query_thread_summary, query_worker_run_dto_in_tx,
};
use crate::infra::store::{HubStore, format_utc_ts, map_sqlite_error};
use crate::ports::{Clock, EventPublisher};
use crate::service::dispatch::mission::{MissionCreation, reserve_planning};
use crate::service::room::{
    map_message_row, query_messages_page, query_room_by_id, verify_active_worker_connection_in_tx,
};

/// Service coordinating structured multi-agent thread workflows.
#[derive(Clone)]
pub struct OrchestratorService {
    store: Arc<HubStore>,
    clock: Arc<dyn Clock>,
    events: Arc<dyn EventPublisher>,
    pub(crate) debate_wake: Arc<tokio::sync::Notify>,
    timers_paused: Arc<std::sync::atomic::AtomicBool>,
}

impl OrchestratorService {
    /// Creates a new `OrchestratorService`.
    #[must_use]
    pub fn new(
        store: Arc<HubStore>,
        clock: Arc<dyn Clock>,
        events: Arc<dyn EventPublisher>,
    ) -> Self {
        Self {
            store,
            clock,
            events,
            debate_wake: Arc::new(tokio::sync::Notify::new()),
            timers_paused: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    /// Test hook: stops or resumes the background thread timers so a test can observe the
    /// guards that reject late work independently of the timer cadence.
    #[doc(hidden)]
    pub fn pause_timers_for_test(&self, paused: bool) {
        self.timers_paused
            .store(paused, std::sync::atomic::Ordering::SeqCst);
        // An idle timer sleeps until woken; make it observe the new state now.
        self.debate_wake.notify_one();
    }

    pub(crate) fn timers_paused(&self) -> bool {
        self.timers_paused.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Returns a reference to the backing `HubStore`.
    #[must_use]
    pub fn store(&self) -> &Arc<HubStore> {
        &self.store
    }

    /// Returns a reference to the injected `Clock`.
    #[must_use]
    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    /// Returns a reference to the injected `EventPublisher`.
    #[must_use]
    pub fn events(&self) -> &Arc<dyn EventPublisher> {
        &self.events
    }

    /// Atomically stores the question, thread, participants and individual run reservations.
    pub async fn create_thread(
        &self,
        actor: &ActorContext,
        room_id: &str,
        req: CreateThreadRequest,
    ) -> Result<CreateThreadResponse, DomainError> {
        let human = actor.human_identity()?;
        NexusDataDir::validate_single_segment(room_id, "room_id")?;
        if req.kind == ThreadKind::Chat {
            return Err(thread_kind_not_available());
        }
        let debate = req.kind == ThreadKind::Debate;
        let mission = (req.kind == ThreadKind::Mission)
            .then(|| MissionCreation::from_request(&req))
            .transpose()?;
        let wake_timer = debate || mission.is_some();
        if req.prompt_md.trim().is_empty() || req.prompt_md.len() > MAX_MESSAGE_BYTES {
            return Err(DomainError::validation(format!(
                "A non-empty prompt of at most {MAX_MESSAGE_BYTES} bytes is required."
            )));
        }
        let selected = req
            .participant_worker_ids
            .map(|workers| workers.into_iter().collect::<BTreeSet<_>>());
        if let Some(workers) = &selected {
            for worker_id in workers {
                NexusDataDir::validate_single_segment(worker_id, "worker_id")?;
            }
        }
        let room_id = room_id.to_owned();
        let clock = Arc::clone(&self.clock);
        let events = Arc::clone(&self.events);
        let actor = actor.clone();

        let wake = Arc::clone(&self.debate_wake);
        let (response, _) = self
            .store
            .write_with_post_commit(
                move |tx| {
                    let room = query_room_by_id(tx, &room_id)?
                        .ok_or_else(|| DomainError::not_found("Room was not found."))?;
                    let global_stop: bool = tx
                        .query_row(
                            "SELECT global_kill_switch FROM hub_state WHERE id = 1",
                            [],
                            |row| row.get(0),
                        )
                        .map_err(map_sqlite_error)?;
                    if global_stop || room.kill_switch {
                        return Err(DomainError::new(
                            ErrorCode::ErrKillSwitchActive,
                            "The Kill Switch is active.",
                        ));
                    }

                    let mission_moderator = mission
                        .as_ref()
                        .map(|options| options.moderator(tx, selected.as_ref()))
                        .transpose()?;
                    let mut selected = selected;
                    if let (Some(ids), Some(moderator)) = (&mut selected, &mission_moderator) {
                        ids.insert(moderator.clone());
                    }

                    let mut stmt = tx
                        .prepare(
                            "SELECT worker_id, active_generation, adapter_kind, model_id,
                                    status != 'offline' AND connection_id IS NOT NULL
                             FROM workers ORDER BY worker_id",
                        )
                        .map_err(map_sqlite_error)?;
                    let rows = stmt
                        .query_map([], |r| {
                            Ok((
                                r.get::<_, String>(0)?,
                                r.get::<_, i64>(1)?,
                                r.get::<_, String>(2)?,
                                r.get::<_, String>(3)?,
                                r.get::<_, bool>(4)?,
                            ))
                        })
                        .map_err(map_sqlite_error)?;
                    let mut participants = Vec::new();
                    for row in rows {
                        let worker = row.map_err(map_sqlite_error)?;
                        if selected.as_ref().map_or(worker.4, |ids| ids.contains(&worker.0)) {
                            participants.push(worker);
                        }
                    }
                    if selected.as_ref().is_some_and(|ids| ids.len() != participants.len()) {
                        return Err(DomainError::not_found("A selected worker was not found."));
                    }
                    if mission.is_none() && participants.len() < 2 {
                        return Err(DomainError::validation("Select at least two distinct workers."));
                    }

                    let now = clock.now_utc();
                    let timestamp = format_utc_ts(now);
                    let thread_id = new_uuid_v7();
                    let message_id = new_uuid_v7();
                    let (kind, root_kind, status) = match req.kind {
                        ThreadKind::Mission => ("mission", "mission_root", "planning"),
                        ThreadKind::Debate => ("debate", "debate_root", "executing"),
                        ThreadKind::ParallelAsk => (
                            "parallel_ask",
                            "parallel_ask_root",
                            if participants.iter().any(|worker| worker.4) { "open" } else { "completed" },
                        ),
                        ThreadKind::Chat => return Err(thread_kind_not_available()),
                    };
                    let blind_mode = req.kind == ThreadKind::ParallelAsk && req.blind_mode.unwrap_or(true);
                    let max_turns = mission.as_ref().map(|options| options.max_turns);
                    let prompt_preview: String = req.prompt_md.chars().take(240).collect();
                    tx.execute(
                        "INSERT INTO threads (
                             thread_id, room_id, kind, status, blind_mode, created_by, created_at, updated_at, max_turns
                         ) VALUES (?1, ?2, ?7, ?3, ?4, ?5, ?6, ?6, ?8)",
                        params![thread_id, room_id, status, blind_mode, human.human_id, timestamp, kind, max_turns],
                    ).map_err(map_sqlite_error)?;
                    tx.execute(
                        "INSERT INTO messages (
                             message_id, room_id, sender_type, sender_id, kind, body_md, created_at
                         ) VALUES (?1, ?2, 'human', ?3, ?6, ?4, ?5)",
                        params![message_id, room_id, human.human_id, req.prompt_md, timestamp, root_kind],
                    ).map_err(map_sqlite_error)?;
                    let seq_id = tx.last_insert_rowid();
                    tx.execute(
                        "UPDATE threads SET root_message_id = ?1 WHERE thread_id = ?2",
                        params![message_id, thread_id],
                    ).map_err(map_sqlite_error)?;

                    let worker_chair = match (mission.as_ref(), mission_moderator) {
                        (Some(options), Some(moderator)) => {
                            options.configure(tx, &thread_id, &moderator, now)?;
                            Some(moderator)
                        }
                        _ if debate => super::dispatch::debate::configure(
                            tx, &thread_id, &human.human_id, req.debate, now,
                        )?,
                        _ => None,
                    };
                    let mut runs = Vec::with_capacity(participants.len());
                    for (worker_id, generation, adapter_kind, model_id, active) in participants {
                        let response_status = if active || mission.is_some() { "pending" } else { "failed" };
                        let role = if worker_chair.as_ref() == Some(&worker_id) { "moderator" } else { "participant" };
                        tx.execute(
                            "INSERT INTO thread_participants (
                                 thread_id, worker_id, role, response_status, joined_at
                             ) VALUES (?1, ?2, ?3, ?4, ?5)",
                            params![thread_id, worker_id, role, response_status, timestamp],
                        ).map_err(map_sqlite_error)?;
                        if mission.is_some() {
                            continue;
                        }
                        let run_id = new_uuid_v7();
                        let run_status = if active { "queued" } else { "failed" };
                        let finished_at = (!active).then_some(timestamp.as_str());
                        let error = (!active).then_some("Worker was offline when the question was sent.");
                        tx.execute(
                            "INSERT INTO worker_runs (
                                 run_id, worker_id, generation, adapter_kind, model_id, room_id,
                                 thread_id, trigger_message_id, trigger_kind, origin_actor_type,
                                 status, prompt_preview, created_at, finished_at, error_message
                             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?14, ?15,
                                       ?9, ?10, ?11, ?12, ?13)",
                            params![run_id, worker_id, generation, adapter_kind, model_id, room_id,
                                    thread_id, message_id, run_status, prompt_preview, timestamp,
                                    finished_at, error, kind, if debate { "orchestrator" } else { "human" }],
                        ).map_err(map_sqlite_error)?;
                        if let Some(run) = query_worker_run_dto_in_tx(tx, &run_id)? {
                            runs.push(run);
                        }
                    }
                    if mission.is_some() {
                        let run = reserve_planning(tx, &thread_id, now)?.ok_or_else(|| {
                            DomainError::new(ErrorCode::ErrInternal, "Could not reserve mission planning.")
                        })?;
                        runs.push(run);
                    }

                    let summary = find_thread(tx, &thread_id)?;
                    let thread = read_thread_metadata(tx, &actor, summary)?;
                    let root_message = MessageDto {
is_interjection: false,
                        message_id,
                        room_id,
                        thread_id: None,
                        seq_id,
                        sender_type: SenderType::Human,
                        sender_id: human.human_id,
                        sender_display_name: human.display_name,
                        body_md: req.prompt_md,
                        attachments: Vec::new(),
                        created_at: now,
                    };
                    Ok((CreateThreadResponse { thread, root_message }, runs))
                },
                move |(response, runs)| {
                    if wake_timer { wake.notify_one(); }
                    events.publish(DomainEvent::ThreadCreated(response.thread.summary.clone()));
                    events.publish(DomainEvent::MessagePosted(response.root_message.clone()));
                    for run in runs {
                        events.publish(DomainEvent::WorkerRunUpdated(Box::new(run.clone())));
                    }
                },
            )
            .await?;
        Ok(response)
    }

    /// Lists room threads and progress visible to the authenticated actor.
    pub async fn list_threads(
        &self,
        actor: &ActorContext,
        room_id: &str,
        status: Option<ThreadStatus>,
    ) -> Result<ThreadListResponse, DomainError> {
        NexusDataDir::validate_single_segment(room_id, "room_id")?;
        let actor = actor.clone();
        let room_id = room_id.to_owned();
        self.store
            .read(move |conn| {
                verify_thread_viewer(conn, &actor)?;
                if query_room_by_id(conn, &room_id)?.is_none() {
                    return Err(DomainError::not_found("Room was not found."));
                }
                let mut stmt = conn
                    .prepare(
                        "SELECT thread_id FROM threads WHERE room_id = ?1 AND kind IN ('parallel_ask','debate','mission')
                 ORDER BY updated_at DESC, thread_id DESC",
                    )
                    .map_err(map_sqlite_error)?;
                let ids = stmt
                    .query_map(params![room_id], |row| row.get::<_, String>(0))
                    .map_err(map_sqlite_error)?;
                let mut threads = Vec::new();
                for id in ids {
                    let summary = find_thread(conn, &id.map_err(map_sqlite_error)?)?;
                    if status.is_none_or(|status| status == summary.status) {
                        threads.push(read_thread_metadata(conn, &actor, summary)?);
                    }
                }
                Ok(ThreadListResponse { threads })
            })
            .await
    }

    /// Reads the question, replies and mission checklist from a consistent, actor-filtered snapshot.
    pub async fn read_thread(
        &self,
        actor: &ActorContext,
        thread_id: &str,
    ) -> Result<ThreadDetailResponse, DomainError> {
        NexusDataDir::validate_single_segment(thread_id, "thread_id")?;
        let actor = actor.clone();
        let thread_id = thread_id.to_owned();
        self.store
            .read(move |conn| {
                let viewer = verify_thread_viewer(conn, &actor)?;
                let summary = find_thread(conn, &thread_id)?;
                if summary.kind == ThreadKind::Chat {
                    return Err(thread_kind_not_available());
                }
                let tasks = if summary.kind == ThreadKind::Mission {
                    query_mission_tasks(conn, &thread_id)?
                } else {
                    Vec::new()
                };
                let thread = read_thread_metadata(conn, &actor, summary)?;
                let room_id = &thread.summary.room_id;
                let root_message = conn.query_row(
                "SELECT m.message_id, m.room_id, m.thread_id, m.seq_id, m.sender_type, m.sender_id,
                        COALESCE(h.display_name, m.sender_id), m.body_md, m.created_at
                 FROM messages m LEFT JOIN humans h ON h.human_id = m.sender_id
                 WHERE m.room_id = ?1 AND m.message_id = ?2 AND m.thread_id IS NULL
                   AND m.sender_type = 'human'",
                params![room_id, thread.root_message_id],
                map_message_row,
            ).optional().map_err(map_sqlite_error)?;
                let blind = is_blind_active(
                    actor.scope(),
                    thread.summary.kind,
                    thread.summary.status,
                    thread.blind_mode,
                );
                let (messages, _) = query_messages_page(
                    conn,
                    room_id,
                    Some(&thread_id),
                    false,
                    None,
                    None,
                    i64::MAX,
                    blind,
                    viewer,
                )?;
                let mut debate_rounds = Vec::new();
                if let Some(progress) = &thread.summary.debate {
                    // Count offline reservations before filtering missing replies, excluding the chair slot.
                    debate_rounds.resize_with(progress.current_round.unwrap_or_default().min(20) as usize, Vec::new);
                    let mut stmt = conn.prepare(
                        "SELECT n, result_message_id FROM (
                            SELECT row_number() OVER (PARTITION BY r.worker_id ORDER BY r.rowid) AS n,
                                   r.result_message_id, m.kind AS message_kind
                            FROM worker_runs r JOIN thread_participants p USING(thread_id,worker_id)
                            LEFT JOIN messages m ON m.message_id=r.result_message_id
                            WHERE r.thread_id=?1 AND r.trigger_kind='debate'
                         ) WHERE result_message_id IS NOT NULL AND message_kind!='conclusion'").map_err(map_sqlite_error)?;
                    for row in stmt.query_map([&thread_id], |r| Ok((r.get::<_,usize>(0)?,r.get::<_,String>(1)?))).map_err(map_sqlite_error)? {
                        let (round, reply) = row.map_err(map_sqlite_error)?;
                        if let Some(ids) = debate_rounds.get_mut(round-1) {ids.push(reply);}
                    }
                }
                Ok(ThreadDetailResponse {
                    debate_rounds,
                    thread,
                    tasks,
                    root_message,
                    messages,
                })
            })
            .await
    }
}

fn thread_kind_not_available() -> DomainError {
    DomainError::feature_not_enabled("This thread kind is not available.")
}

fn find_thread(conn: &Connection, thread_id: &str) -> Result<ThreadSummary, DomainError> {
    query_thread_summary(conn, thread_id)?
        .ok_or_else(|| DomainError::not_found("Thread was not found."))
}

fn verify_thread_viewer<'a>(
    conn: &Connection,
    actor: &'a ActorContext,
) -> Result<Option<&'a str>, DomainError> {
    if let ActorContext::Worker {
        worker_id,
        connection_id,
        conn_epoch,
    } = actor
    {
        verify_active_worker_connection_in_tx(conn, worker_id, connection_id, *conn_epoch)?;
        Ok(Some(worker_id))
    } else {
        Ok(None)
    }
}

pub(super) fn read_thread_metadata(
    conn: &Connection,
    actor: &ActorContext,
    summary: ThreadSummary,
) -> Result<ThreadDto, DomainError> {
    let (root_message_id, blind_mode): (Option<String>, bool) = conn
        .query_row(
            "SELECT root_message_id, blind_mode FROM threads WHERE thread_id = ?1",
            params![summary.thread_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(map_sqlite_error)?;
    let hidden_peer = match actor {
        ActorContext::Worker { worker_id, .. }
            if is_blind_active(actor.scope(), summary.kind, summary.status, blind_mode) =>
        {
            Some(worker_id.as_str())
        }
        _ => None,
    };
    let mut stmt = conn
        .prepare(
            "SELECT p.worker_id, w.display_name, p.response_status,
                (SELECT r.error_message FROM worker_runs r
                 WHERE r.thread_id = p.thread_id AND r.worker_id = p.worker_id
                   AND r.trigger_kind IN ('parallel_ask','debate','mission')
                 ORDER BY r.created_at DESC, r.run_id DESC LIMIT 1)
         FROM thread_participants p JOIN workers w ON w.worker_id = p.worker_id
         WHERE p.thread_id = ?1 ORDER BY p.worker_id",
        )
        .map_err(map_sqlite_error)?;
    let rows = stmt
        .query_map(params![summary.thread_id], |row| {
            let worker_id: String = row.get(0)?;
            let status: String = row.get(2)?;
            let owns_answer = hidden_peer.is_none_or(|viewer| viewer == worker_id);
            let response_status = match (owns_answer, status.as_str()) {
                (true, "responded") => ThreadResponseStatus::Responded,
                (true, "failed") => ThreadResponseStatus::Failed,
                (true, "cancelled") => ThreadResponseStatus::Cancelled,
                _ => ThreadResponseStatus::Pending,
            };
            Ok(ThreadParticipantDto {
                worker_id,
                display_name: row.get(1)?,
                response_status,
                error_message: if owns_answer { row.get(3)? } else { None },
            })
        })
        .map_err(map_sqlite_error)?;
    let participants = rows.collect::<Result<_, _>>().map_err(map_sqlite_error)?;
    Ok(ThreadDto {
        summary,
        root_message_id,
        blind_mode,
        participants,
    })
}
