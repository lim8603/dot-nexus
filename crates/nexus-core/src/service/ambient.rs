//! Room ambient listeners: settings, debounce timers, and atomic run reservation (`FR-020`,
//! `ADR-006` §4).
//!
//! The coordinator only decides *when* to reserve. [`AmbientService::reserve_due`] re-checks every
//! condition inside one write transaction, and the reserved `queued` runs then leave through the
//! same `DispatchFence` -> `WorkerOutboundGate` path as direct mentions.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Weak};
use std::time::Duration;

use chrono::{DateTime, Utc};
use nexus_protocol::{
    AmbientWorkerDto, AmbientWorkersResponse, DomainError, KillSwitchStateDto, MessageDto,
    RoomSummary, SenderType, SetAmbientWorkerRequest, WorkerRunDto, new_uuid_v7,
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use tokio::sync::broadcast::error::RecvError;
use tokio::time::Instant;

use crate::AppState;
use crate::domain::mention::validate_slug;
use crate::domain::model::{
    ActorContext, DomainEvent, MAX_AMBIENT_WORKERS_PER_ROOM, MAX_AUTO_FANOUT,
};
use crate::infra::fs::NexusDataDir;
use crate::infra::orchestration::query_worker_run_dto_in_tx;
use crate::infra::store::{HubStore, format_utc_ts};
use crate::ports::{Clock, EventPublisher};
use crate::service::dispatch::query_kill_switch_state;
use crate::service::room::{
    block_queued_autonomous_runs_in_room_tx, insert_room_system_event_in_tx, parse_utc_ts_sql,
    query_room_by_id,
};

/// Final text with which an ambient run declines to interject.
pub const NO_REPLY_MARKER: &str = "[[NO_REPLY]]";

/// Policy sent to the worker when the Admin left the room policy empty.
pub(crate) const DEFAULT_INTERJECTION_POLICY: &str = "You are listening to this room and nobody addressed you. Interject only to correct a mistake, answer a question left open, or add information the participants need.";

const DEFAULT_DEBOUNCE_MS: u32 = 1500;
const DEBOUNCE_RANGE_MS: std::ops::RangeInclusive<u32> = 500..=10_000;
const DEFAULT_COOLDOWN_SEC: u32 = 15;
const COOLDOWN_RANGE_SEC: std::ops::RangeInclusive<u32> = 5..=300;
const MAX_POLICY_BYTES: usize = 8 * 1024;
const PROMPT_PREVIEW_CHARS: usize = 240;
const RETRY_DELAY: Duration = Duration::from_millis(50);

/// Result of [`AmbientService::reserve_due`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AmbientReservation {
    /// Workers that received a `queued` run, in `worker_id` order. Empty when nobody was eligible.
    Reserved(Vec<String>),
    /// A Kill Switch or Resume committed after the caller last read the Kill Switch state.
    /// Nothing was written.
    StaleKillSwitch,
}

/// Ambient listener settings and run reservation.
#[derive(Clone)]
pub struct AmbientService {
    store: Arc<HubStore>,
    clock: Arc<dyn Clock>,
    events: Arc<dyn EventPublisher>,
}

impl AmbientService {
    /// Creates a new `AmbientService`.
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
        }
    }

    /// Lists the ambient listeners of a room, including disabled ones (`Admin` only).
    pub async fn list_workers(
        &self,
        actor: &ActorContext,
        room_id: &str,
    ) -> Result<AmbientWorkersResponse, DomainError> {
        actor.require_admin()?;
        NexusDataDir::validate_single_segment(room_id, "room_id")?;
        let room_id = room_id.to_owned();
        self.store
            .read(move |conn| {
                require_room(conn, &room_id)?;
                query_bindings(conn, &room_id)
            })
            .await
    }

    /// Adds a listener or changes an existing one (`Admin` only). Omitted fields keep their stored
    /// value, or take the default for a new listener.
    pub async fn set_worker(
        &self,
        actor: &ActorContext,
        room_id: &str,
        req: SetAmbientWorkerRequest,
    ) -> Result<AmbientWorkersResponse, DomainError> {
        actor.require_admin()?;
        let admin_id = actor.human_identity()?.human_id;
        NexusDataDir::validate_single_segment(room_id, "room_id")?;
        validate_slug(&req.worker_id, "worker_id")?;
        if let Some(ms) = req.debounce_ms
            && !DEBOUNCE_RANGE_MS.contains(&ms)
        {
            return Err(DomainError::validation(
                "debounce_ms must be between 500 and 10000.",
            ));
        }
        if let Some(sec) = req.cooldown_sec
            && !COOLDOWN_RANGE_SEC.contains(&sec)
        {
            return Err(DomainError::validation(
                "cooldown_sec must be between 5 and 300.",
            ));
        }
        if let Some(policy) = &req.interjection_policy_md
            && policy.len() > MAX_POLICY_BYTES
        {
            return Err(DomainError::validation(format!(
                "interjection_policy_md must be at most {MAX_POLICY_BYTES} bytes."
            )));
        }

        let room_id = room_id.to_owned();
        let clock = Arc::clone(&self.clock);
        self.write_settings(move |tx| {
            require_room(tx, &room_id)?;
            let mode: Option<String> = tx
                .query_row(
                    "SELECT mode FROM workers WHERE worker_id = ?1",
                    params![req.worker_id],
                    |r| r.get(0),
                )
                .optional()
                .map_err(map_sqlite_err)?;
            match mode.as_deref() {
                None => {
                    return Err(DomainError::not_found(format!(
                        "Worker '@{}' was not found.",
                        req.worker_id
                    )));
                }
                Some("daemon") => {}
                Some(_) => {
                    return Err(DomainError::validation(format!(
                        "Worker '@{}' connects through MCP only and cannot be dispatched as an ambient listener.",
                        req.worker_id
                    )));
                }
            }

            let current = query_bindings(tx, &room_id)?;
            let stored = current
                .workers
                .iter()
                .find(|binding| binding.worker_id == req.worker_id);
            let enabled = req
                .enabled
                .unwrap_or_else(|| stored.is_none_or(|b| b.enabled));
            let others_enabled = current
                .workers
                .iter()
                .filter(|b| b.enabled && b.worker_id != req.worker_id)
                .count();
            if enabled && others_enabled >= MAX_AMBIENT_WORKERS_PER_ROOM as usize {
                return Err(DomainError::validation(format!(
                    "A room can have at most {MAX_AMBIENT_WORKERS_PER_ROOM} enabled ambient listeners."
                )));
            }
            tx.execute(
                "INSERT INTO room_ambient_workers (
                    room_id, worker_id, enabled, listen_worker_messages, debounce_ms,
                    cooldown_sec, interjection_policy_md, updated_by_human_id, updated_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                 ON CONFLICT (room_id, worker_id) DO UPDATE SET
                    enabled = excluded.enabled,
                    listen_worker_messages = excluded.listen_worker_messages,
                    debounce_ms = excluded.debounce_ms,
                    cooldown_sec = excluded.cooldown_sec,
                    interjection_policy_md = excluded.interjection_policy_md,
                    updated_by_human_id = excluded.updated_by_human_id,
                    updated_at = excluded.updated_at",
                params![
                    room_id,
                    req.worker_id,
                    enabled,
                    req.listen_worker_messages
                        .unwrap_or_else(|| stored.is_some_and(|b| b.listen_worker_messages)),
                    req.debounce_ms
                        .unwrap_or_else(|| stored.map_or(DEFAULT_DEBOUNCE_MS, |b| b.debounce_ms)),
                    req.cooldown_sec
                        .unwrap_or_else(|| stored.map_or(DEFAULT_COOLDOWN_SEC, |b| b.cooldown_sec)),
                    req.interjection_policy_md.as_deref().unwrap_or_else(
                        || stored.map_or("", |b| b.interjection_policy_md.as_str())
                    ),
                    admin_id,
                    format_utc_ts(clock.now_utc()),
                ],
            )
            .map_err(map_sqlite_err)?;
            query_bindings(tx, &room_id)
        })
        .await
    }

    /// Removes a listener from a room (`Admin` only).
    pub async fn remove_worker(
        &self,
        actor: &ActorContext,
        room_id: &str,
        worker_id: &str,
    ) -> Result<AmbientWorkersResponse, DomainError> {
        actor.require_admin()?;
        NexusDataDir::validate_single_segment(room_id, "room_id")?;
        validate_slug(worker_id, "worker_id")?;
        let room_id = room_id.to_owned();
        let worker_id = worker_id.to_owned();
        self.write_settings(move |tx| {
            require_room(tx, &room_id)?;
            let removed = tx
                .execute(
                    "DELETE FROM room_ambient_workers WHERE room_id = ?1 AND worker_id = ?2",
                    params![room_id, worker_id],
                )
                .map_err(map_sqlite_err)?;
            if removed == 0 {
                return Err(DomainError::not_found(format!(
                    "Worker '@{worker_id}' is not an ambient listener of room '{room_id}'."
                )));
            }
            query_bindings(tx, &room_id)
        })
        .await
    }

    async fn write_settings<F>(&self, op: F) -> Result<AmbientWorkersResponse, DomainError>
    where
        F: FnOnce(&Transaction<'_>) -> Result<AmbientWorkersResponse, DomainError> + Send + 'static,
    {
        let events = Arc::clone(&self.events);
        self.store
            .write_with_post_commit(op, move |settings| {
                events.publish(DomainEvent::AmbientUpdated {
                    room_id: settings.room_id.clone(),
                    ambient_worker_ids: settings
                        .workers
                        .iter()
                        .filter(|binding| binding.enabled)
                        .map(|binding| binding.worker_id.clone())
                        .collect(),
                });
            })
            .await
    }

    /// Reserves `queued` runs for the listeners whose debounce expired on `trigger_message_id`.
    ///
    /// Settings, Kill Switch, idleness, and cooldown are re-checked in the write transaction that
    /// inserts the runs. A trigger sent by a worker also spends the message's shared fan-out and
    /// the room turn budget, by the number of runs actually inserted. Listeners that are not
    /// eligible lose this trigger: they see the message as context of the next one.
    pub async fn reserve_due(
        &self,
        trigger_message_id: &str,
        due_worker_ids: BTreeSet<String>,
        known_kill_revision: u64,
    ) -> Result<AmbientReservation, DomainError> {
        let trigger_id = trigger_message_id.to_owned();
        let clock = Arc::clone(&self.clock);
        let events = Arc::clone(&self.events);
        let commit = self
            .store
            .write_with_post_commit(
                move |tx| {
                    let kill = query_kill_switch_state(tx)?;
                    if kill.revision != known_kill_revision {
                        return Ok(ReservationCommit::stale());
                    }
                    reserve_in_tx(tx, &trigger_id, &due_worker_ids, &kill, clock.now_utc())
                },
                move |commit| {
                    if let Some(room) = &commit.updated_room {
                        events.publish(DomainEvent::RoomUpdated(room.clone()));
                    }
                    for run in &commit.run_updates {
                        events.publish(DomainEvent::WorkerRunUpdated(Box::new(run.clone())));
                    }
                    if let Some(notice) = &commit.budget_notice {
                        events.publish(DomainEvent::MessagePosted(notice.clone()));
                    }
                },
            )
            .await?;
        Ok(commit.outcome)
    }

    /// Debounce window of each enabled listener, or `None` when the message only opens a thread:
    /// that question belongs to the thread's participants.
    async fn debounce_windows(
        &self,
        room_id: &str,
        message_id: &str,
    ) -> Result<Option<Vec<(String, Duration)>>, DomainError> {
        let room_id = room_id.to_owned();
        let message_id = message_id.to_owned();
        self.store
            .read(move |conn| {
                let is_chat: bool = conn
                    .prepare_cached(
                        "SELECT EXISTS(SELECT 1 FROM messages WHERE message_id = ?1 AND kind = 'text')",
                    )
                    .map_err(map_sqlite_err)?
                    .query_row(params![message_id], |r| r.get(0))
                    .map_err(map_sqlite_err)?;
                if !is_chat {
                    return Ok(None);
                }
                let mut stmt = conn
                    .prepare_cached(
                        "SELECT worker_id, debounce_ms FROM room_ambient_workers
                         WHERE room_id = ?1 AND enabled = 1",
                    )
                    .map_err(map_sqlite_err)?;
                stmt.query_map(params![room_id], |r| {
                    Ok((
                        r.get(0)?,
                        Duration::from_millis(u64::from(r.get::<_, u32>(1)?)),
                    ))
                })
                .map_err(map_sqlite_err)?
                .collect::<Result<_, _>>()
                .map(Some)
                .map_err(map_sqlite_err)
            })
            .await
    }

    /// Reads the state the coordinator cannot rebuild from events: the Kill Switch, the newest
    /// message, and the newest eligible trigger per listening room after `after_seq`.
    async fn read_resync(&self, after_seq: i64) -> Result<Resync, DomainError> {
        self.store
            .read(move |conn| {
                let kill = query_kill_switch_state(conn)?;
                let max_seq = conn
                    .query_row("SELECT COALESCE(MAX(seq_id), 0) FROM messages", [], |r| {
                        r.get(0)
                    })
                    .map_err(map_sqlite_err)?;
                // SQLite takes the bare columns from the row that holds MAX().
                let mut stmt = conn
                    .prepare(
                        "SELECT room_id, message_id, MAX(seq_id) FROM messages
                         WHERE seq_id > ?1 AND thread_id IS NULL AND sender_type != 'system'
                           AND kind = 'text'
                           AND room_id IN (
                               SELECT room_id FROM room_ambient_workers WHERE enabled = 1
                           )
                         GROUP BY room_id",
                    )
                    .map_err(map_sqlite_err)?;
                let triggers = stmt
                    .query_map(params![after_seq], |r| Ok((r.get(0)?, r.get(1)?)))
                    .map_err(map_sqlite_err)?
                    .collect::<Result<_, _>>()
                    .map_err(map_sqlite_err)?;
                Ok(Resync {
                    kill,
                    max_seq,
                    triggers,
                })
            })
            .await
    }
}

struct ReservationCommit {
    outcome: AmbientReservation,
    run_updates: Vec<WorkerRunDto>,
    updated_room: Option<RoomSummary>,
    budget_notice: Option<MessageDto>,
}

impl ReservationCommit {
    fn unchanged(outcome: AmbientReservation) -> Self {
        Self {
            outcome,
            run_updates: Vec::new(),
            updated_room: None,
            budget_notice: None,
        }
    }

    fn stale() -> Self {
        Self::unchanged(AmbientReservation::StaleKillSwitch)
    }

    fn none() -> Self {
        Self::unchanged(AmbientReservation::Reserved(Vec::new()))
    }
}

struct Trigger {
    room_id: String,
    from_worker: bool,
    sender_id: String,
    mentions: Vec<String>,
    body_md: String,
    fanout_used: u32,
    turn_budget: u32,
    auto_turn_count: u32,
}

struct Candidate {
    worker_id: String,
    generation: i64,
    connection_id: String,
    adapter_kind: String,
    model_id: String,
}

fn reserve_in_tx(
    tx: &Transaction<'_>,
    trigger_id: &str,
    due: &BTreeSet<String>,
    kill: &KillSwitchStateDto,
    now: DateTime<Utc>,
) -> Result<ReservationCommit, DomainError> {
    let Some(trigger) = query_latest_trigger(tx, trigger_id)? else {
        return Ok(ReservationCommit::none());
    };
    if kill.global || kill.rooms.contains(&trigger.room_id) {
        return Ok(ReservationCommit::none());
    }

    let mut selected = query_candidates(tx, trigger_id, &trigger, now)?;
    selected.retain(|candidate| due.contains(&candidate.worker_id));
    if trigger.from_worker {
        let allowed = MAX_AUTO_FANOUT
            .saturating_sub(trigger.fanout_used)
            .min(trigger.turn_budget.saturating_sub(trigger.auto_turn_count));
        selected.truncate(allowed as usize);
    }
    if selected.is_empty() {
        return Ok(ReservationCommit::none());
    }

    let now_str = format_utc_ts(now);
    let origin = if trigger.from_worker {
        "worker"
    } else {
        "human"
    };
    let preview: String = trigger.body_md.chars().take(PROMPT_PREVIEW_CHARS).collect();
    let mut run_ids = Vec::with_capacity(selected.len());
    let mut run_updates = Vec::with_capacity(selected.len());
    for candidate in &selected {
        let run_id = new_uuid_v7();
        tx.execute(
            "INSERT INTO worker_runs (
                run_id, worker_id, generation, connection_id, adapter_kind, model_id, room_id,
                trigger_message_id, trigger_kind, origin_actor_type, status, prompt_preview,
                created_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'ambient', ?9, 'queued', ?10, ?11)",
            params![
                run_id,
                candidate.worker_id,
                candidate.generation,
                candidate.connection_id,
                candidate.adapter_kind,
                candidate.model_id,
                trigger.room_id,
                trigger_id,
                origin,
                preview,
                now_str,
            ],
        )
        .map_err(map_sqlite_err)?;
        run_updates.extend(query_worker_run_dto_in_tx(tx, &run_id)?);
        run_ids.push(run_id);
    }

    let mut updated_room = None;
    let mut budget_notice = None;
    if trigger.from_worker {
        let spent = u32::try_from(selected.len()).unwrap_or(MAX_AUTO_FANOUT);
        let auto_turn_count = trigger.auto_turn_count + spent;
        tx.execute(
            "UPDATE messages SET auto_fanout_used = auto_fanout_used + ?1 WHERE message_id = ?2",
            params![spent, trigger_id],
        )
        .map_err(map_sqlite_err)?;
        tx.execute(
            "UPDATE rooms SET auto_turn_count = ?1, updated_at = ?2 WHERE room_id = ?3",
            params![auto_turn_count, now_str, trigger.room_id],
        )
        .map_err(map_sqlite_err)?;
        if auto_turn_count >= trigger.turn_budget {
            let blocked =
                block_queued_autonomous_runs_in_room_tx(tx, &trigger.room_id, &run_ids, &now_str)?;
            let mut body = format!(
                "Turn budget reached ({auto_turn_count}/{}) — Human confirmation required.",
                trigger.turn_budget
            );
            if !blocked.is_empty() {
                body.push_str(&format!(
                    " Blocked {} queued autonomous run(s).",
                    blocked.len()
                ));
            }
            run_updates.extend(blocked);
            budget_notice = Some(insert_room_system_event_in_tx(
                tx,
                &trigger.room_id,
                &body,
                now,
                &now_str,
            )?);
        }
        updated_room = query_room_by_id(tx, &trigger.room_id)?;
    }

    Ok(ReservationCommit {
        outcome: AmbientReservation::Reserved(selected.into_iter().map(|c| c.worker_id).collect()),
        run_updates,
        updated_room,
        budget_notice,
    })
}

/// Loads the trigger, or `None` when it is gone or a newer Human or Worker message replaced it.
/// The newest message decides whether a batch counts as Human or Worker input, so a replaced
/// trigger must not reserve anything.
fn query_latest_trigger(
    tx: &Transaction<'_>,
    trigger_id: &str,
) -> Result<Option<Trigger>, DomainError> {
    let row: Option<(Trigger, String)> = tx
        .query_row(
            "SELECT m.room_id, m.sender_type, m.sender_id, m.mentions_json, m.body_md,
                    m.auto_fanout_used, r.turn_budget, r.auto_turn_count
             FROM messages m JOIN rooms r ON r.room_id = m.room_id
             WHERE m.message_id = ?1 AND m.thread_id IS NULL AND m.sender_type != 'system'
               AND m.kind = 'text'
               AND NOT EXISTS (
                   SELECT 1 FROM messages newer
                   WHERE newer.room_id = m.room_id AND newer.seq_id > m.seq_id
                     AND newer.thread_id IS NULL AND newer.sender_type != 'system'
                     AND newer.kind = 'text'
               )",
            params![trigger_id],
            |r| {
                Ok((
                    Trigger {
                        room_id: r.get(0)?,
                        from_worker: r.get::<_, String>(1)? == "worker",
                        sender_id: r.get(2)?,
                        mentions: Vec::new(),
                        body_md: r.get(4)?,
                        fanout_used: r.get(5)?,
                        turn_budget: r.get(6)?,
                        auto_turn_count: r.get(7)?,
                    },
                    r.get(3)?,
                ))
            },
        )
        .optional()
        .map_err(map_sqlite_err)?;
    row.map(|(mut trigger, mentions_json)| {
        trigger.mentions = serde_json::from_str(&mentions_json).map_err(|err| {
            DomainError::new(
                nexus_protocol::ErrorCode::ErrInternal,
                format!("Stored mentions of message '{trigger_id}' are not valid JSON: {err}"),
            )
        })?;
        Ok(trigger)
    })
    .transpose()
}

/// Enabled listeners that may take this trigger now, in `worker_id` order.
fn query_candidates(
    tx: &Transaction<'_>,
    trigger_id: &str,
    trigger: &Trigger,
    now: DateTime<Utc>,
) -> Result<Vec<Candidate>, DomainError> {
    let mut stmt = tx
        .prepare_cached(
            "SELECT w.worker_id, w.active_generation, w.connection_id, w.adapter_kind, w.model_id,
                    a.cooldown_sec, a.last_triggered_at
             FROM room_ambient_workers a JOIN workers w ON w.worker_id = a.worker_id
             WHERE a.room_id = ?1 AND a.enabled = 1 AND (?2 = 0 OR a.listen_worker_messages = 1)
               AND w.mode = 'daemon' AND w.status = 'idle' AND w.connection_id IS NOT NULL
               AND w.handoff_requested = 0
               AND NOT EXISTS (
                   SELECT 1 FROM handoffs h
                   WHERE h.worker_id = w.worker_id AND h.status = 'pending'
               )
               AND NOT EXISTS (
                   SELECT 1 FROM worker_runs r
                   WHERE r.worker_id = w.worker_id
                     AND (r.status IN ('queued', 'running')
                          OR (r.trigger_kind = 'ambient' AND r.trigger_message_id = ?3))
               )
             ORDER BY w.worker_id",
        )
        .map_err(map_sqlite_err)?;
    let rows = stmt
        .query_map(
            params![trigger.room_id, trigger.from_worker, trigger_id],
            |r| {
                let last: Option<String> = r.get(6)?;
                Ok((
                    Candidate {
                        worker_id: r.get(0)?,
                        generation: r.get(1)?,
                        connection_id: r.get(2)?,
                        adapter_kind: r.get(3)?,
                        model_id: r.get(4)?,
                    },
                    r.get::<_, u32>(5)?,
                    last.map(|raw| parse_utc_ts_sql(&raw, 6)).transpose()?,
                ))
            },
        )
        .map_err(map_sqlite_err)?;
    let mut candidates = Vec::new();
    for row in rows {
        let (candidate, cooldown_sec, last_triggered_at) = row.map_err(map_sqlite_err)?;
        let cooling_down = last_triggered_at
            .is_some_and(|at| now - at < chrono::Duration::seconds(i64::from(cooldown_sec)));
        let is_author = trigger.from_worker && candidate.worker_id == trigger.sender_id;
        if !cooling_down && !is_author && !trigger.mentions.contains(&candidate.worker_id) {
            candidates.push(candidate);
        }
    }
    Ok(candidates)
}

fn require_room(conn: &Connection, room_id: &str) -> Result<(), DomainError> {
    let exists: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id = ?1)",
            params![room_id],
            |r| r.get(0),
        )
        .map_err(map_sqlite_err)?;
    if exists {
        Ok(())
    } else {
        Err(DomainError::not_found(format!(
            "Room '{room_id}' was not found."
        )))
    }
}

fn query_bindings(conn: &Connection, room_id: &str) -> Result<AmbientWorkersResponse, DomainError> {
    let mut stmt = conn
        .prepare(
            "SELECT a.worker_id, w.display_name, a.enabled, a.listen_worker_messages,
                    a.debounce_ms, a.cooldown_sec, a.interjection_policy_md, a.last_triggered_at,
                    a.updated_by_human_id, a.updated_at
             FROM room_ambient_workers a JOIN workers w ON w.worker_id = a.worker_id
             WHERE a.room_id = ?1
             ORDER BY a.worker_id",
        )
        .map_err(map_sqlite_err)?;
    let workers = stmt
        .query_map(params![room_id], |r| {
            let last: Option<String> = r.get(7)?;
            Ok(AmbientWorkerDto {
                room_id: room_id.to_owned(),
                worker_id: r.get(0)?,
                display_name: r.get(1)?,
                enabled: r.get(2)?,
                listen_worker_messages: r.get(3)?,
                debounce_ms: r.get(4)?,
                cooldown_sec: r.get(5)?,
                interjection_policy_md: r.get(6)?,
                last_triggered_at: last.map(|raw| parse_utc_ts_sql(&raw, 7)).transpose()?,
                updated_by_human_id: r.get(8)?,
                updated_at: parse_utc_ts_sql(&r.get::<_, String>(9)?, 9)?,
            })
        })
        .map_err(map_sqlite_err)?
        .collect::<Result<_, _>>()
        .map_err(map_sqlite_err)?;
    Ok(AmbientWorkersResponse {
        room_id: room_id.to_owned(),
        workers,
    })
}

fn map_sqlite_err(err: rusqlite::Error) -> DomainError {
    crate::infra::store::map_sqlite_error(err)
}

struct Resync {
    kill: KillSwitchStateDto,
    max_seq: i64,
    triggers: Vec<(String, String)>,
}

/// Messages of one room collected until each listener's debounce window ends.
struct Batch {
    trigger_message_id: String,
    due: BTreeMap<String, Instant>,
}

#[derive(Default)]
struct Coordinator {
    batches: HashMap<String, Batch>,
    kill: KillSwitchStateDto,
    /// Newest message already handled, so events still buffered after a resync are not replayed.
    handled_seq: i64,
    /// Messages up to here predate this coordinator or were handled; a resync skips them.
    resync_after_seq: i64,
}

impl Coordinator {
    fn is_killed(&self, room_id: &str) -> bool {
        self.kill.global || self.kill.rooms.iter().any(|room| room == room_id)
    }

    fn apply_kill_state(&mut self, kill: KillSwitchStateDto) {
        if kill.revision <= self.kill.revision {
            return;
        }
        self.kill = kill;
        if self.kill.global {
            self.batches.clear();
        }
        for room in &self.kill.rooms {
            self.batches.remove(room);
        }
    }

    /// Restarts the room's windows on a new chat message. A batch without listeners is harmless:
    /// it is never due and the next reservation pass drops it.
    async fn start_batch(&mut self, svc: &AmbientService, room_id: &str, message_id: String) {
        let received = Instant::now();
        if self.is_killed(room_id) {
            return;
        }
        match svc.debounce_windows(room_id, &message_id).await {
            Ok(None) => {}
            Ok(Some(windows)) => {
                let due = windows
                    .into_iter()
                    .map(|(worker, window)| (worker, received + window))
                    .collect();
                self.batches.insert(
                    room_id.to_owned(),
                    Batch {
                        trigger_message_id: message_id,
                        due,
                    },
                );
            }
            Err(err) => {
                tracing::warn!(room_id, error = %err, "could not read ambient listeners");
            }
        }
    }

    async fn handle_event(&mut self, svc: &AmbientService, event: DomainEvent) {
        match event {
            DomainEvent::MessagePosted(msg) if msg.seq_id > self.handled_seq => {
                self.handled_seq = msg.seq_id;
                self.resync_after_seq = self.resync_after_seq.max(msg.seq_id);
                if msg.thread_id.is_none() && msg.sender_type != SenderType::System {
                    self.start_batch(svc, &msg.room_id, msg.message_id).await;
                }
            }
            DomainEvent::KillSwitchChanged { state, .. } => self.apply_kill_state(state),
            _ => {}
        }
    }

    /// Catches up after lost events. If a Kill Switch transition was among them, every pending
    /// trigger is dropped: it may predate the stop, and Resume never revives earlier work.
    async fn resync(&mut self, svc: &AmbientService) -> Result<(), DomainError> {
        let resync = svc.read_resync(self.resync_after_seq).await?;
        self.handled_seq = self.handled_seq.max(resync.max_seq);
        self.resync_after_seq = self.handled_seq;
        if resync.kill.revision != self.kill.revision {
            self.batches.clear();
            self.kill = resync.kill;
            return Ok(());
        }
        for (room_id, message_id) in resync.triggers {
            self.start_batch(svc, &room_id, message_id).await;
        }
        Ok(())
    }

    fn next_due(&self) -> Option<Instant> {
        self.batches
            .values()
            .flat_map(|batch| batch.due.values())
            .min()
            .copied()
    }

    /// Reserves every room whose earliest window has ended. Windows of one room that end together
    /// go into one transaction, so they share its fan-out and budget in `worker_id` order.
    async fn reserve_expired(&mut self, svc: &AmbientService) {
        let now = Instant::now();
        let revision = self.kill.revision;
        for (room_id, batch) in &mut self.batches {
            let due: BTreeSet<String> = batch
                .due
                .iter()
                .filter(|(_, at)| **at <= now)
                .map(|(worker, _)| worker.clone())
                .collect();
            if due.is_empty() {
                continue;
            }
            batch.due.retain(|worker, _| !due.contains(worker));
            match svc
                .reserve_due(&batch.trigger_message_id, due.clone(), revision)
                .await
            {
                Ok(AmbientReservation::Reserved(_)) => {}
                // The transition's event is already in the channel and decides whether this
                // batch survives.
                Ok(AmbientReservation::StaleKillSwitch) => batch
                    .due
                    .extend(due.into_iter().map(|worker| (worker, now + RETRY_DELAY))),
                Err(err) => {
                    tracing::warn!(room_id, error = %err, "could not reserve ambient runs");
                }
            }
        }
        self.batches.retain(|_, batch| !batch.due.is_empty());
    }
}

/// Runs the debounce timers until the hub state is dropped. Pending windows are not persisted: a
/// restart drops them.
pub(crate) fn spawn_coordinator(state: &Arc<AppState>) {
    let Some(mut events) = state.events.subscribe_events() else {
        return;
    };
    let hub: Weak<AppState> = Arc::downgrade(state);
    tokio::spawn(async move {
        let service = || hub.upgrade().map(|state| state.ambient.clone());
        let mut coordinator = Coordinator::default();
        loop {
            let Some(svc) = service() else { return };
            match svc.read_resync(i64::MAX).await {
                Ok(start) => {
                    coordinator.kill = start.kill;
                    coordinator.resync_after_seq = start.max_seq;
                    break;
                }
                Err(err) => {
                    tracing::warn!(error = %err, "could not start the ambient coordinator");
                }
            }
            drop(svc);
            tokio::time::sleep(RETRY_DELAY).await;
        }

        let mut must_resync = false;
        loop {
            if must_resync {
                let Some(svc) = service() else { return };
                match coordinator.resync(&svc).await {
                    Ok(()) => must_resync = false,
                    Err(err) => {
                        tracing::warn!(error = %err, "could not resync ambient listeners");
                        drop(svc);
                        tokio::time::sleep(RETRY_DELAY).await;
                        continue;
                    }
                }
            }
            let next_due = coordinator.next_due();
            tokio::select! {
                // Committed events first: a timer must not fire on a batch they already ended.
                biased;
                event = events.recv() => match event {
                    Ok(event) => {
                        let Some(svc) = service() else { return };
                        coordinator.handle_event(&svc, event).await;
                    }
                    Err(RecvError::Lagged(_)) => must_resync = true,
                    Err(RecvError::Closed) => return,
                },
                () = tokio::time::sleep_until(next_due.unwrap_or_else(Instant::now)),
                    if next_due.is_some() =>
                {
                    let Some(svc) = service() else { return };
                    coordinator.reserve_expired(&svc).await;
                }
            }
        }
    });
}
