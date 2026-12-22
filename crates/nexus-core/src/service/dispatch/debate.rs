//! Durable roundtable transitions. All terminal decisions run under the dispatch write fence.
use std::sync::{Arc, Weak};
use std::time::Duration;

use chrono::{DateTime, Utc};
use nexus_protocol::ws::CancelReason;
use nexus_protocol::{
    DebateOptions, DomainError, ErrorCode, MessageDto, SenderType, ThreadKind, ThreadStatus,
    ThreadSummary, new_uuid_v7,
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::Deserialize;

use super::{DispatchService, record_cancelled_runs};
use crate::AppState;
use crate::domain::model::{ActorContext, DomainEvent, MAX_MESSAGE_BYTES};
use crate::infra::orchestration::{query_thread_summary, query_worker_run_dto_in_tx};
use crate::infra::store::{format_utc_ts, map_sqlite_error as sql};
use crate::service::room::{query_worker_by_id, verify_active_worker_connection_in_tx};

pub(super) const SLOT_SECONDS: i64 = 60;

pub(crate) fn configure(
    tx: &Transaction<'_>,
    id: &str,
    creator: &str,
    options: DebateOptions,
    now: DateTime<Utc>,
) -> Result<Option<String>, DomainError> {
    let rounds = options.max_rounds.unwrap_or(3);
    let seconds = options.time_limit_sec.unwrap_or(300);
    if !(1..=20).contains(&rounds) || !(30..=3600).contains(&seconds) {
        return Err(DomainError::validation(
            "Choose 1 to 20 rounds and 30 to 3600 seconds.",
        ));
    }
    if options
        .completion_criteria
        .as_ref()
        .is_some_and(|text| text.len() > MAX_MESSAGE_BYTES)
    {
        return Err(DomainError::validation("Completion criteria are too long."));
    }
    let chair = options.moderator_id.as_deref().unwrap_or(creator);
    let (human, worker): (bool, bool) = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM humans WHERE human_id=?1 AND is_active=1),
                EXISTS(SELECT 1 FROM workers WHERE worker_id=?1)",
            [chair],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(sql)?;
    let kind =
        options
            .moderator_type
            .as_deref()
            .unwrap_or(if human && (chair == creator || !worker) {
                "human"
            } else {
                "worker"
            });
    if !matches!(
        (kind, human, worker),
        ("human", true, _) | ("worker", _, true)
    ) {
        return Err(DomainError::validation(
            "Choose a registered worker or active human moderator.",
        ));
    }
    let deadline = format_utc_ts(now + chrono::Duration::seconds(seconds.into()));
    tx.execute("UPDATE threads SET moderator_type=?2, moderator_id=?3, current_round=1,
        max_rounds=?4, time_limit_sec=?5, deadline_at=?6, completion_criteria=?7 WHERE thread_id=?1",
        params![id,kind,chair,rounds,seconds,deadline,options.completion_criteria]).map_err(sql)?;
    Ok((kind == "worker").then(|| chair.to_owned()))
}

#[derive(Deserialize)]
pub(crate) struct Conclusion {
    summary_md: String,
    consensus_md: Option<String>,
    conclusion_md: String,
}

impl Conclusion {
    pub(super) fn render(&self) -> Result<String, DomainError> {
        let consensus = self.consensus_md.as_deref().unwrap_or("Not specified.");
        let body = format!(
            "## Summary\n{}\n\n## Agreement and differences\n{consensus}\n\n## Conclusion\n{}",
            self.summary_md, self.conclusion_md
        );
        if self.summary_md.trim().is_empty()
            || self.conclusion_md.trim().is_empty()
            || body.len() > MAX_MESSAGE_BYTES
        {
            return Err(DomainError::validation(
                "Provide a non-empty summary and conclusion within the message limit.",
            ));
        }
        Ok(body)
    }
}

pub(super) fn parse_request(body: &[u8]) -> Result<Option<Conclusion>, DomainError> {
    let validation = || {
        DomainError::validation(
            "Provide summary_md and conclusion_md, or send an empty request to end the rounds.",
        )
    };
    if body
        .iter()
        .all(|byte| matches!(byte, b' ' | b'\t' | b'\n' | b'\r'))
    {
        return Ok(None);
    }
    let object: serde_json::Map<String, serde_json::Value> =
        serde_json::from_slice(body).map_err(|_| validation())?;
    if object.is_empty() {
        return Ok(None);
    }
    serde_json::from_value(serde_json::Value::Object(object))
        .map(Some)
        .map_err(|_| validation())
}

pub(super) fn parse_conclusion(raw: &str) -> Option<String> {
    let (_, rest) = raw.split_once("```nexus-conclude")?;
    let mut json = serde_json::Deserializer::from_str(rest).into_iter::<Conclusion>();
    let input = json.next()?.ok()?;
    rest.get(json.byte_offset()..)?
        .trim_start()
        .strip_prefix("```")?;
    input.render().ok()
}

pub(super) fn unstructured_report(raw: &str) -> String {
    let mut report = format!("Warning: unstructured moderator response.\n\n{raw}");
    if report.len() > MAX_MESSAGE_BYTES {
        let mut end = MAX_MESSAGE_BYTES;
        while !report.is_char_boundary(end) {
            end -= 1;
        }
        report.truncate(end);
    }
    report
}

pub(crate) fn is_moderator_run(conn: &Connection, run_id: &str) -> Result<bool, DomainError> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM worker_runs r JOIN threads t USING(thread_id)
          WHERE r.run_id=?1 AND r.trigger_kind='debate' AND t.status='summarizing'
            AND t.moderator_type='worker' AND t.moderator_id=r.worker_id)",
        [run_id],
        |r| r.get::<_, bool>(0),
    )
    .map_err(sql)
}

pub(crate) fn moderator_report(
    conn: &Connection,
    run_id: &str,
    raw: &str,
) -> Result<Option<(String, bool)>, DomainError> {
    Ok(
        is_moderator_run(conn, run_id)?.then(|| match parse_conclusion(raw) {
            Some(report) => (report, false),
            None => (unstructured_report(raw), true),
        }),
    )
}

pub(crate) fn pin_conclusion(
    tx: &Transaction<'_>,
    thread_id: &str,
    message_id: &str,
    fallback: bool,
    now: &str,
) -> Result<ThreadSummary, DomainError> {
    tx.execute(
        "UPDATE threads SET status='completed',conclusion_message_id=?2,conclusion_fallback=?3,
         deadline_at=NULL,updated_at=?4 WHERE thread_id=?1",
        params![thread_id, message_id, fallback, now],
    )
    .map_err(sql)?;
    summary(tx, thread_id)
}

pub(crate) fn prompt(conn: &Connection, id: &str, topic: &str) -> Result<String, DomainError> {
    let thread = summary(conn, id)?;
    let info = thread
        .debate
        .ok_or_else(|| DomainError::validation("Not a debate."))?;
    let instructions = if thread.status == ThreadStatus::Summarizing {
        "You are the moderator. Synthesize the discussion. Return one fenced nexus-conclude block with JSON string fields summary_md, consensus_md (agreements and disagreements), and conclusion_md.".to_owned()
    } else {
        format!(
            "Round {} of {}. Give your position and address the other participants' arguments. Do not write the final conclusion.",
            info.current_round.unwrap_or_default(),
            info.max_rounds.unwrap_or_default()
        )
    };
    Ok(format!(
        "{instructions}\nTopic: {topic}\nCompletion criteria: {}",
        info.completion_criteria
            .as_deref()
            .unwrap_or("None specified.")
    ))
}

fn summary(conn: &Connection, id: &str) -> Result<ThreadSummary, DomainError> {
    query_thread_summary(conn, id)?.ok_or_else(|| DomainError::not_found("Thread was not found."))
}

// Check both before sending and before accepting results, independently of the timer cadence.
pub(crate) fn expired(conn: &Connection, run: &str, now: &str) -> Result<bool, DomainError> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM worker_runs r JOIN threads t USING(thread_id)
        WHERE r.run_id=?1 AND r.trigger_kind='debate' AND
        (t.status NOT IN ('executing','summarizing') OR t.deadline_at<=?2
        OR (t.status='summarizing' AND strftime('%Y-%m-%dT%H:%M:%fZ',t.updated_at,'+60 seconds')<=?2)))",
        params![run, now],
        |r| r.get(0),
    )
    .map_err(sql)
}

type Cancelled = (String, String, bool);

#[derive(Default)]
struct Changes {
    cancelled: Vec<Cancelled>,
    events: Vec<DomainEvent>,
}

impl Changes {
    fn cancel(
        &mut self,
        tx: &Transaction<'_>,
        id: &str,
        now: &str,
        reason: CancelReason,
    ) -> Result<(), DomainError> {
        self.cancelled = tx
            .prepare(
                "SELECT worker_id,run_id,status='running' FROM worker_runs
            WHERE thread_id=?1 AND status IN ('queued','running') ORDER BY worker_id,run_id",
            )
            .map_err(sql)?
            .query_map([id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .map_err(sql)?
            .collect::<Result<_, _>>()
            .map_err(sql)?;
        let (runs, workers) = record_cancelled_runs(tx, &self.cancelled, reason, now)?;
        self.events.extend(
            runs.into_iter()
                .map(|r| DomainEvent::WorkerRunUpdated(Box::new(r))),
        );
        self.events
            .extend(workers.into_iter().map(DomainEvent::WorkerPresenceChanged));
        tx.execute("UPDATE thread_participants SET response_status='cancelled' WHERE thread_id=?1 AND response_status='pending'",[id]).map_err(sql)?;
        Ok(())
    }

    fn queue(
        &mut self,
        tx: &Transaction<'_>,
        thread: &ThreadSummary,
        worker: &str,
        now: &str,
    ) -> Result<(), DomainError> {
        let run = new_uuid_v7();
        tx.execute("INSERT INTO worker_runs(run_id,worker_id,generation,adapter_kind,model_id,room_id,thread_id,
            trigger_message_id,trigger_kind,origin_actor_type,status,prompt_preview,created_at,finished_at,error_message)
            SELECT ?1,w.worker_id,w.active_generation,w.adapter_kind,w.model_id,t.room_id,t.thread_id,
            t.root_message_id,'debate','orchestrator',CASE WHEN w.status='offline' OR w.connection_id IS NULL THEN 'failed' ELSE 'queued' END,
            substr(m.body_md,1,240),?4, CASE WHEN w.status='offline' OR w.connection_id IS NULL THEN ?4 END,
            CASE WHEN w.status='offline' OR w.connection_id IS NULL THEN 'Worker offline.' END
            FROM workers w, threads t JOIN messages m ON m.message_id=t.root_message_id
            WHERE w.worker_id=?2 AND t.thread_id=?3", params![run,worker,thread.thread_id,now]).map_err(sql)?;
        if let Some(dto) = query_worker_run_dto_in_tx(tx, &run)? {
            self.events
                .push(DomainEvent::WorkerRunUpdated(Box::new(dto)));
        }
        Ok(())
    }

    fn report(
        &mut self,
        tx: &Transaction<'_>,
        thread: &ThreadSummary,
        now: DateTime<Utc>,
        text: String,
        fallback: bool,
        actor: Option<&ActorContext>,
    ) -> Result<String, DomainError> {
        let id = new_uuid_v7();
        let stamp = format_utc_ts(now);
        let (sender_type, sender_sql, sender_id, display) = match actor {
            Some(ActorContext::Human {
                human_id,
                display_name,
                ..
            }) => (
                SenderType::Human,
                "human",
                human_id.as_str(),
                display_name.clone(),
            ),
            Some(ActorContext::Worker { worker_id, .. }) => {
                let display = query_worker_by_id(tx, worker_id)?
                    .map_or_else(|| worker_id.clone(), |worker| worker.display_name);
                (SenderType::Worker, "worker", worker_id.as_str(), display)
            }
            None => (SenderType::System, "system", "hub", "Hub".into()),
        };
        tx.execute("INSERT INTO messages(message_id,room_id,thread_id,sender_type,sender_id,kind,body_md,created_at)
            VALUES (?1,?2,?3,?4,?5,'conclusion',?6,?7)", params![id,thread.room_id,thread.thread_id,sender_sql,sender_id,text,stamp]).map_err(sql)?;
        let seq_id = tx.last_insert_rowid();
        pin_conclusion(tx, &thread.thread_id, &id, fallback, &stamp)?;
        self.events.push(DomainEvent::MessagePosted(MessageDto {
            is_interjection: false,
            message_id: id.clone(),
            room_id: thread.room_id.clone(),
            thread_id: Some(thread.thread_id.clone()),
            seq_id,
            sender_type,
            sender_id: sender_id.into(),
            sender_display_name: display,
            body_md: text,
            attachments: Vec::new(),
            created_at: now,
        }));
        Ok(id)
    }

    fn timeout(
        &mut self,
        tx: &Transaction<'_>,
        thread: &ThreadSummary,
        now: DateTime<Utc>,
        text: String,
    ) -> Result<(), DomainError> {
        let stamp = format_utc_ts(now);
        let id = new_uuid_v7();
        tx.execute("INSERT INTO messages(message_id,room_id,thread_id,sender_type,sender_id,kind,body_md,created_at)
            VALUES (?1,?2,?3,'system','hub','system_event',?4,?5)", params![id,thread.room_id,thread.thread_id,text,stamp]).map_err(sql)?;
        let seq_id = tx.last_insert_rowid();
        tx.execute("UPDATE threads SET status='timed_out',conclusion_message_id=NULL,conclusion_fallback=0,
                  deadline_at=NULL,updated_at=?2 WHERE thread_id=?1", params![thread.thread_id,stamp]).map_err(sql)?;
        self.events.push(DomainEvent::MessagePosted(MessageDto {
            is_interjection: false,
            message_id: id,
            room_id: thread.room_id.clone(),
            thread_id: Some(thread.thread_id.clone()),
            seq_id,
            sender_type: SenderType::System,
            sender_id: "hub".into(),
            sender_display_name: "Hub".into(),
            body_md: text,
            attachments: Vec::new(),
            created_at: now,
        }));
        Ok(())
    }
}

fn progress_report(tx: &Transaction<'_>, id: &str, heading: &str) -> Result<String, DomainError> {
    let (round, replies,failed):(u32,u32,u32)=tx.query_row(
        "SELECT current_round, (SELECT COUNT(*) FROM worker_runs WHERE thread_id=?1 AND status='succeeded'),
        (SELECT COUNT(*) FROM worker_runs WHERE thread_id=?1 AND status IN ('failed','cancelled'))
        FROM threads WHERE thread_id=?1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).map_err(sql)?;
    Ok(format!(
        "{heading}\n\nRound {round}. Received {replies} replies. {failed} runs failed or were cancelled. See the discussion above for individual positions."
    ))
}

fn authorize(
    tx: &Transaction<'_>,
    thread: &ThreadSummary,
    actor: &ActorContext,
) -> Result<(), DomainError> {
    let kind = thread.debate.as_ref().map(|d| d.moderator_type.as_str());
    match actor {
        ActorContext::Human { human_id, .. } => {
            if kind == Some("human") && thread.moderator_id.as_ref() == Some(human_id) {
                return Ok(());
            }
            actor.require_owner_or_admin(&thread.created_by)
        }
        ActorContext::Worker {
            worker_id,
            connection_id,
            conn_epoch,
        } => {
            verify_active_worker_connection_in_tx(tx, worker_id, connection_id, *conn_epoch)?;
            if kind != Some("worker") || thread.moderator_id.as_ref() != Some(worker_id) {
                return Err(DomainError::new(
                    ErrorCode::ErrNotLeader,
                    "Only the moderator may conclude this debate.",
                ));
            }
            Ok(())
        }
    }
}

fn advance(
    tx: &Transaction<'_>,
    thread: &ThreadSummary,
    now: DateTime<Utc>,
    recovering: bool,
    request: Option<(ActorContext, Vec<u8>)>,
    changes: &mut Changes,
) -> Result<CancelReason, DomainError> {
    let info = thread
        .debate
        .as_ref()
        .ok_or_else(|| DomainError::validation("Expected a debate."))?;
    let (round, max_rounds) = (
        info.current_round.unwrap_or_default(),
        info.max_rounds.unwrap_or_default(),
    );
    let id = &thread.thread_id;
    let chair = thread.moderator_id.as_deref().unwrap_or_default();
    let stamp = format_utc_ts(now);
    let mut reason = CancelReason::ThreadCancelled;
    let input = request
        .as_ref()
        .map(|(actor, body)| {
            authorize(tx, thread, actor)?;
            parse_request(body)
        })
        .transpose()?
        .flatten();
    if !matches!(
        thread.status,
        ThreadStatus::Executing | ThreadStatus::Summarizing
    ) {
        return Ok(reason);
    }
    let regular = thread.status == ThreadStatus::Executing;
    if regular {
        // A disconnected participant must not hold the round until the overall timeout.
        let lost = tx.prepare("UPDATE worker_runs SET status='failed', finished_at=?2,
            error_message='Worker disconnected during debate.'
            WHERE thread_id=?1 AND trigger_kind='debate' AND status IN ('queued','running')
              AND worker_id IN (SELECT worker_id FROM workers WHERE status='offline' OR connection_id IS NULL)
            RETURNING run_id").map_err(sql)?.query_map(params![id,stamp],|r|r.get::<_,String>(0)).map_err(sql)?
            .collect::<Result<Vec<_>,_>>().map_err(sql)?;
        for run in lost {
            if let Some(dto) = query_worker_run_dto_in_tx(tx, &run)? {
                changes
                    .events
                    .push(DomainEvent::WorkerRunUpdated(Box::new(dto)));
            }
        }
        tx.execute("UPDATE thread_participants SET response_status=COALESCE((
            SELECT CASE r.status WHEN 'succeeded' THEN 'responded' WHEN 'cancelled' THEN 'cancelled'
                WHEN 'failed' THEN 'failed' ELSE 'pending' END FROM worker_runs r
            WHERE r.thread_id=?1 AND r.worker_id=thread_participants.worker_id AND r.trigger_kind='debate'
            ORDER BY r.rowid DESC LIMIT 1),'failed') WHERE thread_id=?1",[id]).map_err(sql)?;
    }
    if info
        .deadline_at
        .as_deref()
        .is_some_and(|deadline| deadline <= stamp.as_str())
    {
        reason = CancelReason::Timeout;
        changes.cancel(tx, id, &stamp, reason)?;
        let text = progress_report(tx, id, "Time limit reached. No further calls were made.")?;
        changes.timeout(tx, thread, now, text)?;
        return Ok(reason);
    }
    let slot_expired = !regular
        && tx
            .query_row(
                "SELECT updated_at<=?2 FROM threads WHERE thread_id=?1",
                params![
                    id,
                    format_utc_ts(now - chrono::Duration::seconds(SLOT_SECONDS))
                ],
                |r| r.get::<_, bool>(0),
            )
            .map_err(sql)?;
    if let (Some((actor, _)), Some(input)) = (&request, input.filter(|_| !slot_expired)) {
        let body = input.render()?;
        let message = changes.report(tx, thread, now, body, false, Some(actor))?;
        // The chair's own slot points at the submitted conclusion. Only a slot that was never
        // sent can succeed here. A running one is cancelled below, because ACKing its late
        // completion as succeeded would let the daemon keep a session the hub never stored.
        let chair_slot = match actor {
            ActorContext::Worker {
                worker_id,
                connection_id,
                ..
            } if !regular => tx
                .query_row(
                    "UPDATE worker_runs SET result_message_id=?1, connection_id=?2,
                        status=IIF(status='queued','succeeded',status),
                        finished_at=IIF(status='queued',?3,finished_at)
                     WHERE run_id=(SELECT run_id FROM worker_runs WHERE thread_id=?4 AND worker_id=?5
                         AND trigger_kind='debate'
                         AND (status='queued' OR (status='running' AND connection_id=?2))
                         ORDER BY rowid DESC LIMIT 1)
                     RETURNING run_id, status='running'",
                    params![message, connection_id, stamp, id, worker_id],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?)),
                )
                .optional()
                .map_err(sql)?,
            _ => None,
        };
        changes.cancel(tx, id, &stamp, reason)?;
        if let Some((run_id, interrupted)) = chair_slot {
            if interrupted {
                // The debate itself did not stop, so say why the run was closed.
                tx.execute(
                    "UPDATE worker_runs SET error_message='debate_concluded'
                     WHERE run_id=?1 AND status='cancelled'",
                    [&run_id],
                )
                .map_err(sql)?;
            }
            if let Some(run) = query_worker_run_dto_in_tx(tx, &run_id)? {
                // Replaces the snapshot `cancel` took before the reason above was written.
                changes.events.retain(|event| {
                    !matches!(event, DomainEvent::WorkerRunUpdated(old) if old.run_id == run_id)
                });
                changes
                    .events
                    .push(DomainEvent::WorkerRunUpdated(Box::new(run)));
            }
        }
        return Ok(reason);
    }
    let online:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM workers WHERE worker_id=?1 AND status!='offline' AND connection_id IS NOT NULL)",[chair],|r|r.get(0)).map_err(sql)?;
    if regular {
        if recovering && request.is_none() {
            let waiting_for_peer: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM thread_participants p JOIN workers w USING(worker_id)
                 WHERE p.thread_id=?1 AND (w.status='offline' OR w.connection_id IS NULL))",
                [id], |r| r.get(0),
            ).map_err(sql)?;
            let waiting_for_chair =
                round == max_rounds && info.moderator_type == "worker" && !online;
            if waiting_for_peer || waiting_for_chair {
                return Ok(reason);
            }
        }
        let pending:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM worker_runs WHERE thread_id=?1 AND status IN ('queued','running'))",[id],|r|r.get(0)).map_err(sql)?;
        if pending && request.is_none() {
            return Ok(reason);
        }
        if request.is_none() && round < max_rounds {
            tx.execute(
                "UPDATE threads SET current_round=current_round+1,updated_at=?2 WHERE thread_id=?1",
                params![id, stamp],
            )
            .map_err(sql)?;
            tx.execute(
                "UPDATE thread_participants SET response_status='pending' WHERE thread_id=?1",
                [id],
            )
            .map_err(sql)?;
            let mut stmt=tx.prepare("SELECT worker_id FROM thread_participants WHERE thread_id=?1 ORDER BY worker_id").map_err(sql)?;
            for wid in stmt
                .query_map([id], |r| r.get::<_, String>(0))
                .map_err(sql)?
            {
                changes.queue(tx, thread, &wid.map_err(sql)?, &stamp)?;
            }
            return Ok(reason);
        }
        if pending {
            changes.cancel(tx, id, &stamp, reason)?;
        }
        // Only this transition may consume the single reserved conclusion slot.
        tx.execute("UPDATE threads SET status='summarizing',updated_at=?2 WHERE thread_id=?1 AND status='executing'",params![id,stamp]).map_err(sql)?;
        if info.moderator_type == "human" {
            return Ok(reason);
        }
        if online {
            changes.queue(tx, thread, chair, &stamp)?;
            return Ok(reason);
        }
    } else if info.moderator_type == "worker" {
        let result=tx.query_row("SELECT r.status,m.message_id,m.body_md FROM worker_runs r LEFT JOIN messages m ON m.message_id=r.result_message_id
            WHERE r.thread_id=?1 AND r.worker_id=?2 AND r.trigger_kind='debate' ORDER BY r.rowid DESC LIMIT 1",
            params![id,chair],|r|Ok((r.get::<_,String>(0)?,r.get::<_,Option<String>>(1)?,r.get::<_,Option<String>>(2)?))).optional().map_err(sql)?;
        if let Some((status, message_id, raw)) = result {
            if let (Some(message_id), Some(raw)) = (
                message_id,
                raw.filter(|text| status == "succeeded" && !text.trim().is_empty()),
            ) {
                let parsed = parse_conclusion(&raw);
                let fallback = parsed.is_none();
                let text = parsed.unwrap_or_else(|| unstructured_report(&raw));
                // Older stores may have committed the response just before a restart.
                tx.execute("UPDATE messages SET kind='conclusion',body_md=?2,mentions_json='[]' WHERE message_id=?1", params![message_id,text]).map_err(sql)?;
                pin_conclusion(tx, id, &message_id, fallback, &stamp)?;
                return Ok(reason);
            }
            if online && !slot_expired && matches!(status.as_str(), "queued" | "running") {
                return Ok(reason);
            }
        }
    } else if !slot_expired {
        return Ok(reason);
    }
    if slot_expired {
        reason = CancelReason::Timeout;
    }
    changes.cancel(tx, id, &stamp, reason)?;
    let text = progress_report(
        tx,
        id,
        "Warning: moderator unavailable or unable to conclude. Hub progress report.",
    )?;
    changes.report(tx, thread, now, text, true, None)?;
    Ok(reason)
}

impl DispatchService {
    async fn advance_debate(
        &self,
        id: String,
        request: Option<(ActorContext, Vec<u8>)>,
    ) -> Result<ThreadSummary, DomainError> {
        let svc = self.clone();
        tokio::spawn(async move {
            let _fence = svc.dispatch_fence.write().await;
            let clock = Arc::clone(&svc.clock);
            let store = Arc::clone(&svc.store);
            let recovery_store = Arc::clone(&store);
            let publisher = Arc::clone(&svc.events);
            let (result, changes, reason, _) = svc
                .store
                .write_with_post_commit(
                    move |tx| {
                        let before = summary(tx, &id)?;
                        let mut changes = Changes::default();
                        let now = clock.now_utc();
                        let recovering = store.debate_is_recovering(&id, now);
                        let reason = advance(tx, &before, now, recovering, request, &mut changes)?;
                        let after = summary(tx, &id)?;
                        let recovery_finished = recovering
                            && (before.status != after.status
                                || before.debate.as_ref().map(|info| info.current_round)
                                    != after.debate.as_ref().map(|info| info.current_round));
                        if before != after {
                            changes
                                .events
                                .push(DomainEvent::ThreadStateChanged(after.clone()));
                        }
                        Ok((after, changes, reason, recovery_finished))
                    },
                    move |(after, changes, _, recovery_finished)| {
                        if *recovery_finished {
                            recovery_store.finish_debate_recovery(&after.thread_id);
                        }
                        for event in &changes.events {
                            publisher.publish(event.clone());
                        }
                    },
                )
                .await?;
            svc.send_committed_cancellations(&changes.cancelled, reason)
                .await;
            Ok(result)
        })
        .await
        .map_err(|_| DomainError::new(ErrorCode::ErrInternal, "Debate transition failed."))?
    }

    /// Advance due debates, including those restored from disk after a hub restart.
    pub async fn tick_debates(&self) -> Result<(), DomainError> {
        self.poll_debates().await.map(drop)
    }

    async fn poll_debates(&self) -> Result<bool, DomainError> {
        let now = self.clock.now_utc();
        let (active,ids)=self.store.read(move|conn|{
            let active:bool=conn.query_row("SELECT EXISTS(SELECT 1 FROM threads WHERE kind='debate'
                AND status IN ('executing','summarizing') AND deadline_at IS NOT NULL)",[],|r|r.get(0)).map_err(sql)?;
            if !active {return Ok((false,Vec::new()));}
            let mut stmt=conn.prepare("SELECT t.thread_id FROM threads t
                WHERE t.kind='debate' AND t.status IN ('executing','summarizing') AND t.deadline_at IS NOT NULL
                AND (t.deadline_at<=?1 OR
                    EXISTS(SELECT 1 FROM worker_runs r JOIN workers w USING(worker_id)
                        WHERE t.status='executing' AND r.thread_id=t.thread_id AND r.status IN ('queued','running')
                        AND (w.status='offline' OR w.connection_id IS NULL)) OR
                    (t.status='summarizing' AND (t.updated_at<=?2 OR
                      (t.moderator_type='worker' AND NOT EXISTS(SELECT 1 FROM workers w
                        WHERE w.worker_id=t.moderator_id AND w.connection_id IS NOT NULL AND w.status!='offline'))))
                    OR ((t.status='executing' OR t.moderator_type='worker') AND
                       NOT EXISTS(SELECT 1 FROM worker_runs r WHERE r.thread_id=t.thread_id AND r.status IN ('running','queued'))))
                ORDER BY t.deadline_at,t.thread_id").map_err(sql)?;
            let ids=stmt.query_map(params![format_utc_ts(now),format_utc_ts(now-chrono::Duration::seconds(SLOT_SECONDS))],|r|r.get::<_,String>(0))
                .map_err(sql)?.collect::<Result<Vec<_>,_>>().map_err(sql)?;
            Ok((active,ids))
        }).await?;
        for id in ids {
            self.advance_debate(id, None).await?;
        }
        Ok(active)
    }

    pub(crate) async fn conclude_thread(
        &self,
        actor: &ActorContext,
        id: &str,
        body: &[u8],
    ) -> Result<ThreadSummary, DomainError> {
        let key = id.to_owned();
        let kind = self
            .store
            .read(move |conn| Ok(summary(conn, &key)?.kind))
            .await?;
        match kind {
            ThreadKind::Debate => {
                self.advance_debate(id.to_owned(), Some((actor.clone(), body.to_vec())))
                    .await
            }
            ThreadKind::Mission => self.conclude_mission(actor, id, body).await,
            _ => self.conclude_parallel_ask(actor, id).await,
        }
    }
}

pub(crate) fn spawn_timer(state: Weak<AppState>) {
    tokio::spawn(async move {
        loop {
            let Some(hub) = state.upgrade() else {
                break;
            };
            let wake = Arc::clone(&hub.orchestrator.debate_wake);
            if hub.orchestrator.timers_paused() {
                drop(hub);
                tokio::time::sleep(Duration::from_millis(25)).await;
                continue;
            }
            let debate_active = hub.dispatch.poll_debates().await.unwrap_or_else(|err| {
                tracing::warn!(code=?err.code,"Could not advance debates");
                true
            });
            let mission_active = hub
                .dispatch
                .poll_mission_plans()
                .await
                .unwrap_or_else(|err| {
                    tracing::warn!(code=?err.code, "Could not advance mission plans");
                    true
                });
            let execution_active =
                hub.dispatch
                    .poll_mission_execution()
                    .await
                    .unwrap_or_else(|err| {
                        tracing::warn!(code=?err.code, "Could not advance mission execution");
                        true
                    });
            let summary_active =
                hub.dispatch
                    .poll_mission_summaries()
                    .await
                    .unwrap_or_else(|err| {
                        tracing::warn!(code=?err.code, "Could not advance mission conclusions");
                        true
                    });
            drop(hub);
            if debate_active || mission_active || execution_active || summary_active {
                tokio::time::sleep(Duration::from_millis(250)).await;
            } else {
                tokio::select! {
                    () = wake.notified()=>{},
                    () = tokio::time::sleep(Duration::from_secs(30))=>{},
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::{MAX_MESSAGE_BYTES, parse_request, unstructured_report};

    #[test]
    fn early_end_accepts_empty_whitespace_or_an_empty_object() {
        for body in ["", " \t\r\n", " { } "] {
            assert!(parse_request(body.as_bytes()).unwrap().is_none());
        }
        for body in ["null", "[]", "{\"summary_md\":\"incomplete\"}"] {
            assert!(parse_request(body.as_bytes()).is_err());
        }
    }

    #[test]
    fn unstructured_reports_keep_utf8_up_to_the_byte_limit() {
        let raw = "가".repeat(MAX_MESSAGE_BYTES / 3);
        let report = unstructured_report(&raw);
        assert!(report.starts_with("Warning: unstructured moderator response."));
        assert!(report.ends_with('가'));
        assert!((MAX_MESSAGE_BYTES - 2..=MAX_MESSAGE_BYTES).contains(&report.len()));
    }
}
