//! Room ambient listeners (`FR-020`, `US-012`): settings, debounce, shared fan-out and budget,
//! silence, and the Kill Switch, disconnect, and restart boundaries.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use nexus_core::domain::model::{ActorContext, DomainEvent, HubConfig};
use nexus_core::infra::store::HubStore;
use nexus_core::ports::{BroadcastEventPublisher, EventPublisher, FixedClock, OffsetClock};
use nexus_core::service::ambient::AmbientReservation;
use nexus_core::service::dispatch::{DispatchNextOutcome, WorkerOutboundReceiver};
use nexus_core::service::room::MessageListQuery;
use nexus_core::service::worker::AttachedWorkerSession;
use nexus_core::{AppState, BoundHubServer, build_router};
use nexus_protocol::ws::{
    CancelReason, DispatchRequestPayload, RunCompletedPayload, UiServerFrame, WorkerClientFrame,
    WorkerRegisterPayload, WorkerServerFrame,
};
use nexus_protocol::{
    AdapterKind, AmbientWorkersResponse, CreateHumanRequest, ErrorCode, ErrorEnvelope, HumanRole,
    KillSwitchRequest, KillSwitchScope, MessageDto, PostMessageRequest, ResumeKillSwitchRequest,
    RunTriggerKind, SecretToken, SetAmbientWorkerRequest, SetRoomBudgetRequest, WorkerMode,
    WorkerRunStatus, new_uuid_v7,
};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_util::sync::CancellationToken;

fn admin() -> ActorContext {
    ActorContext::Human {
        human_id: "admin".to_owned(),
        display_name: "Admin".to_owned(),
        role: HumanRole::Admin,
    }
}

struct Hub {
    state: Arc<AppState>,
    clock: Arc<FixedClock>,
    worker_token: SecretToken,
}

impl Hub {
    async fn new() -> Self {
        let events: Arc<dyn EventPublisher> = Arc::new(BroadcastEventPublisher::new(256));
        Self::with(HubStore::in_memory().unwrap(), events).await
    }

    async fn with(store: HubStore, events: Arc<dyn EventPublisher>) -> Self {
        let clock = Arc::new(FixedClock::now_fixed_millis_123());
        let state = AppState::new(HubConfig::default(), Arc::new(store), clock.clone(), events);
        let boot = state.auth.bootstrap().await.unwrap();
        Self {
            state: Arc::new(state),
            clock,
            worker_token: boot.initial_worker_token.unwrap(),
        }
    }

    async fn seed_worker(&self, id: &str, mode: &str) {
        let (id, mode) = (id.to_owned(), mode.to_owned());
        self.state
            .store
            .write(move |tx| {
                tx.execute(
                    "INSERT INTO workers (worker_id, display_name, mode, adapter_kind, model_id,
                        host_name, os_arch, status, last_heartbeat_at, updated_at)
                     VALUES (?1, ?1, ?2, 'claude_code', 'model', 'host', 'os', 'offline',
                        '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z')",
                    [id, mode],
                )
                .unwrap();
                Ok(())
            })
            .await
            .unwrap();
    }

    /// Registers an idle daemon worker with an attached outbound channel.
    async fn worker(&self, id: &str) -> (ActorContext, WorkerOutboundReceiver) {
        self.seed_worker(id, "daemon").await;
        self.connect(id).await
    }

    async fn connect(&self, id: &str) -> (ActorContext, WorkerOutboundReceiver) {
        let session = self
            .state
            .auth
            .establish_worker_session(id, id, Some(&self.worker_token), None)
            .await
            .unwrap();
        let outbound = self
            .state
            .dispatch
            .attach_worker_channel(id, &session.connection_id, CancellationToken::new())
            .await
            .unwrap();
        let actor = ActorContext::Worker {
            worker_id: id.to_owned(),
            connection_id: session.connection_id,
            conn_epoch: session.conn_epoch,
        };
        (actor, outbound)
    }

    async fn listen(&self, id: &str, to_workers: bool) {
        self.set(SetAmbientWorkerRequest {
            worker_id: id.to_owned(),
            listen_worker_messages: Some(to_workers),
            debounce_ms: Some(500),
            ..SetAmbientWorkerRequest::default()
        })
        .await
        .unwrap();
    }

    async fn set(
        &self,
        req: SetAmbientWorkerRequest,
    ) -> Result<AmbientWorkersResponse, nexus_protocol::DomainError> {
        self.state
            .ambient
            .set_worker(&admin(), "general", req)
            .await
    }

    async fn budget(&self, turn_budget: u32) {
        self.state
            .room
            .set_room_budget(&admin(), "general", SetRoomBudgetRequest { turn_budget })
            .await
            .unwrap();
    }

    async fn post(&self, actor: &ActorContext, body: &str) -> MessageDto {
        self.state
            .room
            .post_message(
                actor,
                "general",
                PostMessageRequest {
                    body_md: body.to_owned(),
                    thread_id: None,
                    attachment_ids: Vec::new(),
                },
            )
            .await
            .unwrap()
    }

    async fn reserve(&self, trigger: &MessageDto, due: &[&str]) -> Vec<String> {
        let revision = self
            .state
            .dispatch
            .kill_switch_state()
            .await
            .unwrap()
            .revision;
        let due: BTreeSet<String> = due.iter().map(|id| (*id).to_owned()).collect();
        match self
            .state
            .ambient
            .reserve_due(&trigger.message_id, due, revision, false)
            .await
            .unwrap()
        {
            AmbientReservation::Settled { reserved, .. } => reserved,
            AmbientReservation::StaleKillSwitch => panic!("unexpected stale Kill Switch state"),
        }
    }

    async fn scalar<T>(&self, sql: &'static str, arg: &str) -> T
    where
        T: rusqlite::types::FromSql + Send + 'static,
    {
        let arg = arg.to_owned();
        self.state
            .store
            .read(move |conn| Ok(conn.query_row(sql, [arg], |r| r.get(0)).unwrap()))
            .await
            .unwrap()
    }

    /// `(auto_fanout_used of the trigger, auto_turn_count of the room)`.
    async fn spent(&self, trigger: &MessageDto) -> (i64, i64) {
        (
            self.scalar(
                "SELECT auto_fanout_used FROM messages WHERE message_id = ?1",
                &trigger.message_id,
            )
            .await,
            self.scalar(
                "SELECT auto_turn_count FROM rooms WHERE room_id = ?1",
                "general",
            )
            .await,
        )
    }

    /// Ambient runs as `worker status error`, in creation order.
    async fn runs(&self) -> Vec<String> {
        self.state
            .store
            .read(|conn| {
                let mut stmt = conn
                    .prepare(
                        "SELECT worker_id || ' ' || status || ' ' || COALESCE(error_message, '-')
                         FROM worker_runs WHERE trigger_kind = 'ambient' ORDER BY run_id",
                    )
                    .unwrap();
                Ok(stmt
                    .query_map([], |r| r.get(0))
                    .unwrap()
                    .map(Result::unwrap)
                    .collect())
            })
            .await
            .unwrap()
    }

    async fn update_worker_b(&self, assignment: &str) {
        let sql = format!("UPDATE workers SET {assignment} WHERE worker_id = 'b'");
        self.state
            .store
            .write(move |tx| {
                assert_eq!(tx.execute(&sql, []).unwrap(), 1);
                Ok(())
            })
            .await
            .unwrap();
    }

    async fn kill(&self) {
        self.state
            .dispatch
            .trigger_kill_switch(&admin(), room_kill())
            .await
            .unwrap();
    }

    async fn resume(&self) {
        self.state
            .dispatch
            .resume_kill_switch(
                &admin(),
                ResumeKillSwitchRequest {
                    scope: KillSwitchScope::Room,
                    room_id: Some("general".to_owned()),
                },
            )
            .await
            .unwrap();
    }
}

fn room_kill() -> KillSwitchRequest {
    KillSwitchRequest {
        scope: KillSwitchScope::Room,
        room_id: Some("general".to_owned()),
        reason: None,
    }
}

fn setting(worker_id: &str) -> SetAmbientWorkerRequest {
    SetAmbientWorkerRequest {
        worker_id: worker_id.to_owned(),
        ..SetAmbientWorkerRequest::default()
    }
}

#[tokio::test]
async fn settings_take_defaults_merge_changes_and_cap_enabled_listeners() {
    let hub = Hub::new().await;
    for id in ["a", "b", "c", "d"] {
        hub.seed_worker(id, "daemon").await;
    }
    hub.seed_worker("mcp", "mcp_only").await;
    let mut events = hub.state.events.subscribe_events().unwrap();

    let created = &hub.set(setting("a")).await.unwrap().workers[0];
    assert!(created.enabled && !created.listen_worker_messages);
    assert_eq!((created.debounce_ms, created.cooldown_sec), (1500, 15));
    assert_eq!(created.interjection_policy_md, "");
    assert_eq!(created.updated_by_human_id, "admin");

    hub.set(SetAmbientWorkerRequest {
        debounce_ms: Some(500),
        interjection_policy_md: Some("Only security".to_owned()),
        ..setting("a")
    })
    .await
    .unwrap();
    let merged = &hub
        .set(SetAmbientWorkerRequest {
            cooldown_sec: Some(300),
            ..setting("a")
        })
        .await
        .unwrap()
        .workers[0];
    assert_eq!((merged.debounce_ms, merged.cooldown_sec), (500, 300));
    assert_eq!(merged.interjection_policy_md, "Only security");

    hub.set(setting("b")).await.unwrap();
    hub.set(setting("c")).await.unwrap();
    let invalid = [
        setting("d"),
        setting("mcp"),
        SetAmbientWorkerRequest {
            debounce_ms: Some(499),
            ..setting("a")
        },
        SetAmbientWorkerRequest {
            debounce_ms: Some(10_001),
            ..setting("a")
        },
        SetAmbientWorkerRequest {
            cooldown_sec: Some(4),
            ..setting("a")
        },
        SetAmbientWorkerRequest {
            cooldown_sec: Some(301),
            ..setting("a")
        },
        SetAmbientWorkerRequest {
            interjection_policy_md: Some("x".repeat(8 * 1024 + 1)),
            ..setting("a")
        },
    ];
    for req in invalid {
        let err = hub.set(req.clone()).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::ErrValidation, "{req:?}");
    }
    let missing = hub.set(setting("ghost")).await.unwrap_err();
    assert_eq!(missing.code, ErrorCode::ErrNotFound);

    // A disabled fourth listener is allowed, and takes a slot only once one is free.
    let off = SetAmbientWorkerRequest {
        enabled: Some(false),
        ..setting("d")
    };
    assert_eq!(hub.set(off).await.unwrap().workers.len(), 4);
    let on = SetAmbientWorkerRequest {
        enabled: Some(true),
        ..setting("d")
    };
    assert!(hub.set(on.clone()).await.is_err());
    hub.state
        .ambient
        .remove_worker(&admin(), "general", "a")
        .await
        .unwrap();
    hub.set(on).await.unwrap();
    let again = hub
        .state
        .ambient
        .remove_worker(&admin(), "general", "a")
        .await
        .unwrap_err();
    assert_eq!(again.code, ErrorCode::ErrNotFound);

    let room = hub.state.room.get_room(&admin(), "general").await.unwrap();
    assert_eq!(room.ambient_worker_ids, ["b", "c", "d"]);
    assert_eq!(room.ambient_worker_count, 3);
    let mut last = None;
    while let Ok(event) = events.try_recv() {
        if let DomainEvent::AmbientUpdated {
            ambient_worker_ids, ..
        } = event
        {
            last = Some(ambient_worker_ids);
        }
    }
    assert_eq!(last.unwrap(), ["b", "c", "d"]);
}

#[tokio::test]
async fn human_trigger_reaches_idle_listeners_without_spending_budget() {
    let hub = Hub::new().await;
    let mut channels = Vec::new();
    for id in ["a", "b", "c"] {
        channels.push(hub.worker(id).await);
        hub.listen(id, false).await;
    }
    // The mentioned worker already has its run and is not asked twice.
    let trigger = hub.post(&admin(), "What broke? @b").await;
    assert_eq!(hub.reserve(&trigger, &["a", "b", "c"]).await, ["a", "c"]);
    assert_eq!(hub.spent(&trigger).await, (0, 0));
    assert!(hub.reserve(&trigger, &["a", "b", "c"]).await.is_empty());
    assert_eq!(hub.runs().await, ["a queued -", "c queued -"]);
}

#[tokio::test]
async fn separate_timers_share_the_fanout_left_by_direct_mentions() {
    let hub = Hub::new().await;
    let (sender, _keep) = hub.worker("sender").await;
    let mut channels = Vec::new();
    for id in ["m1", "m2", "m3", "x", "y"] {
        channels.push(hub.worker(id).await);
    }
    hub.listen("x", true).await;
    hub.listen("y", true).await;
    hub.budget(50).await;

    let three = hub.post(&sender, "@m1 @m2 @m3 please check").await;
    assert_eq!(hub.spent(&three).await, (3, 3));
    assert_eq!(hub.reserve(&three, &["y"]).await, ["y"]);
    assert!(hub.reserve(&three, &["x"]).await.is_empty());
    assert_eq!(hub.spent(&three).await, (4, 4));

    let four = hub.post(&sender, "@m1 @m2 @m3 @y again").await;
    assert_eq!(hub.spent(&four).await.0, 4);
    assert!(hub.reserve(&four, &["x", "y"]).await.is_empty());
}

#[tokio::test]
async fn worker_trigger_spends_exactly_the_selected_count() {
    // (remaining budget, listeners that accept worker messages, expected selection)
    let cases: [(u32, &[&str], &[&str]); 6] = [
        (0, &["a", "b", "c"], &[]),
        (1, &["a", "b", "c"], &["a"]),
        (3, &["a", "b", "c"], &["a", "b", "c"]),
        (3, &["b"], &["b"]),
        (3, &[], &[]),
        (50, &["a", "b", "c"], &["a", "b", "c"]),
    ];
    for (remaining, listening, expected) in cases {
        let hub = Hub::new().await;
        let (sender, _keep) = hub.worker("sender").await;
        let mut channels = Vec::new();
        for id in ["a", "b", "c"] {
            channels.push(hub.worker(id).await);
            hub.listen(id, listening.contains(&id)).await;
        }
        hub.budget(remaining).await;
        let trigger = hub.post(&sender, "Build finished").await;
        let selected = hub.reserve(&trigger, &["a", "b", "c"]).await;
        assert_eq!(selected, expected, "budget {remaining}, {listening:?}");
        let count = i64::try_from(expected.len()).unwrap();
        assert_eq!(hub.spent(&trigger).await, (count, count));

        let notices: i64 = hub
            .scalar(
                "SELECT COUNT(*) FROM messages WHERE sender_type = 'system'
                 AND body_md LIKE ?1",
                "Turn budget reached%",
            )
            .await;
        let reached = !expected.is_empty() && expected.len() == remaining as usize;
        assert_eq!(notices, i64::from(reached), "budget {remaining}");
    }
}

#[tokio::test]
async fn reservation_rechecks_every_condition_when_the_window_ends() {
    let hub = Hub::new().await;
    let (a, _a_rx) = hub.worker("a").await;
    let (_, _b_rx) = hub.worker("b").await;
    hub.listen("a", true).await;
    hub.listen("b", true).await;

    // Authors never answer themselves.
    let own = hub.post(&a, "I am done").await;
    assert!(hub.reserve(&own, &["a"]).await.is_empty());

    // A newer message replaces the trigger; system messages do not.
    let old = hub.post(&admin(), "first").await;
    let new = hub.post(&admin(), "second").await;
    assert!(hub.reserve(&old, &["b"]).await.is_empty());

    // Disabled after the window opened.
    let toggle = |enabled| SetAmbientWorkerRequest {
        enabled: Some(enabled),
        ..setting("b")
    };
    hub.set(toggle(false)).await.unwrap();
    assert!(hub.reserve(&new, &["b"]).await.is_empty());
    hub.set(toggle(true)).await.unwrap();

    // Not idle, about to hand its context over, or no longer dispatchable.
    for (sql, restore) in [
        ("status = 'busy'", "status = 'idle'"),
        ("handoff_requested = 1", "handoff_requested = 0"),
        ("mode = 'mcp_only'", "mode = 'daemon'"),
    ] {
        hub.update_worker_b(sql).await;
        assert!(hub.reserve(&new, &["b"]).await.is_empty(), "{sql}");
        hub.update_worker_b(restore).await;
    }

    // Cooldown counts from the last posted interjection.
    let stamp = nexus_core::infra::store::format_utc_ts(nexus_core::Clock::now_utc(&*hub.clock));
    hub.state
        .store
        .write(move |tx| {
            tx.execute(
                "UPDATE room_ambient_workers SET last_triggered_at = ?1 WHERE worker_id = 'b'",
                [stamp],
            )
            .unwrap();
            Ok(())
        })
        .await
        .unwrap();
    hub.clock.advance_ms(14_999);
    assert!(hub.reserve(&new, &["b"]).await.is_empty());
    hub.clock.advance_ms(1);

    // Kill Switch, and state read before a transition.
    let before = hub.state.dispatch.kill_switch_state().await.unwrap();
    hub.kill().await;
    assert!(hub.reserve(&new, &["b"]).await.is_empty());
    hub.resume().await;
    let stale = hub
        .state
        .ambient
        .reserve_due(
            &new.message_id,
            BTreeSet::from(["b".to_owned()]),
            before.revision,
            false,
        )
        .await
        .unwrap();
    assert_eq!(stale, AmbientReservation::StaleKillSwitch);
    assert!(hub.runs().await.is_empty());

    assert_eq!(hub.reserve(&new, &["a", "b"]).await, ["a", "b"]);
    // Both now have work, so neither is idle for the next message.
    let next = hub.post(&admin(), "third").await;
    assert!(hub.reserve(&next, &["a", "b"]).await.is_empty());
}

/// Waits for the coordinator's next ambient reservations.
async fn next_ambient_runs(
    events: &mut broadcast::Receiver<DomainEvent>,
    wait: Duration,
) -> Vec<(String, Option<String>)> {
    let mut runs = Vec::new();
    let deadline = tokio::time::Instant::now() + wait;
    while let Ok(event) = tokio::time::timeout_at(deadline, events.recv()).await {
        if let Ok(DomainEvent::WorkerRunUpdated(run)) = event
            && run.trigger_kind == RunTriggerKind::Ambient
            && run.status == WorkerRunStatus::Queued
        {
            runs.push((run.worker_id, run.trigger_message_id));
        }
    }
    runs
}

const WINDOW: Duration = Duration::from_millis(900);

#[tokio::test]
async fn debounce_collapses_a_burst_into_one_run_on_the_last_message() {
    let hub = Hub::new().await;
    let (_, _rx) = hub.worker("a").await;
    hub.listen("a", false).await;
    let _router = build_router(Arc::clone(&hub.state));
    let mut events = hub.state.events.subscribe_events().unwrap();

    hub.post(&admin(), "one").await;
    tokio::time::sleep(Duration::from_millis(250)).await;
    let last = hub.post(&admin(), "two").await;
    // The first message's window would have ended by now.
    let early = next_ambient_runs(&mut events, Duration::from_millis(400)).await;
    assert!(early.is_empty());
    let runs = next_ambient_runs(&mut events, WINDOW).await;
    assert_eq!(runs, [("a".to_owned(), Some(last.message_id))]);
}

#[tokio::test]
async fn listeners_keep_their_own_windows_and_the_last_sender_decides_the_batch() {
    let hub = Hub::new().await;
    let (sender, _keep) = hub.worker("sender").await;
    let mut channels = Vec::new();
    for id in ["fast", "slow", "humans"] {
        channels.push(hub.worker(id).await);
    }
    hub.listen("humans", false).await;
    hub.listen("fast", true).await;
    hub.set(SetAmbientWorkerRequest {
        listen_worker_messages: Some(true),
        debounce_ms: Some(1_000),
        ..setting("slow")
    })
    .await
    .unwrap();
    let _router = build_router(Arc::clone(&hub.state));
    let mut events = hub.state.events.subscribe_events().unwrap();

    hub.post(&admin(), "Deploy?").await;
    let last = hub.post(&sender, "Deployed").await;
    let id = Some(last.message_id.clone());
    let first = next_ambient_runs(&mut events, Duration::from_millis(750)).await;
    assert_eq!(first, [("fast".to_owned(), id.clone())]);
    assert_eq!(hub.spent(&last).await, (1, 1));
    let second = next_ambient_runs(&mut events, WINDOW).await;
    assert_eq!(second, [("slow".to_owned(), id)]);
    assert_eq!(hub.spent(&last).await, (2, 2));
}

#[tokio::test]
async fn thread_messages_and_unwatched_rooms_never_start_a_window() {
    let hub = Hub::new().await;
    let (_, _rx) = hub.worker("a").await;
    let (_, _b_rx) = hub.worker("b").await;
    let (_, _c_rx) = hub.worker("c").await;
    hub.listen("a", true).await;
    hub.state
        .store
        .write(|tx| {
            tx.execute_batch(
                "INSERT INTO threads (thread_id, room_id, kind, title, status, blind_mode,
                    created_by, created_at, updated_at)
                 VALUES ('t', 'general', 'chat', 'T', 'open', 0, 'admin',
                    '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z');
                 INSERT INTO rooms (room_id, name, description, created_at, updated_at)
                 VALUES ('other', 'other', '', '2026-01-01T00:00:00.000Z',
                    '2026-01-01T00:00:00.000Z');",
            )
            .unwrap();
            Ok(())
        })
        .await
        .unwrap();
    let _router = build_router(Arc::clone(&hub.state));
    let mut events = hub.state.events.subscribe_events().unwrap();
    for (room, thread) in [("general", Some("t".to_owned())), ("other", None)] {
        hub.state
            .room
            .post_message(
                &admin(),
                room,
                PostMessageRequest {
                    body_md: "hidden".to_owned(),
                    thread_id: thread,
                    attachment_ids: Vec::new(),
                },
            )
            .await
            .unwrap();
    }
    assert!(next_ambient_runs(&mut events, WINDOW).await.is_empty());

    // The question that opens a thread is on the main timeline but addresses its participants.
    // It neither triggers listeners nor replaces the chat message they are waiting on.
    let chat = hub.post(&admin(), "chat").await;
    hub.state
        .orchestrator
        .create_thread(
            &admin(),
            "general",
            serde_json::from_value(json!({
                "kind": "parallel_ask",
                "prompt_md": "Compare the options",
                "participant_worker_ids": ["b", "c"],
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    let runs = next_ambient_runs(&mut events, WINDOW).await;
    assert_eq!(runs, [("a".to_owned(), Some(chat.message_id))]);
}

#[tokio::test]
async fn kill_switch_drops_open_windows_even_when_resumed_at_once() {
    let hub = Hub::new().await;
    let (_, _rx) = hub.worker("a").await;
    hub.listen("a", false).await;
    let _router = build_router(Arc::clone(&hub.state));
    let mut events = hub.state.events.subscribe_events().unwrap();

    hub.post(&admin(), "before the stop").await;
    hub.kill().await;
    hub.resume().await;
    assert!(next_ambient_runs(&mut events, WINDOW).await.is_empty());

    hub.kill().await;
    hub.post(&admin(), "during the stop").await;
    hub.resume().await;
    assert!(next_ambient_runs(&mut events, WINDOW).await.is_empty());

    let after = hub.post(&admin(), "after").await;
    let runs = next_ambient_runs(&mut events, WINDOW).await;
    assert_eq!(runs, [("a".to_owned(), Some(after.message_id))]);
}

/// A coordinator with listener `a` running on the first message.
struct Answering {
    hub: Hub,
    session: AttachedWorkerSession,
    events: broadcast::Receiver<DomainEvent>,
    run_id: String,
}

impl Answering {
    async fn start() -> Self {
        let hub = Hub::new().await;
        hub.seed_worker("a", "daemon").await;
        let mut session = hub
            .state
            .worker
            .register_and_attach(registration("a", "a"), Some(hub.worker_token.clone()))
            .await
            .unwrap();
        hub.listen("a", false).await;
        let _router = build_router(Arc::clone(&hub.state));
        let mut events = hub.state.events.subscribe_events().unwrap();
        hub.post(&admin(), "first").await;
        assert_eq!(next_ambient_runs(&mut events, WINDOW).await.len(), 1);
        hub.state.worker.drain_next_queued_run("a").await.unwrap();
        let Ok(WorkerServerFrame::DispatchRequest(request)) = session.outbound_rx.try_recv() else {
            panic!("expected the first request");
        };
        Self {
            hub,
            session,
            events,
            run_id: request.run_id,
        }
    }

    async fn finish(&mut self, text: &str) {
        self.hub
            .state
            .worker
            .handle_run_completed(
                &self.session.session,
                RunCompletedPayload {
                    run_id: self.run_id.clone(),
                    conn_epoch: self.session.session.conn_epoch,
                    generation: 1,
                    final_text: text.to_owned(),
                    reasoning_text: None,
                    session_handle: None,
                    context_pct: None,
                    context_metric_kind: None,
                    usage: None,
                    request_handoff: false,
                },
            )
            .await
            .unwrap();
    }

    async fn heard(&mut self) -> Vec<Option<String>> {
        let runs = next_ambient_runs(&mut self.events, WINDOW).await;
        runs.into_iter().map(|(_, trigger)| trigger).collect()
    }
}

#[tokio::test]
async fn a_busy_listener_hears_the_missed_message_once_after_it_finishes() {
    let mut test = Answering::start().await;
    test.hub.post(&admin(), "second").await;
    let latest = test.hub.post(&admin(), "third").await;
    assert!(test.heard().await.is_empty());
    test.finish("[[NO_REPLY]]").await;
    assert_eq!(test.heard().await, [Some(latest.message_id.clone())]);

    // Heard once: finishing that run does not bring the message back.
    test.hub
        .state
        .worker
        .drain_next_queued_run("a")
        .await
        .unwrap();
    let Ok(WorkerServerFrame::DispatchRequest(request)) = test.session.outbound_rx.try_recv()
    else {
        panic!("expected the second request");
    };
    test.run_id = request.run_id;
    test.finish("[[NO_REPLY]]").await;
    assert!(test.heard().await.is_empty());
    assert_eq!(test.hub.spent(&latest).await, (0, 0));
}

#[tokio::test]
async fn a_missed_message_outlives_the_answer_and_waits_for_the_cooldown() {
    let mut test = Answering::start().await;
    let missed = test.hub.post(&admin(), "second").await;
    test.finish("Answer to the first").await;
    test.hub.clock.advance_ms(14_900);
    assert!(test.heard().await.is_empty());
    test.hub.clock.advance_ms(100);
    assert_eq!(test.heard().await, [Some(missed.message_id)]);
}

#[tokio::test]
async fn a_missed_message_is_dropped_by_a_stop_or_when_the_listener_leaves() {
    let mut test = Answering::start().await;
    test.hub.post(&admin(), "second").await;
    test.hub.kill().await;
    test.hub.resume().await;
    assert!(test.heard().await.is_empty());

    let mut test = Answering::start().await;
    test.hub.post(&admin(), "second").await;
    let connection = &test.session.session.connection_id;
    let auth = &test.hub.state.auth;
    auth.disconnect_worker_session(connection).await.unwrap();
    assert!(test.heard().await.is_empty());
    test.hub.connect("a").await;
    assert!(test.heard().await.is_empty());
}

#[tokio::test]
async fn only_human_messages_are_kept_for_a_busy_listener() {
    let mut test = Answering::start().await;
    test.hub
        .set(SetAmbientWorkerRequest {
            listen_worker_messages: Some(true),
            ..setting("a")
        })
        .await
        .unwrap();
    let (sender, _keep) = test.hub.worker("sender").await;
    test.hub.post(&sender, "Deployed").await;
    test.hub.post(&admin(), "@a look at this").await;
    test.hub.post(&sender, "Deployed again").await;
    assert!(test.heard().await.is_empty());
    test.finish("[[NO_REPLY]]").await;
    // The direct mention is still queued, and it is not repeated as an ambient run.
    assert!(test.heard().await.is_empty());
}

/// Commits the steps before the coordinator exists, then replays their events between its
/// subscription and its first look at the database.
#[tokio::test]
async fn events_buffered_during_startup_respect_a_finished_stop() {
    const POST: u8 = 0;
    const KILL: u8 = 1;
    const RESUME: u8 = 2;
    let cases: [(&[u8], usize); 4] = [
        (&[POST], 1),
        (&[POST, KILL, RESUME], 0),
        (&[KILL, POST, RESUME], 0),
        (&[KILL, RESUME, POST], 1),
    ];
    for (steps, expected) in cases {
        let hub = Hub::new().await;
        let (_, _rx) = hub.worker("a").await;
        hub.listen("a", false).await;
        let mut committed = hub.state.events.subscribe_events().unwrap();
        for step in steps {
            match *step {
                POST => drop(hub.post(&admin(), "hello").await),
                KILL => hub.kill().await,
                _ => hub.resume().await,
            }
        }
        let replay: Vec<_> = std::iter::from_fn(|| committed.try_recv().ok()).collect();
        let mut events = hub.state.events.subscribe_events().unwrap();
        // No await until every event is buffered: the coordinator task cannot run in between.
        let _router = build_router(Arc::clone(&hub.state));
        for event in replay {
            hub.state.events.publish(event);
        }
        let runs = next_ambient_runs(&mut events, WINDOW).await;
        assert_eq!(runs.len(), expected, "{steps:?}");
    }
}

#[tokio::test]
async fn lost_events_are_recovered_from_the_database() {
    let events: Arc<dyn EventPublisher> = Arc::new(BroadcastEventPublisher::new(16));
    let hub = Hub::with(HubStore::in_memory().unwrap(), events).await;
    let (_, _rx) = hub.worker("a").await;
    hub.listen("a", false).await;
    hub.post(&admin(), "older than the coordinator").await;
    let _router = build_router(Arc::clone(&hub.state));
    tokio::time::sleep(Duration::from_millis(50)).await;

    // The message is stored without its event, then the channel overflows.
    hub.state
        .store
        .write(|tx| {
            tx.execute(
                "INSERT INTO messages (message_id, room_id, sender_type, sender_id, body_md,
                    created_at)
                 VALUES ('lost', 'general', 'human', 'admin', 'hello',
                    '2026-01-01T00:00:00.000Z')",
                [],
            )
            .unwrap();
            Ok(())
        })
        .await
        .unwrap();
    for _ in 0..40 {
        hub.state.events.publish(DomainEvent::MessageStreamDelta {
            run_id: "r".to_owned(),
            room_id: "general".to_owned(),
            thread_id: None,
            worker_id: "a".to_owned(),
            delta: ".".to_owned(),
        });
    }
    let mut events = hub.state.events.subscribe_events().unwrap();
    let runs = next_ambient_runs(&mut events, WINDOW).await;
    assert_eq!(runs, [("a".to_owned(), Some("lost".to_owned()))]);
}

/// Blocks the store's writer thread right after the first matching event's commit.
struct PauseAt {
    inner: BroadcastEventPublisher,
    matches: fn(&DomainEvent) -> bool,
    pause: StdMutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            std::sync::mpsc::Receiver<()>,
        )>,
    >,
}

impl EventPublisher for PauseAt {
    fn publish(&self, event: DomainEvent) {
        let hit = (self.matches)(&event);
        self.inner.publish(event);
        if hit && let Some((reached, release)) = self.pause.lock().unwrap().take() {
            let _ = reached.send(());
            let _ = release.recv();
        }
    }

    fn subscribe_events(&self) -> Option<broadcast::Receiver<DomainEvent>> {
        self.inner.subscribe_events()
    }
}

/// A hub with one ambient run reserved by a worker message, which spent one unit of each budget.
async fn reserved_hub_paused_at(
    matches: fn(&DomainEvent) -> bool,
) -> (
    Hub,
    MessageDto,
    WorkerOutboundReceiver,
    tokio::sync::oneshot::Receiver<()>,
    std::sync::mpsc::Sender<()>,
) {
    let (reached_tx, reached) = tokio::sync::oneshot::channel();
    let (release, release_rx) = std::sync::mpsc::channel();
    let events: Arc<dyn EventPublisher> = Arc::new(PauseAt {
        inner: BroadcastEventPublisher::new(256),
        matches,
        pause: StdMutex::new(Some((reached_tx, release_rx))),
    });
    let hub = Hub::with(HubStore::in_memory().unwrap(), events).await;
    let (sender, _) = hub.worker("sender").await;
    let (_, outbound) = hub.worker("a").await;
    hub.listen("a", true).await;
    let trigger = hub.post(&sender, "Deployed").await;
    assert_eq!(hub.reserve(&trigger, &["a"]).await, ["a"]);
    (hub, trigger, outbound, reached, release)
}

#[tokio::test]
async fn cancel_committed_first_never_starts_the_worker() {
    let (hub, trigger, mut outbound, reached, release) =
        reserved_hub_paused_at(|e| matches!(e, DomainEvent::KillSwitchChanged { .. })).await;
    let dispatch = hub.state.dispatch.clone();
    let kill =
        tokio::spawn(async move { dispatch.trigger_kill_switch(&admin(), room_kill()).await });
    reached.await.unwrap();

    // Cancelled in SQLite, not yet registered in the outbound gate.
    let worker = hub.state.worker.clone();
    let mut start = tokio::spawn(async move { worker.drain_next_queued_run("a").await });
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut start)
            .await
            .is_err()
    );
    assert!(outbound.try_recv().is_err());
    release.send(()).unwrap();
    assert_eq!(kill.await.unwrap().unwrap().cancelled_runs, 1);
    assert_eq!(start.await.unwrap().unwrap(), DispatchNextOutcome::Empty);
    assert!(outbound.try_recv().is_err());
    assert_eq!(hub.runs().await, ["a cancelled kill_switch"]);
    assert_eq!(hub.spent(&trigger).await, (1, 1));
}

#[tokio::test]
async fn request_queued_first_is_followed_by_its_cancel() {
    let (hub, trigger, mut outbound, reached, release) = reserved_hub_paused_at(
        |e| matches!(e, DomainEvent::WorkerRunUpdated(r) if r.status == WorkerRunStatus::Running),
    )
    .await;
    let worker = hub.state.worker.clone();
    let start = tokio::spawn(async move { worker.drain_next_queued_run("a").await });
    reached.await.unwrap();
    let dispatch = hub.state.dispatch.clone();
    let mut kill =
        tokio::spawn(async move { dispatch.trigger_kill_switch(&admin(), room_kill()).await });
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut kill)
            .await
            .is_err()
    );
    release.send(()).unwrap();
    assert_eq!(
        start.await.unwrap().unwrap(),
        DispatchNextOutcome::Dispatched
    );
    kill.await.unwrap().unwrap();

    let WorkerServerFrame::DispatchRequest(request) = outbound.try_recv().unwrap() else {
        panic!("expected the request first");
    };
    let WorkerServerFrame::DispatchCancel(cancel) = outbound.try_recv().unwrap() else {
        panic!("expected the cancel second");
    };
    assert_eq!(cancel.run_id, request.run_id);
    assert_eq!(cancel.reason, CancelReason::KillSwitch);
    assert_eq!(hub.runs().await, ["a cancelled kill_switch"]);
    assert_eq!(hub.spent(&trigger).await, (1, 1));
}

#[tokio::test]
async fn disconnect_fails_the_unsent_run_once_and_keeps_the_spent_budget() {
    let hub = Hub::new().await;
    let (sender, _keep) = hub.worker("sender").await;
    let (actor, outbound) = hub.worker("a").await;
    hub.listen("a", true).await;
    let trigger = hub.post(&sender, "Deployed").await;
    assert_eq!(hub.reserve(&trigger, &["a"]).await, ["a"]);

    let mut events = hub.state.events.subscribe_events().unwrap();
    let ActorContext::Worker { connection_id, .. } = &actor else {
        unreachable!()
    };
    drop(outbound);
    hub.state
        .auth
        .disconnect_worker_session(connection_id)
        .await
        .unwrap();
    assert_eq!(hub.runs().await, ["a failed ERR_DISPATCH_SEND_FAILED"]);
    let mut failures = 0;
    while let Ok(event) = events.try_recv() {
        if let DomainEvent::WorkerRunUpdated(run) = event {
            failures += usize::from(run.status == WorkerRunStatus::Failed);
        }
    }
    assert_eq!(failures, 1);

    let (_, mut outbound) = hub.connect("a").await;
    let next = hub.state.worker.drain_next_queued_run("a").await.unwrap();
    assert_eq!(next, DispatchNextOutcome::Empty);
    assert!(outbound.try_recv().is_err());
    assert!(hub.reserve(&trigger, &["a"]).await.is_empty());
    assert_eq!(hub.spent(&trigger).await, (1, 1));
}

#[tokio::test]
async fn a_replacing_connection_does_not_inherit_the_unsent_run() {
    let hub = Hub::new().await;
    let (sender, _keep) = hub.worker("sender").await;
    let (_, _old) = hub.worker("a").await;
    hub.listen("a", true).await;
    let trigger = hub.post(&sender, "Deployed").await;
    assert_eq!(hub.reserve(&trigger, &["a"]).await, ["a"]);

    // The same instance registers again before the hub noticed that the old socket is gone.
    let mut events = hub.state.events.subscribe_events().unwrap();
    let mut session = hub
        .state
        .worker
        .register_and_attach(registration("a", "a"), Some(hub.worker_token.clone()))
        .await
        .unwrap();
    let next = hub.state.worker.drain_next_queued_run("a").await.unwrap();
    assert_eq!(next, DispatchNextOutcome::Empty);
    assert!(session.outbound_rx.try_recv().is_err());
    assert_eq!(hub.runs().await, ["a failed ERR_DISPATCH_SEND_FAILED"]);
    assert_eq!(hub.spent(&trigger).await, (1, 1));
    let mut failures = 0;
    while let Ok(event) = events.try_recv() {
        if let DomainEvent::WorkerRunUpdated(run) = event {
            failures += usize::from(run.status == WorkerRunStatus::Failed);
        }
    }
    assert_eq!(failures, 1);

    // A direct mention waiting for the worker survives the same replacement.
    hub.post(&admin(), "@a please check").await;
    let mut session = hub
        .state
        .worker
        .register_and_attach(registration("a", "a"), Some(hub.worker_token.clone()))
        .await
        .unwrap();
    let next = hub.state.worker.drain_next_queued_run("a").await.unwrap();
    assert_eq!(next, DispatchNextOutcome::Dispatched);
    assert!(session.outbound_rx.try_recv().is_ok());
}

#[tokio::test]
async fn restart_cancels_the_reserved_run_once_and_does_not_repeat_it() {
    let hub = Hub::new().await;
    let (sender, _keep) = hub.worker("sender").await;
    let (_, _rx) = hub.worker("a").await;
    hub.listen("a", true).await;
    let trigger = hub.post(&sender, "Deployed").await;
    assert_eq!(hub.reserve(&trigger, &["a"]).await, ["a"]);

    let now = nexus_core::Clock::now_utc(&*hub.clock);
    hub.state.store.recover_on_boot(now).await.unwrap();
    assert_eq!(hub.runs().await, ["a cancelled ERR_HUB_RESTARTED"]);
    let (_, _rx) = hub.connect("a").await;
    assert!(hub.reserve(&trigger, &["a"]).await.is_empty());
    assert_eq!(hub.runs().await.len(), 1);
    assert_eq!(hub.spent(&trigger).await, (1, 1));
}

fn registration(worker_id: &str, instance_id: &str) -> WorkerRegisterPayload {
    WorkerRegisterPayload {
        worker_id: worker_id.to_owned(),
        display_name: "A".to_owned(),
        mode: WorkerMode::Daemon,
        adapter_kind: AdapterKind::ClaudeCode,
        model_id: "model".to_owned(),
        supports_readonly_plan: false,
        host_name: "host".to_owned(),
        os_arch: "os".to_owned(),
        worktree_path: None,
        instance_id: instance_id.to_owned(),
        takeover_ticket: None,
        active_run_ids: Vec::new(),
    }
}

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn open_socket(url: &str, token: &SecretToken) -> Socket {
    let mut request = url.into_client_request().unwrap();
    request.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", token.expose()).parse().unwrap(),
    );
    tokio_tungstenite::connect_async(request).await.unwrap().0
}

async fn next_frame<T: serde::de::DeserializeOwned>(socket: &mut Socket) -> T {
    let read = async {
        loop {
            if let WsMessage::Text(text) = socket.next().await.unwrap().unwrap() {
                return serde_json::from_str(&text).unwrap();
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(5), read)
        .await
        .expect("frame in time")
}

async fn send(socket: &mut Socket, frame: &WorkerClientFrame) {
    let text = serde_json::to_string(frame).unwrap();
    socket.send(WsMessage::Text(text.into())).await.unwrap();
}

async fn next_dispatch(socket: &mut Socket) -> DispatchRequestPayload {
    loop {
        if let WorkerServerFrame::DispatchRequest(request) = next_frame(socket).await {
            return request;
        }
    }
}

/// UI frames up to the finished state of `run_id`.
async fn ui_until_finished(ui: &mut Socket, run_id: &str) -> Vec<UiServerFrame> {
    let mut seen = Vec::new();
    loop {
        let frame: UiServerFrame = next_frame(ui).await;
        let done = matches!(&frame, UiServerFrame::WorkerRunUpdated(run)
            if run.run_id == run_id && run.finished_at.is_some());
        seen.push(frame);
        if done {
            return seen;
        }
    }
}

#[tokio::test]
async fn connected_worker_stays_silent_interjects_and_fails_without_chat_noise() {
    let clock = Arc::new(OffsetClock::new(0));
    let state = Arc::new(AppState::new(
        HubConfig::default(),
        Arc::new(HubStore::in_memory().unwrap()),
        clock.clone(),
        Arc::new(BroadcastEventPublisher::new(256)),
    ));
    let boot = state.auth.bootstrap().await.unwrap();
    let (admin_token, worker_token) = (
        boot.initial_admin_token.unwrap(),
        boot.initial_worker_token.unwrap(),
    );
    let server = BoundHubServer::bind("127.0.0.1", 0, build_router(Arc::clone(&state)), None)
        .await
        .unwrap();
    let addr = server.local_addr();
    let shutdown = CancellationToken::new();
    let serving = tokio::spawn(server.serve_until(shutdown.clone()));

    let mut worker = open_socket(&format!("ws://{addr}/ws/worker"), &worker_token).await;
    let register = WorkerClientFrame::Register(registration("a", &new_uuid_v7()));
    send(&mut worker, &register).await;
    let WorkerServerFrame::Registered(registered) = next_frame(&mut worker).await else {
        panic!("expected registration");
    };
    let mut ui = open_socket(&format!("ws://{addr}/ws/ui"), &admin_token).await;

    let http = reqwest::Client::new();
    let path = format!("http://{addr}/api/v1/admin/rooms/general/ambient-workers");
    let call = async |method: Method, query: &str, token: &SecretToken, body: Value| {
        http.request(method, format!("{path}{query}"))
            .bearer_auth(token.expose())
            .json(&body)
            .send()
            .await
            .unwrap()
    };
    let member = state
        .auth
        .create_human(
            &admin(),
            CreateHumanRequest {
                human_id: "bob".to_owned(),
                display_name: "Bob".to_owned(),
                role: HumanRole::Member,
            },
        )
        .await
        .unwrap()
        .token;
    let change = json!({ "worker_id": "a", "debounce_ms": 500, "cooldown_sec": 5 });
    for method in [Method::GET, Method::PUT, Method::DELETE] {
        for (token, code) in [
            (&member, ErrorCode::ErrAdminPrivilegeRequired),
            (&worker_token, ErrorCode::ErrHumanPrivilegeRequired),
        ] {
            let res = call(method.clone(), "?worker_id=a", token, change.clone()).await;
            assert_eq!(res.status(), StatusCode::FORBIDDEN);
            assert_eq!(res.json::<ErrorEnvelope>().await.unwrap().error.code, code);
        }
    }
    let saved = call(Method::PUT, "", &admin_token, change).await;
    assert_eq!(saved.status(), StatusCode::OK);
    let saved: AmbientWorkersResponse = saved.json().await.unwrap();
    assert_eq!(saved.workers[0].debounce_ms, 500);

    let post = async |body: &str| {
        state
            .room
            .post_message(
                &admin(),
                "general",
                PostMessageRequest {
                    body_md: body.to_owned(),
                    thread_id: None,
                    attachment_ids: Vec::new(),
                },
            )
            .await
            .unwrap()
    };
    let delta = |request: &DispatchRequestPayload, delta: &str| WorkerClientFrame::RunStreamDelta {
        run_id: request.run_id.clone(),
        conn_epoch: registered.conn_epoch,
        generation: request.generation,
        delta: delta.to_owned(),
    };
    let complete = |request: &DispatchRequestPayload, text: &str| {
        WorkerClientFrame::RunCompleted(RunCompletedPayload {
            run_id: request.run_id.clone(),
            conn_epoch: registered.conn_epoch,
            generation: request.generation,
            final_text: text.to_owned(),
            reasoning_text: None,
            session_handle: None,
            context_pct: None,
            context_metric_kind: None,
            usage: None,
            request_handoff: false,
        })
    };

    // Silence, streamed in pieces: no delta and no message reaches the UI.
    post("Lunch?").await;
    let silent = next_dispatch(&mut worker).await;
    assert_eq!(silent.trigger_kind, RunTriggerKind::Ambient);
    assert_eq!(silent.prompt_md, "Lunch?");
    assert!(silent.ambient_policy_md.is_some_and(|p| !p.is_empty()));
    let silent = DispatchRequestPayload {
        ambient_policy_md: None,
        ..silent
    };
    for part in ["[[NO_", "REPLY]]"] {
        send(&mut worker, &delta(&silent, part)).await;
    }
    send(&mut worker, &complete(&silent, " [[NO_REPLY]]\n")).await;
    let seen = ui_until_finished(&mut ui, &silent.run_id).await;
    assert!(
        seen.iter()
            .any(|f| matches!(f, UiServerFrame::AmbientUpdated {
        ambient_worker_ids, ..
    } if ambient_worker_ids == &["a"]))
    );
    let UiServerFrame::WorkerRunUpdated(run) = seen.last().unwrap() else {
        unreachable!()
    };
    assert!(run.suppressed_no_reply && run.result_message_id.is_none());
    assert_quiet(&seen);

    // Silence does not start the cooldown, so the next message is heard at once.
    post("Is port 80 open?").await;
    let answer = next_dispatch(&mut worker).await;
    send(&mut worker, &delta(&answer, "It is")).await;
    send(&mut worker, &complete(&answer, "It is closed.")).await;
    let seen = ui_until_finished(&mut ui, &answer.run_id).await;
    assert!(
        !seen
            .iter()
            .any(|f| matches!(f, UiServerFrame::MessageStreamDelta { .. }))
    );
    assert!(
        seen.iter()
            .any(|f| matches!(f, UiServerFrame::MessageCreated(m) if m.body_md == "It is closed." && m.is_interjection))
    );
    let settings: AmbientWorkersResponse = call(Method::GET, "", &admin_token, json!({}))
        .await
        .json()
        .await
        .unwrap();
    assert!(settings.workers[0].last_triggered_at.is_some());

    let page = state
        .room
        .list_messages(&admin(), "general", MessageListQuery::default())
        .await
        .unwrap();
    let marked: Vec<_> = page
        .messages
        .iter()
        .filter(|m| m.is_interjection)
        .map(|m| m.body_md.as_str())
        .collect();
    assert_eq!(marked, ["It is closed."]);

    // After the cooldown, a failure is recorded in the run history only.
    clock.shift_ms(5_000);
    post("And port 443?").await;
    let broken = next_dispatch(&mut worker).await;
    let failure = WorkerClientFrame::RunFailed {
        run_id: broken.run_id.clone(),
        conn_epoch: registered.conn_epoch,
        generation: broken.generation,
        error_message: "model server is down".to_owned(),
    };
    send(&mut worker, &failure).await;
    let seen = ui_until_finished(&mut ui, &broken.run_id).await;
    assert_quiet(&seen);

    shutdown.cancel();
    drop((worker, ui));
    serving.await.unwrap().unwrap();
}

/// Nothing but the Human's own message appeared in the room.
fn assert_quiet(seen: &[UiServerFrame]) {
    for frame in seen {
        match frame {
            UiServerFrame::MessageStreamDelta { .. } => panic!("streamed: {frame:?}"),
            UiServerFrame::MessageCreated(message) => assert_eq!(message.sender_id, "admin"),
            _ => {}
        }
    }
}
