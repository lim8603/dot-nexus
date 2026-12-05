//! End-to-end `AgentDaemon` <-> Hub (`BoundHubServer`) lifecycle tests (`TASK-009`, `US-005`):
//! - Mention dispatch -> streaming delta -> completion & failure isolation (`US-005 AC-3`)
//! - Graceful reconnect within `disconnect_grace` rebinding in-flight and buffered runs (`REQ-003 R6`)
//! - Reconnect reconciliation killing `cancelled_run_ids` / `unknown_run_ids`
//! - Local `disconnect_grace` deadman timer cancelling active adapter runs (`REQ-002 R7`)
//! - `cancelled_run_ids` tombstone cache discarding late `dispatch.request` with 0 adapter calls (`REQ-009 R2`)
//! - WSS TLS verification via `--tls-ca` and `--tls-pin` (and wrong-pin rejection, `R11`)

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use nexus_agent::{
    AdapterError, AdapterEvent, AdapterInvokeRequest, AdapterInvokeResult, AgentAdapter,
    AgentDaemon, AgentDaemonConfig,
};
use nexus_core::domain::model::{ActorContext, HubConfig};
use nexus_core::infra::fs::NexusDataDir;
use nexus_core::infra::store::HubStore;
use nexus_core::infra::tls::{TlsConfig, prepare_tls_runtime};
use nexus_core::{AppState, BoundHubServer, build_router};
use nexus_protocol::ws::{
    CancelReason, DispatchCancelPayload, DispatchRequestPayload, WorkerClientFrame,
    WorkerRegisteredPayload, WorkerServerFrame,
};
use nexus_protocol::{
    AdapterKind, ContextMetric, ExecutionMode, HumanRole, KillSwitchRequest, KillSwitchScope,
    KillSwitchStateDto, PostMessageRequest, RunTriggerKind, SecretToken, TokenUsage, WorkerStatus,
    new_uuid_v7,
};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_util::sync::CancellationToken;

fn make_temp_dir(prefix: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("{prefix}-{}", new_uuid_v7()));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn admin_actor() -> ActorContext {
    ActorContext::Human {
        human_id: "admin".to_owned(),
        display_name: "Admin".to_owned(),
        role: HumanRole::Admin,
    }
}

/// Controllable TCP proxy allowing tests to drop & restore the TCP connection between `AgentDaemon`
/// and `BoundHubServer` cleanly while keeping the Hub process & SQLite state untouched.
struct ControllableTcpProxy {
    local_addr: SocketAddr,
    drop_current: Arc<Notify>,
    accept_enabled: Arc<std::sync::atomic::AtomicBool>,
    shutdown: CancellationToken,
    handle: tokio::task::JoinHandle<()>,
}

impl ControllableTcpProxy {
    async fn start(upstream: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind proxy listener");
        let local_addr = listener.local_addr().expect("proxy addr");
        let drop_current = Arc::new(Notify::new());
        let accept_enabled = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let shutdown = CancellationToken::new();

        let drop_clone = Arc::clone(&drop_current);
        let accept_clone = Arc::clone(&accept_enabled);
        let shutdown_clone = shutdown.clone();

        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    () = shutdown_clone.cancelled() => break,
                    res = listener.accept() => {
                        let Ok((mut inbound, _)) = res else { break };
                        if !accept_clone.load(Ordering::SeqCst) {
                            drop(inbound);
                            continue;
                        }
                        let Ok(mut outbound) = tokio::net::TcpStream::connect(upstream).await else {
                            drop(inbound);
                            continue;
                        };
                        let conn_drop = Arc::clone(&drop_clone);
                        let conn_shutdown = shutdown_clone.clone();
                        tokio::spawn(async move {
                            tokio::select! {
                                _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound) => {}
                                () = conn_drop.notified() => {}
                                () = conn_shutdown.cancelled() => {}
                            }
                        });
                    }
                }
            }
        });

        Self {
            local_addr,
            drop_current,
            accept_enabled,
            shutdown,
            handle,
        }
    }

    fn sever_and_pause(&self) {
        self.accept_enabled.store(false, Ordering::SeqCst);
        self.drop_current.notify_waiters();
    }

    fn resume_accepting(&self) {
        self.accept_enabled.store(true, Ordering::SeqCst);
    }

    async fn stop(self) {
        self.shutdown.cancel();
        self.drop_current.notify_waiters();
        let _ = self.handle.await;
    }
}

/// Controllable mock `AgentAdapter` for deterministic streaming, failure, gating, and cancel tests.
enum ScriptedBehavior {
    ImmediateSuccess {
        deltas: Vec<String>,
        final_text: String,
    },
    ImmediateFailure(String),
    Gated {
        started_tx: oneshot::Sender<String>,
        release_rx: oneshot::Receiver<Result<String, String>>,
        cancelled_tx: Option<oneshot::Sender<()>>,
    },
}

struct ScriptedAdapter {
    invocations: Arc<AtomicUsize>,
    invoked_run_ids: Arc<Mutex<Vec<String>>>,
    queue: Mutex<std::collections::VecDeque<ScriptedBehavior>>,
}

impl ScriptedAdapter {
    fn new(behaviors: Vec<ScriptedBehavior>) -> Self {
        Self {
            invocations: Arc::new(AtomicUsize::new(0)),
            invoked_run_ids: Arc::new(Mutex::new(Vec::new())),
            queue: Mutex::new(behaviors.into()),
        }
    }
}

#[async_trait]
impl AgentAdapter for ScriptedAdapter {
    fn kind(&self) -> AdapterKind {
        AdapterKind::ClaudeCode
    }

    fn model_id(&self) -> &str {
        "claude-test-model"
    }

    fn supports_enforced_readonly_plan(&self) -> bool {
        true
    }

    async fn invoke(
        &self,
        req: AdapterInvokeRequest,
        cancel: CancellationToken,
        events: mpsc::Sender<AdapterEvent>,
    ) -> Result<AdapterInvokeResult, AdapterError> {
        self.invocations.fetch_add(1, Ordering::SeqCst);
        self.invoked_run_ids
            .lock()
            .expect("lock")
            .push(req.run_id.clone());

        let behavior = self
            .queue
            .lock()
            .expect("lock")
            .pop_front()
            .unwrap_or_else(|| ScriptedBehavior::ImmediateSuccess {
                deltas: Vec::new(),
                final_text: format!("ack: {}", req.run_id),
            });

        match behavior {
            ScriptedBehavior::ImmediateSuccess { deltas, final_text } => {
                for d in deltas {
                    let _ = events.send(AdapterEvent::OutputDelta(d)).await;
                }
                Ok(AdapterInvokeResult {
                    final_text,
                    reasoning_text: None,
                    session_handle: Some("sess-ok".to_owned()),
                    usage: Some(TokenUsage {
                        input_tokens: 120,
                        output_tokens: 45,
                        cache_creation_input_tokens: 0,
                        cache_read_input_tokens: 0,
                    }),
                    context_metric: ContextMetric::Exact { pct: 12.0 },
                })
            }
            ScriptedBehavior::ImmediateFailure(msg) => Err(AdapterError::BackendFailure(msg)),
            ScriptedBehavior::Gated {
                started_tx,
                release_rx,
                cancelled_tx,
            } => {
                let _ = started_tx.send(req.run_id.clone());
                tokio::select! {
                    () = cancel.cancelled() => {
                        if let Some(tx) = cancelled_tx {
                            let _ = tx.send(());
                        }
                        Err(AdapterError::Cancelled("cancelled via token".to_owned()))
                    }
                    res = release_rx => {
                        match res {
                            Ok(Ok(text)) => Ok(AdapterInvokeResult {
                                final_text: text,
                                reasoning_text: None,
                                session_handle: Some("sess-rebound".to_owned()),
                                usage: None,
                                context_metric: ContextMetric::Estimated { pct: 18.0, turns: 2 },
                            }),
                            Ok(Err(err)) => Err(AdapterError::BackendFailure(err)),
                            Err(_) => Err(AdapterError::BackendFailure("gate closed".to_owned())),
                        }
                    }
                }
            }
        }
    }
}

async fn start_hub_for_daemon() -> (
    Arc<AppState>,
    SocketAddr,
    SecretToken,
    CancellationToken,
    tokio::task::JoinHandle<()>,
    PathBuf,
) {
    let data_dir = make_temp_dir("dot-nexus-daemon-hub");
    let store = HubStore::in_memory().expect("in-memory store");
    let config = HubConfig {
        data_dir: data_dir.clone(),
        bind_host: "127.0.0.1".to_owned(),
        auth_enabled: true,
        tls_enabled: false,
        is_up_mode: true,
        save_tokens: false,
        allow_insecure_http: false,
        ..HubConfig::default()
    };
    let (state, _publisher) = AppState::with_defaults(config, store);
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_token = boot.initial_worker_token.expect("worker token");
    let state = Arc::new(state);
    let router = build_router(Arc::clone(&state));
    let server = BoundHubServer::bind("127.0.0.1", 0, router, None)
        .await
        .expect("bind");
    let addr = server.local_addr();
    let shutdown = CancellationToken::new();
    let shutdown_task = shutdown.clone();
    let handle = tokio::spawn(async move {
        let _ = server.serve_until(shutdown_task).await;
    });
    (state, addr, worker_token, shutdown, handle, data_dir)
}

async fn wait_for_daemon_connected(
    rx: &mut tokio::sync::watch::Receiver<nexus_agent::DaemonStateSnapshot>,
    min_epoch: u64,
) -> nexus_agent::DaemonStateSnapshot {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let snap = rx.borrow().clone();
            if snap.connected && snap.conn_epoch >= min_epoch {
                return snap;
            }
            rx.changed().await.expect("state channel alive");
        }
    })
    .await
    .expect("timed out waiting for daemon connected")
}

async fn wait_for_room_message_containing(
    state: &Arc<AppState>,
    room_id: &str,
    needle: &str,
) -> nexus_protocol::MessageDto {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let page = state
                .room
                .list_messages(&admin_actor(), room_id, Default::default())
                .await
                .expect("list messages");
            if let Some(m) = page
                .messages
                .into_iter()
                .find(|m| m.body_md.contains(needle))
            {
                return m;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("timed out waiting for room message")
}

#[tokio::test]
async fn daemon_end_to_end_mention_streaming_completion_and_failure_isolation() {
    let (state, hub_addr, worker_token, hub_shutdown, hub_handle, data_dir) =
        start_hub_for_daemon().await;
    let worktree = make_temp_dir("dot-nexus-wt-e2e");

    let adapter = Arc::new(ScriptedAdapter::new(vec![
        ScriptedBehavior::ImmediateSuccess {
            deltas: vec!["chunk-1 ".to_owned(), "chunk-2".to_owned()],
            final_text: "chunk-1 chunk-2 done!".to_owned(),
        },
        ScriptedBehavior::ImmediateFailure("simulated cli exit code 1".to_owned()),
        ScriptedBehavior::ImmediateSuccess {
            deltas: Vec::new(),
            final_text: "still alive after failure".to_owned(),
        },
    ]));

    let mut cfg = AgentDaemonConfig::with_defaults(
        format!("http://{hub_addr}"),
        "claude-desk",
        AdapterKind::ClaudeCode,
        &worktree,
    );
    cfg.worker_token = Some(worker_token);
    cfg.heartbeat_interval = Duration::from_secs(30);

    let daemon = AgentDaemon::with_adapter(cfg, adapter.clone());
    let mut state_rx = daemon.subscribe_state();
    let daemon_shutdown = CancellationToken::new();
    let daemon_handle = {
        let d = daemon.clone();
        let s = daemon_shutdown.clone();
        tokio::spawn(async move { d.run_until(s).await })
    };

    let snap = wait_for_daemon_connected(&mut state_rx, 1).await;
    assert_eq!(snap.conn_epoch, 1);

    // Subscribe to domain events to verify streaming deltas are emitted to UI bus.
    let mut events_rx = state.events.subscribe_events().expect("broadcast rx");

    // 1. First mention -> streaming deltas + persisted worker reply + return to idle.
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@claude-desk please summarize".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post mention 1");

    let reply1 = wait_for_room_message_containing(&state, "general", "chunk-1 chunk-2 done!").await;
    assert_eq!(reply1.sender_id, "claude-desk");

    let mut saw_delta = false;
    while let Ok(ev) = events_rx.try_recv() {
        if matches!(
            ev,
            nexus_core::domain::model::DomainEvent::MessageStreamDelta { ref worker_id, .. }
                if worker_id == "claude-desk"
        ) {
            saw_delta = true;
        }
    }
    assert!(
        saw_delta,
        "expected MessageStreamDelta to be published for UI"
    );

    // 2. Second mention fails inside adapter -> daemon stays alive and hub posts failure summary (`US-005 AC-3`).
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@claude-desk trigger failure".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post mention 2");

    let fail_sys =
        wait_for_room_message_containing(&state, "general", "simulated cli exit code 1").await;
    assert_eq!(fail_sys.sender_id, "system");

    // 3. Third mention proves daemon did NOT exit after adapter error and remains operational.
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@claude-desk confirm alive".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post mention 3");

    let reply3 =
        wait_for_room_message_containing(&state, "general", "still alive after failure").await;
    assert_eq!(reply3.sender_id, "claude-desk");

    let workers = state
        .worker
        .list_workers(&admin_actor())
        .await
        .expect("list");
    let w = workers
        .iter()
        .find(|w| w.worker_id == "claude-desk")
        .expect("worker row");
    assert_eq!(w.status, WorkerStatus::Idle);

    daemon_shutdown.cancel();
    daemon_handle
        .await
        .expect("join daemon")
        .expect("daemon clean exit");
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn daemon_reconnect_within_grace_rebinds_in_flight_buffered_and_cancels_killed_runs() {
    let (state, hub_addr, worker_token, hub_shutdown, hub_handle, data_dir) =
        start_hub_for_daemon().await;
    let proxy = ControllableTcpProxy::start(hub_addr).await;
    let worktree = make_temp_dir("dot-nexus-wt-rebind");

    let (started1_tx, started1_rx) = oneshot::channel();
    let (release1_tx, release1_rx) = oneshot::channel();
    let (started2_tx, started2_rx) = oneshot::channel();
    let (release2_tx, release2_rx) = oneshot::channel();
    let (started3_tx, started3_rx) = oneshot::channel();
    let (_release3_tx, release3_rx) = oneshot::channel();
    let (cancelled3_tx, cancelled3_rx) = oneshot::channel();

    let adapter = Arc::new(ScriptedAdapter::new(vec![
        // Case A: in-flight across disconnect, finishes AFTER reconnect on new conn_epoch.
        ScriptedBehavior::Gated {
            started_tx: started1_tx,
            release_rx: release1_rx,
            cancelled_tx: None,
        },
        // Case B: finishes WHILE disconnected -> buffered until `worker.registered` confirms rebind.
        ScriptedBehavior::Gated {
            started_tx: started2_tx,
            release_rx: release2_rx,
            cancelled_tx: None,
        },
        // Case C: Kill Switch cancels run WHILE disconnected -> reconnect returns `cancelled_run_ids` -> local kill!
        ScriptedBehavior::Gated {
            started_tx: started3_tx,
            release_rx: release3_rx,
            cancelled_tx: Some(cancelled3_tx),
        },
    ]));

    let mut cfg = AgentDaemonConfig::with_defaults(
        format!("http://{}", proxy.local_addr),
        "rebind-worker",
        AdapterKind::ClaudeCode,
        &worktree,
    );
    cfg.worker_token = Some(worker_token);
    cfg.disconnect_grace = Duration::from_secs(10);
    cfg.reconnect_initial_backoff = Duration::from_millis(50);
    cfg.reconnect_max_backoff = Duration::from_millis(150);

    let daemon = AgentDaemon::with_adapter(cfg, adapter.clone());
    let mut state_rx = daemon.subscribe_state();
    let daemon_shutdown = CancellationToken::new();
    let daemon_handle = {
        let d = daemon.clone();
        let s = daemon_shutdown.clone();
        tokio::spawn(async move { d.run_until(s).await })
    };

    let _ = wait_for_daemon_connected(&mut state_rx, 1).await;

    // --- Case A: in-flight run across transient disconnect ---
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@rebind-worker task-a".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post A");
    let _run1_id = tokio::time::timeout(Duration::from_secs(5), started1_rx)
        .await
        .expect("run1 started")
        .expect("started1");

    // Drop TCP connection, pause briefly, then restore -> daemon reconnects with conn_epoch == 2!
    proxy.sever_and_pause();
    tokio::time::sleep(Duration::from_millis(150)).await;
    proxy.resume_accepting();
    let snap2 = wait_for_daemon_connected(&mut state_rx, 2).await;
    assert_eq!(snap2.conn_epoch, 2);

    // Release adapter AFTER reconnect -> completes on conn_epoch 2!
    release1_tx
        .send(Ok("case-a-rebound-result".to_owned()))
        .expect("release1");
    let msg_a = wait_for_room_message_containing(&state, "general", "case-a-rebound-result").await;
    assert_eq!(msg_a.sender_id, "rebind-worker");

    // --- Case B: run finishes WHILE disconnected -> buffered and flushed upon rebind ---
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@rebind-worker task-b".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post B");
    let _run2_id = tokio::time::timeout(Duration::from_secs(5), started2_rx)
        .await
        .expect("run2 started")
        .expect("started2");

    proxy.sever_and_pause();
    tokio::time::sleep(Duration::from_millis(150)).await;
    // Finish adapter WHILE disconnected!
    release2_tx
        .send(Ok("case-b-buffered-result".to_owned()))
        .expect("release2");
    tokio::time::sleep(Duration::from_millis(100)).await;
    // Restore connection -> daemon sends active_run_ids:[run2], hub rebinds, daemon flushes buffered result!
    proxy.resume_accepting();
    let snap3 = wait_for_daemon_connected(&mut state_rx, 3).await;
    assert_eq!(snap3.conn_epoch, 3);
    let msg_b = wait_for_room_message_containing(&state, "general", "case-b-buffered-result").await;
    assert_eq!(msg_b.sender_id, "rebind-worker");

    // --- Case C: run cancelled by Kill Switch WHILE disconnected -> killed on reconnect ---
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@rebind-worker task-c".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post C");
    let _run3_id = tokio::time::timeout(Duration::from_secs(5), started3_rx)
        .await
        .expect("run3 started")
        .expect("started3");

    proxy.sever_and_pause();
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Trigger Kill Switch while daemon is disconnected!
    state
        .dispatch
        .trigger_kill_switch(
            &admin_actor(),
            KillSwitchRequest {
                scope: KillSwitchScope::Room,
                room_id: Some("general".to_owned()),
                reason: Some("cancel during disconnect".to_owned()),
            },
        )
        .await
        .expect("kill switch");

    proxy.resume_accepting();
    let _snap4 = wait_for_daemon_connected(&mut state_rx, 4).await;

    // Adapter's CancellationToken MUST be cancelled immediately upon `worker.registered.cancelled_run_ids`!
    tokio::time::timeout(Duration::from_secs(3), cancelled3_rx)
        .await
        .expect("cancelled3 must fire upon reconnect reconciliation")
        .expect("cancelled3 recv");

    daemon_shutdown.cancel();
    daemon_handle
        .await
        .expect("join daemon")
        .expect("daemon clean exit");
    proxy.stop().await;
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn daemon_disconnect_deadman_timer_cancels_active_adapter_after_grace() {
    let (state, hub_addr, worker_token, hub_shutdown, hub_handle, data_dir) =
        start_hub_for_daemon().await;
    let proxy = ControllableTcpProxy::start(hub_addr).await;
    let worktree = make_temp_dir("dot-nexus-wt-deadman");

    let (started_tx, started_rx) = oneshot::channel();
    let (_release_tx, release_rx) = oneshot::channel();
    let (cancelled_tx, cancelled_rx) = oneshot::channel();

    let adapter = Arc::new(ScriptedAdapter::new(vec![ScriptedBehavior::Gated {
        started_tx,
        release_rx,
        cancelled_tx: Some(cancelled_tx),
    }]));

    let grace = Duration::from_millis(350);
    let mut cfg = AgentDaemonConfig::with_defaults(
        format!("http://{}", proxy.local_addr),
        "deadman-worker",
        AdapterKind::ClaudeCode,
        &worktree,
    );
    cfg.worker_token = Some(worker_token);
    cfg.disconnect_grace = grace;
    cfg.reconnect_initial_backoff = Duration::from_millis(80);
    cfg.reconnect_max_backoff = Duration::from_millis(120);

    let daemon = AgentDaemon::with_adapter(cfg, adapter);
    let mut state_rx = daemon.subscribe_state();
    let daemon_shutdown = CancellationToken::new();
    let daemon_handle = {
        let d = daemon.clone();
        let s = daemon_shutdown.clone();
        tokio::spawn(async move { d.run_until(s).await })
    };

    let _ = wait_for_daemon_connected(&mut state_rx, 1).await;

    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@deadman-worker long job".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post");
    let _ = tokio::time::timeout(Duration::from_secs(5), started_rx)
        .await
        .expect("started")
        .expect("recv started");

    // Sever network permanently without restoring -> deadman timer MUST cancel adapter after ~350ms!
    let severed_at = Instant::now();
    proxy.sever_and_pause();

    tokio::time::timeout(Duration::from_secs(3), cancelled_rx)
        .await
        .expect("deadman timer must cancel active run locally")
        .expect("cancelled recv");
    let elapsed = severed_at.elapsed();
    assert!(
        elapsed >= Duration::from_millis(250),
        "deadman must wait for disconnect_grace ({grace:?}), cancelled too early at {elapsed:?}"
    );

    daemon_shutdown.cancel();
    daemon_handle
        .await
        .expect("join daemon")
        .expect("daemon clean exit");
    proxy.stop().await;
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn daemon_tombstone_discards_late_dispatch_request_without_spawning_adapter() {
    let worktree = make_temp_dir("dot-nexus-wt-tombstone");

    // Stand up a deterministic mock WS server that sends:
    // 1. `worker.registered` with `cancelled_run_ids: ["run-cancel-reg"]`
    // 2. `dispatch.cancel` for `"run-cancel-early"` BEFORE any `dispatch.request`
    // 3. Delayed `dispatch.request` for `"run-cancel-reg"` (MUST be discarded)
    // 4. Delayed `dispatch.request` for `"run-cancel-early"` (MUST be discarded)
    // 5. Normal `dispatch.request` for `"run-valid"` (MUST execute)
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock ws");
    let mock_addr = listener.local_addr().expect("mock addr");

    let (observed_tx, observed_rx) = oneshot::channel::<Vec<String>>();

    let server_task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut ws = tokio_tungstenite::accept_async(stream)
            .await
            .expect("accept ws");

        // Receive `worker.register`.
        let first = ws.next().await.expect("register").expect("ok");
        let WsMessage::Text(txt) = first else {
            panic!("expected text register");
        };
        let decoded: WorkerClientFrame = serde_json::from_str(&txt).expect("decode register");
        assert!(matches!(decoded, WorkerClientFrame::Register(_)));

        let send_srv = |frame: WorkerServerFrame| {
            WsMessage::Text(serde_json::to_string(&frame).unwrap().into())
        };

        ws.send(send_srv(WorkerServerFrame::Registered(
            WorkerRegisteredPayload {
                connection_id: "conn-mock".to_owned(),
                conn_epoch: 1,
                conn_token: SecretToken::new("dnx_c_mocktoken"),
                active_generation: 1,
                active_session_handle: None,
                assigned_skills: Vec::new(),
                pending_handoff: None,
                rebound_runs: Vec::new(),
                cancelled_run_ids: vec!["run-cancel-reg".to_owned()],
                unknown_run_ids: Vec::new(),
                kill_switch: KillSwitchStateDto::default(),
            },
        )))
        .await
        .expect("send registered");

        ws.send(send_srv(WorkerServerFrame::DispatchCancel(
            DispatchCancelPayload {
                run_id: "run-cancel-early".to_owned(),
                reason: CancelReason::KillSwitch,
            },
        )))
        .await
        .expect("send pre-start cancel");

        let make_dispatch = |rid: &str| {
            WorkerServerFrame::DispatchRequest(DispatchRequestPayload {
                run_id: rid.to_owned(),
                generation: 1,
                execution_mode: ExecutionMode::Normal,
                room_id: "general".to_owned(),
                thread_id: None,
                trigger_kind: RunTriggerKind::Mention,
                mission_phase: None,
                mission_task_id: None,
                mission_task_revision: None,
                prompt_md: format!("prompt for {rid}"),
                ambient_policy_md: None,
                recent_context: Vec::new(),
                assigned_skills: Vec::new(),
                session_handle: None,
                blind_mode: false,
            })
        };

        ws.send(send_srv(make_dispatch("run-cancel-reg")))
            .await
            .expect("send late 1");
        ws.send(send_srv(make_dispatch("run-cancel-early")))
            .await
            .expect("send late 2");
        ws.send(send_srv(make_dispatch("run-valid")))
            .await
            .expect("send valid");

        // Collect all `run.started` / `run.completed` frames until `run-valid` completes.
        let mut started_ids = Vec::new();
        while let Some(Ok(msg)) = ws.next().await {
            if let WsMessage::Text(t) = msg {
                match serde_json::from_str::<WorkerClientFrame>(&t).expect("decode client frame") {
                    WorkerClientFrame::RunStarted { run_id, .. } => {
                        started_ids.push(run_id);
                    }
                    WorkerClientFrame::RunCompleted(p) if p.run_id == "run-valid" => {
                        break;
                    }
                    _ => {}
                }
            }
        }
        let _ = observed_tx.send(started_ids);
    });

    let adapter = Arc::new(ScriptedAdapter::new(vec![
        ScriptedBehavior::ImmediateSuccess {
            deltas: Vec::new(),
            final_text: "valid-done".to_owned(),
        },
    ]));
    let mut cfg = AgentDaemonConfig::with_defaults(
        format!("http://{mock_addr}"),
        "tombstone-worker",
        AdapterKind::ClaudeCode,
        &worktree,
    );
    cfg.heartbeat_interval = Duration::from_secs(60);

    let daemon = AgentDaemon::with_adapter(cfg, adapter.clone());
    let shutdown = CancellationToken::new();
    let daemon_handle = {
        let d = daemon.clone();
        let s = shutdown.clone();
        tokio::spawn(async move { d.run_until(s).await })
    };

    let started_ids = tokio::time::timeout(Duration::from_secs(5), observed_rx)
        .await
        .expect("mock server observed run-valid")
        .expect("recv started_ids");

    assert_eq!(
        started_ids,
        vec!["run-valid".to_owned()],
        "tombstoned runs must NEVER emit run.started"
    );
    assert_eq!(
        adapter.invocations.load(Ordering::SeqCst),
        1,
        "adapter must be invoked ONLY for non-tombstoned run"
    );
    assert_eq!(
        *adapter.invoked_run_ids.lock().expect("lock"),
        vec!["run-valid".to_owned()]
    );

    shutdown.cancel();
    let _ = daemon_handle.await;
    let _ = server_task.await;
    let _ = std::fs::remove_dir_all(&worktree);
}

#[tokio::test]
async fn daemon_connects_over_wss_with_tls_ca_and_tls_pin_and_rejects_wrong_pin() {
    let data_dir = make_temp_dir("dot-nexus-wss-hub");
    let worktree = make_temp_dir("dot-nexus-wss-wt");
    let layout = NexusDataDir::new(&data_dir);
    let tls_cfg = TlsConfig::resolve("0.0.0.0", None, None, false).expect("resolve auto TLS");
    let tls_bundle = prepare_tls_runtime(&layout, &tls_cfg, "0.0.0.0")
        .expect("prepare tls")
        .expect("auto tls bundle");

    let ca_pem_path = layout.tls_dir().join("ca.pem");
    let valid_pin = tls_bundle.fingerprint_colon.clone();

    let store = HubStore::in_memory().expect("store");
    let config = HubConfig {
        data_dir: data_dir.clone(),
        bind_host: "127.0.0.1".to_owned(),
        auth_enabled: true,
        tls_enabled: true,
        is_up_mode: false,
        save_tokens: true,
        allow_insecure_http: false,
        ..HubConfig::default()
    };
    let (state, _pub) = AppState::with_defaults(config, store);
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_token = boot.initial_worker_token.expect("worker token");
    let state = Arc::new(state);
    let router = build_router(Arc::clone(&state));
    let server = BoundHubServer::bind("127.0.0.1", 0, router, Some(tls_bundle.server_config))
        .await
        .expect("bind wss hub");
    let addr = server.local_addr();
    let hub_shutdown = CancellationToken::new();
    let hub_task = {
        let s = hub_shutdown.clone();
        tokio::spawn(async move {
            let _ = server.serve_until(s).await;
        })
    };

    // 1. Connect over WSS with `--tls-ca ca.pem`.
    {
        let mut cfg = AgentDaemonConfig::with_defaults(
            format!("https://127.0.0.1:{}", addr.port()),
            "wss-ca-worker",
            AdapterKind::ClaudeCode,
            &worktree,
        );
        cfg.worker_token = Some(worker_token.clone());
        cfg.tls_ca = Some(ca_pem_path);
        let daemon = AgentDaemon::new(cfg);
        let mut rx = daemon.subscribe_state();
        let stop = CancellationToken::new();
        let h = {
            let d = daemon.clone();
            let s = stop.clone();
            tokio::spawn(async move { d.run_until(s).await })
        };
        let snap = wait_for_daemon_connected(&mut rx, 1).await;
        assert!(snap.connected);
        stop.cancel();
        h.await.expect("join").expect("clean exit");
    }

    // 2. Connect over WSS with `--tls-pin <ca_fingerprint>` (no `--tls-ca`).
    {
        let mut cfg = AgentDaemonConfig::with_defaults(
            format!("https://127.0.0.1:{}", addr.port()),
            "wss-pin-worker",
            AdapterKind::ClaudeCode,
            &worktree,
        );
        cfg.worker_token = Some(worker_token.clone());
        cfg.tls_pin = Some(valid_pin);
        let daemon = AgentDaemon::new(cfg);
        let mut rx = daemon.subscribe_state();
        let stop = CancellationToken::new();
        let h = {
            let d = daemon.clone();
            let s = stop.clone();
            tokio::spawn(async move { d.run_until(s).await })
        };
        let snap = wait_for_daemon_connected(&mut rx, 1).await;
        assert!(snap.connected);
        stop.cancel();
        h.await.expect("join").expect("clean exit");
    }

    // 3. Wrong `--tls-pin` MUST fail TLS handshake and never connect.
    {
        let mut cfg = AgentDaemonConfig::with_defaults(
            format!("https://127.0.0.1:{}", addr.port()),
            "wss-badpin-worker",
            AdapterKind::ClaudeCode,
            &worktree,
        );
        cfg.worker_token = Some(worker_token);
        cfg.tls_pin = Some("00".repeat(32));
        cfg.reconnect_initial_backoff = Duration::from_millis(50);
        let daemon = AgentDaemon::new(cfg);
        let rx = daemon.subscribe_state();
        let stop = CancellationToken::new();
        let h = {
            let d = daemon.clone();
            let s = stop.clone();
            tokio::spawn(async move { d.run_until(s).await })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            !rx.borrow().connected,
            "wrong --tls-pin must never establish a WSS connection"
        );
        stop.cancel();
        h.await.expect("join").expect("clean exit");
    }

    hub_shutdown.cancel();
    let _ = hub_task.await;
    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn daemon_exits_fatally_on_worker_id_conflict_and_admin_kick() {
    let (state, hub_addr, worker_token, hub_shutdown, hub_handle, data_dir) =
        start_hub_for_daemon().await;
    let worktree = make_temp_dir("dot-nexus-wt-conflict-kick");

    // 1. Start primary daemon `delta` (instance 1).
    let mut cfg1 = AgentDaemonConfig::with_defaults(
        format!("http://{hub_addr}"),
        "delta",
        AdapterKind::ClaudeCode,
        &worktree,
    );
    cfg1.worker_token = Some(worker_token.clone());
    cfg1.instance_id = Some("inst-delta-1".to_owned());
    let daemon1 = AgentDaemon::new(cfg1);
    let mut rx1 = daemon1.subscribe_state();
    let stop1 = CancellationToken::new();
    let h1 = {
        let d = daemon1.clone();
        let s = stop1.clone();
        tokio::spawn(async move { d.run_until(s).await })
    };
    let _ = wait_for_daemon_connected(&mut rx1, 1).await;

    // 2. Start conflicting daemon `delta` (instance 2, no takeover ticket) -> MUST exit promptly with ERR_WORKER_ID_CONFLICT.
    let mut cfg2 = AgentDaemonConfig::with_defaults(
        format!("http://{hub_addr}"),
        "delta",
        AdapterKind::ClaudeCode,
        &worktree,
    );
    cfg2.worker_token = Some(worker_token);
    cfg2.instance_id = Some("inst-delta-2".to_owned());
    let daemon2 = AgentDaemon::new(cfg2);
    let conflict_err = tokio::time::timeout(Duration::from_secs(5), daemon2.run())
        .await
        .expect("conflicting daemon must not spin-loop")
        .expect_err("must return ErrWorkerIdConflict");
    assert_eq!(
        conflict_err.code,
        nexus_protocol::ErrorCode::ErrWorkerIdConflict
    );

    // 3. Admin kicks `delta` -> primary daemon receives Close 4001 and exits with ERR_STALE_CONNECTION.
    state
        .auth
        .kick_worker(&admin_actor(), "delta")
        .await
        .expect("kick delta");

    let kick_err = tokio::time::timeout(Duration::from_secs(5), h1)
        .await
        .expect("kicked daemon must exit promptly")
        .expect("join h1")
        .expect_err("must return ErrStaleConnection on 4001 kick");
    assert_eq!(kick_err.code, nexus_protocol::ErrorCode::ErrStaleConnection);

    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&data_dir);
}
