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
    CancelReason, DispatchCancelPayload, DispatchRequestPayload, RunAckedPayload,
    WorkerClientFrame, WorkerRegisteredPayload, WorkerServerFrame,
};
use nexus_protocol::{
    AdapterKind, ContextMetric, ContextMetricKind, ExecutionMode, HumanRole, KillSwitchRequest,
    KillSwitchScope, KillSwitchStateDto, PostMessageRequest, RunTriggerKind, SecretToken,
    TokenUsage, WorkerRunStatus, WorkerStatus, new_uuid_v7,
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
    /// Observes cancellation and intentionally holds the local adapter slot until `allow_exit_rx`
    /// fires, reproducing slow child process teardown (`REQ-048 R1`).
    CancelCleanupGated {
        started_tx: oneshot::Sender<String>,
        cancel_observed_tx: oneshot::Sender<()>,
        allow_exit_rx: oneshot::Receiver<()>,
    },
    /// Floods streaming deltas until `is_saturated` confirms bounded delta queue saturation,
    /// fires `resume_consumer`, and then panics (`REQ-049 R2`, `REQ-050 R3`).
    SaturatedDeltaBurstThenPanic {
        is_saturated: Arc<dyn Fn() -> bool + Send + Sync>,
        resume_consumer: Arc<Notify>,
    },
    /// Returns a caller-provided [`AdapterInvokeResult`] verbatim (for testing non-finite
    /// `context_metric`, oversized text, and custom `session_handle`, `REQ-050 R1/R2`).
    CustomResult(AdapterInvokeResult),
}

struct ScriptedAdapter {
    invocations: Arc<AtomicUsize>,
    invoked_run_ids: Arc<Mutex<Vec<String>>>,
    invoked_session_handles: Arc<Mutex<Vec<Option<String>>>>,
    queue: Mutex<std::collections::VecDeque<ScriptedBehavior>>,
}

impl ScriptedAdapter {
    fn new(behaviors: Vec<ScriptedBehavior>) -> Self {
        Self {
            invocations: Arc::new(AtomicUsize::new(0)),
            invoked_run_ids: Arc::new(Mutex::new(Vec::new())),
            invoked_session_handles: Arc::new(Mutex::new(Vec::new())),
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
        self.invoked_session_handles
            .lock()
            .expect("lock")
            .push(req.session_handle.clone());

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
            ScriptedBehavior::CancelCleanupGated {
                started_tx,
                cancel_observed_tx,
                allow_exit_rx,
            } => {
                let _ = started_tx.send(req.run_id.clone());
                cancel.cancelled().await;
                let _ = cancel_observed_tx.send(());
                let _ = allow_exit_rx.await;
                Err(AdapterError::Cancelled(
                    "cancelled after cleanup completed".to_owned(),
                ))
            }
            ScriptedBehavior::SaturatedDeltaBurstThenPanic {
                is_saturated,
                resume_consumer,
            } => {
                let chunk = "d".repeat(4096);
                let mut saturated = false;
                for i in 0..2048 {
                    let _ = events
                        .send(AdapterEvent::OutputDelta(format!("{i}:{chunk}")))
                        .await;
                    if is_saturated() {
                        saturated = true;
                        break;
                    }
                }
                resume_consumer.notify_waiters();
                assert!(
                    saturated,
                    "bounded delta queue MUST reach confirmed saturation before panic"
                );
                panic!("simulated adapter crash under confirmed delta saturation");
            }
            ScriptedBehavior::CustomResult(res) => Ok(res),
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

    let grace = Duration::from_secs(5);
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

    // Sever network permanently without restoring -> deadman timer MUST cancel adapter after ~5s!
    let severed_at = Instant::now();
    proxy.sever_and_pause();

    tokio::time::timeout(Duration::from_secs(9), cancelled_rx)
        .await
        .expect("deadman timer must cancel active run locally")
        .expect("cancelled recv");
    let elapsed = severed_at.elapsed();
    assert!(
        elapsed >= Duration::from_secs(4),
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
                acknowledged_run_ids: Vec::new(),
                acknowledged_runs: Vec::new(),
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
                        let _ = ws
                            .send(send_srv(WorkerServerFrame::RunAcked(RunAckedPayload {
                                run_id: p.run_id,
                                status: WorkerRunStatus::Succeeded,
                            })))
                            .await;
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

#[tokio::test]
async fn daemon_serializes_busy_mentions_and_drains_offline_queued_runs_on_reconnect() {
    let (state, hub_addr, worker_token, hub_shutdown, hub_handle, data_dir) =
        start_hub_for_daemon().await;
    let worktree = make_temp_dir("dot-nexus-wt-busy-queue");

    let (started1_tx, started1_rx) = oneshot::channel();
    let (release1_tx, release1_rx) = oneshot::channel();
    let (started2_tx, started2_rx) = oneshot::channel();
    let (_release2_tx, release2_rx) = oneshot::channel();
    let (cancelled2_tx, cancelled2_rx) = oneshot::channel();

    let adapter = Arc::new(ScriptedAdapter::new(vec![
        ScriptedBehavior::Gated {
            started_tx: started1_tx,
            release_rx: release1_rx,
            cancelled_tx: None,
        },
        ScriptedBehavior::Gated {
            started_tx: started2_tx,
            release_rx: release2_rx,
            cancelled_tx: Some(cancelled2_tx),
        },
        ScriptedBehavior::ImmediateSuccess {
            deltas: Vec::new(),
            final_text: "busy-seq-job-3-done".to_owned(),
        },
    ]));

    let mut cfg = AgentDaemonConfig::with_defaults(
        format!("http://{hub_addr}"),
        "busy-worker",
        AdapterKind::ClaudeCode,
        &worktree,
    );
    cfg.worker_token = Some(worker_token.clone());
    cfg.instance_id = Some("inst-busy-1".to_owned());
    cfg.heartbeat_interval = Duration::from_secs(30);

    let daemon = AgentDaemon::with_adapter(cfg.clone(), adapter.clone());
    let mut state_rx = daemon.subscribe_state();
    let daemon_shutdown = CancellationToken::new();
    let daemon_handle = {
        let d = daemon.clone();
        let s = daemon_shutdown.clone();
        tokio::spawn(async move { d.run_until(s).await })
    };
    let _ = wait_for_daemon_connected(&mut state_rx, 1).await;

    // 1. Send mention #1 and hold it in-flight so `busy-worker` is Busy.
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@busy-worker job-1".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post job-1");
    let _run1_id = tokio::time::timeout(Duration::from_secs(5), started1_rx)
        .await
        .expect("job-1 started")
        .expect("recv job-1");

    // 2. While Busy, send mentions #2 and #3 -> BOTH must stay `queued` (no parallel spawn!).
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@busy-worker job-2".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post job-2");
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@busy-worker job-3".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post job-3");

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        adapter.invocations.load(Ordering::SeqCst),
        1,
        "Busy worker must NOT start additional mentions in parallel"
    );
    let queued_ids = state
        .worker
        .list_queued_run_ids_for_worker("busy-worker")
        .await
        .expect("list queued");
    assert_eq!(
        queued_ids.len(),
        2,
        "both follow-up mentions must remain queued while job-1 is running"
    );

    // 3. Complete job-1 -> job-2 starts automatically while job-3 remains queued.
    release1_tx
        .send(Ok("busy-seq-job-1-done".to_owned()))
        .expect("release job-1");
    let _ = wait_for_room_message_containing(&state, "general", "busy-seq-job-1-done").await;
    let run2_id = tokio::time::timeout(Duration::from_secs(5), started2_rx)
        .await
        .expect("job-2 must start automatically after job-1 finishes")
        .expect("recv job-2");
    assert_eq!(adapter.invocations.load(Ordering::SeqCst), 2);
    let remaining_queued = state
        .worker
        .list_queued_run_ids_for_worker("busy-worker")
        .await
        .expect("list queued after job-2 start");
    assert_eq!(remaining_queued.len(), 1);

    // 4. Cancel job-2 -> job-3 must be drained automatically after cancellation!
    state
        .dispatch
        .cancel_single_run("busy-worker", &run2_id, CancelReason::Timeout)
        .await
        .expect("cancel job-2");
    tokio::time::timeout(Duration::from_secs(3), cancelled2_rx)
        .await
        .expect("job-2 cancelled locally")
        .expect("recv cancel2");

    let msg3 = wait_for_room_message_containing(&state, "general", "busy-seq-job-3-done").await;
    assert_eq!(msg3.sender_id, "busy-worker");
    assert_eq!(adapter.invocations.load(Ordering::SeqCst), 3);

    // 5. Disconnect daemon cleanly -> reserve 2 mentions while offline -> normal reconnect drains
    //    both in FIFO order without needing any lag-recovery event!
    daemon_shutdown.cancel();
    daemon_handle
        .await
        .expect("join daemon1")
        .expect("clean shutdown");

    // Wait until hub reflects offline status.
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let workers = state
                .worker
                .list_workers(&admin_actor())
                .await
                .expect("list workers");
            if workers
                .iter()
                .any(|w| w.worker_id == "busy-worker" && w.status == WorkerStatus::Offline)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("busy-worker marked offline");

    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@busy-worker offline-job-1".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post offline-1");
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@busy-worker offline-job-2".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post offline-2");

    let offline_queued = state
        .worker
        .list_queued_run_ids_for_worker("busy-worker")
        .await
        .expect("offline queued");
    assert_eq!(offline_queued.len(), 2);

    let adapter2 = Arc::new(ScriptedAdapter::new(vec![
        ScriptedBehavior::ImmediateSuccess {
            deltas: Vec::new(),
            final_text: "offline-reconnected-1".to_owned(),
        },
        ScriptedBehavior::ImmediateSuccess {
            deltas: Vec::new(),
            final_text: "offline-reconnected-2".to_owned(),
        },
    ]));
    let daemon2 = AgentDaemon::with_adapter(cfg, adapter2.clone());
    let mut state_rx2 = daemon2.subscribe_state();
    let shutdown2 = CancellationToken::new();
    let handle2 = {
        let d = daemon2.clone();
        let s = shutdown2.clone();
        tokio::spawn(async move { d.run_until(s).await })
    };
    let _ = wait_for_daemon_connected(&mut state_rx2, 2).await;

    let off1 = wait_for_room_message_containing(&state, "general", "offline-reconnected-1").await;
    let off2 = wait_for_room_message_containing(&state, "general", "offline-reconnected-2").await;
    assert!(
        off1.seq_id < off2.seq_id,
        "offline queued runs must execute sequentially in FIFO order"
    );
    assert_eq!(adapter2.invocations.load(Ordering::SeqCst), 2);
    assert!(
        state
            .worker
            .list_queued_run_ids_for_worker("busy-worker")
            .await
            .expect("list queued")
            .is_empty()
    );

    shutdown2.cancel();
    handle2
        .await
        .expect("join daemon2")
        .expect("clean shutdown2");
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WsFaultMode {
    PassThrough,
    /// Accept `run.completed` from daemon (so daemon's local WS write succeeds!), then drop both
    /// sockets BEFORE forwarding it to the hub (`REQ-047 R2` boundary A).
    DropBeforeHubCommit,
    /// Forward `run.completed` to hub, wait for hub's `run.acked`, then drop both sockets BEFORE
    /// delivering `run.acked` to daemon (`REQ-047 R2` boundary B).
    DropBeforeDaemonAck,
    /// When hub sends `dispatch.cancel`, replace it with WS `Close 4002` (simulating outbound
    /// queue saturation reset, `REQ-047 R3`).
    ReplaceCancelWithClose4002,
}

/// WebSocket-level intercepting proxy between `AgentDaemon` and real `BoundHubServer` allowing
/// deterministic fault injection on exact frame boundaries.
struct WsInterceptProxy {
    local_addr: SocketAddr,
    mode: Arc<Mutex<WsFaultMode>>,
    triggered: Arc<Notify>,
    shutdown: CancellationToken,
    handle: tokio::task::JoinHandle<()>,
}

impl WsInterceptProxy {
    async fn start(upstream_addr: SocketAddr, worker_token: SecretToken) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ws proxy");
        let local_addr = listener.local_addr().expect("proxy addr");
        let mode = Arc::new(Mutex::new(WsFaultMode::PassThrough));
        let triggered = Arc::new(Notify::new());
        let shutdown = CancellationToken::new();

        let mode_clone = Arc::clone(&mode);
        let triggered_clone = Arc::clone(&triggered);
        let shutdown_clone = shutdown.clone();

        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    () = shutdown_clone.cancelled() => break,
                    res = listener.accept() => {
                        let Ok((inbound, _)) = res else { break };
                        let mode_conn = Arc::clone(&mode_clone);
                        let trig_conn = Arc::clone(&triggered_clone);
                        let stop_conn = shutdown_clone.clone();
                        let token_conn = worker_token.clone();
                        tokio::spawn(async move {
                            let Ok(mut client_ws) = tokio_tungstenite::accept_async(inbound).await else {
                                return;
                            };
                            let ws_url = format!("ws://{upstream_addr}/ws/worker");
                            use tokio_tungstenite::tungstenite::client::IntoClientRequest;
                            let Ok(mut req) = ws_url.into_client_request() else {
                                return;
                            };
                            req.headers_mut().insert(
                                "Authorization",
                                format!("Bearer {}", token_conn.expose()).parse().unwrap(),
                            );
                            let Ok((mut hub_ws, _)) = tokio_tungstenite::connect_async(req).await else {
                                return;
                            };

                            loop {
                                tokio::select! {
                                    biased;
                                    () = stop_conn.cancelled() => break,
                                    c_msg = client_ws.next() => {
                                        let Some(Ok(msg)) = c_msg else { break };
                                        if let WsMessage::Text(ref txt) = msg {
                                            if let Ok(WorkerClientFrame::RunCompleted(_)) =
                                                serde_json::from_str::<WorkerClientFrame>(txt)
                                            {
                                                let should_drop = {
                                                    let mut guard = mode_conn.lock().expect("lock");
                                                    if *guard == WsFaultMode::DropBeforeHubCommit {
                                                        *guard = WsFaultMode::PassThrough;
                                                        true
                                                    } else {
                                                        false
                                                    }
                                                };
                                                if should_drop {
                                                    trig_conn.notify_waiters();
                                                    break;
                                                }
                                            }
                                        }
                                        if hub_ws.send(msg).await.is_err() {
                                            break;
                                        }
                                    }
                                    h_msg = hub_ws.next() => {
                                        let Some(Ok(msg)) = h_msg else { break };
                                        if let WsMessage::Text(ref txt) = msg {
                                            if let Ok(frame) = serde_json::from_str::<WorkerServerFrame>(txt) {
                                                match frame {
                                                    WorkerServerFrame::RunAcked(_) => {
                                                        let should_drop = {
                                                            let mut guard = mode_conn.lock().expect("lock");
                                                            if *guard == WsFaultMode::DropBeforeDaemonAck {
                                                                *guard = WsFaultMode::PassThrough;
                                                                true
                                                            } else {
                                                                false
                                                            }
                                                        };
                                                        if should_drop {
                                                            trig_conn.notify_waiters();
                                                            break;
                                                        }
                                                    }
                                                    WorkerServerFrame::DispatchCancel(_) => {
                                                        let should_4002 = {
                                                            let mut guard = mode_conn.lock().expect("lock");
                                                            if *guard == WsFaultMode::ReplaceCancelWithClose4002 {
                                                                *guard = WsFaultMode::PassThrough;
                                                                true
                                                            } else {
                                                                false
                                                            }
                                                        };
                                                        if should_4002 {
                                                            use tokio_tungstenite::tungstenite::protocol::CloseFrame;
                                                            use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
                                                            let _ = client_ws
                                                                .send(WsMessage::Close(Some(CloseFrame {
                                                                    code: CloseCode::Library(4002),
                                                                    reason: "outbound queue saturated; reconnect to reconcile".into(),
                                                                })))
                                                                .await;
                                                            trig_conn.notify_waiters();
                                                            break;
                                                        }
                                                    }
                                                    _ => {}
                                                }
                                            }
                                        }
                                        if client_ws.send(msg).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                            }
                        });
                    }
                }
            }
        });

        Self {
            local_addr,
            mode,
            triggered,
            shutdown,
            handle,
        }
    }

    fn arm(&self, fault: WsFaultMode) {
        *self.mode.lock().expect("lock") = fault;
    }

    async fn stop(self) {
        self.shutdown.cancel();
        let _ = self.handle.await;
    }
}

#[tokio::test]
async fn daemon_retains_outcome_until_run_acked_and_recovers_both_commit_boundaries() {
    let (state, hub_addr, worker_token, hub_shutdown, hub_handle, data_dir) =
        start_hub_for_daemon().await;
    let proxy = WsInterceptProxy::start(hub_addr, worker_token.clone()).await;
    let worktree = make_temp_dir("dot-nexus-wt-r2-ack");

    // Seed a registered offline peer `@r2-peer` so we can verify follow-up mentions are never
    // duplicated when `run.acked` is lost after hub commit!
    let now_str = nexus_core::infra::store::format_utc_ts(state.clock.now_utc());
    state
        .store
        .write(move |tx| {
            tx.execute(
                "INSERT INTO workers (
                    worker_id, display_name, mode, adapter_kind, model_id,
                    supports_readonly_plan, host_name, os_arch, status,
                    instance_id, connection_id, conn_epoch, active_generation,
                    context_pct, context_metric_kind, turn_count_in_gen,
                    handoff_requested, last_heartbeat_at, updated_at
                 ) VALUES (
                    'r2-peer', 'Peer', 'daemon', 'claude_code', 'm',
                    1, 'h', 'os', 'offline',
                    'inst-peer', NULL, 1, 1,
                    0, 'estimated', 0, 0, ?1, ?1
                 )",
                [&now_str],
            )
            .expect("seed peer");
            Ok(())
        })
        .await
        .expect("seed peer");

    let adapter = Arc::new(ScriptedAdapter::new(vec![
        ScriptedBehavior::ImmediateSuccess {
            deltas: Vec::new(),
            final_text: "r2-boundary-a-recovered-result".to_owned(),
        },
        ScriptedBehavior::ImmediateSuccess {
            deltas: Vec::new(),
            final_text: "r2-boundary-b-idempotent-result @r2-peer".to_owned(),
        },
    ]));

    let mut cfg = AgentDaemonConfig::with_defaults(
        format!("http://{}", proxy.local_addr),
        "r2-worker",
        AdapterKind::ClaudeCode,
        &worktree,
    );
    cfg.worker_token = Some(worker_token);
    cfg.disconnect_grace = Duration::from_secs(10);
    cfg.reconnect_initial_backoff = Duration::from_millis(50);
    cfg.reconnect_max_backoff = Duration::from_millis(100);

    let daemon = AgentDaemon::with_adapter(cfg, adapter.clone());
    let mut state_rx = daemon.subscribe_state();
    let daemon_shutdown = CancellationToken::new();
    let daemon_handle = {
        let d = daemon.clone();
        let s = daemon_shutdown.clone();
        tokio::spawn(async move { d.run_until(s).await })
    };
    let _ = wait_for_daemon_connected(&mut state_rx, 1).await;

    // --- Boundary A: local WS write succeeds, socket drops BEFORE hub commits `run.completed` ---
    let fault_a_notified = proxy.triggered.notified();
    proxy.arm(WsFaultMode::DropBeforeHubCommit);
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@r2-worker boundary-a".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post boundary-a");

    tokio::time::timeout(Duration::from_secs(5), fault_a_notified)
        .await
        .expect("proxy intercepted run.completed before hub commit");

    // Daemon MUST reconnect (epoch >= 2), rebind `run_id`, re-submit the buffered outcome,
    // persist the actual result (NOT `worker_disconnected_lost_run`), and clear `active_run_ids`
    // only after `run.acked`.
    let _ = wait_for_daemon_connected(&mut state_rx, 2).await;
    let msg_a =
        wait_for_room_message_containing(&state, "general", "r2-boundary-a-recovered-result").await;
    assert_eq!(msg_a.sender_id, "r2-worker");

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if state_rx.borrow().active_run_ids.is_empty() {
                return;
            }
            state_rx.changed().await.expect("watch alive");
        }
    })
    .await
    .expect("daemon must clear active_run_ids after run.acked");

    let lost_count: i64 = state
        .store
        .read(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM worker_runs WHERE error_message = 'worker_disconnected_lost_run'",
                [],
                |r| r.get(0),
            )
            .map_err(|e| nexus_protocol::DomainError::validation(e.to_string()))
        })
        .await
        .expect("count lost runs");
    assert_eq!(
        lost_count, 0,
        "buffered outcome must be recovered on reconnect, never marked lost"
    );

    // --- Boundary B: hub commits `run.completed`, socket drops BEFORE `run.acked` reaches daemon ---
    let fault_b_notified = proxy.triggered.notified();
    proxy.arm(WsFaultMode::DropBeforeDaemonAck);
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@r2-worker boundary-b".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post boundary-b");

    tokio::time::timeout(Duration::from_secs(5), fault_b_notified)
        .await
        .expect("proxy intercepted run.acked after hub commit");

    // Daemon reconnects (epoch >= 3) reporting the unacked `run_id`; hub replies with
    // `acknowledged_run_ids` so daemon clears it idempotently WITHOUT duplicating room messages
    // or follow-up `@r2-peer` mentions!
    let _ = wait_for_daemon_connected(&mut state_rx, 3).await;
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if state_rx.borrow().active_run_ids.is_empty() {
                return;
            }
            state_rx.changed().await.expect("watch alive");
        }
    })
    .await
    .expect("daemon must clear acknowledged run after reconnect");

    tokio::time::sleep(Duration::from_millis(150)).await;
    let msgs = state
        .room
        .list_messages(&admin_actor(), "general", Default::default())
        .await
        .expect("list messages");
    let b_msg_count = msgs
        .messages
        .iter()
        .filter(|m| m.body_md.contains("r2-boundary-b-idempotent-result"))
        .count();
    assert_eq!(
        b_msg_count, 1,
        "lost run.acked followed by reconnect must NEVER duplicate the room reply message"
    );

    let peer_run_count: i64 = state
        .store
        .read(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM worker_runs WHERE worker_id = 'r2-peer'",
                [],
                |r| r.get(0),
            )
            .map_err(|e| nexus_protocol::DomainError::validation(e.to_string()))
        })
        .await
        .expect("count peer runs");
    assert_eq!(
        peer_run_count, 1,
        "lost run.acked followed by reconnect must NEVER duplicate follow-up mention runs"
    );
    assert_eq!(adapter.invocations.load(Ordering::SeqCst), 2);

    daemon_shutdown.cancel();
    daemon_handle
        .await
        .expect("join daemon")
        .expect("clean exit");
    proxy.stop().await;
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn daemon_reconnects_on_4002_saturation_and_cancels_run_while_4001_kick_exits_fatally() {
    let (state, hub_addr, worker_token, hub_shutdown, hub_handle, data_dir) =
        start_hub_for_daemon().await;
    let proxy = WsInterceptProxy::start(hub_addr, worker_token.clone()).await;
    let worktree = make_temp_dir("dot-nexus-wt-r3-4002");

    let (started1_tx, started1_rx) = oneshot::channel();
    let (_release1_tx, release1_rx) = oneshot::channel();
    let (cancelled1_tx, cancelled1_rx) = oneshot::channel();

    let adapter = Arc::new(ScriptedAdapter::new(vec![
        ScriptedBehavior::Gated {
            started_tx: started1_tx,
            release_rx: release1_rx,
            cancelled_tx: Some(cancelled1_tx),
        },
        ScriptedBehavior::ImmediateSuccess {
            deltas: Vec::new(),
            final_text: "alive-after-4002-saturation-reset".to_owned(),
        },
    ]));

    let mut cfg = AgentDaemonConfig::with_defaults(
        format!("http://{}", proxy.local_addr),
        "r3-worker",
        AdapterKind::ClaudeCode,
        &worktree,
    );
    cfg.worker_token = Some(worker_token);
    cfg.disconnect_grace = Duration::from_secs(10);
    cfg.reconnect_initial_backoff = Duration::from_millis(50);
    cfg.reconnect_max_backoff = Duration::from_millis(100);

    let daemon = AgentDaemon::with_adapter(cfg, adapter.clone());
    let mut state_rx = daemon.subscribe_state();
    let daemon_shutdown = CancellationToken::new();
    let daemon_handle = {
        let d = daemon.clone();
        let s = daemon_shutdown.clone();
        tokio::spawn(async move { d.run_until(s).await })
    };
    let _ = wait_for_daemon_connected(&mut state_rx, 1).await;

    // 1. Start a long-running execution.
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@r3-worker slow-task".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post slow-task");
    let run1_id = tokio::time::timeout(Duration::from_secs(5), started1_rx)
        .await
        .expect("run1 started")
        .expect("recv run1");

    // 2. Simulate outbound queue saturation teardown during cancel: hub cancels `run1_id` in DB
    //    and daemon receives Close `4002` instead of `dispatch.cancel`.
    let reset_notified = proxy.triggered.notified();
    proxy.arm(WsFaultMode::ReplaceCancelWithClose4002);
    state
        .dispatch
        .cancel_single_run("r3-worker", &run1_id, CancelReason::Timeout)
        .await
        .expect("cancel run1");
    tokio::time::timeout(Duration::from_secs(5), reset_notified)
        .await
        .expect("Close 4002 sent to daemon");

    // 3. Daemon MUST NOT exit fatally on Close 4002; it must auto-reconnect (epoch >= 2), receive
    //    `cancelled_run_ids: [run1_id]` in `worker.registered`, kill local adapter, and remain live!
    let snap2 = wait_for_daemon_connected(&mut state_rx, 2).await;
    assert!(snap2.connected);
    tokio::time::timeout(Duration::from_secs(3), cancelled1_rx)
        .await
        .expect("cancelled_run_ids on reconnect must cancel local adapter")
        .expect("recv cancel1");

    // 4. Prove daemon is still operational by dispatching a follow-up mention.
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@r3-worker verify-alive".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post verify-alive");
    let reply =
        wait_for_room_message_containing(&state, "general", "alive-after-4002-saturation-reset")
            .await;
    assert_eq!(reply.sender_id, "r3-worker");

    // 5. Contrast: real Admin Kick MUST still send Close 4001 and terminate daemon fatally!
    state
        .auth
        .kick_worker(&admin_actor(), "r3-worker")
        .await
        .expect("kick r3-worker");
    let kick_err = tokio::time::timeout(Duration::from_secs(5), daemon_handle)
        .await
        .expect("kicked daemon exits promptly")
        .expect("join daemon")
        .expect_err("Admin kick (Close 4001) must exit fatally");
    assert_eq!(kick_err.code, nexus_protocol::ErrorCode::ErrStaleConnection);

    proxy.stop().await;
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn daemon_holds_execution_slot_until_cancelled_or_deadman_adapter_actually_exits() {
    let (state, hub_addr, worker_token, hub_shutdown, hub_handle, data_dir) =
        start_hub_for_daemon().await;
    let proxy = ControllableTcpProxy::start(hub_addr).await;
    let worktree = make_temp_dir("dot-nexus-wt-r1-slot");

    let (started_a_tx, started_a_rx) = oneshot::channel();
    let (cancel_obs_a_tx, cancel_obs_a_rx) = oneshot::channel();
    let (allow_exit_a_tx, allow_exit_a_rx) = oneshot::channel();

    let (started_c_tx, started_c_rx) = oneshot::channel();
    let (cancel_obs_c_tx, cancel_obs_c_rx) = oneshot::channel();
    let (allow_exit_c_tx, allow_exit_c_rx) = oneshot::channel();

    let adapter = Arc::new(ScriptedAdapter::new(vec![
        // A: explicitly cancelled, holds cleanup until released.
        ScriptedBehavior::CancelCleanupGated {
            started_tx: started_a_tx,
            cancel_observed_tx: cancel_obs_a_tx,
            allow_exit_rx: allow_exit_a_rx,
        },
        // B: queued behind A, MUST NOT start until A finishes exiting.
        ScriptedBehavior::ImmediateSuccess {
            deltas: Vec::new(),
            final_text: "after-cancel-cleanup-B".to_owned(),
        },
        // C: cancelled via disconnect deadman timer, holds cleanup across reconnect until released.
        ScriptedBehavior::CancelCleanupGated {
            started_tx: started_c_tx,
            cancel_observed_tx: cancel_obs_c_tx,
            allow_exit_rx: allow_exit_c_rx,
        },
        // D: queued while offline and dispatched on reconnect, MUST NOT start until C exits.
        ScriptedBehavior::ImmediateSuccess {
            deltas: Vec::new(),
            final_text: "after-deadman-cleanup-D".to_owned(),
        },
    ]));

    let mut cfg = AgentDaemonConfig::with_defaults(
        format!("http://{}", proxy.local_addr),
        "slot-worker",
        AdapterKind::ClaudeCode,
        &worktree,
    );
    cfg.worker_token = Some(worker_token);
    cfg.disconnect_grace = Duration::from_secs(5);
    cfg.reconnect_initial_backoff = Duration::from_millis(80);
    cfg.reconnect_max_backoff = Duration::from_millis(120);
    cfg.heartbeat_interval = Duration::from_secs(30);

    let daemon = AgentDaemon::with_adapter(cfg, adapter.clone());
    let mut state_rx = daemon.subscribe_state();
    let daemon_shutdown = CancellationToken::new();
    let daemon_handle = {
        let d = daemon.clone();
        let s = daemon_shutdown.clone();
        tokio::spawn(async move { d.run_until(s).await })
    };
    let _ = wait_for_daemon_connected(&mut state_rx, 1).await;

    // --- Part 1: Explicit cancel of A while B is queued ---
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@slot-worker job-A".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post A");
    let run_a_id = tokio::time::timeout(Duration::from_secs(5), started_a_rx)
        .await
        .expect("A started")
        .expect("recv A");

    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@slot-worker job-B".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post B");

    // Cancel A -> hub immediately drains B over WS, but A is still tearing down!
    state
        .dispatch
        .cancel_single_run("slot-worker", &run_a_id, CancelReason::Timeout)
        .await
        .expect("cancel A");
    tokio::time::timeout(Duration::from_secs(3), cancel_obs_a_rx)
        .await
        .expect("A observed cancel")
        .expect("recv obs A");

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        adapter.invocations.load(Ordering::SeqCst),
        1,
        "B MUST NOT invoke adapter while cancelled A is still cleaning up"
    );

    // Release A's teardown -> B now starts exactly once and posts its result!
    allow_exit_a_tx.send(()).expect("allow A exit");
    let msg_b = wait_for_room_message_containing(&state, "general", "after-cancel-cleanup-B").await;
    assert_eq!(msg_b.sender_id, "slot-worker");
    assert_eq!(adapter.invocations.load(Ordering::SeqCst), 2);

    // Wait for B's `run.acked` so hub & daemon are cleanly idle before Part 2.
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if state_rx.borrow().active_run_ids.is_empty() {
                return;
            }
            state_rx.changed().await.expect("watch alive");
        }
    })
    .await
    .expect("B acknowledged");

    // --- Part 2: Disconnect deadman expiry of C, reconnect while C is still cleaning up ---
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@slot-worker job-C".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post C");
    let _run_c_id = tokio::time::timeout(Duration::from_secs(5), started_c_rx)
        .await
        .expect("C started")
        .expect("recv C");

    proxy.sever_and_pause();
    tokio::time::timeout(Duration::from_secs(9), cancel_obs_c_rx)
        .await
        .expect("deadman timer cancelled C")
        .expect("recv obs C");

    // Reserve D while offline, then reconnect while C has NOT exited yet!
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@slot-worker job-D".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post D");

    proxy.resume_accepting();
    let _ = wait_for_daemon_connected(&mut state_rx, 2).await;

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        adapter.invocations.load(Ordering::SeqCst),
        3,
        "D MUST NOT invoke adapter after deadman reconnect until C finishes exiting"
    );

    allow_exit_c_tx.send(()).expect("allow C exit");
    let msg_d =
        wait_for_room_message_containing(&state, "general", "after-deadman-cleanup-D").await;
    assert_eq!(msg_d.sender_id, "slot-worker");
    assert_eq!(adapter.invocations.load(Ordering::SeqCst), 4);

    daemon_shutdown.cancel();
    daemon_handle
        .await
        .expect("join daemon")
        .expect("clean exit");
    proxy.stop().await;
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn daemon_retries_unacked_outcome_on_live_socket_after_sqlite_commit_failure_and_advances_queue()
 {
    let (state, hub_addr, worker_token, hub_shutdown, hub_handle, data_dir) =
        start_hub_for_daemon().await;
    let worktree = make_temp_dir("dot-nexus-wt-r2-live-retry");

    let (started_a_tx, started_a_rx) = oneshot::channel();
    let (release_a_tx, release_a_rx) = oneshot::channel();

    let adapter = Arc::new(ScriptedAdapter::new(vec![
        ScriptedBehavior::Gated {
            started_tx: started_a_tx,
            release_rx: release_a_rx,
            cancelled_tx: None,
        },
        ScriptedBehavior::ImmediateSuccess {
            deltas: Vec::new(),
            final_text: "r2-live-b-unblocked".to_owned(),
        },
    ]));

    let mut cfg = AgentDaemonConfig::with_defaults(
        format!("http://{hub_addr}"),
        "r2live-worker",
        AdapterKind::ClaudeCode,
        &worktree,
    );
    cfg.worker_token = Some(worker_token);
    cfg.outcome_ack_timeout = Duration::from_millis(400);
    cfg.outcome_retry_backoff = Duration::from_millis(80);
    cfg.heartbeat_interval = Duration::from_secs(30);

    let daemon = AgentDaemon::with_adapter(cfg, adapter.clone());
    let mut state_rx = daemon.subscribe_state();
    let daemon_shutdown = CancellationToken::new();
    let daemon_handle = {
        let d = daemon.clone();
        let s = daemon_shutdown.clone();
        tokio::spawn(async move { d.run_until(s).await })
    };
    let snap1 = wait_for_daemon_connected(&mut state_rx, 1).await;
    assert_eq!(snap1.conn_epoch, 1);

    // Start A and queue B behind it.
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@r2live-worker job-a".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post A");
    let run_a_id = tokio::time::timeout(Duration::from_secs(5), started_a_rx)
        .await
        .expect("A started")
        .expect("recv A");

    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@r2live-worker job-b".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post B");

    // Inject a transient SQLite failure on updating `run_a_id` to `succeeded` while keeping the
    // WebSocket connection alive!
    let run_a_for_trigger = run_a_id.clone();
    state
        .store
        .write(move |tx| {
            tx.execute_batch(&format!(
                "CREATE TRIGGER fail_run_a_commit_once
                 BEFORE UPDATE OF status ON worker_runs
                 WHEN NEW.run_id = '{run_a_for_trigger}' AND NEW.status = 'succeeded'
                 BEGIN
                     SELECT RAISE(ABORT, 'simulated_transient_commit_failure');
                 END;"
            ))
            .expect("install abort trigger");
            Ok(())
        })
        .await
        .expect("install trigger");

    // Release A -> first `run.completed` fails SQLite commit and receives retryable `ERR_INTERNAL`
    // while WS stays connected at epoch 1!
    release_a_tx
        .send(Ok("r2-live-a-committed".to_owned()))
        .expect("release A");

    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(
        state_rx.borrow().connected,
        "WS connection must stay open across transient SQLite commit error"
    );
    assert_eq!(
        state_rx.borrow().active_run_ids,
        vec![run_a_id.clone()],
        "daemon must retain unacknowledged run_a after transient commit failure"
    );

    // Clear the transient fault without touching the socket -> daemon's retry loop MUST
    // re-submit `run.completed` on the live socket, commit A once, receive `run.acked`, and
    // unblock queued B!
    state
        .store
        .write(|tx| {
            tx.execute_batch("DROP TRIGGER IF EXISTS fail_run_a_commit_once;")
                .expect("drop abort trigger");
            Ok(())
        })
        .await
        .expect("drop trigger");

    let msg_a = wait_for_room_message_containing(&state, "general", "r2-live-a-committed").await;
    assert_eq!(msg_a.sender_id, "r2live-worker");
    let msg_b = wait_for_room_message_containing(&state, "general", "r2-live-b-unblocked").await;
    assert_eq!(msg_b.sender_id, "r2live-worker");

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if state_rx.borrow().active_run_ids.is_empty() {
                return;
            }
            state_rx.changed().await.expect("watch alive");
        }
    })
    .await
    .expect("all runs acknowledged and cleared");

    // Verify A was committed exactly once on the SAME live socket (epoch 1) and B executed once.
    assert_eq!(state_rx.borrow().conn_epoch, 1);
    let msgs = state
        .room
        .list_messages(&admin_actor(), "general", Default::default())
        .await
        .expect("list messages");
    assert_eq!(
        msgs.messages
            .iter()
            .filter(|m| m.body_md == "r2-live-a-committed")
            .count(),
        1
    );
    assert_eq!(
        msgs.messages
            .iter()
            .filter(|m| m.body_md == "r2-live-b-unblocked")
            .count(),
        1
    );
    assert_eq!(adapter.invocations.load(Ordering::SeqCst), 2);

    daemon_shutdown.cancel();
    daemon_handle
        .await
        .expect("join daemon")
        .expect("clean exit");
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn daemon_closes_oversized_result_as_failed_on_live_socket_and_advances_queue() {
    let (state, hub_addr, worker_token, hub_shutdown, hub_handle, data_dir) =
        start_hub_for_daemon().await;
    let worktree = make_temp_dir("dot-nexus-wt-r1-oversize");

    let oversized_text = "x".repeat(256 * 1024 + 64);
    let adapter = Arc::new(ScriptedAdapter::new(vec![
        ScriptedBehavior::CustomResult(AdapterInvokeResult {
            final_text: oversized_text,
            reasoning_text: None,
            session_handle: Some("rejected-oversize-handle".to_owned()),
            usage: None,
            context_metric: ContextMetric::Exact { pct: 77.0 },
        }),
        ScriptedBehavior::ImmediateSuccess {
            deltas: Vec::new(),
            final_text: "after-oversize-B-succeeded".to_owned(),
        },
    ]));

    let mut cfg = AgentDaemonConfig::with_defaults(
        format!("http://{hub_addr}"),
        "oversize-worker",
        AdapterKind::ClaudeCode,
        &worktree,
    );
    cfg.worker_token = Some(worker_token);
    cfg.heartbeat_interval = Duration::from_millis(80);

    let daemon = AgentDaemon::with_adapter(cfg, adapter.clone());
    let mut state_rx = daemon.subscribe_state();
    let daemon_shutdown = CancellationToken::new();
    let daemon_handle = {
        let d = daemon.clone();
        let s = daemon_shutdown.clone();
        tokio::spawn(async move { d.run_until(s).await })
    };
    let snap1 = wait_for_daemon_connected(&mut state_rx, 1).await;
    assert_eq!(snap1.conn_epoch, 1);

    // Queue A (oversized >256 KiB output with unique session handle & 77% metric) followed by B.
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@oversize-worker job-a".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post A");
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@oversize-worker job-b".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post B");

    // Hub MUST close A as `failed` with a room system failure summary (never leaving it `running`)
    // and automatically drain & run B on the SAME live WS connection (`conn_epoch == 1`).
    let fail_sys =
        wait_for_room_message_containing(&state, "general", "final_text exceeds maximum size")
            .await;
    assert_eq!(fail_sys.sender_id, "system");
    let msg_b =
        wait_for_room_message_containing(&state, "general", "after-oversize-B-succeeded").await;
    assert_eq!(msg_b.sender_id, "oversize-worker");

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if state_rx.borrow().active_run_ids.is_empty() {
                return;
            }
            state_rx.changed().await.expect("watch alive");
        }
    })
    .await
    .expect("oversize and follow-up runs acknowledged");

    // Allow at least one heartbeat so any leaked local metric/turn count would hit SQLite.
    tokio::time::sleep(Duration::from_millis(160)).await;

    assert_eq!(state_rx.borrow().conn_epoch, 1);
    assert_eq!(adapter.invocations.load(Ordering::SeqCst), 2);
    // B MUST NOT inherit A's rejected `session_handle` (`REQ-050 R2`).
    let handles = adapter
        .invoked_session_handles
        .lock()
        .expect("lock")
        .clone();
    assert_eq!(handles, vec![None, None]);
    let (ctx_pct, turns, active_handle): (i64, i64, Option<String>) = state
        .store
        .read(|conn| {
            conn.query_row(
                "SELECT context_pct, turn_count_in_gen, active_session_handle
                 FROM workers WHERE worker_id = 'oversize-worker'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .map_err(|e| nexus_protocol::DomainError::validation(e.to_string()))
        })
        .await
        .expect("read worker metrics");
    assert_eq!(
        turns, 1,
        "only succeeded run B should increment turn_count_in_gen"
    );
    assert_eq!(
        ctx_pct, 12,
        "failed run A's 77% metric must never overwrite worker context_pct"
    );
    assert_eq!(active_handle.as_deref(), Some("sess-ok"));

    let running_count: i64 = state
        .store
        .read(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM worker_runs WHERE worker_id = 'oversize-worker' AND status = 'running'",
                [],
                |r| r.get(0),
            )
            .map_err(|e| nexus_protocol::DomainError::validation(e.to_string()))
        })
        .await
        .expect("count running");
    assert_eq!(running_count, 0);

    daemon_shutdown.cancel();
    daemon_handle
        .await
        .expect("join daemon")
        .expect("clean exit");
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn daemon_recovers_from_adapter_panic_under_delta_burst_and_advances_queue() {
    let (state, hub_addr, worker_token, hub_shutdown, hub_handle, data_dir) =
        start_hub_for_daemon().await;
    let worktree = make_temp_dir("dot-nexus-wt-r2-panic-burst");

    // Stand up a pass-through WS proxy that pauses reading client `run.stream_delta` frames until
    // the adapter confirms bounded `delta_tx` saturation (`dropped_delta_count() > 0`) and panics.
    let resume_consumer = Arc::new(Notify::new());
    let proxy_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind delta proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");
    let proxy_stop = CancellationToken::new();
    let proxy_task = {
        let stop = proxy_stop.clone();
        let resume = Arc::clone(&resume_consumer);
        let tok = worker_token.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    () = stop.cancelled() => break,
                    res = proxy_listener.accept() => {
                        let Ok((inbound, _)) = res else { break };
                        let stop_c = stop.clone();
                        let resume_c = Arc::clone(&resume);
                        let tok_c = tok.clone();
                        tokio::spawn(async move {
                            let Ok(mut c_ws) = tokio_tungstenite::accept_async(inbound).await else { return };
                            use tokio_tungstenite::tungstenite::client::IntoClientRequest;
                            let Ok(mut req) = format!("ws://{hub_addr}/ws/worker").into_client_request() else { return };
                            req.headers_mut().insert(
                                "Authorization",
                                format!("Bearer {}", tok_c.expose()).parse().unwrap(),
                            );
                            let Ok((mut h_ws, _)) = tokio_tungstenite::connect_async(req).await else { return };
                            let mut paused_once = false;
                            loop {
                                tokio::select! {
                                    biased;
                                    () = stop_c.cancelled() => break,
                                    cm = c_ws.next() => {
                                        let Some(Ok(msg)) = cm else { break };
                                        if !paused_once {
                                            if let WsMessage::Text(ref txt) = msg {
                                                if matches!(
                                                    serde_json::from_str::<WorkerClientFrame>(txt),
                                                    Ok(WorkerClientFrame::RunStreamDelta { .. })
                                                ) {
                                                    paused_once = true;
                                                    let _ = tokio::time::timeout(
                                                        Duration::from_secs(3),
                                                        resume_c.notified(),
                                                    )
                                                    .await;
                                                }
                                            }
                                        }
                                        if h_ws.send(msg).await.is_err() { break }
                                    }
                                    hm = h_ws.next() => {
                                        let Some(Ok(msg)) = hm else { break };
                                        if c_ws.send(msg).await.is_err() { break }
                                    }
                                }
                            }
                        });
                    }
                }
            }
        })
    };

    let daemon_slot: Arc<std::sync::OnceLock<AgentDaemon>> = Arc::new(std::sync::OnceLock::new());
    let daemon_slot_check = Arc::clone(&daemon_slot);
    let adapter = Arc::new(ScriptedAdapter::new(vec![
        ScriptedBehavior::SaturatedDeltaBurstThenPanic {
            is_saturated: Arc::new(move || {
                daemon_slot_check
                    .get()
                    .is_some_and(|d| d.dropped_delta_count() > 0)
            }),
            resume_consumer: Arc::clone(&resume_consumer),
        },
        ScriptedBehavior::ImmediateSuccess {
            deltas: Vec::new(),
            final_text: "after-panic-under-burst-B".to_owned(),
        },
    ]));

    let mut cfg = AgentDaemonConfig::with_defaults(
        format!("http://{proxy_addr}"),
        "panic-worker",
        AdapterKind::ClaudeCode,
        &worktree,
    );
    cfg.worker_token = Some(worker_token);
    cfg.delta_queue_capacity = 1;
    cfg.heartbeat_interval = Duration::from_secs(30);

    let daemon = AgentDaemon::with_adapter(cfg, adapter.clone());
    daemon_slot.set(daemon.clone()).expect("set daemon slot");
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
                body_md: "@panic-worker burst-panic".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post panic A");
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@panic-worker follow-up-B".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post B");

    // A MUST reach confirmed delta saturation (`dropped_delta_count > 0`) before panicking,
    // fail cleanly with a panic summary (1x), and release the local execution slot so B runs once!
    let panic_sys =
        wait_for_room_message_containing(&state, "general", "adapter task panicked").await;
    assert_eq!(panic_sys.sender_id, "system");
    let msg_b =
        wait_for_room_message_containing(&state, "general", "after-panic-under-burst-B").await;
    assert_eq!(msg_b.sender_id, "panic-worker");

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if state_rx.borrow().active_run_ids.is_empty() {
                return;
            }
            state_rx.changed().await.expect("watch alive");
        }
    })
    .await
    .expect("panic and follow-up runs acknowledged");

    assert!(
        daemon.dropped_delta_count() > 0,
        "regression must prove bounded delta queue actually saturated before panic"
    );
    let msgs = state
        .room
        .list_messages(&admin_actor(), "general", Default::default())
        .await
        .expect("list messages");
    assert_eq!(
        msgs.messages
            .iter()
            .filter(|m| m.body_md.contains("adapter task panicked"))
            .count(),
        1
    );
    assert_eq!(adapter.invocations.load(Ordering::SeqCst), 2);

    daemon_shutdown.cancel();
    daemon_handle
        .await
        .expect("join daemon")
        .expect("clean exit");
    proxy_stop.cancel();
    let _ = proxy_task.await;
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn daemon_rejects_non_finite_context_metrics_as_failed_and_advances_queue() {
    let (state, hub_addr, worker_token, hub_shutdown, hub_handle, data_dir) =
        start_hub_for_daemon().await;
    let worktree = make_temp_dir("dot-nexus-wt-r1-nonfinite");

    let adapter = Arc::new(ScriptedAdapter::new(vec![
        ScriptedBehavior::CustomResult(AdapterInvokeResult {
            final_text: "short-nan-output".to_owned(),
            reasoning_text: None,
            session_handle: Some("bad-nan-handle".to_owned()),
            usage: None,
            context_metric: ContextMetric::Exact { pct: f32::NAN },
        }),
        ScriptedBehavior::CustomResult(AdapterInvokeResult {
            final_text: "short-pos-inf-output".to_owned(),
            reasoning_text: None,
            session_handle: Some("bad-posinf-handle".to_owned()),
            usage: None,
            context_metric: ContextMetric::Exact { pct: f32::INFINITY },
        }),
        ScriptedBehavior::CustomResult(AdapterInvokeResult {
            final_text: "short-neg-inf-output".to_owned(),
            reasoning_text: None,
            session_handle: Some("bad-neginf-handle".to_owned()),
            usage: None,
            context_metric: ContextMetric::Estimated {
                pct: f32::NEG_INFINITY,
                turns: 9,
            },
        }),
        ScriptedBehavior::ImmediateSuccess {
            deltas: Vec::new(),
            final_text: "after-nonfinite-B-succeeded".to_owned(),
        },
    ]));

    let mut cfg = AgentDaemonConfig::with_defaults(
        format!("http://{hub_addr}"),
        "nonfinite-worker",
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
    let _ = wait_for_daemon_connected(&mut state_rx, 1).await;

    for label in ["nan", "pos-inf", "neg-inf", "final-ok"] {
        state
            .room
            .post_message(
                &admin_actor(),
                "general",
                PostMessageRequest {
                    body_md: format!("@nonfinite-worker case-{label}"),
                    thread_id: None,
                    attachment_ids: Vec::new(),
                },
            )
            .await
            .expect("post case");
    }

    let msg_b =
        wait_for_room_message_containing(&state, "general", "after-nonfinite-B-succeeded").await;
    assert_eq!(msg_b.sender_id, "nonfinite-worker");

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if state_rx.borrow().active_run_ids.is_empty() {
                return;
            }
            state_rx.changed().await.expect("watch alive");
        }
    })
    .await
    .expect("all runs acknowledged");

    assert_eq!(state_rx.borrow().conn_epoch, 1);
    assert_eq!(adapter.invocations.load(Ordering::SeqCst), 4);

    // None of the 3 rejected runs may leak their session handles into subsequent runs!
    let handles = adapter
        .invoked_session_handles
        .lock()
        .expect("lock")
        .clone();
    assert_eq!(handles, vec![None, None, None, None]);

    let msgs = state
        .room
        .list_messages(&admin_actor(), "general", Default::default())
        .await
        .expect("list messages");
    assert_eq!(
        msgs.messages
            .iter()
            .filter(|m| m.sender_id == "system"
                && m.body_md.contains("context_pct must be a finite number"))
            .count(),
        3,
        "NaN, +Inf, and -Inf must each produce exactly one system failure summary"
    );
    for forbidden in [
        "short-nan-output",
        "short-pos-inf-output",
        "short-neg-inf-output",
    ] {
        assert!(
            !msgs.messages.iter().any(|m| m.body_md.contains(forbidden)),
            "rejected non-finite run output '{forbidden}' must never be posted as a reply"
        );
    }

    let failed_count: i64 = state
        .store
        .read(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM worker_runs WHERE worker_id = 'nonfinite-worker' AND status = 'failed'",
                [],
                |r| r.get(0),
            )
            .map_err(|e| nexus_protocol::DomainError::validation(e.to_string()))
        })
        .await
        .expect("count failed");
    assert_eq!(failed_count, 3);

    daemon_shutdown.cancel();
    daemon_handle
        .await
        .expect("join daemon")
        .expect("clean exit");
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn daemon_does_not_apply_session_or_metrics_when_hub_acks_failed_live_or_on_reconnect() {
    let worktree = make_temp_dir("dot-nexus-wt-r2-failed-ack-meta");
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock ws");
    let mock_addr = listener.local_addr().expect("mock addr");

    let (hb_tx, hb_rx) = oneshot::channel::<Vec<(u32, Option<f32>)>>();

    let server_task = tokio::spawn(async move {
        let send_srv = |frame: WorkerServerFrame| {
            WsMessage::Text(serde_json::to_string(&frame).unwrap().into())
        };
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
                prompt_md: format!("prompt-{rid}"),
                ambient_policy_md: None,
                recent_context: Vec::new(),
                assigned_skills: Vec::new(),
                session_handle: None,
                blind_mode: false,
            })
        };

        let mut observed_heartbeats = Vec::new();

        // Connection 1:
        // - Run 1 completes locally (`Completed` with handle & 66% metric) -> hub sends LIVE
        //   `run.acked(Failed)` -> daemon must NOT apply handle/metrics.
        // - Run 2 completes locally (`Completed` with handle & 88% metric) -> hub drops socket
        //   BEFORE sending `run.acked(Failed)`!
        {
            let (stream, _) = listener.accept().await.expect("accept 1");
            let mut ws = tokio_tungstenite::accept_async(stream).await.expect("ws 1");
            let _ = ws.next().await.expect("reg 1");
            ws.send(send_srv(WorkerServerFrame::Registered(
                WorkerRegisteredPayload {
                    connection_id: "c1".to_owned(),
                    conn_epoch: 1,
                    conn_token: SecretToken::new("dnx_c_1"),
                    active_generation: 1,
                    active_session_handle: None,
                    assigned_skills: Vec::new(),
                    pending_handoff: None,
                    rebound_runs: Vec::new(),
                    acknowledged_run_ids: Vec::new(),
                    acknowledged_runs: Vec::new(),
                    cancelled_run_ids: Vec::new(),
                    unknown_run_ids: Vec::new(),
                    kill_switch: KillSwitchStateDto::default(),
                },
            )))
            .await
            .expect("send reg 1");

            ws.send(send_srv(make_dispatch("run-live-fail-ack")))
                .await
                .expect("dispatch 1");

            // Wait for run 1 completion, reply with `run.acked(Failed)`, capture 1 heartbeat,
            // then dispatch run 2 and drop socket immediately after receiving run 2 completion!
            let mut acked_1 = false;
            let mut dispatched_2 = false;
            while let Some(Ok(msg)) = ws.next().await {
                if let WsMessage::Text(t) = msg {
                    match serde_json::from_str::<WorkerClientFrame>(&t).expect("decode") {
                        WorkerClientFrame::RunCompleted(p) if p.run_id == "run-live-fail-ack" => {
                            ws.send(send_srv(WorkerServerFrame::RunAcked(RunAckedPayload {
                                run_id: p.run_id,
                                status: WorkerRunStatus::Failed,
                            })))
                            .await
                            .expect("send failed ack 1");
                            acked_1 = true;
                        }
                        WorkerClientFrame::Heartbeat(hb) if acked_1 && !dispatched_2 => {
                            observed_heartbeats.push((hb.turn_count_in_gen, hb.context_pct));
                            ws.send(send_srv(make_dispatch("run-reconn-fail-ack")))
                                .await
                                .expect("dispatch 2");
                            dispatched_2 = true;
                        }
                        WorkerClientFrame::RunCompleted(p) if p.run_id == "run-reconn-fail-ack" => {
                            // Drop socket BEFORE sending `run.acked`!
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }

        // Connection 2:
        // - Reconnect reports `active_run_ids: ["run-reconn-fail-ack"]`.
        // - Hub replies with `acknowledged_runs: [{ run_id: "run-reconn-fail-ack", status: Failed }]`
        //   and `active_session_handle: None`.
        // - Capture next heartbeat and dispatch run 3 so we can verify run 3 gets `session_handle: None`.
        {
            let (stream, _) = listener.accept().await.expect("accept 2");
            let mut ws = tokio_tungstenite::accept_async(stream).await.expect("ws 2");
            let first = ws.next().await.expect("reg 2").expect("ok");
            if let WsMessage::Text(txt) = first {
                match serde_json::from_str::<WorkerClientFrame>(&txt).expect("decode reg 2") {
                    WorkerClientFrame::Register(reg) => {
                        assert_eq!(reg.active_run_ids, vec!["run-reconn-fail-ack".to_owned()]);
                    }
                    other => panic!("expected Register on reconnect, got {other:?}"),
                }
            }
            ws.send(send_srv(WorkerServerFrame::Registered(
                WorkerRegisteredPayload {
                    connection_id: "c2".to_owned(),
                    conn_epoch: 2,
                    conn_token: SecretToken::new("dnx_c_2"),
                    active_generation: 1,
                    active_session_handle: None,
                    assigned_skills: Vec::new(),
                    pending_handoff: None,
                    rebound_runs: Vec::new(),
                    acknowledged_run_ids: vec!["run-reconn-fail-ack".to_owned()],
                    acknowledged_runs: vec![RunAckedPayload {
                        run_id: "run-reconn-fail-ack".to_owned(),
                        status: WorkerRunStatus::Failed,
                    }],
                    cancelled_run_ids: Vec::new(),
                    unknown_run_ids: Vec::new(),
                    kill_switch: KillSwitchStateDto::default(),
                },
            )))
            .await
            .expect("send reg 2");

            let mut dispatched_3 = false;
            while let Some(Ok(msg)) = ws.next().await {
                if let WsMessage::Text(t) = msg {
                    match serde_json::from_str::<WorkerClientFrame>(&t).expect("decode 2") {
                        WorkerClientFrame::Heartbeat(hb) if !dispatched_3 => {
                            observed_heartbeats.push((hb.turn_count_in_gen, hb.context_pct));
                            ws.send(send_srv(make_dispatch("run-after-both-failed-acks")))
                                .await
                                .expect("dispatch 3");
                            dispatched_3 = true;
                        }
                        WorkerClientFrame::RunCompleted(p)
                            if p.run_id == "run-after-both-failed-acks" =>
                        {
                            ws.send(send_srv(WorkerServerFrame::RunAcked(RunAckedPayload {
                                run_id: p.run_id,
                                status: WorkerRunStatus::Succeeded,
                            })))
                            .await
                            .expect("ack 3");
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }

        let _ = hb_tx.send(observed_heartbeats);
    });

    let adapter = Arc::new(ScriptedAdapter::new(vec![
        ScriptedBehavior::CustomResult(AdapterInvokeResult {
            final_text: "valid-size-rejected-by-hub-live".to_owned(),
            reasoning_text: None,
            session_handle: Some("rejected-live-handle".to_owned()),
            usage: None,
            context_metric: ContextMetric::Exact { pct: 66.0 },
        }),
        ScriptedBehavior::CustomResult(AdapterInvokeResult {
            final_text: "valid-size-rejected-by-hub-reconn".to_owned(),
            reasoning_text: None,
            session_handle: Some("rejected-reconn-handle".to_owned()),
            usage: None,
            context_metric: ContextMetric::Exact { pct: 88.0 },
        }),
        ScriptedBehavior::ImmediateSuccess {
            deltas: Vec::new(),
            final_text: "clean-third-run".to_owned(),
        },
    ]));

    let mut cfg = AgentDaemonConfig::with_defaults(
        format!("http://{mock_addr}"),
        "failed-ack-worker",
        AdapterKind::ClaudeCode,
        &worktree,
    );
    cfg.heartbeat_interval = Duration::from_millis(60);
    cfg.reconnect_initial_backoff = Duration::from_millis(40);
    cfg.reconnect_max_backoff = Duration::from_millis(80);

    let daemon = AgentDaemon::with_adapter(cfg, adapter.clone());
    let shutdown = CancellationToken::new();
    let daemon_handle = {
        let d = daemon.clone();
        let s = shutdown.clone();
        tokio::spawn(async move { d.run_until(s).await })
    };

    let heartbeats = tokio::time::timeout(Duration::from_secs(5), hb_rx)
        .await
        .expect("server completed both failed-ack scenarios")
        .expect("recv heartbeats");

    // Both heartbeats (after live failed ack AND after reconnect failed ack) MUST show
    // zero turns and no leaked context percentage!
    assert_eq!(heartbeats, vec![(0, None), (0, None)]);

    // Neither run 2 nor run 3 may receive the rejected session handles from run 1 or run 2!
    let handles = adapter
        .invoked_session_handles
        .lock()
        .expect("lock")
        .clone();
    assert_eq!(handles, vec![None, None, None]);

    shutdown.cancel();
    let _ = daemon_handle.await;
    let _ = server_task.await;
    let _ = std::fs::remove_dir_all(&worktree);
}

#[tokio::test]
async fn daemon_clears_stale_context_metrics_after_legacy_id_only_reconnect_ack() {
    let worktree = make_temp_dir("dot-nexus-wt-r1-legacy-id-only-ack");
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock ws");
    let mock_addr = listener.local_addr().expect("mock addr");

    let (hb_tx, hb_rx) = oneshot::channel::<Vec<(u32, Option<f32>, Option<ContextMetricKind>)>>();

    let server_task = tokio::spawn(async move {
        let send_srv = |frame: WorkerServerFrame| {
            WsMessage::Text(serde_json::to_string(&frame).unwrap().into())
        };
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
                prompt_md: format!("prompt-{rid}"),
                ambient_policy_md: None,
                recent_context: Vec::new(),
                assigned_skills: Vec::new(),
                session_handle: None,
                blind_mode: false,
            })
        };

        let mut observed_heartbeats = Vec::new();

        // Connection 1:
        // - Run A completes (`pct = 25.0`, `handle = "sess-a"`) and receives live `run.acked(Succeeded)`.
        // - Run B completes (`pct = 62.0`, `handle = "sess-b"`). The hub waits for a heartbeat
        //   before dropping the socket without sending `run.acked`.
        {
            let (stream, _) = listener.accept().await.expect("accept 1");
            let mut ws = tokio_tungstenite::accept_async(stream).await.expect("ws 1");
            let _ = ws.next().await.expect("reg 1");
            ws.send(send_srv(WorkerServerFrame::Registered(
                WorkerRegisteredPayload {
                    connection_id: "legacy-c1".to_owned(),
                    conn_epoch: 1,
                    conn_token: SecretToken::new("dnx_c_legacy_1"),
                    active_generation: 1,
                    active_session_handle: None,
                    assigned_skills: Vec::new(),
                    pending_handoff: None,
                    rebound_runs: Vec::new(),
                    acknowledged_run_ids: Vec::new(),
                    acknowledged_runs: Vec::new(),
                    cancelled_run_ids: Vec::new(),
                    unknown_run_ids: Vec::new(),
                    kill_switch: KillSwitchStateDto::default(),
                },
            )))
            .await
            .expect("send reg 1");

            ws.send(send_srv(make_dispatch("legacy-run-a")))
                .await
                .expect("dispatch a");

            let mut acked_a = false;
            let mut dispatched_b = false;
            let mut completed_b = false;
            while let Some(Ok(msg)) = ws.next().await {
                if let WsMessage::Text(t) = msg {
                    match serde_json::from_str::<WorkerClientFrame>(&t).expect("decode 1") {
                        WorkerClientFrame::RunCompleted(p) if p.run_id == "legacy-run-a" => {
                            ws.send(send_srv(WorkerServerFrame::RunAcked(RunAckedPayload {
                                run_id: p.run_id,
                                status: WorkerRunStatus::Succeeded,
                            })))
                            .await
                            .expect("ack a");
                            acked_a = true;
                        }
                        WorkerClientFrame::Heartbeat(hb)
                            if acked_a && !dispatched_b && hb.turn_count_in_gen >= 1 =>
                        {
                            observed_heartbeats.push((
                                hb.turn_count_in_gen,
                                hb.context_pct,
                                hb.context_metric_kind,
                            ));
                            ws.send(send_srv(make_dispatch("legacy-run-b")))
                                .await
                                .expect("dispatch b");
                            dispatched_b = true;
                        }
                        WorkerClientFrame::RunCompleted(p) if p.run_id == "legacy-run-b" => {
                            completed_b = true;
                        }
                        WorkerClientFrame::Heartbeat(hb) if completed_b => {
                            observed_heartbeats.push((
                                hb.turn_count_in_gen,
                                hb.context_pct,
                                hb.context_metric_kind,
                            ));
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }

        // Connection 2:
        // - Simulate a legacy hub that sends ONLY `acknowledged_run_ids: ["legacy-run-b"]` with an
        //   empty `acknowledged_runs: []` (and authoritative `active_session_handle: Some("sess-b")`).
        // - Verify the daemon's next heartbeat sends `context_pct: None` / `context_metric_kind: None`
        //   instead of overwriting hub's committed 62% with stale 25%, and then Run C updates
        //   metrics cleanly on live `run.acked(Succeeded)`.
        {
            let (stream, _) = listener.accept().await.expect("accept 2");
            let mut ws = tokio_tungstenite::accept_async(stream).await.expect("ws 2");
            let first = ws.next().await.expect("reg 2").expect("ok");
            if let WsMessage::Text(txt) = first {
                match serde_json::from_str::<WorkerClientFrame>(&txt).expect("decode reg 2") {
                    WorkerClientFrame::Register(reg) => {
                        assert_eq!(reg.active_run_ids, vec!["legacy-run-b".to_owned()]);
                    }
                    other => panic!("expected Register on reconnect, got {other:?}"),
                }
            }
            ws.send(send_srv(WorkerServerFrame::Registered(
                WorkerRegisteredPayload {
                    connection_id: "legacy-c2".to_owned(),
                    conn_epoch: 2,
                    conn_token: SecretToken::new("dnx_c_legacy_2"),
                    active_generation: 1,
                    active_session_handle: Some("sess-b".to_owned()),
                    assigned_skills: Vec::new(),
                    pending_handoff: None,
                    rebound_runs: Vec::new(),
                    acknowledged_run_ids: vec!["legacy-run-b".to_owned()],
                    acknowledged_runs: Vec::new(),
                    cancelled_run_ids: Vec::new(),
                    unknown_run_ids: Vec::new(),
                    kill_switch: KillSwitchStateDto::default(),
                },
            )))
            .await
            .expect("send reg 2");

            let mut dispatched_c = false;
            let mut acked_c = false;
            while let Some(Ok(msg)) = ws.next().await {
                if let WsMessage::Text(t) = msg {
                    match serde_json::from_str::<WorkerClientFrame>(&t).expect("decode 2") {
                        WorkerClientFrame::Heartbeat(hb) if !dispatched_c => {
                            observed_heartbeats.push((
                                hb.turn_count_in_gen,
                                hb.context_pct,
                                hb.context_metric_kind,
                            ));
                            ws.send(send_srv(make_dispatch("legacy-run-c")))
                                .await
                                .expect("dispatch c");
                            dispatched_c = true;
                        }
                        WorkerClientFrame::RunCompleted(p) if p.run_id == "legacy-run-c" => {
                            ws.send(send_srv(WorkerServerFrame::RunAcked(RunAckedPayload {
                                run_id: p.run_id,
                                status: WorkerRunStatus::Succeeded,
                            })))
                            .await
                            .expect("ack c");
                            acked_c = true;
                        }
                        WorkerClientFrame::Heartbeat(hb)
                            if acked_c && hb.turn_count_in_gen >= 2 =>
                        {
                            observed_heartbeats.push((
                                hb.turn_count_in_gen,
                                hb.context_pct,
                                hb.context_metric_kind,
                            ));
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }

        let _ = hb_tx.send(observed_heartbeats);
    });

    let adapter = Arc::new(ScriptedAdapter::new(vec![
        ScriptedBehavior::CustomResult(AdapterInvokeResult {
            final_text: "reply-a".to_owned(),
            reasoning_text: None,
            session_handle: Some("sess-a".to_owned()),
            usage: None,
            context_metric: ContextMetric::Exact { pct: 25.0 },
        }),
        ScriptedBehavior::CustomResult(AdapterInvokeResult {
            final_text: "reply-b".to_owned(),
            reasoning_text: None,
            session_handle: Some("sess-b".to_owned()),
            usage: None,
            context_metric: ContextMetric::Exact { pct: 62.0 },
        }),
        ScriptedBehavior::CustomResult(AdapterInvokeResult {
            final_text: "reply-c".to_owned(),
            reasoning_text: None,
            session_handle: Some("sess-c".to_owned()),
            usage: None,
            context_metric: ContextMetric::Exact { pct: 74.0 },
        }),
    ]));

    let mut cfg = AgentDaemonConfig::with_defaults(
        format!("http://{mock_addr}"),
        "legacy-id-ack-worker",
        AdapterKind::ClaudeCode,
        &worktree,
    );
    cfg.heartbeat_interval = Duration::from_millis(60);
    cfg.reconnect_initial_backoff = Duration::from_millis(40);
    cfg.reconnect_max_backoff = Duration::from_millis(80);

    let daemon = AgentDaemon::with_adapter(cfg, adapter.clone());
    let shutdown = CancellationToken::new();
    let daemon_handle = {
        let d = daemon.clone();
        let s = shutdown.clone();
        tokio::spawn(async move { d.run_until(s).await })
    };

    let heartbeats = tokio::time::timeout(Duration::from_secs(5), hb_rx)
        .await
        .expect("legacy id-only ack scenario completed")
        .expect("recv heartbeats");

    assert_eq!(heartbeats.len(), 4);
    // After live Succeeded ack for A: 1 turn, 25%.
    assert_eq!(
        heartbeats[0],
        (1, Some(25.0), Some(ContextMetricKind::Exact))
    );
    // Between B's completion and its ack the previous turn's metric would overwrite the hub's.
    assert_eq!(heartbeats[1], (1, None, None));
    // After legacy ID-only ack for B: daemon does NOT speculate success (turns stays 1) AND clears
    // stale cached context_pct to None so hub's committed 62% is NOT overwritten by stale 25%.
    assert_eq!(heartbeats[2], (1, None, None));
    // After live Succeeded ack for C: fresh metric 74% is reported cleanly.
    assert_eq!(
        heartbeats[3],
        (2, Some(74.0), Some(ContextMetricKind::Exact))
    );

    // Run C must still receive the hub-authoritative `sess-b` synced from `worker.registered`.
    let handles = adapter
        .invoked_session_handles
        .lock()
        .expect("lock")
        .clone();
    assert_eq!(
        handles,
        vec![None, Some("sess-a".to_owned()), Some("sess-b".to_owned())]
    );

    shutdown.cancel();
    let _ = daemon_handle.await;
    let _ = server_task.await;
    let _ = std::fs::remove_dir_all(&worktree);
}
