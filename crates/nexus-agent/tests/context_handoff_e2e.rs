//! End-to-end `AgentDaemon` <-> `BoundHubServer` two-phase context handoff integration tests
//! (`ADR-005`, `US-006 AC-1..AC-4`, `TASK-012`):
//! - Manual handoff + 5-section summary persistence + fresh session bootstrap + follow-up recall
//! - Conditional `.cowork/` workspace detection & sync hint (`OQ-004`, `US-006 AC-4`)
//! - Phase 1 source-session failure fallback to recent room messages (`US-006 AC-3`)
//! - Pre-commit daemon crash recovery via `worker.registered.pending_handoff` (`ADR-005` Phase 3)
//! - Threshold auto-handoff + owned shared resource lock TTL auto-renewal (`ADR-005` §1 & §2)

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use nexus_agent::{
    AdapterError, AdapterEvent, AdapterInvokeRequest, AdapterInvokeResult, AgentAdapter,
    AgentDaemon, AgentDaemonConfig, OpenAiCompatibleAdapter, OpenAiCompatibleConfig,
    REQUIRED_SUMMARY_SECTIONS,
};
use nexus_core::domain::model::{ActorContext, HubConfig};
use nexus_core::infra::store::HubStore;
use nexus_core::service::room::MessageListQuery;
use nexus_core::{AppState, BoundHubServer, build_router};
use nexus_protocol::{
    AcquireLockRequest, AcquireLockResponse, AdapterKind, ContextMetric, HumanRole,
    PostMessageRequest, SecretToken, TriggerHandoffRequest, new_uuid_v7,
};
use tokio::sync::{Notify, mpsc};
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

async fn start_hub(
    data_dir: PathBuf,
) -> (
    Arc<AppState>,
    String,
    SecretToken,
    SecretToken,
    CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    let store = HubStore::in_memory().expect("in-memory store");
    let config = HubConfig {
        data_dir,
        bind_host: "127.0.0.1".to_owned(),
        auth_enabled: true,
        tls_enabled: false,
        is_up_mode: true,
        save_tokens: false,
        allow_insecure_http: false,
        ..HubConfig::default()
    };
    let (state, _pub) = AppState::with_defaults(config, store);
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let state = Arc::new(state);
    let router = build_router(Arc::clone(&state));
    let server = BoundHubServer::bind("127.0.0.1", 0, router, None)
        .await
        .expect("bind hub");
    let addr = server.local_addr();
    let shutdown = CancellationToken::new();
    let st = shutdown.clone();
    let handle = tokio::spawn(async move {
        let _ = server.serve_until(st).await;
    });
    (
        state,
        format!("http://{addr}"),
        boot.initial_admin_token.expect("admin token"),
        boot.initial_worker_token.expect("worker token"),
        shutdown,
        handle,
    )
}

#[derive(Debug, Clone)]
struct RecordedInvoke {
    run_id: String,
    generation: u64,
    session_handle: Option<String>,
    prompt: String,
}

/// Stateful mock adapter modeling separate per-session memory handles so tests verify that a
/// brand-new generation `#N+1` session genuinely recalls persisted decisions via Phase 2 bootstrap.
struct HandoffMemoryAdapter {
    invokes: Arc<Mutex<Vec<RecordedInvoke>>>,
    session_memory: Arc<Mutex<HashMap<String, Vec<String>>>>,
    fail_phase1_summary: Arc<AtomicBool>,
    next_context_pct: Arc<Mutex<f32>>,
    invoke_delay: Duration,
    phase2_gate: Option<Arc<Notify>>,
    phase2_started: Option<Arc<Notify>>,
    session_counter: AtomicUsize,
}

impl HandoffMemoryAdapter {
    fn new() -> Self {
        Self {
            invokes: Arc::new(Mutex::new(Vec::new())),
            session_memory: Arc::new(Mutex::new(HashMap::new())),
            fail_phase1_summary: Arc::new(AtomicBool::new(false)),
            next_context_pct: Arc::new(Mutex::new(35.0)),
            invoke_delay: Duration::ZERO,
            phase2_gate: None,
            phase2_started: None,
            session_counter: AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl AgentAdapter for HandoffMemoryAdapter {
    fn kind(&self) -> AdapterKind {
        AdapterKind::ClaudeCode
    }

    fn model_id(&self) -> &str {
        "claude-sonnet-4-6"
    }

    fn supports_enforced_readonly_plan(&self) -> bool {
        true
    }

    fn persists_sessions_durably(&self) -> bool {
        true
    }

    async fn invoke(
        &self,
        req: AdapterInvokeRequest,
        cancel: CancellationToken,
        _events: mpsc::Sender<AdapterEvent>,
    ) -> Result<AdapterInvokeResult, AdapterError> {
        self.invokes.lock().unwrap().push(RecordedInvoke {
            run_id: req.run_id.clone(),
            generation: req.generation,
            session_handle: req.session_handle.clone(),
            prompt: req.prompt.clone(),
        });

        if !self.invoke_delay.is_zero() {
            tokio::select! {
                () = cancel.cancelled() => return Err(AdapterError::Cancelled("cancelled".to_owned())),
                () = tokio::time::sleep(self.invoke_delay) => {}
            }
        }

        if req.run_id.starts_with("handoff-summary-") {
            if self.fail_phase1_summary.load(Ordering::SeqCst) {
                return Err(AdapterError::BackendFailure(
                    "context window exceeded during summary".to_owned(),
                ));
            }
            let handle_key = req.session_handle.as_deref().unwrap_or("empty");
            let history = self
                .session_memory
                .lock()
                .unwrap()
                .get(handle_key)
                .cloned()
                .unwrap_or_default()
                .join("\n");
            let summary = format!(
                "## Goal\nDeliver context handoff\n\n\
                 ## Confirmed Decisions\n{history}\n\n\
                 ## Changed Files & State\n- crates/nexus-core/src/service/handoff.rs\n\n\
                 ## Open Tasks\n- Verify follow-up recall\n\n\
                 ## Next Action\nAnswer recall query from gen #2"
            );
            return Ok(AdapterInvokeResult {
                final_text: summary,
                reasoning_text: None,
                session_handle: req.session_handle,
                usage: None,
                context_metric: ContextMetric::Exact { pct: 40.0 },
            });
        }

        if req.run_id.starts_with("handoff-bootstrap-") {
            assert!(
                req.session_handle.is_none(),
                "Phase 2 bootstrap MUST NOT pass prior session_handle"
            );
            if let Some(started) = &self.phase2_started {
                started.notify_waiters();
            }
            if let Some(gate) = &self.phase2_gate {
                tokio::select! {
                    () = cancel.cancelled() => return Err(AdapterError::Cancelled("crashed before commit".to_owned())),
                    () = gate.notified() => {}
                }
            }
            let seq = self.session_counter.fetch_add(1, Ordering::SeqCst) + 1;
            let fresh_handle = format!("sess-gen-{}-{seq}", req.generation);
            self.session_memory
                .lock()
                .unwrap()
                .insert(fresh_handle.clone(), vec![req.prompt.clone()]);
            return Ok(AdapterInvokeResult {
                final_text: "HANDOFF_READY".to_owned(),
                reasoning_text: None,
                session_handle: Some(fresh_handle),
                usage: None,
                context_metric: ContextMetric::Exact { pct: 5.0 },
            });
        }

        // Ordinary dispatch turn: reuse handle or create one for generation #1.
        let handle = req.session_handle.unwrap_or_else(|| {
            let seq = self.session_counter.fetch_add(1, Ordering::SeqCst) + 1;
            format!("sess-gen-{}-{seq}", req.generation)
        });
        let reply = {
            let mut map = self.session_memory.lock().unwrap();
            let entry = map.entry(handle.clone()).or_default();
            if req.prompt.contains("RECALL_DECISION") {
                let joined = entry.join("\n");
                if joined.contains("DECISION_ALPHA_7700") {
                    "Recalled confirmed decision: DECISION_ALPHA_7700".to_owned()
                } else {
                    format!("Decision not found in session memory ({handle})")
                }
            } else {
                entry.push(req.prompt.clone());
                format!("Recorded in {handle}")
            }
        };
        let pct = *self.next_context_pct.lock().unwrap();
        Ok(AdapterInvokeResult {
            final_text: reply,
            reasoning_text: None,
            session_handle: Some(handle),
            usage: None,
            context_metric: ContextMetric::Exact { pct },
        })
    }
}

async fn wait_until<F, Fut>(timeout: Duration, mut pred: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let start = Instant::now();
    loop {
        if pred().await {
            return;
        }
        assert!(
            start.elapsed() < timeout,
            "condition did not become true within {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test]
async fn daemon_manual_handoff_recall_and_conditional_cowork_hint() {
    for with_cowork in [false, true] {
        let data_dir = make_temp_dir("dnx-e2e-handoff-data");
        let worktree = make_temp_dir("dnx-e2e-handoff-wt");
        if with_cowork {
            std::fs::create_dir_all(worktree.join(".cowork")).expect("create .cowork dir");
        }

        let (state, http_base, admin_tok, worker_tok, hub_shutdown, hub_handle) =
            start_hub(data_dir.clone()).await;

        let adapter = Arc::new(HandoffMemoryAdapter::new());
        let mut cfg = AgentDaemonConfig::with_defaults(
            &http_base,
            "w-recall",
            AdapterKind::ClaudeCode,
            &worktree,
        );
        cfg.worker_token = Some(worker_tok);
        let daemon = AgentDaemon::with_adapter(cfg, Arc::clone(&adapter) as Arc<dyn AgentAdapter>);
        let state_rx = daemon.subscribe_state();
        let daemon_shutdown = CancellationToken::new();
        let ds = daemon_shutdown.clone();
        let d_clone = daemon.clone();
        let daemon_handle = tokio::spawn(async move { d_clone.run_until(ds).await });

        wait_until(Duration::from_secs(5), || async {
            state_rx.borrow().connected
        })
        .await;

        // 1. Seed a confirmed decision into generation #1 session.
        state
            .room
            .post_message(
                &admin_actor(),
                "general",
                PostMessageRequest {
                    body_md: "@w-recall Remember confirmed decision DECISION_ALPHA_7700".to_owned(),
                    thread_id: None,
                    attachment_ids: Vec::new(),
                },
            )
            .await
            .expect("post seed message");

        wait_until(Duration::from_secs(5), || {
            let st = Arc::clone(&state);
            async move {
                let msgs = st
                    .room
                    .list_messages(&admin_actor(), "general", MessageListQuery::default())
                    .await
                    .expect("list messages");
                msgs.messages
                    .iter()
                    .any(|m| m.body_md.contains("Recorded in sess-gen-1-"))
            }
        })
        .await;

        // 2. Trigger manual handoff via REST.
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("{http_base}/api/v1/workers/w-recall/handoff"))
            .header("Authorization", format!("Bearer {}", admin_tok.expose()))
            .json(&TriggerHandoffRequest {
                trigger_kind: nexus_protocol::HandoffTriggerKind::Manual,
                note: Some("rotate session cleanly".to_owned()),
                room_id: Some("general".to_owned()),
            })
            .send()
            .await
            .expect("trigger handoff");
        assert_eq!(resp.status(), reqwest::StatusCode::ACCEPTED);

        // 3. Wait for generation #2 commit.
        wait_until(Duration::from_secs(8), || async {
            state_rx.borrow().active_generation == 2
                && state_rx.borrow().active_handoff_id.is_none()
        })
        .await;

        // Verify `.nexus/handoffs/w-recall/<handoff_id>.md` contains all 5 sections and `.cowork/`
        // hint matches `with_cowork` (`US-006 AC-2, AC-4`).
        let completed_id = state_rx
            .borrow()
            .last_completed_handoff_id
            .clone()
            .expect("last_completed_handoff_id");
        let summary_path = data_dir
            .join("handoffs")
            .join("w-recall")
            .join(format!("{completed_id}.md"));
        let summary_text = std::fs::read_to_string(&summary_path).expect("read summary file");
        for section in REQUIRED_SUMMARY_SECTIONS {
            assert!(
                summary_text.contains(&format!("## {section}")),
                "summary missing section {section}"
            );
        }

        let invokes = adapter.invokes.lock().unwrap().clone();
        let phase1_invoke = invokes
            .iter()
            .find(|i| i.run_id.starts_with("handoff-summary-"))
            .expect("phase1 invoke");
        assert_eq!(phase1_invoke.generation, 1);
        assert!(
            phase1_invoke
                .session_handle
                .as_deref()
                .is_some_and(|h| h.starts_with("sess-gen-1-"))
        );
        assert_eq!(phase1_invoke.prompt.contains(".cowork/"), with_cowork);

        let phase2_invoke = invokes
            .iter()
            .find(|i| i.run_id.starts_with("handoff-bootstrap-"))
            .expect("phase2 invoke");
        assert_eq!(phase2_invoke.generation, 2);
        assert!(phase2_invoke.session_handle.is_none());

        let cowork_linked_db: i64 = state
            .store
            .read(move |conn| {
                Ok(conn
                    .query_row(
                        "SELECT cowork_linked FROM handoffs WHERE handoff_id = ?1",
                        [completed_id.as_str()],
                        |r| r.get(0),
                    )
                    .expect("query cowork_linked"))
            })
            .await
            .expect("read cowork_linked");
        assert_eq!(cowork_linked_db, i64::from(with_cowork));

        // 4. Ask a follow-up recall query on fresh generation #2 session (`US-006 AC-2`).
        state
            .room
            .post_message(
                &admin_actor(),
                "general",
                PostMessageRequest {
                    body_md: "@w-recall RECALL_DECISION".to_owned(),
                    thread_id: None,
                    attachment_ids: Vec::new(),
                },
            )
            .await
            .expect("post recall query");

        wait_until(Duration::from_secs(5), || {
            let st = Arc::clone(&state);
            async move {
                let msgs = st
                    .room
                    .list_messages(&admin_actor(), "general", MessageListQuery::default())
                    .await
                    .expect("list messages");
                msgs.messages.iter().any(|m| {
                    m.body_md
                        .contains("Recalled confirmed decision: DECISION_ALPHA_7700")
                })
            }
        })
        .await;

        daemon_shutdown.cancel();
        let _ = daemon_handle.await;
        hub_shutdown.cancel();
        let _ = hub_handle.await;
        let _ = std::fs::remove_dir_all(&data_dir);
        let _ = std::fs::remove_dir_all(&worktree);
    }
}

#[tokio::test]
async fn daemon_phase1_failure_falls_back_to_recent_room_context_and_preserves_recall() {
    let data_dir = make_temp_dir("dnx-e2e-fallback-data");
    let worktree = make_temp_dir("dnx-e2e-fallback-wt");
    let (state, http_base, admin_tok, worker_tok, hub_shutdown, hub_handle) =
        start_hub(data_dir.clone()).await;

    let adapter = Arc::new(HandoffMemoryAdapter::new());
    adapter.fail_phase1_summary.store(true, Ordering::SeqCst);

    let mut cfg = AgentDaemonConfig::with_defaults(
        &http_base,
        "w-fallback",
        AdapterKind::ClaudeCode,
        &worktree,
    );
    cfg.worker_token = Some(worker_tok);
    let daemon = AgentDaemon::with_adapter(cfg, Arc::clone(&adapter) as Arc<dyn AgentAdapter>);
    let state_rx = daemon.subscribe_state();
    let daemon_shutdown = CancellationToken::new();
    let ds = daemon_shutdown.clone();
    let d_clone = daemon.clone();
    let daemon_handle = tokio::spawn(async move { d_clone.run_until(ds).await });

    wait_until(Duration::from_secs(5), || async {
        state_rx.borrow().connected
    })
    .await;

    // Post a room message containing a confirmed decision (no prior worker memory required because
    // Phase 1 will fail and fall back to recent room messages!).
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "Team agreed on DECISION_ALPHA_7700 for local hub port.".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post room decision");

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{http_base}/api/v1/workers/w-fallback/handoff"))
        .header("Authorization", format!("Bearer {}", admin_tok.expose()))
        .json(&TriggerHandoffRequest::default())
        .send()
        .await
        .expect("trigger handoff");
    assert_eq!(resp.status(), reqwest::StatusCode::ACCEPTED);

    // Wait for fallback summary -> Phase 2 bootstrap -> commit (#2).
    wait_until(Duration::from_secs(8), || async {
        state_rx.borrow().active_generation == 2 && state_rx.borrow().active_handoff_id.is_none()
    })
    .await;

    let completed_id = state_rx
        .borrow()
        .last_completed_handoff_id
        .clone()
        .expect("completed handoff id");
    let summary_text = std::fs::read_to_string(
        data_dir
            .join("handoffs")
            .join("w-fallback")
            .join(format!("{completed_id}.md")),
    )
    .expect("read fallback summary");
    assert!(summary_text.contains("Fallback Summary"));
    assert!(summary_text.contains("DECISION_ALPHA_7700"));

    // Recall on generation #2 succeeds using the fallback summary injected in Phase 2!
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@w-fallback RECALL_DECISION".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post recall");

    wait_until(Duration::from_secs(5), || {
        let st = Arc::clone(&state);
        async move {
            let msgs = st
                .room
                .list_messages(&admin_actor(), "general", MessageListQuery::default())
                .await
                .expect("list messages");
            msgs.messages.iter().any(|m| {
                m.body_md
                    .contains("Recalled confirmed decision: DECISION_ALPHA_7700")
            })
        }
    })
    .await;

    daemon_shutdown.cancel();
    let _ = daemon_handle.await;
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
    let _ = std::fs::remove_dir_all(&worktree);
}

#[tokio::test]
async fn daemon_crash_before_commit_recovers_via_pending_handoff_without_rerunning_phase1() {
    let data_dir = make_temp_dir("dnx-e2e-crash-data");
    let worktree = make_temp_dir("dnx-e2e-crash-wt");
    let (state, http_base, admin_tok, worker_tok, hub_shutdown, hub_handle) =
        start_hub(data_dir.clone()).await;

    // Daemon #1 blocks inside Phase 2 bootstrap and crashes BEFORE sending `handoff.commit`.
    let phase2_gate = Arc::new(Notify::new());
    let phase2_started = Arc::new(Notify::new());
    let mut adapter1 = HandoffMemoryAdapter::new();
    adapter1.phase2_gate = Some(Arc::clone(&phase2_gate));
    adapter1.phase2_started = Some(Arc::clone(&phase2_started));
    let adapter1 = Arc::new(adapter1);

    let mut cfg1 =
        AgentDaemonConfig::with_defaults(&http_base, "w-crash", AdapterKind::ClaudeCode, &worktree);
    cfg1.worker_token = Some(worker_tok.clone());
    let daemon1 = AgentDaemon::with_adapter(cfg1, Arc::clone(&adapter1) as Arc<dyn AgentAdapter>);
    let state1_rx = daemon1.subscribe_state();
    let shutdown1 = CancellationToken::new();
    let s1 = shutdown1.clone();
    let d1 = daemon1.clone();
    let h1 = tokio::spawn(async move { d1.run_until(s1).await });

    wait_until(Duration::from_secs(5), || async {
        state1_rx.borrow().connected
    })
    .await;

    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@w-crash Confirm DECISION_ALPHA_7700".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post seed");
    wait_until(Duration::from_secs(5), || {
        let st = Arc::clone(&state);
        async move {
            let msgs = st
                .room
                .list_messages(&admin_actor(), "general", MessageListQuery::default())
                .await
                .expect("list");
            msgs.messages
                .iter()
                .any(|m| m.body_md.contains("Recorded in"))
        }
    })
    .await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{http_base}/api/v1/workers/w-crash/handoff"))
        .header("Authorization", format!("Bearer {}", admin_tok.expose()))
        .json(&TriggerHandoffRequest::default())
        .send()
        .await
        .expect("trigger handoff");
    assert_eq!(resp.status(), reqwest::StatusCode::ACCEPTED);

    // Wait until Phase 1 persisted (`status='pending'`) and Phase 2 started, then crash daemon #1!
    tokio::time::timeout(Duration::from_secs(5), phase2_started.notified())
        .await
        .expect("phase2 started");
    shutdown1.cancel();
    let _ = h1.await;

    // Verify pre-commit crash invariant (`ADR-005` Phase 3):
    // active_generation is still 1, handoff is `pending`, ZERO completion announcements posted!
    let (gen_before, pending_count, ann_before): (i64, i64, i64) = state
        .store
        .read(|conn| {
            let g: i64 = conn
                .query_row(
                    "SELECT active_generation FROM workers WHERE worker_id = 'w-crash'",
                    [],
                    |r| r.get(0),
                )
                .expect("gen");
            let p: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM handoffs WHERE worker_id = 'w-crash' AND status = 'pending'",
                    [],
                    |r| r.get(0),
                )
                .expect("pending");
            let a: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM messages WHERE room_id = 'general' AND body_md LIKE '%핸드오프 완료%'",
                    [],
                    |r| r.get(0),
                )
                .expect("ann");
            Ok((g, p, a))
        })
        .await
        .expect("verify pre-commit crash state");
    assert_eq!(gen_before, 1);
    assert_eq!(pending_count, 1);
    assert_eq!(ann_before, 0);

    // Restart fresh daemon #2 (brand-new `instance_id`) -> hub returns `pending_handoff` with
    // persisted summary_md -> daemon #2 skips Phase 1 and finishes Phase 2 + commit cleanly!
    let adapter2 = Arc::new(HandoffMemoryAdapter::new());
    let mut cfg2 =
        AgentDaemonConfig::with_defaults(&http_base, "w-crash", AdapterKind::ClaudeCode, &worktree);
    cfg2.worker_token = Some(worker_tok);
    let daemon2 = AgentDaemon::with_adapter(cfg2, Arc::clone(&adapter2) as Arc<dyn AgentAdapter>);
    let state2_rx = daemon2.subscribe_state();
    let shutdown2 = CancellationToken::new();
    let s2 = shutdown2.clone();
    let d2 = daemon2.clone();
    let h2 = tokio::spawn(async move { d2.run_until(s2).await });

    wait_until(Duration::from_secs(8), || async {
        state2_rx.borrow().connected
            && state2_rx.borrow().active_generation == 2
            && state2_rx.borrow().active_handoff_id.is_none()
    })
    .await;

    // Daemon #2 must NOT have re-run Phase 1 summary; it recovered directly via Phase 2 bootstrap!
    let invokes2 = adapter2.invokes.lock().unwrap().clone();
    assert!(
        invokes2
            .iter()
            .all(|i| !i.run_id.starts_with("handoff-summary-")),
        "recovery daemon must reuse persisted Phase 1 summary instead of re-running Phase 1"
    );
    assert!(
        invokes2
            .iter()
            .any(|i| i.run_id.starts_with("handoff-bootstrap-")
                && i.prompt.contains("DECISION_ALPHA_7700")),
        "recovery bootstrap must carry persisted summary decisions"
    );

    // Verify exactly ONE completion announcement exists.
    let ann_after: i64 = state
        .store
        .read(|conn| {
            Ok(conn
                .query_row(
                    "SELECT COUNT(*) FROM messages WHERE room_id = 'general' AND body_md LIKE '%핸드오프 완료%'",
                    [],
                    |r| r.get(0),
                )
                .expect("count ann"))
        })
        .await
        .expect("read ann");
    assert_eq!(ann_after, 1);

    shutdown2.cancel();
    let _ = h2.await;
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
    let _ = std::fs::remove_dir_all(&worktree);
}

#[tokio::test]
async fn daemon_threshold_auto_handoff_and_owned_lock_ttl_auto_renewal() {
    let data_dir = make_temp_dir("dnx-e2e-threshold-data");
    let worktree = make_temp_dir("dnx-e2e-threshold-wt");
    let (state, http_base, _admin_tok, worker_tok, hub_shutdown, hub_handle) =
        start_hub(data_dir.clone()).await;

    let mut adapter = HandoffMemoryAdapter::new();
    *adapter.next_context_pct.lock().unwrap() = 86.0;
    // Slight delay so the daemon's lock renewal timer fires during handoff execution.
    adapter.invoke_delay = Duration::from_millis(220);
    let adapter = Arc::new(adapter);

    let mut cfg =
        AgentDaemonConfig::with_defaults(&http_base, "w-auto", AdapterKind::ClaudeCode, &worktree);
    cfg.worker_token = Some(worker_tok);
    cfg.handoff_context_threshold_pct = 80.0;
    cfg.handoff_lock_renew_interval = Duration::from_millis(80);
    let daemon = AgentDaemon::with_adapter(cfg, Arc::clone(&adapter) as Arc<dyn AgentAdapter>);
    let state_rx = daemon.subscribe_state();
    let daemon_shutdown = CancellationToken::new();
    let ds = daemon_shutdown.clone();
    let d_clone = daemon.clone();
    let daemon_handle = tokio::spawn(async move { d_clone.run_until(ds).await });

    wait_until(Duration::from_secs(5), || async {
        state_rx.borrow().connected
    })
    .await;

    // Acquire a shared resource lock as `@w-auto` using its active `conn_token` (`dnx_c_`).
    let conn_token = state_rx.borrow().conn_token.clone().expect("conn_token");
    let client = reqwest::Client::new();
    let acq_resp = client
        .post(format!("{http_base}/api/v1/locks/docker/acquire"))
        .header("Authorization", format!("Bearer {}", conn_token.expose()))
        .json(&AcquireLockRequest {
            reason: Some("long build".to_owned()),
            ttl_sec: Some(20),
            wait_timeout_sec: Some(0),
            queue_timeout_sec: None,
            request_id: None,
            require_delivery_ack: false,
        })
        .send()
        .await
        .expect("acquire lock");
    assert_eq!(acq_resp.status(), reqwest::StatusCode::OK);
    let acq_body: AcquireLockResponse = acq_resp.json().await.expect("decode lock");
    let (initial_lease_id, initial_expires_at) = match acq_body {
        AcquireLockResponse::Acquired { lock } => (lock.lease_id, lock.expires_at),
        other => panic!("expected Acquired, got {other:?}"),
    };

    // Wait briefly so clock advances noticeably before auto-renewal extends the TTL.
    tokio::time::sleep(Duration::from_millis(120)).await;

    // Trigger a regular mention whose result reports Exact 86% (>= 80%) -> triggers automatic
    // threshold handoff AND auto-renews the owned `docker` lock!
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@w-auto heavy task DECISION_ALPHA_7700".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post mention");

    wait_until(Duration::from_secs(10), || async {
        state_rx.borrow().active_generation == 2 && state_rx.borrow().active_handoff_id.is_none()
    })
    .await;

    // Verify lock is STILL owned by `@w-auto` with the SAME `lease_id` and an extended `expires_at`!
    let locks_resp: nexus_protocol::LockListResponse = client
        .get(format!("{http_base}/api/v1/locks"))
        .header("Authorization", format!("Bearer {}", conn_token.expose()))
        .send()
        .await
        .expect("list locks")
        .json()
        .await
        .expect("decode locks");
    let docker_lock = locks_resp
        .locks
        .iter()
        .find(|l| l.resource_name == "docker")
        .expect("docker lock preserved across handoff");
    assert_eq!(docker_lock.owner_worker_id, "w-auto");
    assert_eq!(docker_lock.lease_id, initial_lease_id);
    assert!(
        docker_lock.expires_at > initial_expires_at,
        "owned lock TTL must be automatically renewed during handoff (before={initial_expires_at}, after={})",
        docker_lock.expires_at
    );

    // Verify SQLite handoff record was recorded with `trigger_kind = 'threshold'`.
    let trigger_kind: String = state
        .store
        .read(|conn| {
            Ok(conn
                .query_row(
                    "SELECT trigger_kind FROM handoffs WHERE worker_id = 'w-auto' AND status = 'completed'",
                    [],
                    |r| r.get(0),
                )
                .expect("query trigger_kind"))
        })
        .await
        .expect("read trigger_kind");
    assert_eq!(trigger_kind, "threshold");

    daemon_shutdown.cancel();
    let _ = daemon_handle.await;
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
    let _ = std::fs::remove_dir_all(&worktree);
}

#[tokio::test]
async fn r1_openai_compatible_bootstrap_persists_before_commit_and_survives_crash() {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

    let data_dir = make_temp_dir("dnx-e2e-r1-oai-data");
    let worktree = make_temp_dir("dnx-e2e-r1-oai-wt");
    let session_dir = make_temp_dir("dnx-e2e-r1-oai-sessions");
    let (state, http_base, admin_tok, worker_tok, hub_shutdown, hub_handle) =
        start_hub(data_dir.clone()).await;

    let recorded_bodies: Arc<Mutex<Vec<serde_json::Value>>> = Arc::new(Mutex::new(Vec::new()));
    struct HandoffLlmResponder {
        bodies: Arc<Mutex<Vec<serde_json::Value>>>,
    }
    impl Respond for HandoffLlmResponder {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            let body: serde_json::Value =
                serde_json::from_slice(&request.body).expect("parse chat body");
            self.bodies.lock().unwrap().push(body.clone());
            let msgs = body["messages"].as_array().cloned().unwrap_or_default();
            let last_user = msgs
                .iter()
                .rev()
                .find(|m| m["role"] == "user")
                .and_then(|m| m["content"].as_str())
                .unwrap_or("");
            let all_text: String = msgs
                .iter()
                .filter_map(|m| m["content"].as_str())
                .collect::<Vec<_>>()
                .join("\n");

            let reply = if last_user.contains("[Context Handoff Phase 1") {
                "## Goal\nPersist OpenAI bootstrap before commit\n\n\
                 ## Confirmed Decisions\n- DECISION_OPENAI_R1_DURABLE\n\n\
                 ## Changed Files & State\n- daemon.rs\n\n\
                 ## Open Tasks\n- Survive immediate post-commit restart\n\n\
                 ## Next Action\nAnswer recall query from gen #2"
                    .to_owned()
            } else if last_user.contains("[Context Handoff Phase 2 Bootstrap") {
                "HANDOFF_READY".to_owned()
            } else if last_user.contains("VERIFY_R1_RECALL") {
                if all_text.contains("DECISION_OPENAI_R1_DURABLE") {
                    "RECALLED_OK: DECISION_OPENAI_R1_DURABLE".to_owned()
                } else {
                    "RECALL_MISSING_BOOTSTRAP_HISTORY".to_owned()
                }
            } else {
                "Recorded gen #1 turn".to_owned()
            };

            let resp_json = serde_json::json!({
                "id": "chatcmpl-test",
                "object": "chat.completion",
                "choices": [{
                    "index": 0,
                    "message": { "role": "assistant", "content": reply },
                    "finish_reason": "stop"
                }],
                "usage": { "prompt_tokens": 100, "completion_tokens": 20, "total_tokens": 120 }
            });
            ResponseTemplate::new(200).set_body_json(resp_json)
        }
    }

    let mock_server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(HandoffLlmResponder {
            bodies: Arc::clone(&recorded_bodies),
        })
        .mount(&mock_server)
        .await;

    let make_oai_adapter = || {
        let mut oai_cfg = OpenAiCompatibleConfig::new(mock_server.uri(), "local-qwen3");
        oai_cfg.session_store_dir = Some(session_dir.clone());
        Arc::new(OpenAiCompatibleAdapter::try_new(oai_cfg).expect("oai adapter"))
            as Arc<dyn AgentAdapter>
    };

    // Daemon #1 runs turn 1 + manual handoff, then shuts down immediately once SQLite commits #2.
    let mut cfg1 = AgentDaemonConfig::with_defaults(
        &http_base,
        "w-oai-r1",
        AdapterKind::OpenAiCompatible,
        &worktree,
    );
    cfg1.worker_token = Some(worker_tok.clone());
    let daemon1 = AgentDaemon::with_adapter(cfg1, make_oai_adapter());
    let state1_rx = daemon1.subscribe_state();
    let shutdown1 = CancellationToken::new();
    let s1 = shutdown1.clone();
    let d1 = daemon1.clone();
    let h1 = tokio::spawn(async move { d1.run_until(s1).await });

    wait_until(Duration::from_secs(5), || async {
        state1_rx.borrow().connected
    })
    .await;

    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@w-oai-r1 seed DECISION_OPENAI_R1_DURABLE".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post seed");
    wait_until(Duration::from_secs(5), || {
        let st = Arc::clone(&state);
        async move {
            st.room
                .list_messages(&admin_actor(), "general", MessageListQuery::default())
                .await
                .expect("list")
                .messages
                .iter()
                .any(|m| m.body_md.contains("Recorded gen #1 turn"))
        }
    })
    .await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{http_base}/api/v1/workers/w-oai-r1/handoff"))
        .header("Authorization", format!("Bearer {}", admin_tok.expose()))
        .json(&TriggerHandoffRequest::default())
        .send()
        .await
        .expect("trigger handoff");
    assert_eq!(resp.status(), reqwest::StatusCode::ACCEPTED);

    // Wait ONLY for hub SQLite commit (`active_generation == 2`), then immediately kill Daemon #1!
    wait_until(Duration::from_secs(8), || {
        let st = Arc::clone(&state);
        async move {
            st.store
                .read(|conn| {
                    Ok(conn
                        .query_row(
                            "SELECT active_generation FROM workers WHERE worker_id = 'w-oai-r1'",
                            [],
                            |r| r.get::<_, i64>(0),
                        )
                        .unwrap_or(1)
                        == 2)
                })
                .await
                .unwrap_or(false)
        }
    })
    .await;
    shutdown1.cancel();
    let _ = h1.await;

    // Boot fresh Daemon #2 with a brand-new `OpenAiCompatibleAdapter` sharing `session_dir`.
    let mut cfg2 = AgentDaemonConfig::with_defaults(
        &http_base,
        "w-oai-r1",
        AdapterKind::OpenAiCompatible,
        &worktree,
    );
    cfg2.worker_token = Some(worker_tok);
    let daemon2 = AgentDaemon::with_adapter(cfg2, make_oai_adapter());
    let state2_rx = daemon2.subscribe_state();
    let shutdown2 = CancellationToken::new();
    let s2 = shutdown2.clone();
    let d2 = daemon2.clone();
    let h2 = tokio::spawn(async move { d2.run_until(s2).await });

    wait_until(Duration::from_secs(5), || async {
        state2_rx.borrow().connected && state2_rx.borrow().active_generation == 2
    })
    .await;

    // Dispatch first gen #2 turn -> MUST load persisted bootstrap history from `session_dir`!
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@w-oai-r1 VERIFY_R1_RECALL".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post recall");

    wait_until(Duration::from_secs(5), || {
        let st = Arc::clone(&state);
        async move {
            st.room
                .list_messages(&admin_actor(), "general", MessageListQuery::default())
                .await
                .expect("list")
                .messages
                .iter()
                .any(|m| {
                    m.body_md
                        .contains("RECALLED_OK: DECISION_OPENAI_R1_DURABLE")
                })
        }
    })
    .await;

    shutdown2.cancel();
    let _ = h2.await;
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&session_dir);
}

#[tokio::test]
async fn r1_bootstrap_persist_transient_failure_retries_before_handoff_commit() {
    struct FlakyBootstrapPersistAdapter {
        inner: HandoffMemoryAdapter,
        bootstrap_commit_attempts: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl AgentAdapter for FlakyBootstrapPersistAdapter {
        fn kind(&self) -> AdapterKind {
            self.inner.kind()
        }
        fn model_id(&self) -> &str {
            self.inner.model_id()
        }
        fn supports_enforced_readonly_plan(&self) -> bool {
            true
        }
        fn persists_sessions_durably(&self) -> bool {
            self.inner.persists_sessions_durably()
        }
        async fn invoke(
            &self,
            req: AdapterInvokeRequest,
            cancel: CancellationToken,
            events: mpsc::Sender<AdapterEvent>,
        ) -> Result<AdapterInvokeResult, AdapterError> {
            self.inner.invoke(req, cancel, events).await
        }
        async fn commit_run_session(&self, run_id: &str) -> Result<(), AdapterError> {
            if run_id.starts_with("handoff-bootstrap-") {
                let n = self
                    .bootstrap_commit_attempts
                    .fetch_add(1, Ordering::SeqCst)
                    + 1;
                if n == 1 {
                    return Err(AdapterError::BackendFailure(
                        "simulated transient disk write error".to_owned(),
                    ));
                }
            }
            Ok(())
        }
    }

    let data_dir = make_temp_dir("dnx-e2e-r1-retry-data");
    let worktree = make_temp_dir("dnx-e2e-r1-retry-wt");
    let (state, http_base, admin_tok, worker_tok, hub_shutdown, hub_handle) =
        start_hub(data_dir.clone()).await;

    let attempts = Arc::new(AtomicUsize::new(0));
    let adapter = Arc::new(FlakyBootstrapPersistAdapter {
        inner: HandoffMemoryAdapter::new(),
        bootstrap_commit_attempts: Arc::clone(&attempts),
    });

    let mut cfg = AgentDaemonConfig::with_defaults(
        &http_base,
        "w-r1-retry",
        AdapterKind::ClaudeCode,
        &worktree,
    );
    cfg.worker_token = Some(worker_tok);
    let daemon = AgentDaemon::with_adapter(cfg, adapter as Arc<dyn AgentAdapter>);
    let state_rx = daemon.subscribe_state();
    let shutdown = CancellationToken::new();
    let ds = shutdown.clone();
    let d_clone = daemon.clone();
    let dh = tokio::spawn(async move { d_clone.run_until(ds).await });

    wait_until(Duration::from_secs(5), || async {
        state_rx.borrow().connected
    })
    .await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{http_base}/api/v1/workers/w-r1-retry/handoff"))
        .header("Authorization", format!("Bearer {}", admin_tok.expose()))
        .json(&TriggerHandoffRequest::default())
        .send()
        .await
        .expect("trigger handoff");
    assert_eq!(resp.status(), reqwest::StatusCode::ACCEPTED);

    wait_until(Duration::from_secs(8), || async {
        state_rx.borrow().active_generation == 2 && state_rx.borrow().active_handoff_id.is_none()
    })
    .await;
    assert!(
        attempts.load(Ordering::SeqCst) >= 2,
        "daemon must retry transient pre-commit bootstrap persistence before sending handoff.commit"
    );

    let _ = state;
    shutdown.cancel();
    let _ = dh.await;
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
    let _ = std::fs::remove_dir_all(&worktree);
}

#[tokio::test]
async fn r2_threshold_handoff_serializes_queued_run_onto_new_generation() {
    struct GatedPhase1Adapter {
        inner: HandoffMemoryAdapter,
        phase1_started: Arc<Notify>,
        phase1_gate: Arc<Notify>,
        turn1_started: Arc<Notify>,
        turn1_gate: Arc<Notify>,
        first_turn_gated: AtomicBool,
    }

    #[async_trait]
    impl AgentAdapter for GatedPhase1Adapter {
        fn kind(&self) -> AdapterKind {
            self.inner.kind()
        }
        fn model_id(&self) -> &str {
            self.inner.model_id()
        }
        fn supports_enforced_readonly_plan(&self) -> bool {
            true
        }
        fn persists_sessions_durably(&self) -> bool {
            self.inner.persists_sessions_durably()
        }
        async fn invoke(
            &self,
            req: AdapterInvokeRequest,
            cancel: CancellationToken,
            events: mpsc::Sender<AdapterEvent>,
        ) -> Result<AdapterInvokeResult, AdapterError> {
            let is_handoff = req.run_id.starts_with("handoff-");
            if req.run_id.starts_with("handoff-summary-") {
                self.phase1_started.notify_one();
                self.phase1_gate.notified().await;
            } else if !is_handoff && !self.first_turn_gated.swap(true, Ordering::SeqCst) {
                self.turn1_started.notify_one();
                self.turn1_gate.notified().await;
            }
            let mut res = self.inner.invoke(req.clone(), cancel, events).await?;
            if !is_handoff && req.generation >= 2 {
                // Keep turn 2 below threshold so it does not trigger another handoff.
                res.context_metric = ContextMetric::Exact { pct: 12.0 };
            }
            Ok(res)
        }
    }

    let data_dir = make_temp_dir("dnx-e2e-r2-data");
    let worktree = make_temp_dir("dnx-e2e-r2-wt");
    let (state, http_base, _admin_tok, worker_tok, hub_shutdown, hub_handle) =
        start_hub(data_dir.clone()).await;

    let inner = HandoffMemoryAdapter::new();
    *inner.next_context_pct.lock().unwrap() = 88.0;
    let invokes_ref = Arc::clone(&inner.invokes);
    let turn1_started = Arc::new(Notify::new());
    let turn1_gate = Arc::new(Notify::new());
    let phase1_started = Arc::new(Notify::new());
    let phase1_gate = Arc::new(Notify::new());

    let adapter = Arc::new(GatedPhase1Adapter {
        inner,
        phase1_started: Arc::clone(&phase1_started),
        phase1_gate: Arc::clone(&phase1_gate),
        turn1_started: Arc::clone(&turn1_started),
        turn1_gate: Arc::clone(&turn1_gate),
        first_turn_gated: AtomicBool::new(false),
    });

    let mut cfg =
        AgentDaemonConfig::with_defaults(&http_base, "w-r2", AdapterKind::ClaudeCode, &worktree);
    cfg.worker_token = Some(worker_tok);
    cfg.handoff_context_threshold_pct = 80.0;
    let daemon = AgentDaemon::with_adapter(cfg, adapter as Arc<dyn AgentAdapter>);
    let state_rx = daemon.subscribe_state();
    let shutdown = CancellationToken::new();
    let ds = shutdown.clone();
    let d_clone = daemon.clone();
    let dh = tokio::spawn(async move { d_clone.run_until(ds).await });

    wait_until(Duration::from_secs(5), || async {
        state_rx.borrow().connected
    })
    .await;

    // 1. Start turn 1 (will report 88% >= 80%), then enqueue turn 2 while worker is busy!
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@w-r2 TURN1_THRESHOLD".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post turn1");
    tokio::time::timeout(Duration::from_secs(5), turn1_started.notified())
        .await
        .expect("turn1 started");

    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@w-r2 TURN2_QUEUED".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post turn2");

    // Let turn 1 finish -> hub MUST reserve threshold handoff BEFORE draining turn 2!
    turn1_gate.notify_one();
    tokio::time::timeout(Duration::from_secs(5), phase1_started.notified())
        .await
        .expect("threshold phase1 started");

    // While Phase 1 is paused, turn 2 MUST still be `queued` in SQLite (NOT promoted onto gen #1!).
    let queued_count: i64 = state
        .store
        .read(|conn| {
            Ok(conn
                .query_row(
                    "SELECT COUNT(*) FROM worker_runs
                     WHERE worker_id = 'w-r2' AND status = 'queued' AND prompt_preview LIKE '%TURN2_QUEUED%'",
                    [],
                    |r| r.get(0),
                )
                .expect("count queued"))
        })
        .await
        .expect("read queued");
    assert_eq!(
        queued_count, 1,
        "hub must NOT promote queued turn 2 onto retiring generation #1 during threshold handoff"
    );

    // Release Phase 1 -> handoff commits #2 -> turn 2 runs on gen #2 with gen #2 handle!
    phase1_gate.notify_one();
    wait_until(Duration::from_secs(8), || {
        let inv = Arc::clone(&invokes_ref);
        async move {
            inv.lock()
                .unwrap()
                .iter()
                .any(|i| !i.run_id.starts_with("handoff-") && i.prompt.contains("TURN2_QUEUED"))
        }
    })
    .await;

    // Wait for turn 2 completion to increment gen #2 `turn_count_in_gen` in SQLite.
    wait_until(Duration::from_secs(5), || {
        let st = Arc::clone(&state);
        async move {
            st.store
                .read(|conn| {
                    Ok(conn
                        .query_row(
                            "SELECT active_generation, turn_count_in_gen FROM workers WHERE worker_id = 'w-r2'",
                            [],
                            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
                        )
                        .unwrap_or((1, 0))
                        == (2, 1))
                })
                .await
                .unwrap_or(false)
        }
    })
    .await;

    let invokes = invokes_ref.lock().unwrap().clone();
    let turn2 = invokes
        .iter()
        .find(|i| !i.run_id.starts_with("handoff-") && i.prompt.contains("TURN2_QUEUED"))
        .expect("turn2 invoke");
    assert_eq!(turn2.generation, 2, "turn 2 must execute on generation #2");
    assert!(
        turn2
            .session_handle
            .as_deref()
            .is_some_and(|h| h.starts_with("sess-gen-2-")),
        "turn 2 must use gen #2 handle, got {:?}",
        turn2.session_handle
    );

    shutdown.cancel();
    let _ = dh.await;
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
    let _ = std::fs::remove_dir_all(&worktree);
}

#[tokio::test]
async fn r4_r5_phase2_missing_handle_fails_cleanly_via_failed_ack_and_drains_queued_run() {
    struct SessionlessPhase2Adapter {
        inner: HandoffMemoryAdapter,
    }

    #[async_trait]
    impl AgentAdapter for SessionlessPhase2Adapter {
        fn kind(&self) -> AdapterKind {
            AdapterKind::GenericCommand
        }
        fn model_id(&self) -> &str {
            "generic-plain"
        }
        fn supports_enforced_readonly_plan(&self) -> bool {
            false
        }
        async fn invoke(
            &self,
            req: AdapterInvokeRequest,
            cancel: CancellationToken,
            events: mpsc::Sender<AdapterEvent>,
        ) -> Result<AdapterInvokeResult, AdapterError> {
            if req.run_id.starts_with("handoff-bootstrap-") {
                // Simulate plaintext GenericCommandAdapter returning `session_handle: None` (`R4`).
                return Ok(AdapterInvokeResult {
                    final_text: "HANDOFF_READY".to_owned(),
                    reasoning_text: None,
                    session_handle: None,
                    usage: None,
                    context_metric: ContextMetric::Exact { pct: 5.0 },
                });
            }
            self.inner.invoke(req, cancel, events).await
        }
    }

    let data_dir = make_temp_dir("dnx-e2e-r4-r5-data");
    let worktree = make_temp_dir("dnx-e2e-r4-r5-wt");
    let (state, http_base, admin_tok, worker_tok, hub_shutdown, hub_handle) =
        start_hub(data_dir.clone()).await;

    let adapter = Arc::new(SessionlessPhase2Adapter {
        inner: HandoffMemoryAdapter::new(),
    });
    let mut cfg = AgentDaemonConfig::with_defaults(
        &http_base,
        "w-r4-plain",
        AdapterKind::GenericCommand,
        &worktree,
    );
    cfg.worker_token = Some(worker_tok);
    let daemon = AgentDaemon::with_adapter(cfg, adapter as Arc<dyn AgentAdapter>);
    let state_rx = daemon.subscribe_state();
    let shutdown = CancellationToken::new();
    let ds = shutdown.clone();
    let d_clone = daemon.clone();
    let dh = tokio::spawn(async move { d_clone.run_until(ds).await });

    wait_until(Duration::from_secs(5), || async {
        state_rx.borrow().connected
    })
    .await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{http_base}/api/v1/workers/w-r4-plain/handoff"))
        .header("Authorization", format!("Bearer {}", admin_tok.expose()))
        .json(&TriggerHandoffRequest::default())
        .send()
        .await
        .expect("trigger handoff");
    assert_eq!(resp.status(), reqwest::StatusCode::ACCEPTED);

    // Enqueue a regular mention immediately; once Phase 2 fails & `handoff.failed_acked` clears
    // `handoff_requested = 0`, this queued run MUST drain and complete on gen #1 without wedging!
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@w-r4-plain AFTER_FAILED_HANDOFF".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post queued mention");

    wait_until(Duration::from_secs(8), || {
        let st = Arc::clone(&state);
        async move {
            st.room
                .list_messages(&admin_actor(), "general", MessageListQuery::default())
                .await
                .expect("list")
                .messages
                .iter()
                .any(|m| m.body_md.contains("Recorded in sess-gen-1-"))
        }
    })
    .await;

    let (active_gen, hreq, failed_cnt, ann_cnt): (i64, i64, i64, i64) = state
        .store
        .read(|conn| {
            let (g, r): (i64, i64) = conn
                .query_row(
                    "SELECT active_generation, handoff_requested FROM workers WHERE worker_id = 'w-r4-plain'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .expect("worker");
            let f: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM handoffs WHERE worker_id = 'w-r4-plain' AND status = 'failed'",
                    [],
                    |row| row.get(0),
                )
                .expect("failed");
            let a: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM messages WHERE room_id = 'general' AND body_md LIKE '%핸드오프 완료%'",
                    [],
                    |row| row.get(0),
                )
                .expect("ann");
            Ok((g, r, f, a))
        })
        .await
        .expect("verify r4/r5 state");

    assert_eq!(
        active_gen, 1,
        "sessionless Phase 2 must NEVER advance generation"
    );
    assert_eq!(hreq, 0, "handoff.failed must clear handoff_requested");
    assert_eq!(failed_cnt, 1);
    assert_eq!(
        ann_cnt, 0,
        "failed handoff must emit zero completion announcements"
    );
    assert!(state_rx.borrow().active_handoff_id.is_none());

    shutdown.cancel();
    let _ = dh.await;
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
    let _ = std::fs::remove_dir_all(&worktree);
}

#[tokio::test]
async fn r6_threshold_handoff_inherits_previous_summary_snapshot_on_phase1_fallback() {
    struct SnapshotOnlyDecisionAdapter {
        inner: HandoffMemoryAdapter,
    }

    #[async_trait]
    impl AgentAdapter for SnapshotOnlyDecisionAdapter {
        fn kind(&self) -> AdapterKind {
            self.inner.kind()
        }
        fn model_id(&self) -> &str {
            self.inner.model_id()
        }
        fn supports_enforced_readonly_plan(&self) -> bool {
            true
        }
        fn persists_sessions_durably(&self) -> bool {
            self.inner.persists_sessions_durably()
        }
        async fn invoke(
            &self,
            req: AdapterInvokeRequest,
            cancel: CancellationToken,
            events: mpsc::Sender<AdapterEvent>,
        ) -> Result<AdapterInvokeResult, AdapterError> {
            if req.run_id.starts_with("handoff-summary-") && req.generation == 1 {
                // First handoff writes a unique decision that is NEVER repeated in room messages!
                return Ok(AdapterInvokeResult {
                    final_text: "## Goal\nGen 1 -> 2\n\n\
                                 ## Confirmed Decisions\n- SNAPSHOT_ONLY_DECISION_R6\n\n\
                                 ## Changed Files & State\n- none\n\n\
                                 ## Open Tasks\n- continue\n\n\
                                 ## Next Action\nRun gen 2"
                        .to_owned(),
                    reasoning_text: None,
                    session_handle: req.session_handle,
                    usage: None,
                    context_metric: ContextMetric::Exact { pct: 20.0 },
                });
            }
            self.inner.invoke(req, cancel, events).await
        }
    }

    let data_dir = make_temp_dir("dnx-e2e-r6-data");
    let worktree = make_temp_dir("dnx-e2e-r6-wt");
    let (state, http_base, admin_tok, worker_tok, hub_shutdown, hub_handle) =
        start_hub(data_dir.clone()).await;

    let inner = HandoffMemoryAdapter::new();
    let fail_phase1 = Arc::clone(&inner.fail_phase1_summary);
    let next_pct = Arc::clone(&inner.next_context_pct);
    let invokes_ref = Arc::clone(&inner.invokes);
    let adapter = Arc::new(SnapshotOnlyDecisionAdapter { inner });

    let mut cfg =
        AgentDaemonConfig::with_defaults(&http_base, "w-r6", AdapterKind::ClaudeCode, &worktree);
    cfg.worker_token = Some(worker_tok);
    cfg.handoff_context_threshold_pct = 80.0;
    let daemon = AgentDaemon::with_adapter(cfg, adapter as Arc<dyn AgentAdapter>);
    let state_rx = daemon.subscribe_state();
    let shutdown = CancellationToken::new();
    let ds = shutdown.clone();
    let d_clone = daemon.clone();
    let dh = tokio::spawn(async move { d_clone.run_until(ds).await });

    wait_until(Duration::from_secs(5), || async {
        state_rx.borrow().connected
    })
    .await;

    // 1. First manual handoff (#1 -> #2) persists `SNAPSHOT_ONLY_DECISION_R6` in snapshot #1.
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{http_base}/api/v1/workers/w-r6/handoff"))
        .header("Authorization", format!("Bearer {}", admin_tok.expose()))
        .json(&TriggerHandoffRequest::default())
        .send()
        .await
        .expect("trigger first handoff");
    assert_eq!(resp.status(), reqwest::StatusCode::ACCEPTED);
    wait_until(Duration::from_secs(8), || async {
        state_rx.borrow().active_generation == 2 && state_rx.borrow().active_handoff_id.is_none()
    })
    .await;

    // 2. Enable Phase 1 summary failure and trigger a THRESHOLD handoff (#2 -> #3) via an 86% turn!
    fail_phase1.store(true, Ordering::SeqCst);
    *next_pct.lock().unwrap() = 86.0;
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@w-r6 ordinary turn without repeating prior decision".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post threshold turn");

    wait_until(Duration::from_secs(8), || async {
        state_rx.borrow().active_generation == 3 && state_rx.borrow().active_handoff_id.is_none()
    })
    .await;

    // 3. Verify BOTH the persisted gen #2->#3 fallback summary AND the gen #3 Phase 2 bootstrap
    //    prompt inherited `SNAPSHOT_ONLY_DECISION_R6` from snapshot #1 (`REQ-073 R6`)!
    let completed_id2 = state_rx
        .borrow()
        .last_completed_handoff_id
        .clone()
        .expect("second completed handoff id");
    let summary2_text = std::fs::read_to_string(
        data_dir
            .join("handoffs")
            .join("w-r6")
            .join(format!("{completed_id2}.md")),
    )
    .expect("read threshold fallback summary");
    assert!(
        summary2_text.contains("SNAPSHOT_ONLY_DECISION_R6"),
        "threshold fallback summary must include previous handoff snapshot decision"
    );

    let invokes = invokes_ref.lock().unwrap().clone();
    let gen3_bootstrap = invokes
        .iter()
        .find(|i| i.run_id.starts_with("handoff-bootstrap-") && i.generation == 3)
        .expect("gen #3 bootstrap invoke");
    assert!(
        gen3_bootstrap.prompt.contains("SNAPSHOT_ONLY_DECISION_R6"),
        "gen #3 Phase 2 bootstrap prompt must inherit prior snapshot decision"
    );

    shutdown.cancel();
    let _ = dh.await;
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
    let _ = std::fs::remove_dir_all(&worktree);
}

#[tokio::test]
async fn req074_r1_default_openai_config_persists_bootstrap_across_restart_and_nondurable_refuses_commit()
 {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

    let data_dir = make_temp_dir("dnx-e2e-req074-r1-data");
    let worktree = make_temp_dir("dnx-e2e-req074-r1-wt");
    let (state, http_base, admin_tok, worker_tok, hub_shutdown, hub_handle) =
        start_hub(data_dir.clone()).await;

    struct DefaultOaiResponder;
    impl Respond for DefaultOaiResponder {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            let body: serde_json::Value =
                serde_json::from_slice(&request.body).expect("parse body");
            let msgs = body["messages"].as_array().cloned().unwrap_or_default();
            let last_user = msgs
                .iter()
                .rev()
                .find(|m| m["role"] == "user")
                .and_then(|m| m["content"].as_str())
                .unwrap_or("");
            let all_text: String = msgs
                .iter()
                .filter_map(|m| m["content"].as_str())
                .collect::<Vec<_>>()
                .join("\n");

            let reply = if last_user.contains("[Context Handoff Phase 1") {
                "## Goal\nDefault OpenAI session persistence\n\n\
                 ## Confirmed Decisions\n- DECISION_DEFAULT_OAI_R1\n\n\
                 ## Changed Files & State\n- adapters/mod.rs\n\n\
                 ## Open Tasks\n- Survive restart without explicit --session-store-dir\n\n\
                 ## Next Action\nRecall decision"
                    .to_owned()
            } else if last_user.contains("[Context Handoff Phase 2 Bootstrap") {
                "HANDOFF_READY".to_owned()
            } else if last_user.contains("CHECK_DEFAULT_RECALL") {
                if all_text.contains("DECISION_DEFAULT_OAI_R1") {
                    "DEFAULT_RECALL_OK: DECISION_DEFAULT_OAI_R1".to_owned()
                } else {
                    "DEFAULT_RECALL_MISSING".to_owned()
                }
            } else {
                "gen1 ok".to_owned()
            };
            ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "id": "chatcmpl-default-r1",
                "object": "chat.completion",
                "choices": [{
                    "index": 0,
                    "message": { "role": "assistant", "content": reply },
                    "finish_reason": "stop"
                }],
                "usage": { "prompt_tokens": 50, "completion_tokens": 10, "total_tokens": 60 }
            }))
        }
    }

    let mock_server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(DefaultOaiResponder)
        .mount(&mock_server)
        .await;

    let default_store_dir =
        nexus_agent::adapters::default_openai_session_store_dir("w-oai-def", &worktree)
            .expect("resolve default openai session store dir");
    let _ = std::fs::remove_dir_all(&default_store_dir);

    // Part A: `AgentDaemon::try_new(cfg)` with `session_store_dir: None` (exact CLI default).
    let make_default_cfg = || {
        let mut cfg = AgentDaemonConfig::with_defaults(
            &http_base,
            "w-oai-def",
            AdapterKind::OpenAiCompatible,
            &worktree,
        );
        cfg.worker_token = Some(worker_tok.clone());
        cfg.base_url = Some(mock_server.uri());
        cfg.model_id = Some("local-qwen3".to_owned());
        assert!(cfg.session_store_dir.is_none());
        cfg
    };

    let daemon1 = AgentDaemon::try_new(make_default_cfg()).expect("daemon1 default oai");
    let state1_rx = daemon1.subscribe_state();
    let shutdown1 = CancellationToken::new();
    let s1 = shutdown1.clone();
    let d1 = daemon1.clone();
    let h1 = tokio::spawn(async move { d1.run_until(s1).await });

    wait_until(Duration::from_secs(5), || async {
        state1_rx.borrow().connected
    })
    .await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{http_base}/api/v1/workers/w-oai-def/handoff"))
        .header("Authorization", format!("Bearer {}", admin_tok.expose()))
        .json(&TriggerHandoffRequest::default())
        .send()
        .await
        .expect("trigger default oai handoff");
    assert_eq!(resp.status(), reqwest::StatusCode::ACCEPTED);

    // Crash Daemon #1 immediately upon SQLite gen #2 commit.
    wait_until(Duration::from_secs(8), || {
        let st = Arc::clone(&state);
        async move {
            st.store
                .read(|conn| {
                    Ok(conn
                        .query_row(
                            "SELECT active_generation FROM workers WHERE worker_id = 'w-oai-def'",
                            [],
                            |r| r.get::<_, i64>(0),
                        )
                        .unwrap_or(1)
                        == 2)
                })
                .await
                .unwrap_or(false)
        }
    })
    .await;
    shutdown1.cancel();
    let _ = h1.await;

    // Restart Daemon #2 with the SAME default config (`session_store_dir: None`).
    let daemon2 = AgentDaemon::try_new(make_default_cfg()).expect("daemon2 default oai");
    let state2_rx = daemon2.subscribe_state();
    let shutdown2 = CancellationToken::new();
    let s2 = shutdown2.clone();
    let d2 = daemon2.clone();
    let h2 = tokio::spawn(async move { d2.run_until(s2).await });

    wait_until(Duration::from_secs(5), || async {
        state2_rx.borrow().connected && state2_rx.borrow().active_generation == 2
    })
    .await;

    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@w-oai-def CHECK_DEFAULT_RECALL".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post recall");
    wait_until(Duration::from_secs(5), || {
        let st = Arc::clone(&state);
        async move {
            st.room
                .list_messages(&admin_actor(), "general", MessageListQuery::default())
                .await
                .expect("list")
                .messages
                .iter()
                .any(|m| {
                    m.body_md
                        .contains("DEFAULT_RECALL_OK: DECISION_DEFAULT_OAI_R1")
                })
        }
    })
    .await;

    shutdown2.cancel();
    let _ = h2.await;

    // Part B: Direct memory-only `OpenAiCompatibleAdapter` (`session_store_dir: None`) MUST refuse
    // to commit a handoff before advancing hub generation!
    let mem_adapter = Arc::new(
        OpenAiCompatibleAdapter::try_new(OpenAiCompatibleConfig::new(
            mock_server.uri(),
            "local-qwen3",
        ))
        .expect("mem-only oai"),
    );
    let mut cfg_mem = AgentDaemonConfig::with_defaults(
        &http_base,
        "w-oai-mem",
        AdapterKind::OpenAiCompatible,
        &worktree,
    );
    cfg_mem.worker_token = Some(worker_tok);
    let daemon_mem = AgentDaemon::with_adapter(cfg_mem, mem_adapter as Arc<dyn AgentAdapter>);
    let mem_rx = daemon_mem.subscribe_state();
    let shutdown_mem = CancellationToken::new();
    let sm = shutdown_mem.clone();
    let dm = daemon_mem.clone();
    let hm = tokio::spawn(async move { dm.run_until(sm).await });

    wait_until(Duration::from_secs(5), || async {
        mem_rx.borrow().connected
    })
    .await;

    let resp_mem = client
        .post(format!("{http_base}/api/v1/workers/w-oai-mem/handoff"))
        .header("Authorization", format!("Bearer {}", admin_tok.expose()))
        .json(&TriggerHandoffRequest::default())
        .send()
        .await
        .expect("trigger mem-only handoff");
    assert_eq!(resp_mem.status(), reqwest::StatusCode::ACCEPTED);

    wait_until(Duration::from_secs(8), || {
        let st = Arc::clone(&state);
        async move {
            st.store
                .read(|conn| {
                    Ok(conn
                        .query_row(
                            "SELECT COUNT(*) FROM handoffs WHERE worker_id = 'w-oai-mem' AND status = 'failed'",
                            [],
                            |r| r.get::<_, i64>(0),
                        )
                        .unwrap_or(0)
                        == 1)
                })
                .await
                .unwrap_or(false)
        }
    })
    .await;

    let (mem_gen, mem_hreq): (i64, i64) = state
        .store
        .read(|conn| {
            Ok(conn
                .query_row(
                    "SELECT active_generation, handoff_requested FROM workers WHERE worker_id = 'w-oai-mem'",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .expect("mem worker"))
        })
        .await
        .expect("read mem worker");
    assert_eq!(
        mem_gen, 1,
        "memory-only adapter must NEVER advance hub generation"
    );
    assert_eq!(mem_hreq, 0, "refused handoff must clear handoff_requested");

    shutdown_mem.cancel();
    let _ = hm.await;
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&default_store_dir);
    let _ = std::fs::remove_dir_all(&data_dir);
    let _ = std::fs::remove_dir_all(&worktree);
}

#[tokio::test]
async fn req074_r2_threshold_handoff_waits_for_pending_turn_session_commit_before_phase1() {
    struct StagedTurnFlakyCommitAdapter {
        staged_memory: Arc<Mutex<HashMap<String, (String, String)>>>,
        committed_memory: Arc<Mutex<HashMap<String, Vec<String>>>>,
        fail_next_turn_commit: Arc<AtomicBool>,
        phase1_saw_committed_turn: Arc<AtomicBool>,
        counter: AtomicUsize,
    }

    #[async_trait]
    impl AgentAdapter for StagedTurnFlakyCommitAdapter {
        fn kind(&self) -> AdapterKind {
            AdapterKind::OpenAiCompatible
        }
        fn model_id(&self) -> &str {
            "staged-r2"
        }
        fn supports_enforced_readonly_plan(&self) -> bool {
            true
        }
        fn persists_sessions_durably(&self) -> bool {
            true
        }
        async fn invoke(
            &self,
            req: AdapterInvokeRequest,
            _cancel: CancellationToken,
            _events: mpsc::Sender<AdapterEvent>,
        ) -> Result<AdapterInvokeResult, AdapterError> {
            if req.run_id.starts_with("handoff-summary-") {
                let handle = req.session_handle.as_deref().unwrap_or("");
                let hist = self
                    .committed_memory
                    .lock()
                    .unwrap()
                    .get(handle)
                    .cloned()
                    .unwrap_or_default()
                    .join("\n");
                if hist.contains("TURN1_SECRET_DECISION_R2") {
                    self.phase1_saw_committed_turn.store(true, Ordering::SeqCst);
                }
                return Ok(AdapterInvokeResult {
                    final_text: format!(
                        "## Goal\nG\n\n## Confirmed Decisions\n{hist}\n\n## Changed Files & State\nC\n\n## Open Tasks\nO\n\n## Next Action\nN"
                    ),
                    reasoning_text: None,
                    session_handle: req.session_handle,
                    usage: None,
                    context_metric: ContextMetric::Exact { pct: 30.0 },
                });
            }
            if req.run_id.starts_with("handoff-bootstrap-") {
                let seq = self.counter.fetch_add(1, Ordering::SeqCst) + 1;
                let fresh = format!("sess-r2-gen2-{seq}");
                self.staged_memory
                    .lock()
                    .unwrap()
                    .insert(req.run_id.clone(), (fresh.clone(), req.prompt.clone()));
                return Ok(AdapterInvokeResult {
                    final_text: "HANDOFF_READY".to_owned(),
                    reasoning_text: None,
                    session_handle: Some(fresh),
                    usage: None,
                    context_metric: ContextMetric::Exact { pct: 5.0 },
                });
            }
            let handle = req.session_handle.unwrap_or_else(|| {
                let seq = self.counter.fetch_add(1, Ordering::SeqCst) + 1;
                format!("sess-r2-gen1-{seq}")
            });
            self.staged_memory
                .lock()
                .unwrap()
                .insert(req.run_id.clone(), (handle.clone(), req.prompt.clone()));
            Ok(AdapterInvokeResult {
                final_text: "turn1 done".to_owned(),
                reasoning_text: None,
                session_handle: Some(handle),
                usage: None,
                context_metric: ContextMetric::Exact { pct: 86.0 },
            })
        }

        async fn commit_run_session(&self, run_id: &str) -> Result<(), AdapterError> {
            if !run_id.starts_with("handoff-")
                && self.fail_next_turn_commit.swap(false, Ordering::SeqCst)
            {
                return Err(AdapterError::BackendFailure(
                    "transient disk failure committing turn 1".to_owned(),
                ));
            }
            if let Some((handle, text)) = self.staged_memory.lock().unwrap().remove(run_id) {
                self.committed_memory
                    .lock()
                    .unwrap()
                    .entry(handle)
                    .or_default()
                    .push(text);
            }
            Ok(())
        }
    }

    let data_dir = make_temp_dir("dnx-e2e-req074-r2-data");
    let worktree = make_temp_dir("dnx-e2e-req074-r2-wt");
    let (state, http_base, _admin_tok, worker_tok, hub_shutdown, hub_handle) =
        start_hub(data_dir.clone()).await;

    let phase1_saw = Arc::new(AtomicBool::new(false));
    let adapter = Arc::new(StagedTurnFlakyCommitAdapter {
        staged_memory: Arc::new(Mutex::new(HashMap::new())),
        committed_memory: Arc::new(Mutex::new(HashMap::new())),
        fail_next_turn_commit: Arc::new(AtomicBool::new(true)),
        phase1_saw_committed_turn: Arc::clone(&phase1_saw),
        counter: AtomicUsize::new(0),
    });

    let mut cfg = AgentDaemonConfig::with_defaults(
        &http_base,
        "w-req074-r2",
        AdapterKind::OpenAiCompatible,
        &worktree,
    );
    cfg.worker_token = Some(worker_tok);
    cfg.handoff_context_threshold_pct = 80.0;
    let daemon = AgentDaemon::with_adapter(cfg, adapter as Arc<dyn AgentAdapter>);
    let state_rx = daemon.subscribe_state();
    let shutdown = CancellationToken::new();
    let ds = shutdown.clone();
    let d_clone = daemon.clone();
    let dh = tokio::spawn(async move { d_clone.run_until(ds).await });

    wait_until(Duration::from_secs(5), || async {
        state_rx.borrow().connected
    })
    .await;

    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@w-req074-r2 confirm TURN1_SECRET_DECISION_R2".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post turn1");

    wait_until(Duration::from_secs(10), || async {
        state_rx.borrow().active_generation == 2 && state_rx.borrow().active_handoff_id.is_none()
    })
    .await;

    assert!(
        phase1_saw.load(Ordering::SeqCst),
        "Phase 1 summary MUST wait for pending turn 1 local commit before summarizing"
    );
    let completed_id = state_rx
        .borrow()
        .last_completed_handoff_id
        .clone()
        .expect("completed_id");
    let summary_text = std::fs::read_to_string(
        data_dir
            .join("handoffs")
            .join("w-req074-r2")
            .join(format!("{completed_id}.md")),
    )
    .expect("read summary");
    assert!(summary_text.contains("TURN1_SECRET_DECISION_R2"));

    shutdown.cancel();
    let _ = dh.await;
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
    let _ = std::fs::remove_dir_all(&worktree);
}

#[tokio::test]
async fn req074_r3_reconnect_preserves_authoritative_hub_handle_when_another_daemon_committed() {
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::tungstenite::Message as WsMessage;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    let data_dir = make_temp_dir("dnx-e2e-req074-r3-data");
    let worktree = make_temp_dir("dnx-e2e-req074-r3-wt");
    let (state, http_base, admin_tok, worker_tok, hub_shutdown, hub_handle) =
        start_hub(data_dir.clone()).await;

    let drop_next_commit = Arc::new(AtomicBool::new(true));
    let commit_dropped = Arc::new(Notify::new());
    let allow_reconnect = Arc::new(Notify::new());
    let proxy_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");
    let hub_ws_url = format!("{}/ws/worker", http_base.replacen("http://", "ws://", 1));
    let proxy_shutdown = CancellationToken::new();
    let ps = proxy_shutdown.clone();
    let drop_flag = Arc::clone(&drop_next_commit);
    let dropped_notify = Arc::clone(&commit_dropped);
    let reconnect_gate = Arc::clone(&allow_reconnect);
    let tok_proxy = worker_tok.clone();
    let proxy_handle = tokio::spawn(async move {
        let mut ws_conn_num = 0usize;
        loop {
            let accepted = tokio::select! {
                () = ps.cancelled() => break,
                res = proxy_listener.accept() => match res {
                    Ok((stream, _)) => stream,
                    Err(_) => break,
                }
            };
            let Ok(ws_client) = tokio_tungstenite::accept_async(accepted).await else {
                // Ignore non-WS HTTP requests such as `GET /api/v1/locks` during handoff renewal.
                continue;
            };
            ws_conn_num += 1;
            if ws_conn_num >= 2 {
                reconnect_gate.notified().await;
            }
            let mut req = hub_ws_url.as_str().into_client_request().expect("req");
            req.headers_mut().insert(
                "Authorization",
                format!("Bearer {}", tok_proxy.expose()).parse().unwrap(),
            );
            let (ws_hub, _) = tokio_tungstenite::connect_async(req)
                .await
                .expect("connect hub");
            let (mut c_tx, mut c_rx) = ws_client.split();
            let (mut h_tx, mut h_rx) = ws_hub.split();
            let df = Arc::clone(&drop_flag);
            let dn = Arc::clone(&dropped_notify);
            let mut c2h = tokio::spawn(async move {
                while let Some(Ok(msg)) = c_rx.next().await {
                    if let WsMessage::Text(ref txt) = msg {
                        if txt.contains("\"handoff.commit\"") && df.swap(false, Ordering::SeqCst) {
                            dn.notify_one();
                            break;
                        }
                    }
                    if h_tx.send(msg).await.is_err() {
                        break;
                    }
                }
            });
            let mut h2c = tokio::spawn(async move {
                while let Some(Ok(msg)) = h_rx.next().await {
                    if c_tx.send(msg).await.is_err() {
                        break;
                    }
                }
            });
            tokio::select! {
                _ = &mut c2h => { h2c.abort(); },
                _ = &mut h2c => { c2h.abort(); },
            }
        }
    });

    let adapter_a = Arc::new(HandoffMemoryAdapter::new());
    let invokes_a = Arc::clone(&adapter_a.invokes);
    let mut cfg_a = AgentDaemonConfig::with_defaults(
        format!("http://{proxy_addr}"),
        "w-req074-r3",
        AdapterKind::ClaudeCode,
        &worktree,
    );
    cfg_a.worker_token = Some(worker_tok.clone());
    cfg_a.reconnect_initial_backoff = Duration::from_millis(50);
    let daemon_a = AgentDaemon::with_adapter(cfg_a, adapter_a as Arc<dyn AgentAdapter>);
    let state_a_rx = daemon_a.subscribe_state();
    let shutdown_a = CancellationToken::new();
    let sa = shutdown_a.clone();
    let da = daemon_a.clone();
    let ha = tokio::spawn(async move { da.run_until(sa).await });

    wait_until(Duration::from_secs(5), || async {
        state_a_rx.borrow().connected
    })
    .await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{http_base}/api/v1/workers/w-req074-r3/handoff"))
        .header("Authorization", format!("Bearer {}", admin_tok.expose()))
        .json(&TriggerHandoffRequest::default())
        .send()
        .await
        .expect("trigger handoff");
    assert_eq!(resp.status(), reqwest::StatusCode::ACCEPTED);

    tokio::time::timeout(Duration::from_secs(8), commit_dropped.notified())
        .await
        .expect("daemon A commit dropped by proxy");

    wait_until(Duration::from_secs(5), || {
        let st = Arc::clone(&state);
        async move {
            st.store
                .read(|conn| {
                    Ok(conn
                        .query_row(
                            "SELECT status FROM workers WHERE worker_id = 'w-req074-r3'",
                            [],
                            |r| r.get::<_, String>(0),
                        )
                        .unwrap_or_default()
                        == "offline")
                })
                .await
                .unwrap_or(false)
        }
    })
    .await;

    let mut req_b = format!("{}/ws/worker", http_base.replacen("http://", "ws://", 1))
        .into_client_request()
        .expect("req_b");
    req_b.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", worker_tok.expose()).parse().unwrap(),
    );
    let (mut ws_b, _) = tokio_tungstenite::connect_async(req_b)
        .await
        .expect("connect ws_b");
    let reg_b_frame = nexus_protocol::ws::WorkerClientFrame::Register(
        nexus_protocol::ws::WorkerRegisterPayload {
            worker_id: "w-req074-r3".to_owned(),
            display_name: "Worker R3 B".to_owned(),
            mode: nexus_protocol::WorkerMode::Daemon,
            adapter_kind: AdapterKind::ClaudeCode,
            model_id: "claude-sonnet-4-6".to_owned(),
            supports_readonly_plan: true,
            host_name: "host-b".to_owned(),
            os_arch: "windows/x86_64".to_owned(),
            worktree_path: Some(worktree.to_string_lossy().into_owned()),
            instance_id: format!("inst-b-{}", new_uuid_v7()),
            takeover_ticket: None,
            active_run_ids: Vec::new(),
        },
    );
    ws_b.send(WsMessage::Text(
        serde_json::to_string(&reg_b_frame).unwrap().into(),
    ))
    .await
    .expect("send reg_b");
    let reg_b_txt = match ws_b.next().await.expect("reg_b frame").expect("ok") {
        WsMessage::Text(t) => t.to_string(),
        other => panic!("unexpected frame: {other:?}"),
    };
    let reg_b = match serde_json::from_str::<nexus_protocol::ws::WorkerServerFrame>(&reg_b_txt)
        .expect("decode reg_b")
    {
        nexus_protocol::ws::WorkerServerFrame::Registered(p) => p,
        other => panic!("expected Registered, got {other:?}"),
    };
    let pending_hid = reg_b
        .pending_handoff
        .expect("daemon B sees pending handoff")
        .handoff_id;
    let commit_b = nexus_protocol::ws::WorkerClientFrame::HandoffCommit {
        handoff_id: pending_hid,
        conn_epoch: reg_b.conn_epoch,
        from_generation: 1,
        new_session_handle: Some("sess-B-authoritative".to_owned()),
    };
    ws_b.send(WsMessage::Text(
        serde_json::to_string(&commit_b).unwrap().into(),
    ))
    .await
    .expect("send commit_b");
    let _ = ws_b.next().await;
    let _ = ws_b.close(None).await;
    drop(ws_b);

    wait_until(Duration::from_secs(5), || {
        let st = Arc::clone(&state);
        async move {
            st.store
                .read(|conn| {
                    Ok(conn
                        .query_row(
                            "SELECT status FROM workers WHERE worker_id = 'w-req074-r3'",
                            [],
                            |r| r.get::<_, String>(0),
                        )
                        .unwrap_or_default()
                        == "offline")
                })
                .await
                .unwrap_or(false)
        }
    })
    .await;
    allow_reconnect.notify_one();

    wait_until(Duration::from_secs(8), || async {
        state_a_rx.borrow().connected
            && state_a_rx.borrow().active_generation == 2
            && state_a_rx.borrow().active_handoff_id.is_none()
    })
    .await;

    let resp2 = client
        .post(format!("{http_base}/api/v1/workers/w-req074-r3/handoff"))
        .header("Authorization", format!("Bearer {}", admin_tok.expose()))
        .json(&TriggerHandoffRequest::default())
        .send()
        .await
        .expect("trigger gen2->3 handoff");
    assert_eq!(resp2.status(), reqwest::StatusCode::ACCEPTED);

    wait_until(Duration::from_secs(8), || async {
        state_a_rx.borrow().active_generation == 3
            && state_a_rx.borrow().active_handoff_id.is_none()
    })
    .await;

    let invs = invokes_a.lock().unwrap().clone();
    let gen2_phase1 = invs
        .iter()
        .find(|i| i.run_id.starts_with("handoff-summary-") && i.generation == 2)
        .expect("gen2 phase1 invoke");
    assert_eq!(
        gen2_phase1.session_handle.as_deref(),
        Some("sess-B-authoritative"),
        "Daemon A must keep hub authoritative handle `sess-B-authoritative` after reconnect"
    );

    shutdown_a.cancel();
    let _ = ha.await;
    proxy_shutdown.cancel();
    let _ = proxy_handle.await;
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
    let _ = std::fs::remove_dir_all(&worktree);
}

#[tokio::test]
async fn req074_r4_phase1_definitive_rejection_escalates_to_failed_ack_and_drains_queued_run() {
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::tungstenite::Message as WsMessage;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    let data_dir = make_temp_dir("dnx-e2e-req074-r4-data");
    let worktree = make_temp_dir("dnx-e2e-req074-r4-wt");
    let (state, http_base, admin_tok, worker_tok, hub_shutdown, hub_handle) =
        start_hub(data_dir.clone()).await;

    let proxy_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");
    let hub_ws_url = format!("{}/ws/worker", http_base.replacen("http://", "ws://", 1));
    let proxy_shutdown = CancellationToken::new();
    let ps = proxy_shutdown.clone();
    let tok_proxy = worker_tok.clone();
    let saw_failed_frame = Arc::new(AtomicBool::new(false));
    let sf_proxy = Arc::clone(&saw_failed_frame);
    let proxy_handle = tokio::spawn(async move {
        let ws_client = loop {
            let accepted = tokio::select! {
                () = ps.cancelled() => return,
                res = proxy_listener.accept() => match res {
                    Ok((stream, _)) => stream,
                    Err(_) => return,
                }
            };
            if let Ok(ws) = tokio_tungstenite::accept_async(accepted).await {
                break ws;
            }
        };
        let mut req = hub_ws_url.as_str().into_client_request().expect("req");
        req.headers_mut().insert(
            "Authorization",
            format!("Bearer {}", tok_proxy.expose()).parse().unwrap(),
        );
        let (ws_hub, _) = tokio_tungstenite::connect_async(req)
            .await
            .expect("connect hub");
        let (mut c_tx, mut c_rx) = ws_client.split();
        let (mut h_tx, mut h_rx) = ws_hub.split();
        let (inject_tx, mut inject_rx) = mpsc::channel::<WsMessage>(8);

        let mut c2h = tokio::spawn(async move {
            while let Some(Ok(msg)) = c_rx.next().await {
                if let WsMessage::Text(ref txt) = msg {
                    if let Ok(nexus_protocol::ws::WorkerClientFrame::HandoffPhase1Saved {
                        handoff_id,
                        ..
                    }) = serde_json::from_str::<nexus_protocol::ws::WorkerClientFrame>(txt)
                    {
                        let err_frame = nexus_protocol::ws::WorkerServerFrame::Error(
                            nexus_protocol::ErrorBody {
                                code: nexus_protocol::ErrorCode::ErrValidation,
                                message: "injected definitive Phase 1 rejection".to_owned(),
                                details: serde_json::json!({
                                    "handoff_id": handoff_id,
                                    "retryable": false,
                                }),
                            },
                        );
                        let _ = inject_tx
                            .send(WsMessage::Text(
                                serde_json::to_string(&err_frame).unwrap().into(),
                            ))
                            .await;
                        continue;
                    }
                    if txt.contains("\"handoff.failed\"") {
                        sf_proxy.store(true, Ordering::SeqCst);
                    }
                }
                if h_tx.send(msg).await.is_err() {
                    break;
                }
            }
        });
        let mut h2c = tokio::spawn(async move {
            loop {
                tokio::select! {
                    maybe_inj = inject_rx.recv() => {
                        if let Some(m) = maybe_inj {
                            if c_tx.send(m).await.is_err() { break; }
                        }
                    }
                    maybe_hub = h_rx.next() => {
                        match maybe_hub {
                            Some(Ok(m)) => {
                                if c_tx.send(m).await.is_err() { break; }
                            }
                            _ => break,
                        }
                    }
                }
            }
        });
        tokio::select! {
            _ = &mut c2h => { h2c.abort(); },
            _ = &mut h2c => { c2h.abort(); },
        }
    });

    let adapter = Arc::new(HandoffMemoryAdapter::new());
    let mut cfg = AgentDaemonConfig::with_defaults(
        format!("http://{proxy_addr}"),
        "w-req074-r4",
        AdapterKind::ClaudeCode,
        &worktree,
    );
    cfg.worker_token = Some(worker_tok);
    let daemon = AgentDaemon::with_adapter(cfg, adapter as Arc<dyn AgentAdapter>);
    let state_rx = daemon.subscribe_state();
    let shutdown = CancellationToken::new();
    let ds = shutdown.clone();
    let d_clone = daemon.clone();
    let dh = tokio::spawn(async move { d_clone.run_until(ds).await });

    wait_until(Duration::from_secs(5), || async {
        state_rx.borrow().connected
    })
    .await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{http_base}/api/v1/workers/w-req074-r4/handoff"))
        .header("Authorization", format!("Bearer {}", admin_tok.expose()))
        .json(&TriggerHandoffRequest::default())
        .send()
        .await
        .expect("trigger handoff");
    assert_eq!(resp.status(), reqwest::StatusCode::ACCEPTED);

    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@w-req074-r4 AFTER_PHASE1_REJECTION".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("queue follow-up mention");

    wait_until(Duration::from_secs(8), || {
        let st = Arc::clone(&state);
        async move {
            st.room
                .list_messages(&admin_actor(), "general", MessageListQuery::default())
                .await
                .expect("list")
                .messages
                .iter()
                .any(|m| m.body_md.contains("Recorded in sess-gen-1-"))
        }
    })
    .await;

    assert!(
        saw_failed_frame.load(Ordering::SeqCst),
        "daemon must send handoff.failed after definitive Phase 1 rejection"
    );
    let (active_gen, hreq): (i64, i64) = state
        .store
        .read(|conn| {
            Ok(conn
                .query_row(
                    "SELECT active_generation, handoff_requested FROM workers WHERE worker_id = 'w-req074-r4'",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .expect("worker"))
        })
        .await
        .expect("read worker");
    assert_eq!(active_gen, 1);
    assert_eq!(hreq, 0);
    assert!(state_rx.borrow().active_handoff_id.is_none());

    shutdown.cancel();
    let _ = dh.await;
    proxy_shutdown.cancel();
    let _ = proxy_handle.await;
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
    let _ = std::fs::remove_dir_all(&worktree);
}

#[tokio::test]
async fn req074_r5_phase2_explicit_not_ready_prose_refuses_commit_and_keeps_gen1() {
    struct NotReadyPhase2Adapter {
        inner: HandoffMemoryAdapter,
    }

    #[async_trait]
    impl AgentAdapter for NotReadyPhase2Adapter {
        fn kind(&self) -> AdapterKind {
            self.inner.kind()
        }
        fn model_id(&self) -> &str {
            self.inner.model_id()
        }
        fn supports_enforced_readonly_plan(&self) -> bool {
            true
        }
        fn persists_sessions_durably(&self) -> bool {
            self.inner.persists_sessions_durably()
        }
        async fn invoke(
            &self,
            req: AdapterInvokeRequest,
            cancel: CancellationToken,
            events: mpsc::Sender<AdapterEvent>,
        ) -> Result<AdapterInvokeResult, AdapterError> {
            if req.run_id.starts_with("handoff-bootstrap-") {
                return Ok(AdapterInvokeResult {
                    final_text: "요약을 읽을 수 없어 준비되지 않았습니다.".to_owned(),
                    reasoning_text: None,
                    session_handle: Some(format!("sess-unready-{}", new_uuid_v7())),
                    usage: None,
                    context_metric: ContextMetric::Exact { pct: 5.0 },
                });
            }
            self.inner.invoke(req, cancel, events).await
        }
    }

    let data_dir = make_temp_dir("dnx-e2e-req074-r5-data");
    let worktree = make_temp_dir("dnx-e2e-req074-r5-wt");
    let (state, http_base, admin_tok, worker_tok, hub_shutdown, hub_handle) =
        start_hub(data_dir.clone()).await;

    let adapter = Arc::new(NotReadyPhase2Adapter {
        inner: HandoffMemoryAdapter::new(),
    });
    let mut cfg = AgentDaemonConfig::with_defaults(
        &http_base,
        "w-req074-r5",
        AdapterKind::ClaudeCode,
        &worktree,
    );
    cfg.worker_token = Some(worker_tok);
    let daemon = AgentDaemon::with_adapter(cfg, adapter as Arc<dyn AgentAdapter>);
    let state_rx = daemon.subscribe_state();
    let shutdown = CancellationToken::new();
    let ds = shutdown.clone();
    let d_clone = daemon.clone();
    let dh = tokio::spawn(async move { d_clone.run_until(ds).await });

    wait_until(Duration::from_secs(5), || async {
        state_rx.borrow().connected
    })
    .await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{http_base}/api/v1/workers/w-req074-r5/handoff"))
        .header("Authorization", format!("Bearer {}", admin_tok.expose()))
        .json(&TriggerHandoffRequest::default())
        .send()
        .await
        .expect("trigger handoff");
    assert_eq!(resp.status(), reqwest::StatusCode::ACCEPTED);

    wait_until(Duration::from_secs(8), || {
        let st = Arc::clone(&state);
        async move {
            st.store
                .read(|conn| {
                    Ok(conn
                        .query_row(
                            "SELECT COUNT(*) FROM handoffs WHERE worker_id = 'w-req074-r5' AND status = 'failed'",
                            [],
                            |r| r.get::<_, i64>(0),
                        )
                        .unwrap_or(0)
                        == 1)
                })
                .await
                .unwrap_or(false)
        }
    })
    .await;

    let (active_gen, hreq, ann_cnt): (i64, i64, i64) = state
        .store
        .read(|conn| {
            let (g, r): (i64, i64) = conn
                .query_row(
                    "SELECT active_generation, handoff_requested FROM workers WHERE worker_id = 'w-req074-r5'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .expect("worker");
            let a: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM messages WHERE room_id = 'general' AND body_md LIKE '%핸드오프 완료%'",
                    [],
                    |row| row.get(0),
                )
                .expect("ann");
            Ok((g, r, a))
        })
        .await
        .expect("verify r5");
    assert_eq!(
        active_gen, 1,
        "unready Phase 2 reply must NEVER advance generation"
    );
    assert_eq!(hreq, 0);
    assert_eq!(ann_cnt, 0);
    assert!(state_rx.borrow().active_handoff_id.is_none());

    shutdown.cancel();
    let _ = dh.await;
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
    let _ = std::fs::remove_dir_all(&worktree);
}

#[tokio::test]
async fn req075_r2_default_adapter_and_generic_command_fail_closed_without_durable_sessions() {
    // Part A: An adapter that does NOT override `persists_sessions_durably()` inherits the
    // fail-closed default (`false`) and MUST refuse `handoff.commit` even when Phase 2 returns
    // `HANDOFF_READY` + a fresh handle (`REQ-075 R2`).
    struct DefaultPersistenceInMemoryAdapter {
        inner: HandoffMemoryAdapter,
    }

    #[async_trait]
    impl AgentAdapter for DefaultPersistenceInMemoryAdapter {
        fn kind(&self) -> AdapterKind {
            AdapterKind::GenericCommand
        }
        fn model_id(&self) -> &str {
            "in-memory-default"
        }
        fn supports_enforced_readonly_plan(&self) -> bool {
            false
        }
        // Intentionally omits `persists_sessions_durably()` override!
        async fn invoke(
            &self,
            req: AdapterInvokeRequest,
            cancel: CancellationToken,
            events: mpsc::Sender<AdapterEvent>,
        ) -> Result<AdapterInvokeResult, AdapterError> {
            self.inner.invoke(req, cancel, events).await
        }
    }

    let data_dir = make_temp_dir("dnx-e2e-req075-r2-data");
    let worktree = make_temp_dir("dnx-e2e-req075-r2-wt");
    let (state, http_base, admin_tok, worker_tok, hub_shutdown, hub_handle) =
        start_hub(data_dir.clone()).await;

    let adapter = Arc::new(DefaultPersistenceInMemoryAdapter {
        inner: HandoffMemoryAdapter::new(),
    });
    assert!(
        !adapter.persists_sessions_durably(),
        "default AgentAdapter::persists_sessions_durably MUST be false"
    );

    let mut cfg = AgentDaemonConfig::with_defaults(
        &http_base,
        "w-req075-r2",
        AdapterKind::GenericCommand,
        &worktree,
    );
    cfg.worker_token = Some(worker_tok);
    let daemon = AgentDaemon::with_adapter(cfg, adapter as Arc<dyn AgentAdapter>);
    let state_rx = daemon.subscribe_state();
    let shutdown = CancellationToken::new();
    let ds = shutdown.clone();
    let d_clone = daemon.clone();
    let dh = tokio::spawn(async move { d_clone.run_until(ds).await });

    wait_until(Duration::from_secs(5), || async {
        state_rx.borrow().connected
    })
    .await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{http_base}/api/v1/workers/w-req075-r2/handoff"))
        .header("Authorization", format!("Bearer {}", admin_tok.expose()))
        .json(&TriggerHandoffRequest::default())
        .send()
        .await
        .expect("trigger handoff");
    assert_eq!(resp.status(), reqwest::StatusCode::ACCEPTED);

    wait_until(Duration::from_secs(8), || {
        let st = Arc::clone(&state);
        async move {
            st.store
                .read(|conn| {
                    Ok(conn
                        .query_row(
                            "SELECT COUNT(*) FROM handoffs WHERE worker_id = 'w-req075-r2' AND status = 'failed'",
                            [],
                            |r| r.get::<_, i64>(0),
                        )
                        .unwrap_or(0)
                        == 1)
                })
                .await
                .unwrap_or(false)
        }
    })
    .await;

    let (active_gen, hreq, ann_cnt): (i64, i64, i64) = state
        .store
        .read(|conn| {
            let (g, r): (i64, i64) = conn
                .query_row(
                    "SELECT active_generation, handoff_requested FROM workers WHERE worker_id = 'w-req075-r2'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .expect("worker");
            let a: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM messages WHERE room_id = 'general' AND body_md LIKE '%핸드오프 완료%'",
                    [],
                    |row| row.get(0),
                )
                .expect("ann");
            Ok((g, r, a))
        })
        .await
        .expect("verify r2");
    assert_eq!(active_gen, 1, "non-durable adapter must keep gen #1");
    assert_eq!(hreq, 0, "failed handoff must clear handoff_requested");
    assert_eq!(ann_cnt, 0, "no completion announcement expected");

    // Part B: `GenericCommandAdapter` built via `build_adapter` defaults to non-durable (`false`)
    // and only declares `persists_sessions_durably() == true` when `generic_durable_sessions` is
    // explicitly enabled.
    let mut gen_default_cfg = AgentDaemonConfig::with_defaults(
        &http_base,
        "w-gen-default",
        AdapterKind::GenericCommand,
        &worktree,
    );
    gen_default_cfg.adapter_binary = Some(std::env::current_exe().expect("current exe"));
    let default_generic = nexus_agent::adapters::build_adapter(&gen_default_cfg)
        .expect("build default generic adapter");
    assert!(!default_generic.persists_sessions_durably());

    let mut gen_durable_cfg = gen_default_cfg;
    gen_durable_cfg.generic_durable_sessions = true;
    let durable_generic = nexus_agent::adapters::build_adapter(&gen_durable_cfg)
        .expect("build durable generic adapter");
    assert!(durable_generic.persists_sessions_durably());

    shutdown.cancel();
    let _ = dh.await;
    hub_shutdown.cancel();
    let _ = hub_handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
    let _ = std::fs::remove_dir_all(&worktree);
}

#[tokio::test]
async fn req075_r3_phase2_ready_prefix_with_failure_prose_or_multiline_refuses_commit() {
    struct MalformedReadyAdapter {
        inner: HandoffMemoryAdapter,
        reply_text: String,
        bootstrap_started: Option<Arc<tokio::sync::Notify>>,
        bootstrap_gate: Option<Arc<tokio::sync::Notify>>,
        bootstrap_gated_once: AtomicBool,
    }

    #[async_trait]
    impl AgentAdapter for MalformedReadyAdapter {
        fn kind(&self) -> AdapterKind {
            self.inner.kind()
        }
        fn model_id(&self) -> &str {
            self.inner.model_id()
        }
        fn supports_enforced_readonly_plan(&self) -> bool {
            true
        }
        fn persists_sessions_durably(&self) -> bool {
            true
        }
        async fn invoke(
            &self,
            req: AdapterInvokeRequest,
            cancel: CancellationToken,
            events: mpsc::Sender<AdapterEvent>,
        ) -> Result<AdapterInvokeResult, AdapterError> {
            if req.run_id.starts_with("handoff-bootstrap-") {
                if !self.bootstrap_gated_once.swap(true, Ordering::SeqCst) {
                    if let Some(started) = &self.bootstrap_started {
                        started.notify_one();
                    }
                    if let Some(gate) = &self.bootstrap_gate {
                        gate.notified().await;
                    }
                }
                return Ok(AdapterInvokeResult {
                    final_text: self.reply_text.clone(),
                    reasoning_text: None,
                    session_handle: Some(format!("sess-bad-ready-{}", new_uuid_v7())),
                    usage: None,
                    context_metric: ContextMetric::Exact { pct: 5.0 },
                });
            }
            self.inner.invoke(req, cancel, events).await
        }
    }

    // Case A (Connected): `HANDOFF_READY: 요약을 읽을 수 없어 준비되지 않았습니다.` MUST be rejected.
    {
        let data_dir = make_temp_dir("dnx-e2e-req075-r3a-data");
        let worktree = make_temp_dir("dnx-e2e-req075-r3a-wt");
        let (state, http_base, admin_tok, worker_tok, hub_shutdown, hub_handle) =
            start_hub(data_dir.clone()).await;

        let adapter = Arc::new(MalformedReadyAdapter {
            inner: HandoffMemoryAdapter::new(),
            reply_text: "HANDOFF_READY: 요약을 읽을 수 없어 준비되지 않았습니다.".to_owned(),
            bootstrap_started: None,
            bootstrap_gate: None,
            bootstrap_gated_once: AtomicBool::new(false),
        });
        let mut cfg = AgentDaemonConfig::with_defaults(
            &http_base,
            "w-req075-r3a",
            AdapterKind::ClaudeCode,
            &worktree,
        );
        cfg.worker_token = Some(worker_tok);
        let daemon = AgentDaemon::with_adapter(cfg, adapter as Arc<dyn AgentAdapter>);
        let state_rx = daemon.subscribe_state();
        let shutdown = CancellationToken::new();
        let ds = shutdown.clone();
        let d_clone = daemon.clone();
        let dh = tokio::spawn(async move { d_clone.run_until(ds).await });

        wait_until(Duration::from_secs(5), || async {
            state_rx.borrow().connected
        })
        .await;

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("{http_base}/api/v1/workers/w-req075-r3a/handoff"))
            .header("Authorization", format!("Bearer {}", admin_tok.expose()))
            .json(&TriggerHandoffRequest::default())
            .send()
            .await
            .expect("trigger handoff r3a");
        assert_eq!(resp.status(), reqwest::StatusCode::ACCEPTED);

        wait_until(Duration::from_secs(8), || {
            let st = Arc::clone(&state);
            async move {
                st.store
                    .read(|conn| {
                        Ok(conn
                            .query_row(
                                "SELECT COUNT(*) FROM handoffs WHERE worker_id = 'w-req075-r3a' AND status = 'failed'",
                                [],
                                |r| r.get::<_, i64>(0),
                            )
                            .unwrap_or(0)
                            == 1)
                    })
                    .await
                    .unwrap_or(false)
            }
        })
        .await;

        let (active_gen, hreq, ann_cnt): (i64, i64, i64) = state
            .store
            .read(|conn| {
                let (g, r): (i64, i64) = conn
                    .query_row(
                        "SELECT active_generation, handoff_requested FROM workers WHERE worker_id = 'w-req075-r3a'",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .expect("worker r3a");
                let a: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM messages WHERE room_id = 'general' AND body_md LIKE '%핸드오프 완료%'",
                        [],
                        |row| row.get(0),
                    )
                    .expect("ann r3a");
                Ok((g, r, a))
            })
            .await
            .expect("verify r3a");
        assert_eq!(active_gen, 1);
        assert_eq!(hreq, 0);
        assert_eq!(ann_cnt, 0);

        shutdown.cancel();
        let _ = dh.await;
        hub_shutdown.cancel();
        let _ = hub_handle.await;
        let _ = std::fs::remove_dir_all(&data_dir);
        let _ = std::fs::remove_dir_all(&worktree);
    }

    // Case B (Disconnected during Phase 2 -> reconnect): multi-line `HANDOFF_READY\nHANDOFF_NOT_READY`
    // MUST also fail cleanly on reconnect without advancing generation or posting announcements.
    {
        let data_dir = make_temp_dir("dnx-e2e-req075-r3b-data");
        let worktree = make_temp_dir("dnx-e2e-req075-r3b-wt");
        let (state, http_base, admin_tok, worker_tok, hub_shutdown, hub_handle) =
            start_hub(data_dir.clone()).await;

        let hub_addr = http_base
            .strip_prefix("http://")
            .expect("http prefix")
            .to_owned();
        let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind proxy");
        let proxy_addr = proxy_listener.local_addr().expect("proxy addr");
        let proxy_url = format!("http://{proxy_addr}");
        let drop_conn = Arc::new(tokio::sync::Notify::new());
        let drop_conn_srv = Arc::clone(&drop_conn);
        let proxy_shutdown = CancellationToken::new();
        let ps = proxy_shutdown.clone();
        let proxy_task = tokio::spawn(async move {
            let mut conn_idx: usize = 0;
            loop {
                tokio::select! {
                    () = ps.cancelled() => break,
                    accept_res = proxy_listener.accept() => {
                        let Ok((mut client_sock, _)) = accept_res else { break; };
                        conn_idx += 1;
                        let is_first = conn_idx == 1;
                        let target = hub_addr.clone();
                        let drop_sig = Arc::clone(&drop_conn_srv);
                        tokio::spawn(async move {
                            let Ok(mut server_sock) = tokio::net::TcpStream::connect(&target).await else {
                                return;
                            };
                            if is_first {
                                tokio::select! {
                                    _ = tokio::io::copy_bidirectional(&mut client_sock, &mut server_sock) => {}
                                    () = drop_sig.notified() => {}
                                }
                            } else {
                                let _ = tokio::io::copy_bidirectional(&mut client_sock, &mut server_sock).await;
                            }
                        });
                    }
                }
            }
        });

        let bootstrap_started = Arc::new(tokio::sync::Notify::new());
        let bootstrap_gate = Arc::new(tokio::sync::Notify::new());
        let adapter = Arc::new(MalformedReadyAdapter {
            inner: HandoffMemoryAdapter::new(),
            reply_text: "HANDOFF_READY\nHANDOFF_NOT_READY: context missing".to_owned(),
            bootstrap_started: Some(Arc::clone(&bootstrap_started)),
            bootstrap_gate: Some(Arc::clone(&bootstrap_gate)),
            bootstrap_gated_once: AtomicBool::new(false),
        });
        let mut cfg = AgentDaemonConfig::with_defaults(
            &proxy_url,
            "w-req075-r3b",
            AdapterKind::ClaudeCode,
            &worktree,
        );
        cfg.worker_token = Some(worker_tok);
        cfg.reconnect_initial_backoff = Duration::from_millis(100);
        cfg.reconnect_max_backoff = Duration::from_millis(250);
        let daemon = AgentDaemon::with_adapter(cfg, adapter as Arc<dyn AgentAdapter>);
        let state_rx = daemon.subscribe_state();
        let shutdown = CancellationToken::new();
        let ds = shutdown.clone();
        let d_clone = daemon.clone();
        let dh = tokio::spawn(async move { d_clone.run_until(ds).await });

        wait_until(Duration::from_secs(5), || async {
            state_rx.borrow().connected
        })
        .await;

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("{http_base}/api/v1/workers/w-req075-r3b/handoff"))
            .header("Authorization", format!("Bearer {}", admin_tok.expose()))
            .json(&TriggerHandoffRequest::default())
            .send()
            .await
            .expect("trigger handoff r3b");
        assert_eq!(resp.status(), reqwest::StatusCode::ACCEPTED);

        tokio::time::timeout(Duration::from_secs(5), bootstrap_started.notified())
            .await
            .expect("phase 2 started");
        drop_conn.notify_one();
        wait_until(Duration::from_secs(5), || async {
            !state_rx.borrow().connected
        })
        .await;
        bootstrap_gate.notify_one();

        wait_until(Duration::from_secs(10), || {
            let st = Arc::clone(&state);
            async move {
                st.store
                    .read(|conn| {
                        Ok(conn
                            .query_row(
                                "SELECT COUNT(*) FROM handoffs WHERE worker_id = 'w-req075-r3b' AND status = 'failed'",
                                [],
                                |r| r.get::<_, i64>(0),
                            )
                            .unwrap_or(0)
                            == 1)
                    })
                    .await
                    .unwrap_or(false)
            }
        })
        .await;

        let (active_gen, hreq, ann_cnt): (i64, i64, i64) = state
            .store
            .read(|conn| {
                let (g, r): (i64, i64) = conn
                    .query_row(
                        "SELECT active_generation, handoff_requested FROM workers WHERE worker_id = 'w-req075-r3b'",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .expect("worker r3b");
                let a: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM messages WHERE room_id = 'general' AND body_md LIKE '%핸드오프 완료%'",
                        [],
                        |row| row.get(0),
                    )
                    .expect("ann r3b");
                Ok((g, r, a))
            })
            .await
            .expect("verify r3b");
        assert_eq!(active_gen, 1);
        assert_eq!(hreq, 0);
        assert_eq!(ann_cnt, 0);

        shutdown.cancel();
        let _ = dh.await;
        proxy_shutdown.cancel();
        let _ = proxy_task.await;
        hub_shutdown.cancel();
        let _ = hub_handle.await;
        let _ = std::fs::remove_dir_all(&data_dir);
        let _ = std::fs::remove_dir_all(&worktree);
    }
}

#[tokio::test]
async fn req076_r1_daemon_defers_distinct_successor_handoff_trigger_while_previous_fails() {
    use futures_util::{SinkExt, StreamExt};
    use nexus_protocol::ws::{WorkerClientFrame, WorkerRegisteredPayload, WorkerServerFrame};

    // Mock WS hub that:
    // 1) Triggers handoff A (`hf-a`), rejects A's Phase 1 with definitive `ERR_VALIDATION`,
    // 2) While A is still settling (`AwaitingFailedAck`), sends a DISTINCT successor reservation
    //    B (`hf-b`) on the SAME generation #1, then replies `HandoffFailedAcked(hf-a)`.
    // 3) Verifies the daemon does NOT drop `hf-b`, immediately starts Phase 1 & Phase 2 for
    //    `hf-b`, and sends `HandoffCommit(hf-b)` advancing to gen #2!
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock hub");
    let addr = listener.local_addr().expect("mock addr");
    let hub_url = format!("http://{addr}");

    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<String>();
    let server_task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut ws = tokio_tungstenite::accept_async(stream)
            .await
            .expect("ws accept");

        // 1. Receive `worker.register` and reply `worker.registered`.
        let _reg = ws.next().await.expect("reg msg").expect("reg ok");
        let reg_frame = WorkerServerFrame::Registered(WorkerRegisteredPayload {
            connection_id: "conn-r1-mock".to_owned(),
            conn_epoch: 1,
            conn_token: nexus_protocol::SecretToken::new("dnx_c_mock_token"),
            active_generation: 1,
            active_session_handle: Some("sess-gen-1".to_owned()),
            assigned_skills: Vec::new(),
            pending_handoff: None,
            rebound_runs: Vec::new(),
            acknowledged_runs: Vec::new(),
            acknowledged_run_ids: Vec::new(),
            cancelled_run_ids: Vec::new(),
            unknown_run_ids: Vec::new(),
            kill_switch: nexus_protocol::KillSwitchStateDto {
                global: false,
                rooms: Vec::new(),
                revision: 0,
            },
        });
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(&reg_frame).unwrap().into(),
        ))
        .await
        .expect("send registered");

        // 2. Trigger handoff A (`hf-a`).
        let trig_a = WorkerServerFrame::HandoffTrigger {
            handoff_id: "hf-a".to_owned(),
            trigger_kind: "manual".to_owned(),
            from_generation: 1,
            note: None,
            recent_context: Vec::new(),
            previous_summary_md: None,
        };
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(&trig_a).unwrap().into(),
        ))
        .await
        .expect("send trig A");

        let mut committed_b: Option<String> = None;
        while let Some(Ok(msg)) = ws.next().await {
            let tokio_tungstenite::tungstenite::Message::Text(txt) = msg else {
                continue;
            };
            let Ok(frame) = serde_json::from_str::<WorkerClientFrame>(&txt) else {
                continue;
            };
            match frame {
                WorkerClientFrame::HandoffPhase1Saved {
                    handoff_id,
                    from_generation,
                    summary_rel_path,
                    ..
                } if handoff_id == "hf-a" => {
                    // Definitively reject A's Phase 1 so daemon transitions to `AwaitingFailedAck`.
                    let err_frame = WorkerServerFrame::Error(nexus_protocol::ErrorBody {
                        code: nexus_protocol::ErrorCode::ErrValidation,
                        message: "definitive phase1 reject for hf-a".to_owned(),
                        details: serde_json::json!({
                            "handoff_id": "hf-a",
                            "retryable": false
                        }),
                    });
                    ws.send(tokio_tungstenite::tungstenite::Message::Text(
                        serde_json::to_string(&err_frame).unwrap().into(),
                    ))
                    .await
                    .expect("send phase1 err");
                    let _ = (from_generation, summary_rel_path);
                }
                WorkerClientFrame::HandoffFailed { handoff_id, .. } if handoff_id == "hf-a" => {
                    // Send successor trigger B BEFORE `HandoffFailedAcked(hf-a)` while `hf-a` is
                    // STILL active in `AwaitingFailedAck` (`REQ-076 R1`).
                    let trig_b = WorkerServerFrame::HandoffTrigger {
                        handoff_id: "hf-b".to_owned(),
                        trigger_kind: "manual".to_owned(),
                        from_generation: 1,
                        note: Some("successor B".to_owned()),
                        recent_context: Vec::new(),
                        previous_summary_md: None,
                    };
                    ws.send(tokio_tungstenite::tungstenite::Message::Text(
                        serde_json::to_string(&trig_b).unwrap().into(),
                    ))
                    .await
                    .expect("send trig B");

                    let ack_a = WorkerServerFrame::HandoffFailedAcked {
                        handoff_id: "hf-a".to_owned(),
                    };
                    ws.send(tokio_tungstenite::tungstenite::Message::Text(
                        serde_json::to_string(&ack_a).unwrap().into(),
                    ))
                    .await
                    .expect("send failed_acked A");
                }
                WorkerClientFrame::HandoffPhase1Saved {
                    handoff_id,
                    from_generation,
                    summary_rel_path,
                    ..
                } if handoff_id == "hf-b" => {
                    let p1_ack = WorkerServerFrame::HandoffPhase1Acked {
                        handoff_id,
                        from_generation,
                        summary_rel_path,
                    };
                    ws.send(tokio_tungstenite::tungstenite::Message::Text(
                        serde_json::to_string(&p1_ack).unwrap().into(),
                    ))
                    .await
                    .expect("send phase1_acked B");
                }
                WorkerClientFrame::HandoffCommit { handoff_id, .. } if handoff_id == "hf-b" => {
                    let committed = WorkerServerFrame::HandoffCommitted {
                        handoff_id: handoff_id.clone(),
                        active_generation: 2,
                    };
                    ws.send(tokio_tungstenite::tungstenite::Message::Text(
                        serde_json::to_string(&committed).unwrap().into(),
                    ))
                    .await
                    .expect("send committed B");
                    committed_b = Some(handoff_id);
                    break;
                }
                _ => {}
            }
        }
        let _ = done_tx.send(committed_b.unwrap_or_default());
    });

    let worktree = make_temp_dir("dnx-e2e-req076-r1-wt");
    let adapter = Arc::new(HandoffMemoryAdapter::new());
    let mut cfg = AgentDaemonConfig::with_defaults(
        &hub_url,
        "w-req076-r1-daemon",
        AdapterKind::ClaudeCode,
        &worktree,
    );
    cfg.worker_token = Some(nexus_protocol::SecretToken::new("dnx_w_mock"));
    let daemon = AgentDaemon::with_adapter(cfg, adapter as Arc<dyn AgentAdapter>);
    let state_rx = daemon.subscribe_state();
    let shutdown = CancellationToken::new();
    let ds = shutdown.clone();
    let d_clone = daemon.clone();
    let dh = tokio::spawn(async move { d_clone.run_until(ds).await });

    let committed = tokio::time::timeout(Duration::from_secs(8), done_rx)
        .await
        .expect("successor handoff B must complete within timeout")
        .expect("mock server result");
    assert_eq!(committed, "hf-b");
    wait_until(Duration::from_secs(5), || async {
        state_rx.borrow().active_generation == 2
    })
    .await;

    shutdown.cancel();
    let _ = dh.await;
    let _ = server_task.await;
    let _ = std::fs::remove_dir_all(&worktree);
}
