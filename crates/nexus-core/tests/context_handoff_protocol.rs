//! Hub-side two-phase atomic context handoff protocol, generation isolation (`R4`),
//! `Busy` scheduling, idempotent ACK replay, `mcp_only` conflict hint, Room Leader RBAC,
//! and boot recovery reconciliation tests (`ADR-005`, `US-006`, `TASK-012`).

use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use nexus_core::domain::model::{ActorContext, HubConfig};
use nexus_core::infra::store::HubStore;
use nexus_core::{AppState, BoundHubServer, build_router};
use nexus_protocol::ws::{
    RunCompletedPayload, WorkerClientFrame, WorkerHeartbeatPayload, WorkerRegisterPayload,
    WorkerServerFrame,
};
use nexus_protocol::{
    AdapterKind, ContextMetricKind, ErrorCode, HandoffTriggerKind, HumanRole, LeaderType,
    PostMessageRequest, SecretToken, SetRoomLeaderRequest, TriggerHandoffRequest,
    TriggerHandoffResponse, WorkerMode, WorkerStatus, new_uuid_v7,
};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_util::sync::CancellationToken;

fn make_temp_nexus_dir(prefix: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("{prefix}-{}", new_uuid_v7()));
    std::fs::create_dir_all(&dir).expect("create temp nexus dir");
    dir
}

fn admin_actor() -> ActorContext {
    ActorContext::Human {
        human_id: "admin".to_owned(),
        display_name: "Admin".to_owned(),
        role: HumanRole::Admin,
    }
}

async fn start_test_hub(
    data_dir: std::path::PathBuf,
) -> (
    Arc<AppState>,
    String,
    String,
    Option<SecretToken>,
    Option<SecretToken>,
    CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    let store = HubStore::in_memory().expect("open in-memory store");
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
    let (state, _publisher) = AppState::with_defaults(config, store);
    let boot = state.auth.bootstrap().await.expect("bootstrap auth");
    let state = Arc::new(state);
    let router = build_router(Arc::clone(&state));
    let server = BoundHubServer::bind("127.0.0.1", 0, router, None)
        .await
        .expect("bind hub");
    let addr = server.local_addr();
    let shutdown = CancellationToken::new();
    let shutdown_task = shutdown.clone();
    let handle = tokio::spawn(async move {
        let _ = server.serve_until(shutdown_task).await;
    });
    let http_base = format!("http://{addr}");
    let ws_url = format!("ws://{addr}/ws/worker");
    (
        state,
        http_base,
        ws_url,
        boot.initial_admin_token,
        boot.initial_worker_token,
        shutdown,
        handle,
    )
}

async fn next_worker_frame<S>(ws: &mut S) -> WorkerServerFrame
where
    S: StreamExt<Item = Result<WsMessage, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match ws.next().await {
                Some(Ok(WsMessage::Text(txt))) => {
                    return serde_json::from_str::<WorkerServerFrame>(&txt)
                        .expect("decode WorkerServerFrame");
                }
                Some(Ok(WsMessage::Ping(_))) | Some(Ok(WsMessage::Pong(_))) => continue,
                other => panic!("expected text WorkerServerFrame, got {other:?}"),
            }
        }
    })
    .await
    .expect("timed out waiting for WorkerServerFrame")
}

async fn send_worker_frame<S>(ws: &mut S, frame: &WorkerClientFrame)
where
    S: SinkExt<WsMessage> + Unpin,
    S::Error: std::fmt::Debug,
{
    let json = serde_json::to_string(frame).expect("encode WorkerClientFrame");
    ws.send(WsMessage::Text(json.into()))
        .await
        .expect("send worker frame");
}

fn sample_register(worker_id: &str, mode: WorkerMode) -> WorkerRegisterPayload {
    WorkerRegisterPayload {
        worker_id: worker_id.to_owned(),
        display_name: format!("Worker {worker_id}"),
        mode,
        adapter_kind: AdapterKind::ClaudeCode,
        model_id: "claude-sonnet-4-6".to_owned(),
        supports_readonly_plan: true,
        host_name: "test-host".to_owned(),
        os_arch: "windows/x86_64".to_owned(),
        worktree_path: Some("C:/work/repo".to_owned()),
        instance_id: new_uuid_v7(),
        takeover_ticket: None,
        active_run_ids: Vec::new(),
    }
}

async fn connect_and_register(
    ws_url: &str,
    worker_token: &SecretToken,
    payload: WorkerRegisterPayload,
) -> (
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    nexus_protocol::ws::WorkerRegisteredPayload,
) {
    let mut req = ws_url.into_client_request().expect("build ws req");
    req.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", worker_token.expose())
            .parse()
            .expect("auth header"),
    );
    let (mut ws, _) = tokio_tungstenite::connect_async(req)
        .await
        .expect("connect ws");
    send_worker_frame(&mut ws, &WorkerClientFrame::Register(payload)).await;
    match next_worker_frame(&mut ws).await {
        WorkerServerFrame::Registered(reg) => (ws, reg),
        other => panic!("expected worker.registered, got {other:?}"),
    }
}

#[tokio::test]
async fn manual_handoff_idle_two_phase_atomic_commit_and_idempotent_ack() {
    let data_dir = make_temp_nexus_dir("dnx-handoff-idle");
    let (state, http_base, ws_url, admin_tok, worker_tok, shutdown, handle) =
        start_test_hub(data_dir.clone()).await;
    let admin_tok = admin_tok.expect("admin token");
    let worker_tok = worker_tok.expect("worker token");

    let (mut ws, reg) = connect_and_register(
        &ws_url,
        &worker_tok,
        sample_register("w-alpha", WorkerMode::Daemon),
    )
    .await;
    assert_eq!(reg.active_generation, 1);

    // Seed an active heartbeat metric so we can verify atomic reset to 0 on commit.
    send_worker_frame(
        &mut ws,
        &WorkerClientFrame::Heartbeat(WorkerHeartbeatPayload {
            conn_epoch: reg.conn_epoch,
            generation: 1,
            status: WorkerStatus::Idle,
            context_pct: Some(74.0),
            context_metric_kind: Some(ContextMetricKind::Exact),
            turn_count_in_gen: 9,
        }),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    // 1. Trigger manual handoff over REST (`202 Accepted`).
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{http_base}/api/v1/workers/w-alpha/handoff"))
        .header("Authorization", format!("Bearer {}", admin_tok.expose()))
        .json(&TriggerHandoffRequest {
            trigger_kind: HandoffTriggerKind::Manual,
            note: Some("switch to milestone 4".to_owned()),
            room_id: Some("general".to_owned()),
        })
        .send()
        .await
        .expect("send handoff trigger");
    assert_eq!(resp.status(), reqwest::StatusCode::ACCEPTED);
    let body: TriggerHandoffResponse = resp.json().await.expect("decode 202 response");
    assert_eq!(body.status, "pending");
    assert_eq!(body.from_generation, 1);

    // Duplicate trigger while in-flight MUST return 409 ERR_HANDOFF_CONFLICT.
    let dup_resp = client
        .post(format!("{http_base}/api/v1/workers/w-alpha/handoff"))
        .header("Authorization", format!("Bearer {}", admin_tok.expose()))
        .json(&TriggerHandoffRequest::default())
        .send()
        .await
        .expect("send duplicate handoff");
    assert_eq!(dup_resp.status(), reqwest::StatusCode::CONFLICT);

    // 2. Worker receives `handoff.trigger`.
    let handoff_id = match next_worker_frame(&mut ws).await {
        WorkerServerFrame::HandoffTrigger {
            handoff_id,
            trigger_kind,
            from_generation,
            note,
            ..
        } => {
            assert_eq!(handoff_id, body.handoff_id);
            assert_eq!(trigger_kind, "manual");
            assert_eq!(from_generation, 1);
            assert_eq!(note.as_deref(), Some("switch to milestone 4"));
            handoff_id
        }
        other => panic!("expected handoff.trigger, got {other:?}"),
    };

    // 3. Worker sends `handoff.phase1_saved` with summary markdown -> hub writes file atomically
    //    and records SQLite `status='pending'`, replying `handoff.phase1_acked`.
    let rel_path = format!("handoffs/w-alpha/{handoff_id}.md");
    let summary_md = "## Goal\nFinish MS-3\n\n## Confirmed Decisions\nUse ADR-005\n\n## Changed Files & State\nhandoff.rs\n\n## Open Tasks\nRun E2E\n\n## Next Action\nBootstrap gen #2";
    let phase1_frame = WorkerClientFrame::HandoffPhase1Saved {
        handoff_id: handoff_id.clone(),
        conn_epoch: reg.conn_epoch,
        from_generation: 1,
        summary_rel_path: rel_path.clone(),
        cowork_linked: true,
        trigger_kind: Some(HandoffTriggerKind::Manual),
        summary_md: Some(summary_md.to_owned()),
    };
    send_worker_frame(&mut ws, &phase1_frame).await;
    match next_worker_frame(&mut ws).await {
        WorkerServerFrame::HandoffPhase1Acked {
            handoff_id: ack_id,
            from_generation,
            summary_rel_path,
        } => {
            assert_eq!(ack_id, handoff_id);
            assert_eq!(from_generation, 1);
            assert_eq!(summary_rel_path, rel_path);
        }
        other => panic!("expected handoff.phase1_acked, got {other:?}"),
    }

    // Verify file exists on disk under `.nexus/handoffs/w-alpha/<handoff_id>.md`.
    let summary_disk = data_dir
        .join("handoffs")
        .join("w-alpha")
        .join(format!("{handoff_id}.md"));
    let saved_text = std::fs::read_to_string(&summary_disk).expect("read saved summary");
    assert_eq!(saved_text, summary_md);

    // Duplicate `handoff.phase1_saved` is idempotent.
    send_worker_frame(&mut ws, &phase1_frame).await;
    assert!(matches!(
        next_worker_frame(&mut ws).await,
        WorkerServerFrame::HandoffPhase1Acked { .. }
    ));

    // 4. Worker sends `handoff.commit` -> hub atomically bumps generation #1 -> #2, resets
    //    context_pct=0, turn_count_in_gen=0, handoff_requested=0, and posts 1 announcement.
    let commit_frame = WorkerClientFrame::HandoffCommit {
        handoff_id: handoff_id.clone(),
        conn_epoch: reg.conn_epoch,
        from_generation: 1,
        new_session_handle: Some("sess-gen-2".to_owned()),
    };
    send_worker_frame(&mut ws, &commit_frame).await;
    match next_worker_frame(&mut ws).await {
        WorkerServerFrame::HandoffCommitted {
            handoff_id: committed_id,
            active_generation,
        } => {
            assert_eq!(committed_id, handoff_id);
            assert_eq!(active_generation, 2);
        }
        other => panic!("expected handoff.committed, got {other:?}"),
    }

    // 5. Idempotent ACK replay: re-sending `handoff.commit` for the same `handoff_id` MUST return
    //    `handoff.committed(active_generation=2)` with ZERO extra generation bump or announcement.
    send_worker_frame(&mut ws, &commit_frame).await;
    match next_worker_frame(&mut ws).await {
        WorkerServerFrame::HandoffCommitted {
            handoff_id: committed_id,
            active_generation,
        } => {
            assert_eq!(committed_id, handoff_id);
            assert_eq!(active_generation, 2);
        }
        other => panic!("expected idempotent handoff.committed, got {other:?}"),
    }

    let (active_gen, handle_db, ctx_pct, turns, handoff_req, cowork_linked, ann_count): (
        i64,
        Option<String>,
        i64,
        i64,
        i64,
        i64,
        i64,
    ) = state
        .store
        .read(move |conn| {
            let (g, h, c, t, r): (i64, Option<String>, i64, i64, i64) = conn
                .query_row(
                    "SELECT active_generation, active_session_handle, context_pct, turn_count_in_gen, handoff_requested
                     FROM workers WHERE worker_id = 'w-alpha'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
                )
                .expect("query worker");
            let cl: i64 = conn
                .query_row(
                    "SELECT cowork_linked FROM handoffs WHERE handoff_id = ?1",
                    [handoff_id.as_str()],
                    |row| row.get(0),
                )
                .expect("query handoff");
            let anns: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM messages
                     WHERE room_id = 'general'
                       AND kind = 'system_event'
                       AND body_md LIKE '%핸드오프 완료%'
                       AND body_md LIKE '%세대 #1 → #2%'",
                    [],
                    |row| row.get(0),
                )
                .expect("count announcements");
            Ok((g, h, c, t, r, cl, anns))
        })
        .await
        .expect("read post-commit state");

    assert_eq!(active_gen, 2);
    assert_eq!(handle_db.as_deref(), Some("sess-gen-2"));
    assert_eq!(ctx_pct, 0);
    assert_eq!(turns, 0);
    assert_eq!(handoff_req, 0);
    assert_eq!(cowork_linked, 1);
    assert_eq!(
        ann_count, 1,
        "idempotent commit replay must never duplicate room completion announcement"
    );

    shutdown.cancel();
    let _ = handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn stale_generation_late_completion_and_heartbeat_isolation_r4() {
    let data_dir = make_temp_nexus_dir("dnx-handoff-r4");
    let (state, _http_base, ws_url, _admin_tok, worker_tok, shutdown, handle) =
        start_test_hub(data_dir.clone()).await;
    let worker_tok = worker_tok.expect("worker token");

    let (mut ws, reg) = connect_and_register(
        &ws_url,
        &worker_tok,
        sample_register("w-r4", WorkerMode::Daemon),
    )
    .await;

    // Mention `@w-r4` so a generation #1 run is dispatched and stays `running`.
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@w-r4 work on old gen".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post mention");

    let old_run_id = match next_worker_frame(&mut ws).await {
        WorkerServerFrame::DispatchRequest(req) => {
            assert_eq!(req.generation, 1);
            req.run_id
        }
        other => panic!("expected dispatch.request, got {other:?}"),
    };

    // Perform a direct two-phase handoff from generation #1 -> #2 while `old_run_id` is still open.
    let hid = new_uuid_v7();
    send_worker_frame(
        &mut ws,
        &WorkerClientFrame::HandoffPhase1Saved {
            handoff_id: hid.clone(),
            conn_epoch: reg.conn_epoch,
            from_generation: 1,
            summary_rel_path: format!("handoffs/w-r4/{hid}.md"),
            cowork_linked: false,
            trigger_kind: Some(HandoffTriggerKind::Threshold),
            summary_md: Some("## Goal\nG\n## Confirmed Decisions\nD\n## Changed Files & State\nC\n## Open Tasks\nO\n## Next Action\nN".to_owned()),
        },
    )
    .await;
    assert!(matches!(
        next_worker_frame(&mut ws).await,
        WorkerServerFrame::HandoffPhase1Acked { .. }
    ));

    send_worker_frame(
        &mut ws,
        &WorkerClientFrame::HandoffCommit {
            handoff_id: hid.clone(),
            conn_epoch: reg.conn_epoch,
            from_generation: 1,
            new_session_handle: Some("sess-gen-2-clean".to_owned()),
        },
    )
    .await;
    assert!(matches!(
        next_worker_frame(&mut ws).await,
        WorkerServerFrame::HandoffCommitted {
            active_generation: 2,
            ..
        }
    ));

    // Late stale-generation heartbeat (gen #1, 95%, 18 turns) MUST NOT overwrite gen #2 metrics.
    send_worker_frame(
        &mut ws,
        &WorkerClientFrame::Heartbeat(WorkerHeartbeatPayload {
            conn_epoch: reg.conn_epoch,
            generation: 1,
            status: WorkerStatus::Busy,
            context_pct: Some(95.0),
            context_metric_kind: Some(ContextMetricKind::Exact),
            turn_count_in_gen: 18,
        }),
    )
    .await;

    // Late stale-generation `run.completed` (gen #1) MUST persist the run history as `succeeded`
    // while preserving gen #2 handle, context_pct=0, and turn_count_in_gen=0 (`R4`).
    send_worker_frame(
        &mut ws,
        &WorkerClientFrame::RunCompleted(RunCompletedPayload {
            run_id: old_run_id.clone(),
            conn_epoch: reg.conn_epoch,
            generation: 1,
            final_text: "late result from generation 1".to_owned(),
            reasoning_text: None,
            session_handle: Some("sess-gen-1-stale".to_owned()),
            usage: None,
            context_pct: Some(99.0),
            context_metric_kind: Some(ContextMetricKind::Exact),
        }),
    )
    .await;
    match next_worker_frame(&mut ws).await {
        WorkerServerFrame::RunAcked(ack) => {
            assert_eq!(ack.run_id, old_run_id);
        }
        other => panic!("expected run.acked, got {other:?}"),
    }

    let (active_gen, active_handle, ctx_pct, turns, run_status): (
        i64,
        Option<String>,
        i64,
        i64,
        String,
    ) = state
        .store
        .read(move |conn| {
            let (g, h, c, t): (i64, Option<String>, i64, i64) = conn
                .query_row(
                    "SELECT active_generation, active_session_handle, context_pct, turn_count_in_gen
                     FROM workers WHERE worker_id = 'w-r4'",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .expect("query worker");
            let rs: String = conn
                .query_row(
                    "SELECT status FROM worker_runs WHERE run_id = ?1",
                    [old_run_id.as_str()],
                    |r| r.get(0),
                )
                .expect("query run");
            Ok((g, h, c, t, rs))
        })
        .await
        .expect("verify R4 state");

    assert_eq!(run_status, "succeeded");
    assert_eq!(active_gen, 2);
    assert_eq!(active_handle.as_deref(), Some("sess-gen-2-clean"));
    assert_eq!(ctx_pct, 0);
    assert_eq!(turns, 0);

    shutdown.cancel();
    let _ = handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn busy_handoff_defers_until_turn_completes_and_binds_queued_run_to_new_generation() {
    let data_dir = make_temp_nexus_dir("dnx-handoff-busy");
    let (state, http_base, ws_url, admin_tok, worker_tok, shutdown, handle) =
        start_test_hub(data_dir.clone()).await;
    let admin_tok = admin_tok.expect("admin token");
    let worker_tok = worker_tok.expect("worker token");

    let (mut ws, reg) = connect_and_register(
        &ws_url,
        &worker_tok,
        sample_register("w-busy", WorkerMode::Daemon),
    )
    .await;

    // 1. Dispatch run-1 so `@w-busy` enters `Busy`.
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@w-busy first task".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post first mention");
    let run1_id = match next_worker_frame(&mut ws).await {
        WorkerServerFrame::DispatchRequest(req) => req.run_id,
        other => panic!("expected dispatch for run1, got {other:?}"),
    };

    // 2. Enqueue a second mention while `@w-busy` is busy (`queued`).
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@w-busy queued second task".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post second mention");

    // 3. Request manual handoff while `Busy` -> `202 { status: "scheduled" }`.
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{http_base}/api/v1/workers/w-busy/handoff"))
        .header("Authorization", format!("Bearer {}", admin_tok.expose()))
        .json(&TriggerHandoffRequest {
            trigger_kind: HandoffTriggerKind::Boundary,
            note: Some("reset before second task".to_owned()),
            room_id: Some("general".to_owned()),
        })
        .send()
        .await
        .expect("trigger busy handoff");
    assert_eq!(resp.status(), reqwest::StatusCode::ACCEPTED);
    let scheduled: TriggerHandoffResponse = resp.json().await.expect("decode scheduled");
    assert_eq!(scheduled.status, "scheduled");

    // 4. Complete run-1 -> hub MUST deliver `handoff.trigger` BEFORE the queued second task!
    send_worker_frame(
        &mut ws,
        &WorkerClientFrame::RunCompleted(RunCompletedPayload {
            run_id: run1_id.clone(),
            conn_epoch: reg.conn_epoch,
            generation: 1,
            final_text: "first task done".to_owned(),
            reasoning_text: None,
            session_handle: Some("sess-gen-1".to_owned()),
            usage: None,
            context_pct: Some(50.0),
            context_metric_kind: Some(ContextMetricKind::Exact),
        }),
    )
    .await;

    let mut saw_ack = false;
    let mut saw_trigger_id = None;
    for _ in 0..2 {
        match next_worker_frame(&mut ws).await {
            WorkerServerFrame::RunAcked(ack) => {
                assert_eq!(ack.run_id, run1_id);
                saw_ack = true;
            }
            WorkerServerFrame::HandoffTrigger {
                handoff_id,
                trigger_kind,
                from_generation,
                ..
            } => {
                assert_eq!(handoff_id, scheduled.handoff_id);
                assert_eq!(trigger_kind, "boundary");
                assert_eq!(from_generation, 1);
                saw_trigger_id = Some(handoff_id);
            }
            other => {
                panic!("expected run.acked and handoff.trigger before queued run, got {other:?}")
            }
        }
    }
    assert!(saw_ack);
    let handoff_id = saw_trigger_id.expect("deferred handoff.trigger");

    // 5. Complete Phase 1 & Phase 2 commit -> queued second task drains AUTOMATICALLY on gen #2!
    send_worker_frame(
        &mut ws,
        &WorkerClientFrame::HandoffPhase1Saved {
            handoff_id: handoff_id.clone(),
            conn_epoch: reg.conn_epoch,
            from_generation: 1,
            summary_rel_path: format!("handoffs/w-busy/{handoff_id}.md"),
            cowork_linked: false,
            trigger_kind: Some(HandoffTriggerKind::Boundary),
            summary_md: Some("## Goal\nG\n## Confirmed Decisions\nD\n## Changed Files & State\nC\n## Open Tasks\nO\n## Next Action\nN".to_owned()),
        },
    )
    .await;
    assert!(matches!(
        next_worker_frame(&mut ws).await,
        WorkerServerFrame::HandoffPhase1Acked { .. }
    ));

    send_worker_frame(
        &mut ws,
        &WorkerClientFrame::HandoffCommit {
            handoff_id,
            conn_epoch: reg.conn_epoch,
            from_generation: 1,
            new_session_handle: Some("sess-gen-2".to_owned()),
        },
    )
    .await;

    let mut saw_committed = false;
    let mut queued_dispatch = None;
    for _ in 0..2 {
        match next_worker_frame(&mut ws).await {
            WorkerServerFrame::HandoffCommitted {
                active_generation, ..
            } => {
                assert_eq!(active_generation, 2);
                saw_committed = true;
            }
            WorkerServerFrame::DispatchRequest(req) => {
                queued_dispatch = Some(req);
            }
            other => panic!("expected handoff.committed and queued dispatch, got {other:?}"),
        }
    }
    assert!(saw_committed);
    let run2 = queued_dispatch.expect("queued run drained after handoff commit");
    assert_eq!(
        run2.generation, 2,
        "post-handoff queued run must bind to generation #2"
    );
    assert_eq!(run2.session_handle.as_deref(), Some("sess-gen-2"));
    assert!(run2.prompt_md.contains("queued second task"));

    shutdown.cancel();
    let _ = handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn mcp_only_conflict_hint_room_leader_rbac_and_path_traversal_guard() {
    let data_dir = make_temp_nexus_dir("dnx-handoff-rbac");
    let (state, http_base, ws_url, admin_tok, worker_tok, shutdown, handle) =
        start_test_hub(data_dir.clone()).await;
    let admin_tok = admin_tok.expect("admin token");
    let worker_tok = worker_tok.expect("worker token");

    let (_ws_mcp, _reg_mcp) = connect_and_register(
        &ws_url,
        &worker_tok,
        sample_register("w-mcp", WorkerMode::McpOnly),
    )
    .await;
    let (mut ws_target, reg_target) = connect_and_register(
        &ws_url,
        &worker_tok,
        sample_register("w-target", WorkerMode::Daemon),
    )
    .await;
    let (_ws_caller, reg_caller) = connect_and_register(
        &ws_url,
        &worker_tok,
        sample_register("w-caller", WorkerMode::Daemon),
    )
    .await;

    let client = reqwest::Client::new();

    // 1. `mcp_only` worker -> 409 ERR_HANDOFF_CONFLICT + manual summary prompt hint (`ADR-005` §4).
    let mcp_resp = client
        .post(format!("{http_base}/api/v1/workers/w-mcp/handoff"))
        .header("Authorization", format!("Bearer {}", admin_tok.expose()))
        .json(&TriggerHandoffRequest::default())
        .send()
        .await
        .expect("mcp_only handoff");
    assert_eq!(mcp_resp.status(), reqwest::StatusCode::CONFLICT);
    let mcp_json: serde_json::Value = mcp_resp.json().await.expect("decode 409 json");
    assert_eq!(mcp_json["error"]["code"], "ERR_HANDOFF_CONFLICT");
    assert_eq!(mcp_json["error"]["details"]["worker_mode"], "mcp_only");
    let hint = mcp_json["error"]["details"]["manual_summary_prompt"]
        .as_str()
        .expect("manual_summary_prompt hint");
    assert!(hint.contains("## Goal"));
    assert!(hint.contains("## Next Action"));

    // 2. Non-leader worker calling `/handoff` -> 403 ERR_NOT_LEADER.
    let non_leader_resp = client
        .post(format!("{http_base}/api/v1/workers/w-target/handoff"))
        .header(
            "Authorization",
            format!("Bearer {}", reg_caller.conn_token.expose()),
        )
        .json(&TriggerHandoffRequest::default())
        .send()
        .await
        .expect("non-leader worker handoff");
    assert_eq!(non_leader_resp.status(), reqwest::StatusCode::FORBIDDEN);
    let nl_json: serde_json::Value = non_leader_resp.json().await.expect("decode 403 json");
    assert_eq!(nl_json["error"]["code"], "ERR_NOT_LEADER");

    // 3. Promote `@w-caller` to Room Leader of `#general` -> now `/handoff` returns 202 Accepted!
    state
        .room
        .set_room_leader(
            &admin_actor(),
            "general",
            SetRoomLeaderRequest {
                leader_type: LeaderType::Worker,
                leader_id: Some("w-caller".to_owned()),
                reason: Some("assign worker leader".to_owned()),
            },
        )
        .await
        .expect("promote worker leader");

    let leader_resp = client
        .post(format!("{http_base}/api/v1/workers/w-target/handoff"))
        .header(
            "Authorization",
            format!("Bearer {}", reg_caller.conn_token.expose()),
        )
        .json(&TriggerHandoffRequest::default())
        .send()
        .await
        .expect("leader worker handoff");
    assert_eq!(leader_resp.status(), reqwest::StatusCode::ACCEPTED);
    let _ = next_worker_frame(&mut ws_target).await; // consume handoff.trigger

    // 4. Path traversal in `handoff.phase1_saved` MUST be rejected with ERR_PATH_TRAVERSAL.
    send_worker_frame(
        &mut ws_target,
        &WorkerClientFrame::HandoffPhase1Saved {
            handoff_id: new_uuid_v7(),
            conn_epoch: reg_target.conn_epoch,
            from_generation: 1,
            summary_rel_path: "handoffs/w-target/../../escape.md".to_owned(),
            cowork_linked: false,
            trigger_kind: Some(HandoffTriggerKind::Manual),
            summary_md: Some("bad".to_owned()),
        },
    )
    .await;
    match next_worker_frame(&mut ws_target).await {
        WorkerServerFrame::Error(err) => {
            assert_eq!(err.code, ErrorCode::ErrPathTraversal);
        }
        other => panic!("expected ERR_PATH_TRAVERSAL error frame, got {other:?}"),
    }

    shutdown.cancel();
    let _ = handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn boot_recovery_idempotently_announces_completed_handoff_and_preserves_pending() {
    let store = HubStore::in_memory().expect("open store");
    let now = chrono::Utc::now();
    let now_str = now.to_rfc3339();
    let completed_id = new_uuid_v7();
    let pending_id = new_uuid_v7();
    let cid_tx = completed_id.clone();
    let pid_tx = pending_id.clone();

    store
        .write(move |tx| {
            tx.execute(
                "INSERT INTO workers (
                    worker_id, display_name, mode, adapter_kind, model_id,
                    supports_readonly_plan, host_name, os_arch, worktree_path, status,
                    instance_id, connection_id, conn_epoch, worker_token_hash,
                    active_generation, active_session_handle, context_pct,
                    context_metric_kind, turn_count_in_gen, handoff_requested,
                    last_heartbeat_at, updated_at
                 ) VALUES (
                    'w-rec', 'Worker Rec', 'daemon', 'claude_code', 'claude-sonnet-4-6',
                    1, 'host', 'windows/x86_64', '/repo', 'idle',
                    'inst-1', 'conn-1', 1, NULL,
                    2, 'sess-2', 0, 'exact', 0, 1, ?1, ?1
                 )",
                [now_str.as_str()],
            )
            .expect("insert worker");
            tx.execute(
                "INSERT INTO handoffs (
                    handoff_id, worker_id, from_generation, to_generation,
                    trigger_kind, status, summary_rel_path, cowork_linked,
                    announced_at, error_message, created_at, updated_at
                 ) VALUES (
                    ?1, 'w-rec', 1, 2, 'manual', 'completed', 'handoffs/w-rec/c.md', 0,
                    NULL, NULL, ?2, ?2
                 )",
                [cid_tx.as_str(), now_str.as_str()],
            )
            .expect("insert unannounced completed handoff");
            tx.execute(
                "INSERT INTO handoffs (
                    handoff_id, worker_id, from_generation, to_generation,
                    trigger_kind, status, summary_rel_path, cowork_linked,
                    announced_at, error_message, created_at, updated_at
                 ) VALUES (
                    ?1, 'w-rec', 2, 3, 'manual', 'pending', 'handoffs/w-rec/p.md', 0,
                    NULL, NULL, ?2, ?2
                 )",
                [pid_tx.as_str(), now_str.as_str()],
            )
            .expect("insert pending handoff");
            Ok(())
        })
        .await
        .expect("seed handoffs");

    let r1 = store.recover_on_boot(now).await.expect("recover #1");
    assert_eq!(r1.announced_handoffs, 1);

    let r2 = store.recover_on_boot(now).await.expect("recover #2");
    assert_eq!(
        r2.announced_handoffs, 0,
        "second boot recovery must be idempotent"
    );

    let (ann_msgs, announced_at, pending_status, handoff_req): (i64, Option<String>, String, i64) =
        store
            .read(move |conn| {
                let msgs: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM messages
                         WHERE room_id = 'general' AND body_md LIKE '%세대 #1 → #2%'",
                        [],
                        |r| r.get(0),
                    )
                    .expect("count msgs");
                let ann: Option<String> = conn
                    .query_row(
                        "SELECT announced_at FROM handoffs WHERE handoff_id = ?1",
                        [completed_id.as_str()],
                        |r| r.get(0),
                    )
                    .expect("query announced_at");
                let pst: String = conn
                    .query_row(
                        "SELECT status FROM handoffs WHERE handoff_id = ?1",
                        [pending_id.as_str()],
                        |r| r.get(0),
                    )
                    .expect("query pending status");
                let hreq: i64 = conn
                    .query_row(
                        "SELECT handoff_requested FROM workers WHERE worker_id = 'w-rec'",
                        [],
                        |r| r.get(0),
                    )
                    .expect("query handoff_requested");
                Ok((msgs, ann, pst, hreq))
            })
            .await
            .expect("verify recovery");

    assert_eq!(ann_msgs, 1);
    assert!(announced_at.is_some());
    assert_eq!(pending_status, "pending");
    assert_eq!(handoff_req, 1);
}
