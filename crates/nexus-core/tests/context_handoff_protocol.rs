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
    AdapterKind, ContextMetricKind, CreateThreadResponse, ErrorCode, ErrorEnvelope, ExecutionMode,
    HandoffTriggerKind, HumanRole, LeaderType, PostMessageRequest, SecretToken,
    SetRoomLeaderRequest, TriggerHandoffRequest, TriggerHandoffResponse, WorkerMode, WorkerStatus,
    new_uuid_v7,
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
async fn mission_planning_and_context_handoff_reservations_are_mutually_exclusive() {
    let data_dir = make_temp_nexus_dir("dnx-handoff-planning");
    let (state, http_base, ws_url, admin_tok, worker_tok, shutdown, handle) =
        start_test_hub(data_dir.clone()).await;
    let admin_tok = admin_tok.expect("admin token");
    let worker_tok = worker_tok.expect("worker token");
    let (mut planner, planner_reg) = connect_and_register(
        &ws_url,
        &worker_tok,
        sample_register("planner", WorkerMode::Daemon),
    )
    .await;
    let (leader, leader_reg) = connect_and_register(
        &ws_url,
        &worker_tok,
        sample_register("leader", WorkerMode::Daemon),
    )
    .await;
    state
        .room
        .set_room_leader(
            &admin_actor(),
            "general",
            SetRoomLeaderRequest {
                leader_type: LeaderType::Worker,
                leader_id: Some("leader".to_owned()),
                reason: None,
            },
        )
        .await
        .unwrap();

    let client = reqwest::Client::new();
    let trigger_handoff = |token: &SecretToken| {
        client
            .post(format!("{http_base}/api/v1/workers/planner/handoff"))
            .bearer_auth(token.expose())
            .json(&TriggerHandoffRequest::default())
            .send()
    };
    let create_mission = || {
        client
            .post(format!("{http_base}/api/v1/rooms/general/threads"))
            .bearer_auth(admin_tok.expose())
            .json(&serde_json::json!({
                "kind": "mission", "prompt_md": "Plan the work",
                "moderator_id": "planner", "participant_worker_ids": ["planner"]
            }))
            .send()
    };

    let handoff = trigger_handoff(&admin_tok).await.unwrap();
    assert_eq!(handoff.status(), reqwest::StatusCode::ACCEPTED);
    let handoff: TriggerHandoffResponse = handoff.json().await.unwrap();
    assert!(matches!(next_worker_frame(&mut planner).await,
        WorkerServerFrame::HandoffTrigger { handoff_id, .. } if handoff_id == handoff.handoff_id));
    let conflict = create_mission().await.unwrap();
    assert_eq!(conflict.status(), reqwest::StatusCode::CONFLICT);
    let error: ErrorEnvelope = conflict.json().await.unwrap();
    assert_eq!(error.error.code, ErrorCode::ErrHandoffConflict);
    send_worker_frame(
        &mut planner,
        &WorkerClientFrame::HandoffFailed {
            handoff_id: handoff.handoff_id.clone(),
            conn_epoch: planner_reg.conn_epoch,
            from_generation: planner_reg.active_generation,
            error_message: "Test releases the handoff reservation".to_owned(),
        },
    )
    .await;
    assert!(matches!(next_worker_frame(&mut planner).await,
        WorkerServerFrame::HandoffFailedAcked { handoff_id } if handoff_id == handoff.handoff_id));

    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@planner Do the current task first".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .unwrap();
    let WorkerServerFrame::DispatchRequest(current) = next_worker_frame(&mut planner).await else {
        panic!("expected current task dispatch");
    };
    let mission = create_mission().await.unwrap();
    assert_eq!(mission.status(), reqwest::StatusCode::CREATED);
    let mission: CreateThreadResponse = mission.json().await.unwrap();
    let mission_id = mission.thread.summary.thread_id;

    for token in [&admin_tok, &leader_reg.conn_token] {
        let response = trigger_handoff(token).await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::CONFLICT);
        let error: ErrorEnvelope = response.json().await.unwrap();
        assert_eq!(error.error.code, ErrorCode::ErrPlanLocked);
    }

    let completed = |run_id: String, final_text: &str, request_handoff| {
        WorkerClientFrame::RunCompleted(RunCompletedPayload {
            run_id,
            conn_epoch: planner_reg.conn_epoch,
            generation: planner_reg.active_generation,
            final_text: final_text.to_owned(),
            reasoning_text: None,
            session_handle: None,
            usage: None,
            context_pct: None,
            context_metric_kind: None,
            request_handoff,
        })
    };
    send_worker_frame(
        &mut planner,
        &completed(current.run_id.clone(), "Current task done", true),
    )
    .await;
    let mut plan = None;
    let mut saw_ack = false;
    for _ in 0..2 {
        match next_worker_frame(&mut planner).await {
            WorkerServerFrame::DispatchRequest(req) => plan = Some(req),
            WorkerServerFrame::RunAcked(ack) if ack.run_id == current.run_id => saw_ack = true,
            other => panic!("expected planning dispatch or current task ACK, got {other:?}"),
        }
    }
    assert!(saw_ack);
    let plan = plan.expect("queued mission planning should dispatch before any handoff");
    assert_eq!(plan.thread_id.as_deref(), Some(mission_id.as_str()));
    assert_eq!(plan.execution_mode, ExecutionMode::ReadOnlyPlan);

    for token in [&admin_tok, &leader_reg.conn_token] {
        let response = trigger_handoff(token).await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::CONFLICT);
        let error: ErrorEnvelope = response.json().await.unwrap();
        assert_eq!(error.error.code, ErrorCode::ErrPlanLocked);
    }

    send_worker_frame(
        &mut planner,
        &completed(
            plan.run_id.clone(),
            "```nexus-plan\n{\"tasks\":[{\"title\":\"Do work\"}]}\n```",
            false,
        ),
    )
    .await;
    assert!(matches!(next_worker_frame(&mut planner).await,
        WorkerServerFrame::RunAcked(ack) if ack.run_id == plan.run_id));
    let recovered = trigger_handoff(&leader_reg.conn_token).await.unwrap();
    assert_eq!(recovered.status(), reqwest::StatusCode::ACCEPTED);
    assert!(matches!(
        next_worker_frame(&mut planner).await,
        WorkerServerFrame::HandoffTrigger { .. }
    ));

    drop(planner);
    drop(leader);
    shutdown.cancel();
    let _ = handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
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
        room_id: None,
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

    // Perform a two-phase handoff from generation #1 -> #2 while `old_run_id` is still open.
    let trigger_res = state
        .handoff
        .trigger_handoff(
            &admin_actor(),
            "w-r4",
            TriggerHandoffRequest {
                trigger_kind: HandoffTriggerKind::Threshold,
                note: None,
                room_id: Some("general".to_owned()),
            },
        )
        .await
        .expect("reserve handoff");
    let hid = trigger_res.handoff_id;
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
            room_id: None,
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
            request_handoff: false,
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
            request_handoff: false,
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
            room_id: None,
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
            room_id: None,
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

#[tokio::test]
async fn phase1_stale_connection_race_cannot_overwrite_or_delete_committed_summary_r3() {
    let data_dir = make_temp_nexus_dir("dnx-handoff-r3-race");
    let (state, _http_base, ws_url, _admin_tok, worker_tok, shutdown, handle) =
        start_test_hub(data_dir.clone()).await;
    let worker_tok = worker_tok.expect("worker token");

    // 1. Connection #1 registers, then Connection #2 supersedes it with the same `instance_id`
    //    (graceful reconnect advancing `conn_epoch`).
    let reg_payload = sample_register("w-r3", WorkerMode::Daemon);
    let (mut ws1, reg1) = connect_and_register(&ws_url, &worker_tok, reg_payload.clone()).await;
    let (mut ws2, reg2) = connect_and_register(&ws_url, &worker_tok, reg_payload).await;
    assert!(reg2.conn_epoch > reg1.conn_epoch);

    let trigger_res = state
        .handoff
        .trigger_handoff(
            &admin_actor(),
            "w-r3",
            TriggerHandoffRequest {
                trigger_kind: HandoffTriggerKind::Manual,
                note: None,
                room_id: Some("general".to_owned()),
            },
        )
        .await
        .expect("reserve handoff for r3 race");
    let hid = trigger_res.handoff_id;
    let rel_path = format!("handoffs/w-r3/{hid}.md");
    let authoritative_md = "## Goal\nLive conn #2 authoritative summary\n\n## Confirmed Decisions\nKEEP_ME_R3\n\n## Changed Files & State\na.rs\n\n## Open Tasks\nnone\n\n## Next Action\ncommit";
    let stale_md = "## Goal\nSTALE CONN #1 OVERWRITE ATTEMPT";

    let stale_session = nexus_core::service::worker::WorkerSessionIdentity {
        worker_id: "w-r3".to_owned(),
        connection_id: reg1.connection_id.clone(),
        conn_epoch: reg1.conn_epoch,
        mode: WorkerMode::Daemon,
    };
    let live_session = nexus_core::service::worker::WorkerSessionIdentity {
        worker_id: "w-r3".to_owned(),
        connection_id: reg2.connection_id.clone(),
        conn_epoch: reg2.conn_epoch,
        mode: WorkerMode::Daemon,
    };

    // 2. Race stale connection #1 and live connection #2 calling `handle_phase1_saved` concurrently
    //    for the exact same `handoff_id`.
    let (res_live, res_stale) = tokio::join!(
        state.handoff.handle_phase1_saved(
            &live_session,
            hid.clone(),
            reg2.conn_epoch,
            1,
            rel_path.clone(),
            false,
            Some(HandoffTriggerKind::Manual),
            Some(authoritative_md.to_owned()),
            Some("general".to_owned()),
        ),
        state.handoff.handle_phase1_saved(
            &stale_session,
            hid.clone(),
            reg1.conn_epoch,
            1,
            rel_path.clone(),
            false,
            Some(HandoffTriggerKind::Manual),
            Some(stale_md.to_owned()),
            Some("general".to_owned()),
        ),
    );
    assert!(
        res_live.is_ok(),
        "live phase1_saved must succeed: {res_live:?}"
    );
    let stale_err = res_stale.expect_err("stale phase1_saved must fail");
    assert_eq!(stale_err.code, ErrorCode::ErrStaleConnection);

    // 3. The persisted summary file MUST survive intact with live connection #2's exact content.
    let summary_disk = data_dir
        .join("handoffs")
        .join("w-r3")
        .join(format!("{hid}.md"));
    let on_disk = std::fs::read_to_string(&summary_disk)
        .expect("committed summary file must not be unlinked by stale rollback");
    assert_eq!(on_disk, authoritative_md);

    let _ = ws1.close(None).await;
    let _ = ws2.close(None).await;
    shutdown.cancel();
    let _ = handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn hub_rejects_sessionless_commit_and_handoff_failed_ack_preserves_other_reservations_r4_r5()
{
    let data_dir = make_temp_nexus_dir("dnx-handoff-r4-r5");
    let (state, http_base, ws_url, admin_tok, worker_tok, shutdown, handle) =
        start_test_hub(data_dir.clone()).await;
    let admin_tok = admin_tok.expect("admin token");
    let worker_tok = worker_tok.expect("worker token");

    let (mut ws, reg) = connect_and_register(
        &ws_url,
        &worker_tok,
        sample_register("w-r5", WorkerMode::Daemon),
    )
    .await;

    // 1. Trigger manual handoff #1 and complete Phase 1.
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{http_base}/api/v1/workers/w-r5/handoff"))
        .header("Authorization", format!("Bearer {}", admin_tok.expose()))
        .json(&TriggerHandoffRequest::default())
        .send()
        .await
        .expect("trigger #1");
    assert_eq!(resp.status(), reqwest::StatusCode::ACCEPTED);
    let h1_id = match next_worker_frame(&mut ws).await {
        WorkerServerFrame::HandoffTrigger { handoff_id, .. } => handoff_id,
        other => panic!("expected handoff.trigger, got {other:?}"),
    };

    send_worker_frame(
        &mut ws,
        &WorkerClientFrame::HandoffPhase1Saved {
            handoff_id: h1_id.clone(),
            conn_epoch: reg.conn_epoch,
            from_generation: 1,
            summary_rel_path: format!("handoffs/w-r5/{h1_id}.md"),
            cowork_linked: false,
            trigger_kind: Some(HandoffTriggerKind::Manual),
            summary_md: Some("## Goal\nG\n## Confirmed Decisions\nD\n## Changed Files & State\nC\n## Open Tasks\nO\n## Next Action\nN".to_owned()),
            room_id: Some("general".to_owned()),
        },
    )
    .await;
    assert!(matches!(
        next_worker_frame(&mut ws).await,
        WorkerServerFrame::HandoffPhase1Acked { .. }
    ));

    // Queue a mention while handoff #1 is pending so we can verify drain after `handoff.failed`.
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@w-r5 queued during failed handoff".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("queue mention");

    // 2. R4: `handoff.commit` with `new_session_handle: None` MUST be rejected with ERR_VALIDATION!
    send_worker_frame(
        &mut ws,
        &WorkerClientFrame::HandoffCommit {
            handoff_id: h1_id.clone(),
            conn_epoch: reg.conn_epoch,
            from_generation: 1,
            new_session_handle: None,
        },
    )
    .await;
    match next_worker_frame(&mut ws).await {
        WorkerServerFrame::Error(err) => {
            assert_eq!(err.code, ErrorCode::ErrValidation);
        }
        other => panic!("expected ERR_VALIDATION for sessionless commit, got {other:?}"),
    }

    // 3. R5: Worker reports `handoff.failed` -> hub sends `handoff.failed_acked`, transitions
    //    handoff #1 to `failed`, clears `handoff_requested = 0`, and drains queued run!
    send_worker_frame(
        &mut ws,
        &WorkerClientFrame::HandoffFailed {
            handoff_id: h1_id.clone(),
            conn_epoch: reg.conn_epoch,
            from_generation: 1,
            error_message: "phase 2 bootstrap returned no session_handle".to_owned(),
        },
    )
    .await;
    let mut saw_failed_ack = false;
    let mut saw_drained = false;
    for _ in 0..2 {
        match next_worker_frame(&mut ws).await {
            WorkerServerFrame::HandoffFailedAcked { handoff_id } => {
                assert_eq!(handoff_id, h1_id);
                saw_failed_ack = true;
            }
            WorkerServerFrame::DispatchRequest(req) => {
                assert_eq!(req.generation, 1);
                assert!(req.prompt_md.contains("queued during failed handoff"));
                saw_drained = true;
            }
            other => panic!("expected HandoffFailedAcked + drained DispatchRequest, got {other:?}"),
        }
    }
    assert!(saw_failed_ack && saw_drained);

    // 4. R5 reservation ownership: trigger a NEW handoff #2 (scheduled while busy), then replay
    //    stale `handoff.failed` for #1 -> hub returns `handoff.failed_acked` idempotently AND
    //    MUST NOT clear handoff #2's `handoff_requested = 1` reservation!
    let resp2 = client
        .post(format!("{http_base}/api/v1/workers/w-r5/handoff"))
        .header("Authorization", format!("Bearer {}", admin_tok.expose()))
        .json(&TriggerHandoffRequest::default())
        .send()
        .await
        .expect("trigger #2");
    assert_eq!(resp2.status(), reqwest::StatusCode::ACCEPTED);

    send_worker_frame(
        &mut ws,
        &WorkerClientFrame::HandoffFailed {
            handoff_id: h1_id.clone(),
            conn_epoch: reg.conn_epoch,
            from_generation: 1,
            error_message: "late duplicate failed retry for #1".to_owned(),
        },
    )
    .await;
    match next_worker_frame(&mut ws).await {
        WorkerServerFrame::HandoffFailedAcked { handoff_id } => {
            assert_eq!(handoff_id, h1_id);
        }
        other => panic!("expected idempotent HandoffFailedAcked, got {other:?}"),
    }

    let hreq_after_replay: i64 = state
        .store
        .read(|conn| {
            Ok(conn
                .query_row(
                    "SELECT handoff_requested FROM workers WHERE worker_id = 'w-r5'",
                    [],
                    |r| r.get(0),
                )
                .expect("query handoff_requested"))
        })
        .await
        .expect("read handoff_requested");
    assert_eq!(
        hreq_after_replay, 1,
        "idempotent replay of old handoff.failed must NOT clear newer handoff reservation"
    );

    let _ = ws.close(None).await;
    shutdown.cancel();
    let _ = handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn non_general_room_handoff_persists_room_id_across_hub_restart_and_boot_recovery_r7() {
    let data_dir = make_temp_nexus_dir("dnx-handoff-r7-room");
    let db_path = data_dir.join("nexus.db");
    let store1 = HubStore::open_file(&db_path).expect("open disk store #1");
    let cfg1 = HubConfig {
        data_dir: data_dir.clone(),
        bind_host: "127.0.0.1".to_owned(),
        auth_enabled: true,
        tls_enabled: false,
        is_up_mode: true,
        save_tokens: false,
        allow_insecure_http: false,
        ..HubConfig::default()
    };
    let (state1, _pub1) = AppState::with_defaults(cfg1, store1);
    let boot = state1.auth.bootstrap().await.expect("bootstrap");
    let admin_tok = boot.initial_admin_token.expect("admin token");
    let worker_tok = boot.initial_worker_token.expect("worker token");
    let state1 = Arc::new(state1);

    // Create a dedicated non-general room `#ops`.
    let ops_room = state1
        .room
        .create_room(
            &admin_actor(),
            nexus_protocol::CreateRoomRequest {
                name: "ops".to_owned(),
                description: Some("ops room".to_owned()),
                turn_budget: None,
            },
        )
        .await
        .expect("create ops room");

    let router1 = build_router(Arc::clone(&state1));
    let server1 = BoundHubServer::bind("127.0.0.1", 0, router1, None)
        .await
        .expect("bind hub #1");
    let addr1 = server1.local_addr();
    let shutdown1 = CancellationToken::new();
    let s1 = shutdown1.clone();
    let h1 = tokio::spawn(async move {
        let _ = server1.serve_until(s1).await;
    });

    let (mut ws1, reg1) = connect_and_register(
        &format!("ws://{addr1}/ws/worker"),
        &worker_tok,
        sample_register("w-r7", WorkerMode::Daemon),
    )
    .await;

    // Trigger manual handoff targeting `#ops` and complete ONLY Phase 1 before hub restarts!
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{addr1}/api/v1/workers/w-r7/handoff"))
        .header("Authorization", format!("Bearer {}", admin_tok.expose()))
        .json(&TriggerHandoffRequest {
            trigger_kind: HandoffTriggerKind::Manual,
            note: Some("ops handoff".to_owned()),
            room_id: Some(ops_room.room_id.clone()),
        })
        .send()
        .await
        .expect("trigger ops handoff");
    assert_eq!(resp.status(), reqwest::StatusCode::ACCEPTED);

    let hid = match next_worker_frame(&mut ws1).await {
        WorkerServerFrame::HandoffTrigger { handoff_id, .. } => handoff_id,
        other => panic!("expected handoff.trigger, got {other:?}"),
    };
    send_worker_frame(
        &mut ws1,
        &WorkerClientFrame::HandoffPhase1Saved {
            handoff_id: hid.clone(),
            conn_epoch: reg1.conn_epoch,
            from_generation: 1,
            summary_rel_path: format!("handoffs/w-r7/{hid}.md"),
            cowork_linked: false,
            trigger_kind: Some(HandoffTriggerKind::Manual),
            summary_md: Some("## Goal\nOps\n## Confirmed Decisions\nD\n## Changed Files & State\nC\n## Open Tasks\nO\n## Next Action\nN".to_owned()),
            room_id: None,
        },
    )
    .await;
    assert!(matches!(
        next_worker_frame(&mut ws1).await,
        WorkerServerFrame::HandoffPhase1Acked { .. }
    ));

    // Shut down Hub #1 (clearing all in-memory `scheduled` state!) and release `store1`.
    let _ = ws1.close(None).await;
    drop(ws1);
    shutdown1.cancel();
    let _ = h1.await;
    drop(state1);
    // Allow any detached WS handler task to drop its `Arc<AppState>` and release the dir lock.
    let store2 = {
        let mut opened = None;
        for _ in 0..40 {
            match HubStore::open_file(&db_path) {
                Ok(s) => {
                    opened = Some(s);
                    break;
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(25)).await,
            }
        }
        opened.expect("open disk store #2 after hub #1 shutdown")
    };
    store2
        .recover_on_boot(chrono::Utc::now())
        .await
        .expect("recover_on_boot");
    let cfg2 = HubConfig {
        data_dir: data_dir.clone(),
        bind_host: "127.0.0.1".to_owned(),
        auth_enabled: true,
        tls_enabled: false,
        is_up_mode: true,
        save_tokens: false,
        allow_insecure_http: false,
        ..HubConfig::default()
    };
    let (state2, _pub2) = AppState::with_defaults(cfg2, store2);
    state2.auth.bootstrap().await.expect("bootstrap hub #2");
    let state2 = Arc::new(state2);
    let router2 = build_router(Arc::clone(&state2));
    let server2 = BoundHubServer::bind("127.0.0.1", 0, router2, None)
        .await
        .expect("bind hub #2");
    let addr2 = server2.local_addr();
    let shutdown2 = CancellationToken::new();
    let s2 = shutdown2.clone();
    let h2 = tokio::spawn(async move {
        let _ = server2.serve_until(s2).await;
    });

    // Reconnect worker on Hub #2 -> receives `pending_handoff`, commits -> announcement MUST land in `#ops`!
    let (mut ws2, reg2) = connect_and_register(
        &format!("ws://{addr2}/ws/worker"),
        &worker_tok,
        sample_register("w-r7", WorkerMode::Daemon),
    )
    .await;
    assert_eq!(
        reg2.pending_handoff.as_ref().map(|p| p.handoff_id.as_str()),
        Some(hid.as_str())
    );
    send_worker_frame(
        &mut ws2,
        &WorkerClientFrame::HandoffCommit {
            handoff_id: hid.clone(),
            conn_epoch: reg2.conn_epoch,
            from_generation: 1,
            new_session_handle: Some("sess-r7-gen2".to_owned()),
        },
    )
    .await;
    assert!(matches!(
        next_worker_frame(&mut ws2).await,
        WorkerServerFrame::HandoffCommitted {
            active_generation: 2,
            ..
        }
    ));

    let ops_rid = ops_room.room_id.clone();
    let (ops_anns, gen_anns): (i64, i64) = state2
        .store
        .read(move |conn| {
            let o: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM messages WHERE room_id = ?1 AND body_md LIKE '%핸드오프 완료%'",
                    [ops_rid.as_str()],
                    |r| r.get(0),
                )
                .expect("ops count");
            let g: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM messages WHERE room_id = 'general' AND body_md LIKE '%핸드오프 완료%'",
                    [],
                    |r| r.get(0),
                )
                .expect("general count");
            Ok((o, g))
        })
        .await
        .expect("verify room announcement");
    assert_eq!(
        ops_anns, 1,
        "announcement after hub restart must land in originating #ops room"
    );
    assert_eq!(
        gen_anns, 0,
        "announcement must NOT fall back to #general when #ops exists"
    );

    // Also verify boot recovery announces an unannounced `completed` handoff in `#ops`!
    let unann_id = new_uuid_v7();
    let uid_tx = unann_id.clone();
    let ops_rid2 = ops_room.room_id.clone();
    let now_str = chrono::Utc::now().to_rfc3339();
    state2
        .store
        .write(move |tx| {
            tx.execute(
                "INSERT INTO handoffs (
                    handoff_id, worker_id, from_generation, to_generation,
                    trigger_kind, status, summary_rel_path, cowork_linked,
                    room_id, announced_at, error_message, created_at, updated_at
                 ) VALUES (
                    ?1, 'w-r7', 2, 3, 'manual', 'completed', 'handoffs/w-r7/u.md', 0,
                    ?2, NULL, NULL, ?3, ?3
                 )",
                [uid_tx.as_str(), ops_rid2.as_str(), now_str.as_str()],
            )
            .expect("insert unannounced ops handoff");
            Ok(())
        })
        .await
        .expect("seed unannounced");
    let rec = state2
        .store
        .recover_on_boot(chrono::Utc::now())
        .await
        .expect("boot recover #ops");
    assert_eq!(rec.announced_handoffs, 1);

    let ops_rid3 = ops_room.room_id.clone();
    let ops_anns2: i64 = state2
        .store
        .read(move |conn| {
            Ok(conn
                .query_row(
                    "SELECT COUNT(*) FROM messages WHERE room_id = ?1 AND body_md LIKE '%세대 #2 → #3%'",
                    [ops_rid3.as_str()],
                    |r| r.get(0),
                )
                .expect("ops boot recovery count"))
        })
        .await
        .expect("verify boot recovery room");
    assert_eq!(ops_anns2, 1);

    let _ = ws2.close(None).await;
    shutdown2.cancel();
    let _ = h2.await;
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn threshold_reservation_metadata_commits_atomically_with_run_completed_in_non_general_room_req074_r6()
 {
    let data_dir = make_temp_nexus_dir("dnx-handoff-r6-atomic-meta");
    let (state, _http_base, ws_url, _admin_tok, worker_tok, shutdown, handle) =
        start_test_hub(data_dir.clone()).await;
    let worker_tok = worker_tok.expect("worker token");

    let ops_room = state
        .room
        .create_room(
            &admin_actor(),
            nexus_protocol::CreateRoomRequest {
                name: "ops-r6".to_owned(),
                description: Some("non-general threshold room".to_owned()),
                turn_budget: None,
            },
        )
        .await
        .expect("create ops room");

    // Seed distinct context messages in `#general` vs `#ops-r6`.
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "GENERAL_NOISE_MUST_NOT_LEAK_R6".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post general noise");
    state
        .room
        .post_message(
            &admin_actor(),
            &ops_room.room_id,
            PostMessageRequest {
                body_md: "OPS_CONTEXT_MARKER_R6".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post ops context");

    let (mut ws, reg) = connect_and_register(
        &ws_url,
        &worker_tok,
        sample_register("w-r6-atomic", WorkerMode::Daemon),
    )
    .await;

    // Dispatch a run in `#ops-r6`.
    state
        .room
        .post_message(
            &admin_actor(),
            &ops_room.room_id,
            PostMessageRequest {
                body_md: "@w-r6-atomic run heavy turn in ops".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post ops mention");
    let run_id = match next_worker_frame(&mut ws).await {
        WorkerServerFrame::DispatchRequest(req) => req.run_id,
        other => panic!("expected DispatchRequest, got {other:?}"),
    };

    // Call `WorkerService::handle_run_completed` directly (NO in-memory `scheduled` map write!)
    // and immediately invoke `HandoffService::dispatch_scheduled_if_idle`, reproducing the exact
    // concurrent drain race where another task observes SQLite right after `COMMIT` (`REQ-074 R6`).
    let session = nexus_core::service::worker::WorkerSessionIdentity {
        worker_id: "w-r6-atomic".to_owned(),
        connection_id: reg.connection_id.clone(),
        conn_epoch: reg.conn_epoch,
        mode: WorkerMode::Daemon,
    };
    let outcome = state
        .worker
        .handle_run_completed(
            &session,
            RunCompletedPayload {
                run_id,
                conn_epoch: reg.conn_epoch,
                generation: 1,
                final_text: "ops turn completed".to_owned(),
                reasoning_text: None,
                session_handle: Some("sess-ops-1".to_owned()),
                usage: None,
                context_pct: Some(88.0),
                context_metric_kind: Some(ContextMetricKind::Exact),
                request_handoff: true,
            },
        )
        .await
        .expect("handle_run_completed");
    let reserved = outcome
        .threshold_handoff
        .expect("threshold handoff reserved atomically");
    assert_eq!(reserved.room_id, ops_room.room_id);

    // Note: WS loop may also receive `WorkerRunUpdated(Succeeded)` and dispatch concurrently;
    // either way the single delivered `HandoffTrigger` MUST carry `trigger_kind == "threshold"`,
    // `reserved.handoff_id`, and `#ops-r6` recent context (NEVER `#general`!).
    let _ = state
        .handoff
        .dispatch_scheduled_if_idle("w-r6-atomic")
        .await
        .expect("dispatch_scheduled_if_idle");

    let (trigger_hid, trigger_kind, recent_ctx) = match next_worker_frame(&mut ws).await {
        WorkerServerFrame::HandoffTrigger {
            handoff_id,
            trigger_kind,
            recent_context,
            ..
        } => (handoff_id, trigger_kind, recent_context),
        other => panic!("expected HandoffTrigger, got {other:?}"),
    };
    assert_eq!(trigger_hid, reserved.handoff_id);
    assert_eq!(trigger_kind, "threshold");
    let joined_ctx: String = recent_ctx
        .iter()
        .filter_map(|v| v.get("body_md").and_then(serde_json::Value::as_str))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        joined_ctx.contains("OPS_CONTEXT_MARKER_R6"),
        "threshold trigger must assemble recent_context from originating #ops-r6 room, got: {joined_ctx}"
    );
    assert!(
        !joined_ctx.contains("GENERAL_NOISE_MUST_NOT_LEAK_R6"),
        "threshold trigger must not leak #general messages into #ops-r6 handoff"
    );

    // Phase 1 saved without frame `room_id` override + commit -> MUST announce in `#ops-r6`!
    send_worker_frame(
        &mut ws,
        &WorkerClientFrame::HandoffPhase1Saved {
            handoff_id: trigger_hid.clone(),
            conn_epoch: reg.conn_epoch,
            from_generation: 1,
            summary_rel_path: format!("handoffs/w-r6-atomic/{trigger_hid}.md"),
            cowork_linked: false,
            trigger_kind: None,
            summary_md: Some("## Goal\nOps\n## Confirmed Decisions\nD\n## Changed Files & State\nC\n## Open Tasks\nO\n## Next Action\nN".to_owned()),
            room_id: None,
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
            handoff_id: trigger_hid,
            conn_epoch: reg.conn_epoch,
            from_generation: 1,
            new_session_handle: Some("sess-ops-2".to_owned()),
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

    let ops_rid = ops_room.room_id.clone();
    let (ops_anns, gen_anns): (i64, i64) = state
        .store
        .read(move |conn| {
            let o: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM messages WHERE room_id = ?1 AND body_md LIKE '%핸드오프 완료%'",
                    [ops_rid.as_str()],
                    |r| r.get(0),
                )
                .expect("ops count");
            let g: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM messages WHERE room_id = 'general' AND body_md LIKE '%핸드오프 완료%'",
                    [],
                    |r| r.get(0),
                )
                .expect("general count");
            Ok((o, g))
        })
        .await
        .expect("verify announcement room");
    assert_eq!(ops_anns, 1);
    assert_eq!(gen_anns, 0);

    let _ = ws.close(None).await;
    shutdown.cancel();
    let _ = handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn req075_r1_stale_deferred_task_cannot_retrigger_failed_reservation_or_corrupt_next_reservation()
 {
    let data_dir = make_temp_nexus_dir("dnx-handoff-req075-r1");
    let (state, _http_base, ws_url, _admin_tok, worker_tok, shutdown, handle) =
        start_test_hub(data_dir.clone()).await;
    let worker_tok = worker_tok.expect("worker token");

    let (mut ws, reg) = connect_and_register(
        &ws_url,
        &worker_tok,
        sample_register("w-req075-r1", WorkerMode::Daemon),
    )
    .await;

    // 1. Mention `@w-req075-r1` and complete the run with `request_handoff = true` so reservation
    //    `A` is committed atomically in SQLite without dispatching yet.
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@w-req075-r1 hit threshold".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post mention");
    let run_id = match next_worker_frame(&mut ws).await {
        WorkerServerFrame::DispatchRequest(req) => req.run_id,
        other => panic!("expected dispatch.request, got {other:?}"),
    };
    let identity = nexus_core::service::worker::WorkerSessionIdentity {
        worker_id: "w-req075-r1".to_owned(),
        connection_id: reg.connection_id.clone(),
        conn_epoch: reg.conn_epoch,
        mode: WorkerMode::Daemon,
    };
    let completed = state
        .worker
        .handle_run_completed(
            &identity,
            nexus_protocol::ws::RunCompletedPayload {
                run_id,
                conn_epoch: reg.conn_epoch,
                generation: 1,
                final_text: "threshold reached".to_owned(),
                reasoning_text: None,
                session_handle: Some("sess-gen-1".to_owned()),
                usage: None,
                context_pct: Some(85.0),
                context_metric_kind: Some(ContextMetricKind::Exact),
                request_handoff: true,
            },
        )
        .await
        .expect("handle_run_completed");
    let reservation_a = completed
        .threshold_handoff
        .expect("atomic threshold reservation A");

    // 2. Simulate TWO deferred dispatch tasks reading reservation A concurrently from SQLite,
    //    pausing task #2 between SQLite read and outbound gate claim (`REQ-075 R1`).
    let cand_1 = state
        .handoff
        .prepare_deferred_handoff_candidate("w-req075-r1")
        .await
        .expect("prepare cand_1")
        .expect("cand_1 present");
    let cand_2 = state
        .handoff
        .prepare_deferred_handoff_candidate("w-req075-r1")
        .await
        .expect("prepare cand_2")
        .expect("cand_2 present");
    assert_eq!(cand_1.handoff_id, reservation_a.handoff_id);
    assert_eq!(cand_2.handoff_id, reservation_a.handoff_id);

    // 3. Dispatch reservation A (either the live event subscriber already dispatched it or
    //    `cand_1` dispatches it now); either way the worker MUST receive `handoff.trigger(A)`
    //    exactly once.
    let _sent_1 = state
        .handoff
        .finish_deferred_handoff_dispatch(cand_1)
        .await
        .expect("dispatch cand_1");
    match next_worker_frame(&mut ws).await {
        WorkerServerFrame::HandoffTrigger { handoff_id, .. } => {
            assert_eq!(handoff_id, reservation_a.handoff_id);
        }
        other => panic!("expected handoff.trigger(A), got {other:?}"),
    }

    // 4. Before Phase 1 commits, reservation A fails and is acknowledged via `handoff.failed`.
    state
        .handoff
        .handle_failed(
            &identity,
            reservation_a.handoff_id.clone(),
            reg.conn_epoch,
            1,
            "Phase 1 definitively rejected".to_owned(),
        )
        .await
        .expect("handle_failed(A)");

    // Durable terminal `failed` row exists and `workers.handoff_requested` is cleared.
    let (hreq_after_fail, status_a): (i64, String) = state
        .store
        .read({
            let hid_a = reservation_a.handoff_id.clone();
            move |conn| {
                let hr: i64 = conn
                    .query_row(
                        "SELECT handoff_requested FROM workers WHERE worker_id = 'w-req075-r1'",
                        [],
                        |r| r.get(0),
                    )
                    .expect("worker hreq");
                let st: String = conn
                    .query_row(
                        "SELECT status FROM handoffs WHERE handoff_id = ?1",
                        [hid_a.as_str()],
                        |r| r.get(0),
                    )
                    .expect("durable failed row for A");
                Ok((hr, st))
            }
        })
        .await
        .expect("verify failed A");
    assert_eq!(hreq_after_fail, 0);
    assert_eq!(status_a, "failed");

    // 5. Stale task #2 now resumes on the SAME connection & generation: MUST NOT re-enqueue
    //    `handoff.trigger(A)` or resurrect `pending`.
    let cand_2_for_b = cand_2.clone();
    let sent_2 = state
        .handoff
        .finish_deferred_handoff_dispatch(cand_2)
        .await
        .expect("stale cand_2 must return Ok(false)");
    assert!(
        !sent_2,
        "stale deferred task #2 MUST NOT re-trigger failed A"
    );

    // Late `handle_phase1_saved(A)` MUST ALSO be rejected with `ERR_HANDOFF_CONFLICT`.
    let late_p1 = state
        .handoff
        .handle_phase1_saved(
            &identity,
            reservation_a.handoff_id.clone(),
            reg.conn_epoch,
            1,
            format!("handoffs/w-req075-r1/{}.md", reservation_a.handoff_id),
            false,
            Some(HandoffTriggerKind::Threshold),
            Some("## Goal\nG\n## Confirmed Decisions\nD\n## Changed Files & State\nC\n## Open Tasks\nO\n## Next Action\nN".to_owned()),
            Some("general".to_owned()),
        )
        .await
        .expect_err("late phase1 for failed A must fail");
    assert_eq!(late_p1.code, ErrorCode::ErrHandoffConflict);

    // 6. Variant: accept a NEW reservation `B` on the same generation `#1`, then resume stale A
    //    and attempt late Phase 1 for A — B's reservation MUST stay intact!
    let trigger_b = state
        .handoff
        .trigger_handoff(
            &admin_actor(),
            "w-req075-r1",
            TriggerHandoffRequest {
                trigger_kind: HandoffTriggerKind::Manual,
                note: Some("reservation B".to_owned()),
                room_id: Some("general".to_owned()),
            },
        )
        .await
        .expect("reserve B");
    match next_worker_frame(&mut ws).await {
        WorkerServerFrame::HandoffTrigger { handoff_id, .. } => {
            assert_eq!(handoff_id, trigger_b.handoff_id);
        }
        other => panic!("expected handoff.trigger(B), got {other:?}"),
    }

    let sent_2_during_b = state
        .handoff
        .finish_deferred_handoff_dispatch(cand_2_for_b)
        .await
        .expect("stale cand_2 during B");
    assert!(!sent_2_during_b);

    let late_p1_during_b = state
        .handoff
        .handle_phase1_saved(
            &identity,
            reservation_a.handoff_id.clone(),
            reg.conn_epoch,
            1,
            format!("handoffs/w-req075-r1/{}.md", reservation_a.handoff_id),
            false,
            Some(HandoffTriggerKind::Threshold),
            Some("## Goal\nG\n## Confirmed Decisions\nD\n## Changed Files & State\nC\n## Open Tasks\nO\n## Next Action\nN".to_owned()),
            Some("general".to_owned()),
        )
        .await
        .expect_err("late phase1 for A during B must fail");
    assert_eq!(late_p1_during_b.code, ErrorCode::ErrHandoffConflict);

    // Verify B's reservation is completely untouched and exposed in `WorkerSummary.handoff_requested_id`.
    let workers = state
        .worker
        .list_workers(&admin_actor())
        .await
        .expect("list workers");
    let summary = workers
        .iter()
        .find(|w| w.worker_id == "w-req075-r1")
        .expect("worker summary");
    assert!(summary.handoff_requested);
    assert_eq!(
        summary.handoff_requested_id.as_deref(),
        Some(trigger_b.handoff_id.as_str())
    );

    // Confirm no stray duplicate `handoff.trigger(A)` arrived on the WS stream.
    let stray = tokio::time::timeout(Duration::from_millis(200), ws.next()).await;
    assert!(
        stray.is_err(),
        "no stray handoff.trigger frame expected, got: {stray:?}"
    );

    let _ = ws.close(None).await;
    shutdown.cancel();
    let _ = handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn req076_r1_r2_failed_serialization_and_manual_trigger_read_error_rollback() {
    let data_dir = make_temp_nexus_dir("dnx-handoff-req076-r1-r2");
    let (state, _http_base, ws_url, _admin_tok, worker_tok, shutdown, handle) =
        start_test_hub(data_dir.clone()).await;
    let worker_tok = worker_tok.expect("worker token");

    let (mut ws, reg) = connect_and_register(
        &ws_url,
        &worker_tok,
        sample_register("w-req076-r1r2", WorkerMode::Daemon),
    )
    .await;

    // Part A (REQ-076 R2): Inject a one-shot SQLite read error during post-commit trigger
    // re-verification on an idle worker. `trigger_handoff` MUST fail with `ERR_INTERNAL` AND
    // roll back the `handoff_requested` reservation so subsequent manual triggers and runs are
    // not wedged!
    state.dispatch.fail_next_handoff_recheck_for_test();
    let err = state
        .handoff
        .trigger_handoff(
            &admin_actor(),
            "w-req076-r1r2",
            TriggerHandoffRequest {
                trigger_kind: HandoffTriggerKind::Manual,
                note: Some("will fail recheck read".to_owned()),
                room_id: Some("general".to_owned()),
            },
        )
        .await
        .expect_err("simulated SQLite read error must fail trigger_handoff");
    assert_eq!(err.code, ErrorCode::ErrInternal);

    let (hreq_after_err, hreq_id_after_err): (i64, Option<String>) = state
        .store
        .read(|conn| {
            conn.query_row(
                "SELECT handoff_requested, handoff_requested_id
                 FROM workers WHERE worker_id = 'w-req076-r1r2'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(|e| nexus_protocol::DomainError::new(ErrorCode::ErrInternal, e.to_string()))
        })
        .await
        .expect("query worker after rollback");
    assert_eq!(
        hreq_after_err, 0,
        "failed manual trigger MUST clear handoff_requested"
    );
    assert!(
        hreq_id_after_err.is_none(),
        "failed manual trigger MUST clear handoff_requested_id"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(150), ws.next())
            .await
            .is_err(),
        "no handoff.trigger frame should be sent when recheck read fails"
    );

    // Immediately issue a fresh manual handoff on the SAME connection: MUST succeed cleanly!
    let trigger_a = state
        .handoff
        .trigger_handoff(
            &admin_actor(),
            "w-req076-r1r2",
            TriggerHandoffRequest {
                trigger_kind: HandoffTriggerKind::Manual,
                note: Some("clean reservation A".to_owned()),
                room_id: Some("general".to_owned()),
            },
        )
        .await
        .expect("subsequent manual trigger must succeed after rollback");
    match next_worker_frame(&mut ws).await {
        WorkerServerFrame::HandoffTrigger { handoff_id, .. } => {
            assert_eq!(handoff_id, trigger_a.handoff_id);
        }
        other => panic!("expected handoff.trigger(A), got {other:?}"),
    }

    // Part B (REQ-076 R1): Prove `handle_failed` serializes on the EXACT same
    // `DispatchFence.read() -> WorkerOutboundGate(worker_id)` critical section as
    // `enqueue_handoff_trigger_if_reserved`.
    let gate_entered = Arc::new(tokio::sync::Notify::new());
    let gate_release = Arc::new(tokio::sync::Notify::new());
    let gate_entered_bg = Arc::clone(&gate_entered);
    let gate_release_bg = Arc::clone(&gate_release);
    let dispatch_bg = state.dispatch.clone();
    let gate_holder = tokio::spawn(async move {
        dispatch_bg
            .serialize_worker_handoff("w-req076-r1r2", || async move {
                gate_entered_bg.notify_one();
                gate_release_bg.notified().await;
            })
            .await;
    });
    tokio::time::timeout(Duration::from_secs(3), gate_entered.notified())
        .await
        .expect("gate acquired");

    let identity = nexus_core::service::worker::WorkerSessionIdentity {
        worker_id: "w-req076-r1r2".to_owned(),
        connection_id: reg.connection_id.clone(),
        conn_epoch: reg.conn_epoch,
        mode: WorkerMode::Daemon,
    };
    let handoff_bg = state.handoff.clone();
    let hid_a = trigger_a.handoff_id.clone();
    let failed_task = tokio::spawn(async move {
        handoff_bg
            .handle_failed(
                &identity,
                hid_a,
                reg.conn_epoch,
                1,
                "serialized failure test".to_owned(),
            )
            .await
    });

    // While the outbound gate is held, `handle_failed` MUST block and NOT clear the DB reservation.
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        !failed_task.is_finished(),
        "handle_failed MUST serialize on the worker outbound gate"
    );
    let hreq_while_locked: i64 = state
        .store
        .read(|conn| {
            conn.query_row(
                "SELECT handoff_requested FROM workers WHERE worker_id = 'w-req076-r1r2'",
                [],
                |r| r.get(0),
            )
            .map_err(|e| nexus_protocol::DomainError::new(ErrorCode::ErrInternal, e.to_string()))
        })
        .await
        .expect("query while locked");
    assert_eq!(hreq_while_locked, 1);

    // Release the outbound gate -> `handle_failed` immediately completes and frees reservation A.
    gate_release.notify_one();
    let _ = gate_holder.await;
    failed_task
        .await
        .expect("join failed_task")
        .expect("handle_failed ok");

    // Subsequent reservation B on the same connection & generation succeeds immediately.
    let trigger_b = state
        .handoff
        .trigger_handoff(
            &admin_actor(),
            "w-req076-r1r2",
            TriggerHandoffRequest {
                trigger_kind: HandoffTriggerKind::Manual,
                note: Some("successor reservation B".to_owned()),
                room_id: Some("general".to_owned()),
            },
        )
        .await
        .expect("trigger B after serialized failure A");
    match next_worker_frame(&mut ws).await {
        WorkerServerFrame::HandoffTrigger { handoff_id, .. } => {
            assert_eq!(handoff_id, trigger_b.handoff_id);
        }
        other => panic!("expected handoff.trigger(B), got {other:?}"),
    }

    let _ = ws.close(None).await;
    shutdown.cancel();
    let _ = handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn req077_r1_rollback_preserves_already_dispatched_reservation_and_succeeds() {
    let data_dir = make_temp_nexus_dir("dnx-handoff-req077-r1");
    let (state, _http_base, ws_url, _admin_tok, worker_tok, shutdown, handle) =
        start_test_hub(data_dir.clone()).await;
    let worker_tok = worker_tok.expect("worker token");

    let (mut ws, reg) = connect_and_register(
        &ws_url,
        &worker_tok,
        sample_register("w-req077-r1", WorkerMode::Daemon),
    )
    .await;

    // 1. Force the immediate manual trigger's SQLite re-verification read to fail once AND pause
    //    right before `revert_unsent_trigger` acquires the worker gate (`REQ-077 R1`).
    state.dispatch.fail_next_handoff_recheck_for_test();
    let (revert_reached, revert_release) = state.handoff.pause_next_before_revert_for_test();

    let handoff_bg = state.handoff.clone();
    let trigger_task = tokio::spawn(async move {
        handoff_bg
            .trigger_handoff(
                &admin_actor(),
                "w-req077-r1",
                TriggerHandoffRequest {
                    trigger_kind: HandoffTriggerKind::Manual,
                    note: Some("competing deferred dispatch".to_owned()),
                    room_id: Some("general".to_owned()),
                },
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(3), revert_reached.notified())
        .await
        .expect("trigger_handoff reached pre-revert pause after read error");

    // 2. While `trigger_handoff` is paused before rollback, a competing deferred dispatch task
    //    sends the EXACT same reservation A to the worker.
    let sent_by_deferred = state
        .handoff
        .dispatch_scheduled_if_idle("w-req077-r1")
        .await
        .expect("competing deferred dispatch");
    assert!(sent_by_deferred);
    let dispatched_hid = match next_worker_frame(&mut ws).await {
        WorkerServerFrame::HandoffTrigger { handoff_id, .. } => handoff_id,
        other => panic!("expected handoff.trigger(A) from deferred task, got {other:?}"),
    };

    // 3. Resume `trigger_handoff`'s rollback: inside the worker gate it MUST detect that A was
    //    already dispatched, preserve the reservation, and return `Ok(TriggerHandoffResponse)`.
    revert_release.notify_one();
    let trigger_res = trigger_task
        .await
        .expect("join trigger_task")
        .expect("already-dispatched reservation MUST resolve as Ok");
    assert_eq!(trigger_res.handoff_id, dispatched_hid);

    // 4. Phase 1 for A MUST succeed because A's reservation was never wrongly cleared.
    send_worker_frame(
        &mut ws,
        &WorkerClientFrame::HandoffPhase1Saved {
            handoff_id: dispatched_hid.clone(),
            conn_epoch: reg.conn_epoch,
            from_generation: 1,
            summary_rel_path: format!("handoffs/w-req077-r1/{dispatched_hid}.md"),
            cowork_linked: false,
            trigger_kind: Some(HandoffTriggerKind::Manual),
            summary_md: Some("## Goal\nG\n## Confirmed Decisions\nD\n## Changed Files & State\nC\n## Open Tasks\nO\n## Next Action\nN".to_owned()),
            room_id: Some("general".to_owned()),
        },
    )
    .await;
    match next_worker_frame(&mut ws).await {
        WorkerServerFrame::HandoffPhase1Acked { handoff_id, .. } => {
            assert_eq!(handoff_id, dispatched_hid);
        }
        other => panic!("expected handoff.phase1_acked(A), got {other:?}"),
    }

    let _ = ws.close(None).await;
    shutdown.cancel();
    let _ = handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn req077_r2_unsent_rollback_drains_queued_run_without_new_events() {
    let data_dir = make_temp_nexus_dir("dnx-handoff-req077-r2");
    let (state, _http_base, ws_url, _admin_tok, worker_tok, shutdown, handle) =
        start_test_hub(data_dir.clone()).await;
    let worker_tok = worker_tok.expect("worker token");

    let (mut ws, _reg) = connect_and_register(
        &ws_url,
        &worker_tok,
        sample_register("w-req077-r2", WorkerMode::Daemon),
    )
    .await;

    // 1. Pause `trigger_handoff` right after SQLite reservation commit and force its immediate
    //    re-verification read to fail once so rollback executes (`REQ-077 R2`).
    let (send_reached, send_release) = state.handoff.pause_next_before_immediate_send_for_test();
    state.dispatch.fail_next_handoff_recheck_for_test();

    let handoff_bg = state.handoff.clone();
    let trigger_task = tokio::spawn(async move {
        handoff_bg
            .trigger_handoff(
                &admin_actor(),
                "w-req077-r2",
                TriggerHandoffRequest {
                    trigger_kind: HandoffTriggerKind::Manual,
                    note: Some("will fail and drain queued run".to_owned()),
                    room_id: Some("general".to_owned()),
                },
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(3), send_reached.notified())
        .await
        .expect("trigger_handoff reached pre-send pause");

    // 2. While `handoff_requested = 1` is active, post a normal mention targeting `@w-req077-r2`.
    //    Initial drain attempt MUST be held back (`queued`) because of `handoff_requested = 1`.
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@w-req077-r2 queued while handoff reserved".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post mention");
    let held_outcome = state
        .worker
        .drain_next_queued_run("w-req077-r2")
        .await
        .expect("drain attempt while reserved");
    assert_eq!(
        held_outcome,
        nexus_core::service::dispatch::DispatchNextOutcome::Busy,
        "queued run must stay held while handoff_requested = 1"
    );

    // 3. Resume `trigger_handoff` -> simulated SQLite read error -> `revert_unsent_trigger` clears
    //    the reservation AND drains the queued run automatically without any new mention/reconnect!
    send_release.notify_one();
    let err = trigger_task
        .await
        .expect("join trigger_task")
        .expect_err("simulated read error must return Err");
    assert_eq!(err.code, ErrorCode::ErrInternal);

    match next_worker_frame(&mut ws).await {
        WorkerServerFrame::DispatchRequest(req) => {
            assert_eq!(req.generation, 1);
            assert!(
                req.prompt_md.contains("queued while handoff reserved"),
                "unexpected prompt: {}",
                req.prompt_md
            );
        }
        other => panic!("expected queued dispatch.request to drain after rollback, got {other:?}"),
    }

    let _ = ws.close(None).await;
    shutdown.cancel();
    let _ = handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn req078_r1_cancelled_http_caller_still_rolls_back_and_drains_queued_run() {
    let data_dir = make_temp_nexus_dir("dnx-handoff-req078-r1");
    let (state, _http_base, ws_url, _admin_tok, worker_tok, shutdown, handle) =
        start_test_hub(data_dir.clone()).await;
    let worker_tok = worker_tok.expect("worker token");

    let (mut ws, _reg) = connect_and_register(
        &ws_url,
        &worker_tok,
        sample_register("w-req078-r1", WorkerMode::Daemon),
    )
    .await;

    let (send_reached, send_release) = state.handoff.pause_next_before_immediate_send_for_test();
    state.dispatch.fail_next_handoff_recheck_for_test();

    // Simulate an HTTP handler task calling `trigger_handoff`.
    let handoff_bg = state.handoff.clone();
    let http_caller = tokio::spawn(async move {
        handoff_bg
            .trigger_handoff(
                &admin_actor(),
                "w-req078-r1",
                TriggerHandoffRequest {
                    trigger_kind: HandoffTriggerKind::Manual,
                    note: Some("caller will cancel".to_owned()),
                    room_id: Some("general".to_owned()),
                },
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(3), send_reached.notified())
        .await
        .expect("reached pre-send pause");

    // Enqueue a normal mention while `handoff_requested = 1` holds it back.
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@w-req078-r1 must drain despite http cancel".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post mention");
    assert_eq!(
        state
            .worker
            .drain_next_queued_run("w-req078-r1")
            .await
            .expect("drain while reserved"),
        nexus_core::service::dispatch::DispatchNextOutcome::Busy
    );

    // Abort the HTTP caller BEFORE rollback completes (`REQ-078 R1`).
    http_caller.abort();
    let _ = http_caller.await;

    // Release the owned delivery/rollback task -> MUST still finish rollback, publish
    // `HandoffUpdated(failed)` from SQLite `post_commit`, and deliver the queued run!
    send_release.notify_one();

    match next_worker_frame(&mut ws).await {
        WorkerServerFrame::DispatchRequest(req) => {
            assert_eq!(req.generation, 1);
            assert!(
                req.prompt_md.contains("must drain despite http cancel"),
                "unexpected prompt: {}",
                req.prompt_md
            );
        }
        other => panic!(
            "expected queued dispatch.request after cancelled caller rollback, got {other:?}"
        ),
    }

    let hreq: i64 = state
        .store
        .read(|conn| {
            conn.query_row(
                "SELECT handoff_requested FROM workers WHERE worker_id = 'w-req078-r1'",
                [],
                |r| r.get(0),
            )
            .map_err(|e| nexus_protocol::DomainError::new(ErrorCode::ErrInternal, e.to_string()))
        })
        .await
        .expect("query hreq");
    assert_eq!(hreq, 0);

    let _ = ws.close(None).await;
    shutdown.cancel();
    let _ = handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn req078_r2_r3_rollback_write_failure_retries_and_publishes_worker_events_in_commit_order() {
    let data_dir = make_temp_nexus_dir("dnx-handoff-req078-r2r3");
    let (state, _http_base, ws_url, _admin_tok, worker_tok, shutdown, handle) =
        start_test_hub(data_dir.clone()).await;
    let worker_tok = worker_tok.expect("worker token");

    let (mut ws, _reg) = connect_and_register(
        &ws_url,
        &worker_tok,
        sample_register("w-req078-r2r3", WorkerMode::Daemon),
    )
    .await;

    // Subscribe to hub domain events to verify strict SQLite commit ordering (`REQ-078 R3`).
    let mut events_rx = state
        .events
        .subscribe_events()
        .expect("broadcast event receiver");

    // Part A (REQ-078 R2): Force the immediate recheck read to fail once AND force ALL 3 inline
    // rollback attempts + 1 background reconciler attempt (total 4 writes) to fail before SQLite
    // recovers on the 5th attempt!
    let (send_reached, send_release) = state.handoff.pause_next_before_immediate_send_for_test();
    state.dispatch.fail_next_handoff_recheck_for_test();
    state.handoff.fail_next_revert_writes_for_test(4);

    let handoff_bg = state.handoff.clone();
    let trigger_task = tokio::spawn(async move {
        handoff_bg
            .trigger_handoff(
                &admin_actor(),
                "w-req078-r2r3",
                TriggerHandoffRequest {
                    trigger_kind: HandoffTriggerKind::Manual,
                    note: Some("rollback write will fail 4x".to_owned()),
                    room_id: Some("general".to_owned()),
                },
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(3), send_reached.notified())
        .await
        .expect("reached pre-send pause");

    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@w-req078-r2r3 queued across transient rollback write faults".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post mention");
    assert_eq!(
        state
            .worker
            .drain_next_queued_run("w-req078-r2r3")
            .await
            .expect("drain while reserved"),
        nexus_core::service::dispatch::DispatchNextOutcome::Busy
    );

    send_release.notify_one();
    let err = trigger_task
        .await
        .expect("join trigger_task")
        .expect_err("simulated read error returns ErrInternal");
    assert_eq!(err.code, ErrorCode::ErrInternal);

    // Background reconciler MUST recover once transient write failures clear, clear the unsent
    // reservation, and automatically deliver the queued run on the SAME connection!
    match next_worker_frame(&mut ws).await {
        WorkerServerFrame::DispatchRequest(req) => {
            assert_eq!(req.generation, 1);
            assert!(
                req.prompt_md
                    .contains("queued across transient rollback write faults"),
                "unexpected prompt: {}",
                req.prompt_md
            );
        }
        other => panic!("expected queued run after background rollback recovery, got {other:?}"),
    }

    // Part B (REQ-078 R3): Issue a fresh reservation B immediately after rollback recovery and
    // assert that `WorkerPresenceChanged` events observed on the broadcast stream NEVER emit A's
    // `handoff_requested = false` AFTER B's `handoff_requested = true, handoff_requested_id = B`.
    let trigger_b = state
        .handoff
        .trigger_handoff(
            &admin_actor(),
            "w-req078-r2r3",
            TriggerHandoffRequest {
                trigger_kind: HandoffTriggerKind::Manual,
                note: Some("fresh reservation B".to_owned()),
                room_id: Some("general".to_owned()),
            },
        )
        .await
        .expect("reservation B must succeed once rollback recovered");

    let mut seen_b_reserved = false;
    while let Ok(ev) = events_rx.try_recv() {
        if let nexus_core::domain::model::DomainEvent::WorkerPresenceChanged(w) = ev {
            if w.worker_id == "w-req078-r2r3" {
                if w.handoff_requested
                    && w.handoff_requested_id.as_deref() == Some(trigger_b.handoff_id.as_str())
                {
                    seen_b_reserved = true;
                } else if seen_b_reserved {
                    assert!(
                        w.handoff_requested,
                        "stale rollback WorkerPresenceChanged(handoff_requested=false) MUST NOT arrive after reservation B"
                    );
                }
            }
        }
    }
    assert!(
        seen_b_reserved,
        "must observe reservation B WorkerPresenceChanged event"
    );

    let _ = ws.close(None).await;
    shutdown.cancel();
    let _ = handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn req079_r1_prepared_deferred_candidate_blocked_after_atomic_pending_revert_and_queued_run_resumes()
 {
    let data_dir = make_temp_nexus_dir("nexus-handoff-req079-r1");
    let (state, _http_base, ws_url, _admin_tok, worker_tok, shutdown, handle) =
        start_test_hub(data_dir.clone()).await;
    let worker_tok = worker_tok.expect("worker token");

    let (mut ws, _reg) = connect_and_register(
        &ws_url,
        &worker_tok,
        sample_register("w-req079-r1", WorkerMode::Daemon),
    )
    .await;

    // 1. Pause the manual trigger immediately after SQLite reservation commits, before immediate
    //    send enters `WorkerOutboundGate`.
    let (send_reached, send_release) = state.handoff.pause_next_before_immediate_send_for_test();
    let handoff_bg = state.handoff.clone();
    let trigger_task = tokio::spawn(async move {
        handoff_bg
            .trigger_handoff(
                &admin_actor(),
                "w-req079-r1",
                TriggerHandoffRequest {
                    trigger_kind: HandoffTriggerKind::Manual,
                    note: Some("prepared candidate before pending revert".to_owned()),
                    room_id: Some("general".to_owned()),
                },
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(3), send_reached.notified())
        .await
        .expect("reached pre-send pause");

    // 2. Prepare a deferred candidate BEFORE rollback fails and registers `pending_unsent_reverts`
    //    (simulating a deferred dispatcher that read the candidate and then waited on summary I/O
    //    or `WorkerOutboundGate`).
    let prepared_candidate = state
        .handoff
        .prepare_deferred_handoff_candidate("w-req079-r1")
        .await
        .expect("prepare deferred candidate")
        .expect("reservation A must be visible before rollback");

    // 3. Queue a normal mention while A is reserved and confirm initial drain is `Busy`.
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@w-req079-r1 must run on generation 1 after blocked candidate".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post mention");
    assert_eq!(
        state
            .worker
            .drain_next_queued_run("w-req079-r1")
            .await
            .expect("drain while reserved"),
        nexus_core::service::dispatch::DispatchNextOutcome::Busy
    );

    // 4. Force immediate recheck read to fail once AND all 3 immediate rollback writes + 1
    //    background reconciler attempt (total 4 writes) to fail so SQLite STILL holds reservation
    //    A when the HTTP call returns `ErrInternal` and A is atomically registered in
    //    `pending_unsent_reverts` inside `WorkerOutboundGate`.
    state.dispatch.fail_next_handoff_recheck_for_test();
    state.handoff.fail_next_revert_writes_for_test(4);
    send_release.notify_one();

    let err = trigger_task
        .await
        .expect("join trigger_task")
        .expect_err("manual trigger must return ErrInternal");
    assert_eq!(err.code, ErrorCode::ErrInternal);

    // 5. Now SQLite reads succeed and reservation A is STILL in SQLite (4th write failure has not
    //    yet recovered on 5th attempt). Attempt to finish the ALREADY-PREPARED deferred candidate:
    //    `finish_deferred_handoff_dispatch` MUST reject it inside `WorkerOutboundGate` (`Ok(false)`)!
    let dispatched = state
        .handoff
        .finish_deferred_handoff_dispatch(prepared_candidate)
        .await
        .expect("finish_deferred_handoff_dispatch must not error");
    assert!(
        !dispatched,
        "already-prepared deferred candidate MUST be rejected once pending_unsent_reverts is registered"
    );

    // 6. Once the 5th rollback write succeeds on the background reconciler, the worker MUST
    //    receive the queued normal `DispatchRequest` on generation 1 — NEVER `HandoffTrigger`.
    match next_worker_frame(&mut ws).await {
        WorkerServerFrame::DispatchRequest(req) => {
            assert_eq!(req.generation, 1);
            assert!(
                req.prompt_md
                    .contains("must run on generation 1 after blocked candidate"),
                "unexpected prompt: {}",
                req.prompt_md
            );
        }
        other => {
            panic!("expected queued generation-1 DispatchRequest without handoff, got {other:?}")
        }
    }

    let _ = ws.close(None).await;
    shutdown.cancel();
    let _ = handle.await;
    let _ = std::fs::remove_dir_all(&data_dir);
}
