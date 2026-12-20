//! Integration tests for Worker Run History (`GET /api/v1/workers/{worker_id}/runs`, `FR-016`,
//! `US-007`, `interface_contract.md` §2.5):
//! - Newest-first ordering (`created_at DESC, run_id DESC`) and keyset cursor pagination
//!   (`limit`, `before_run_id`, `has_more`, `next_before_run_id`)
//! - Filtering by `status`, `room_id`, and `hide_no_reply`
//! - Full run telemetry (`trigger_message_id`/`seq_id`, `result_message_id`/`seq_id`,
//!   immutable `adapter_kind`/`model_id` snapshots, `duration_ms`, tokens, `prompt_preview`,
//!   `error_message`, `generation`, `suppressed_no_reply`)
//! - `BlindGuard` (`R8`) isolation for peer workers during open blind `parallel_ask` threads,
//!   including cursor/status side-channel blocking and post-completion disclosure
//! - Authentication (`401` unauthenticated / long-lived `dnx_w_`), `404` unknown worker,
//!   and `400 ERR_VALIDATION` parameter validation.

use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use nexus_core::domain::model::HubConfig;
use nexus_core::infra::fs::NexusDataDir;
use nexus_core::infra::store::{HubStore, format_utc_ts};
use nexus_core::{AppState, BoundHubServer, build_router};
use nexus_protocol::ws::{
    RunCompletedPayload, UiServerFrame, WorkerClientFrame, WorkerRegisterPayload, WorkerServerFrame,
};
use nexus_protocol::{
    AdapterKind, CreateRoomRequest, CreateThreadRequest, ErrorCode, ErrorEnvelope, MessageDto,
    PostMessageRequest, RoomSummary, RunTriggerKind, ThreadKind, TokenUsage, WorkerMode,
    WorkerRunListResponse, WorkerRunStatus, new_uuid_v7,
};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_util::sync::CancellationToken;

fn make_temp_nexus_dir(prefix: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("{prefix}-{}", new_uuid_v7()))
}

async fn connect_worker_ws(
    base_ws_url: &str,
    worker_token: &str,
    worker_id: &str,
    adapter_kind: AdapterKind,
    model_id: &str,
) -> (
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    String,
    u64,
) {
    let mut req = format!("{base_ws_url}/ws/worker")
        .into_client_request()
        .expect("ws worker req");
    req.headers_mut().insert(
        "Authorization",
        format!("Bearer {worker_token}").parse().unwrap(),
    );
    let (mut ws, _) = tokio_tungstenite::connect_async(req)
        .await
        .expect("connect worker ws");

    let register = WorkerClientFrame::Register(WorkerRegisterPayload {
        worker_id: worker_id.to_owned(),
        display_name: format!("Worker {worker_id}"),
        mode: WorkerMode::Daemon,
        adapter_kind,
        model_id: model_id.to_owned(),
        supports_readonly_plan: true,
        host_name: "test-host".to_owned(),
        os_arch: "windows/x86_64".to_owned(),
        worktree_path: Some("C:/repo".to_owned()),
        instance_id: format!("inst-{worker_id}"),
        takeover_ticket: None,
        active_run_ids: Vec::new(),
    });
    ws.send(WsMessage::Text(
        serde_json::to_string(&register).unwrap().into(),
    ))
    .await
    .expect("send register");

    let (conn_token, conn_epoch) = loop {
        let frame = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("register timeout")
            .expect("stream open")
            .expect("ws ok");
        if let WsMessage::Text(txt) = frame {
            if let Ok(WorkerServerFrame::Registered(reg)) = serde_json::from_str(&txt) {
                break (reg.conn_token.expose().to_owned(), reg.conn_epoch);
            }
        }
    };
    (ws, conn_token, conn_epoch)
}

#[tokio::test]
async fn worker_run_history_filters_pagination_telemetry_and_ws_projection() {
    let base_tmp = make_temp_nexus_dir("dot-nexus-t14-history");
    let data_dir = base_tmp.join("nexus");
    let store = HubStore::open_file(NexusDataDir::new(&data_dir).db_path()).expect("open db");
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
    let (state, _bus) = AppState::with_defaults(config, store);
    let state = Arc::new(state);
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let admin_tok = boot.initial_admin_token.expect("admin token");
    let worker_tok = boot.initial_worker_token.expect("worker token");

    let server = BoundHubServer::bind("127.0.0.1", 0, build_router(Arc::clone(&state)), None)
        .await
        .expect("bind http");
    let addr = server.local_addr();
    let base_url = format!("http://{addr}");
    let base_ws_url = format!("ws://{addr}");
    let shutdown = CancellationToken::new();
    let shutdown_srv = shutdown.clone();
    let srv_handle = tokio::spawn(async move {
        let _ = server.serve_until(shutdown_srv).await;
    });

    let client = reqwest::Client::builder()
        .use_rustls_tls()
        .build()
        .expect("client");

    // 1. Connect worker `alpha` and a Human UI WebSocket to observe enriched `worker_run.updated`.
    let (mut worker_ws, worker_conn_tok, worker_conn_epoch) = connect_worker_ws(
        &base_ws_url,
        worker_tok.expose(),
        "alpha",
        AdapterKind::ClaudeCode,
        "claude-sonnet-4",
    )
    .await;

    let mut ui_req = format!("{base_ws_url}/ws/ui")
        .into_client_request()
        .expect("ui ws req");
    ui_req.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", admin_tok.expose()).parse().unwrap(),
    );
    let (mut ui_ws, _) = tokio_tungstenite::connect_async(ui_req)
        .await
        .expect("connect ui ws");

    // Create a second room `ops` to verify `room_id` filtering.
    let ops_room: RoomSummary = client
        .post(format!("{base_url}/api/v1/rooms"))
        .bearer_auth(admin_tok.expose())
        .json(&CreateRoomRequest {
            name: "ops".to_owned(),
            description: Some("Operations room".to_owned()),
            turn_budget: Some(6),
        })
        .send()
        .await
        .expect("create room")
        .json()
        .await
        .expect("room json");

    // 2. Mention `@alpha` in `#general` and complete the run with token telemetry.
    let trigger_msg: MessageDto = client
        .post(format!("{base_url}/api/v1/rooms/general/messages"))
        .bearer_auth(admin_tok.expose())
        .json(&PostMessageRequest {
            body_md: "@alpha inspect the telemetry pipeline".to_owned(),
            thread_id: None,
            attachment_ids: Vec::new(),
        })
        .send()
        .await
        .expect("post mention")
        .json()
        .await
        .expect("trigger msg");

    let dispatch = loop {
        let frame = tokio::time::timeout(Duration::from_secs(5), worker_ws.next())
            .await
            .expect("dispatch timeout")
            .expect("worker ws open")
            .expect("ws ok");
        if let WsMessage::Text(txt) = frame {
            if let Ok(WorkerServerFrame::DispatchRequest(req)) = serde_json::from_str(&txt) {
                break req;
            }
        }
    };

    let completed_frame = WorkerClientFrame::RunCompleted(RunCompletedPayload {
        run_id: dispatch.run_id.clone(),
        conn_epoch: worker_conn_epoch,
        generation: dispatch.generation,
        final_text: "Telemetry looks healthy.".to_owned(),
        reasoning_text: None,
        session_handle: Some("sess-1".to_owned()),
        usage: Some(TokenUsage {
            input_tokens: 1200,
            output_tokens: 340,
            cache_creation_input_tokens: 0,
            cache_read_input_tokens: 0,
        }),
        context_pct: Some(25.0),
        context_metric_kind: None,
        request_handoff: false,
    });
    worker_ws
        .send(WsMessage::Text(
            serde_json::to_string(&completed_frame).unwrap().into(),
        ))
        .await
        .expect("send run.completed");

    // Wait for `worker_run.updated` with status `succeeded` on Human UI WS and verify enriched DTO.
    let ws_run = loop {
        let frame = tokio::time::timeout(Duration::from_secs(5), ui_ws.next())
            .await
            .expect("ui ws timeout")
            .expect("ui ws open")
            .expect("ws ok");
        if let WsMessage::Text(txt) = frame {
            if let Ok(UiServerFrame::WorkerRunUpdated(run)) = serde_json::from_str(&txt) {
                if run.run_id == dispatch.run_id && run.status == WorkerRunStatus::Succeeded {
                    break run;
                }
            }
        }
    };
    assert_eq!(
        ws_run.trigger_message_id.as_deref(),
        Some(trigger_msg.message_id.as_str())
    );
    assert_eq!(ws_run.trigger_message_seq_id, Some(trigger_msg.seq_id));
    assert!(ws_run.result_message_id.is_some());
    assert!(ws_run.result_message_seq_id.is_some());
    assert_eq!(ws_run.input_tokens, Some(1200));
    assert_eq!(ws_run.output_tokens, Some(340));
    assert!(
        ws_run
            .prompt_preview
            .contains("inspect the telemetry pipeline")
    );
    assert_eq!(ws_run.adapter_kind, AdapterKind::ClaudeCode);
    assert_eq!(ws_run.model_id, "claude-sonnet-4");

    // 3. Seed historical runs across statuses, rooms, immutable model snapshots, and `NO_REPLY`.
    let ops_room_id = ops_room.room_id.clone();
    state
        .store
        .write(move |tx| {
            let entries = [
                (
                    "run-01-failed",
                    "codex",
                    "gpt-5-codex",
                    ops_room_id.as_str(),
                    "mention",
                    "failed",
                    0_i64,
                    "Run build diagnostics in ops",
                    Some("2026-12-01T10:00:00Z"),
                    Some("2026-12-01T10:00:03Z"),
                    Some(3000_i64),
                    Some("Adapter exited with code 1"),
                    "2026-12-01T10:00:00Z",
                ),
                (
                    "run-02-ambient-silent",
                    "claude_code",
                    "claude-sonnet-4",
                    "general",
                    "ambient",
                    "succeeded",
                    1_i64,
                    "Ambient check on casual chat",
                    Some("2026-12-01T11:00:00Z"),
                    Some("2026-12-01T11:00:01Z"),
                    Some(950_i64),
                    None,
                    "2026-12-01T11:00:00Z",
                ),
                (
                    "run-03-cancelled",
                    "claude_code",
                    "claude-sonnet-4",
                    ops_room_id.as_str(),
                    "handoff",
                    "cancelled",
                    0_i64,
                    "Manual handoff",
                    Some("2026-12-01T12:00:00Z"),
                    Some("2026-12-01T12:00:02Z"),
                    Some(2000_i64),
                    Some("Cancelled by kill switch"),
                    "2026-12-01T12:00:00Z",
                ),
            ];
            for (
                run_id,
                adapter_kind,
                model_id,
                room_id,
                trigger_kind,
                status,
                suppressed,
                preview,
                started_at,
                finished_at,
                duration_ms,
                error_msg,
                created_at,
            ) in entries
            {
                tx.execute(
                    "INSERT INTO worker_runs (
                        run_id, worker_id, generation, adapter_kind, model_id, room_id,
                        trigger_kind, origin_actor_type, status, suppressed_no_reply,
                        prompt_preview, started_at, finished_at, duration_ms,
                        error_message, created_at
                     ) VALUES (
                        ?1, 'alpha', 1, ?2, ?3, ?4,
                        ?5, 'human', ?6, ?7,
                        ?8, ?9, ?10, ?11,
                        ?12, ?13
                     )",
                    rusqlite::params![
                        run_id,
                        adapter_kind,
                        model_id,
                        room_id,
                        trigger_kind,
                        status,
                        suppressed,
                        preview,
                        started_at,
                        finished_at,
                        duration_ms,
                        error_msg,
                        created_at
                    ],
                )
                .expect("seed run");
            }
            Ok(())
        })
        .await
        .expect("seed runs");

    // 4. Default query returns newest-first (live run -> run-03 -> run-02 -> run-01).
    let all_resp: WorkerRunListResponse = client
        .get(format!("{base_url}/api/v1/workers/alpha/runs"))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("list runs")
        .json()
        .await
        .expect("runs json");
    assert_eq!(all_resp.runs.len(), 4);
    assert!(!all_resp.has_more);
    assert_eq!(all_resp.next_before_run_id, None);
    assert_eq!(all_resp.runs[0].run_id, dispatch.run_id);
    assert_eq!(all_resp.runs[1].run_id, "run-03-cancelled");
    assert_eq!(all_resp.runs[2].run_id, "run-02-ambient-silent");
    assert!(all_resp.runs[2].suppressed_no_reply);
    assert_eq!(all_resp.runs[3].run_id, "run-01-failed");
    assert_eq!(all_resp.runs[3].adapter_kind, AdapterKind::Codex);
    assert_eq!(all_resp.runs[3].model_id, "gpt-5-codex");
    assert_eq!(
        all_resp.runs[3].error_message.as_deref(),
        Some("Adapter exited with code 1")
    );

    // 5. Keyset cursor pagination (`limit=2` -> `before_run_id`).
    let page1: WorkerRunListResponse = client
        .get(format!("{base_url}/api/v1/workers/alpha/runs?limit=2"))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("page1")
        .json()
        .await
        .expect("page1 json");
    assert_eq!(page1.runs.len(), 2);
    assert!(page1.has_more);
    let cursor = page1.next_before_run_id.expect("cursor");
    assert_eq!(cursor, "run-03-cancelled");

    let page2: WorkerRunListResponse = client
        .get(format!(
            "{base_url}/api/v1/workers/alpha/runs?limit=2&before_run_id={cursor}"
        ))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("page2")
        .json()
        .await
        .expect("page2 json");
    assert_eq!(page2.runs.len(), 2);
    assert!(!page2.has_more);
    assert_eq!(page2.runs[0].run_id, "run-02-ambient-silent");
    assert_eq!(page2.runs[1].run_id, "run-01-failed");

    // 6. Filters: `room_id`, `status`, `hide_no_reply`.
    let ops_only: WorkerRunListResponse = client
        .get(format!(
            "{base_url}/api/v1/workers/alpha/runs?room_id={}",
            ops_room.room_id
        ))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("ops runs")
        .json()
        .await
        .expect("ops json");
    assert_eq!(ops_only.runs.len(), 2);
    assert_eq!(ops_only.runs[0].run_id, "run-03-cancelled");
    assert_eq!(ops_only.runs[1].run_id, "run-01-failed");

    let no_silent: WorkerRunListResponse = client
        .get(format!(
            "{base_url}/api/v1/workers/alpha/runs?status=succeeded&hide_no_reply=true"
        ))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("no silent")
        .json()
        .await
        .expect("no silent json");
    assert_eq!(no_silent.runs.len(), 1);
    assert_eq!(no_silent.runs[0].run_id, dispatch.run_id);

    // 7. Auth & validation guards: unauthenticated 401, long-lived worker token 401,
    //    valid `dnx_c_` worker token 200, unknown worker 404, invalid status/limit/cursor 400.
    let unauth = client
        .get(format!("{base_url}/api/v1/workers/alpha/runs"))
        .send()
        .await
        .expect("unauth");
    assert_eq!(unauth.status(), reqwest::StatusCode::UNAUTHORIZED);

    let long_lived = client
        .get(format!("{base_url}/api/v1/workers/alpha/runs"))
        .bearer_auth(worker_tok.expose())
        .send()
        .await
        .expect("long lived");
    assert_eq!(long_lived.status(), reqwest::StatusCode::UNAUTHORIZED);

    let self_worker = client
        .get(format!("{base_url}/api/v1/workers/alpha/runs"))
        .bearer_auth(&worker_conn_tok)
        .send()
        .await
        .expect("self worker");
    assert_eq!(self_worker.status(), reqwest::StatusCode::OK);

    let missing_worker = client
        .get(format!("{base_url}/api/v1/workers/ghost-worker/runs"))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("missing worker");
    assert_eq!(missing_worker.status(), reqwest::StatusCode::NOT_FOUND);

    for bad_qs in [
        "status=unknown_state",
        "limit=0",
        "limit=-1",
        "limit=abc",
        "limit=999999999999999999999999",
        "limit=201",
        "hide_no_reply=maybe",
        "before_run_id=does-not-exist",
    ] {
        let res = client
            .get(format!("{base_url}/api/v1/workers/alpha/runs?{bad_qs}"))
            .bearer_auth(admin_tok.expose())
            .send()
            .await
            .expect("bad query");
        assert_eq!(
            res.status(),
            reqwest::StatusCode::BAD_REQUEST,
            "qs={bad_qs}"
        );
        let env: ErrorEnvelope = res.json().await.expect("error envelope");
        assert_eq!(env.error.code, ErrorCode::ErrValidation);
    }

    drop(worker_ws);
    drop(ui_ws);
    shutdown.cancel();
    let _ = srv_handle.await;
    let _ = std::fs::remove_dir_all(&base_tmp);
}

#[tokio::test]
async fn worker_run_history_enforces_blind_guard_against_peer_workers() {
    let base_tmp = make_temp_nexus_dir("dot-nexus-t14-blind");
    let data_dir = base_tmp.join("nexus");
    let store = HubStore::open_file(NexusDataDir::new(&data_dir).db_path()).expect("open db");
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
    let (state, _bus) = AppState::with_defaults(config, store);
    let state = Arc::new(state);
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let admin_tok = boot.initial_admin_token.expect("admin token");
    let worker_tok = boot.initial_worker_token.expect("worker token");

    let server = BoundHubServer::bind("127.0.0.1", 0, build_router(Arc::clone(&state)), None)
        .await
        .expect("bind http");
    let addr = server.local_addr();
    let base_url = format!("http://{addr}");
    let base_ws_url = format!("ws://{addr}");
    let shutdown = CancellationToken::new();
    let shutdown_srv = shutdown.clone();
    let srv_handle = tokio::spawn(async move {
        let _ = server.serve_until(shutdown_srv).await;
    });

    let client = reqwest::Client::builder()
        .use_rustls_tls()
        .build()
        .expect("client");

    let (mut alpha_ws, alpha_conn_tok, alpha_conn_epoch) = connect_worker_ws(
        &base_ws_url,
        worker_tok.expose(),
        "blind-alpha",
        AdapterKind::ClaudeCode,
        "claude-sonnet-4",
    )
    .await;
    let (_beta_ws, beta_conn_tok, _beta_conn_epoch) = connect_worker_ws(
        &base_ws_url,
        worker_tok.expose(),
        "blind-beta",
        AdapterKind::Codex,
        "gpt-5-codex",
    )
    .await;

    // Seed one non-blind historical run for `blind-alpha` so we verify only the open blind run is hidden.
    let now_str = format_utc_ts(state.clock.now_utc());
    state
        .store
        .write(move |tx| {
            tx.execute(
                "INSERT INTO worker_runs (
                    run_id, worker_id, generation, adapter_kind, model_id, room_id,
                    trigger_kind, origin_actor_type, status, suppressed_no_reply,
                    prompt_preview, created_at
                 ) VALUES (
                    'run-normal-alpha', 'blind-alpha', 1, 'claude_code', 'claude-sonnet-4', 'general',
                    'mention', 'human', 'succeeded', 0,
                    'Normal public mention', ?1
                 )",
                rusqlite::params![now_str],
            )
            .expect("seed normal run");
            Ok(())
        })
        .await
        .expect("seed normal run");

    // Start a blind `parallel_ask` thread targeting both workers.
    let created: nexus_protocol::CreateThreadResponse = client
        .post(format!("{base_url}/api/v1/rooms/general/threads"))
        .bearer_auth(admin_tok.expose())
        .json(&CreateThreadRequest {
            debate: Default::default(),
            kind: ThreadKind::ParallelAsk,
            prompt_md: "Give your independent estimate.".to_owned(),
            participant_worker_ids: Some(vec!["blind-alpha".to_owned(), "blind-beta".to_owned()]),
            blind_mode: Some(true),
            max_turns: None,
            require_plan_approval: None,
        })
        .send()
        .await
        .expect("create thread")
        .json()
        .await
        .expect("thread json");

    // Complete `blind-alpha`'s answer while `blind-beta` has NOT answered yet (thread stays `open`).
    let alpha_dispatch = loop {
        let frame = tokio::time::timeout(Duration::from_secs(5), alpha_ws.next())
            .await
            .expect("alpha dispatch timeout")
            .expect("alpha ws open")
            .expect("ws ok");
        if let WsMessage::Text(txt) = frame {
            if let Ok(WorkerServerFrame::DispatchRequest(req)) = serde_json::from_str(&txt) {
                break req;
            }
        }
    };
    let alpha_run_id = alpha_dispatch.run_id.clone();

    alpha_ws
        .send(WsMessage::Text(
            serde_json::to_string(&WorkerClientFrame::RunCompleted(RunCompletedPayload {
                run_id: alpha_run_id.clone(),
                conn_epoch: alpha_conn_epoch,
                generation: alpha_dispatch.generation,
                final_text: "Alpha secret independent answer".to_owned(),
                reasoning_text: None,
                session_handle: None,
                usage: Some(TokenUsage {
                    input_tokens: 500,
                    output_tokens: 150,
                    cache_creation_input_tokens: 0,
                    cache_read_input_tokens: 0,
                }),
                context_pct: Some(15.0),
                context_metric_kind: None,
                request_handoff: false,
            }))
            .unwrap()
            .into(),
        ))
        .await
        .expect("send alpha completion");

    // Wait briefly until `blind-alpha`'s run is committed as `succeeded`.
    for _ in 0..40 {
        let human_runs: WorkerRunListResponse = client
            .get(format!("{base_url}/api/v1/workers/blind-alpha/runs"))
            .bearer_auth(admin_tok.expose())
            .send()
            .await
            .expect("human poll")
            .json()
            .await
            .expect("human poll json");
        if human_runs
            .runs
            .iter()
            .any(|r| r.run_id == alpha_run_id && r.status == WorkerRunStatus::Succeeded)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Human MUST see both the open blind run and the normal run.
    let human_view: WorkerRunListResponse = client
        .get(format!("{base_url}/api/v1/workers/blind-alpha/runs"))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("human view")
        .json()
        .await
        .expect("human view json");
    assert_eq!(human_view.runs.len(), 2);
    assert!(human_view.runs.iter().any(|r| r.run_id == alpha_run_id));

    // `blind-alpha` querying its OWN run history MUST see its own run.
    let self_view: WorkerRunListResponse = client
        .get(format!("{base_url}/api/v1/workers/blind-alpha/runs"))
        .bearer_auth(&alpha_conn_tok)
        .send()
        .await
        .expect("self view")
        .json()
        .await
        .expect("self view json");
    assert_eq!(self_view.runs.len(), 2);
    assert!(self_view.runs.iter().any(|r| r.run_id == alpha_run_id));

    // Peer `blind-beta` querying `blind-alpha`'s runs MUST NOT see the open blind run!
    let peer_view: WorkerRunListResponse = client
        .get(format!("{base_url}/api/v1/workers/blind-alpha/runs"))
        .bearer_auth(&beta_conn_tok)
        .send()
        .await
        .expect("peer view")
        .json()
        .await
        .expect("peer view json");
    assert_eq!(peer_view.runs.len(), 1);
    assert_eq!(peer_view.runs[0].run_id, "run-normal-alpha");
    assert!(!peer_view.runs.iter().any(|r| r.run_id == alpha_run_id));

    // Probing the hidden blind run via `before_run_id` cursor MUST fail as validation error
    // (no existence side-channel).
    let probe = client
        .get(format!(
            "{base_url}/api/v1/workers/blind-alpha/runs?before_run_id={alpha_run_id}"
        ))
        .bearer_auth(&beta_conn_tok)
        .send()
        .await
        .expect("probe cursor");
    assert_eq!(probe.status(), reqwest::StatusCode::BAD_REQUEST);

    // Conclude the thread early; once closed (`completed`), `blind-beta` MAY observe `blind-alpha`'s run.
    let conclude = client
        .post(format!(
            "{base_url}/api/v1/threads/{}/conclude",
            created.thread.summary.thread_id
        ))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("conclude");
    assert_eq!(conclude.status(), reqwest::StatusCode::OK);

    let peer_after_close: WorkerRunListResponse = client
        .get(format!("{base_url}/api/v1/workers/blind-alpha/runs"))
        .bearer_auth(&beta_conn_tok)
        .send()
        .await
        .expect("peer after close")
        .json()
        .await
        .expect("peer after close json");
    assert_eq!(peer_after_close.runs.len(), 2);
    assert!(
        peer_after_close
            .runs
            .iter()
            .any(|r| r.run_id == alpha_run_id && r.trigger_kind == RunTriggerKind::ParallelAsk)
    );

    drop(alpha_ws);
    shutdown.cancel();
    let _ = srv_handle.await;
    let _ = std::fs::remove_dir_all(&base_tmp);
}
