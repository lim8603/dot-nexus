//! Hub-side `WS /ws/worker` protocol, authentication, conflict/takeover, generation guard,
//! cancellation guard, and lock promotion integration tests (`TASK-009`).

use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use nexus_core::domain::model::{ActorContext, HubConfig};
use nexus_core::infra::store::HubStore;
use nexus_core::{AppState, BoundHubServer, build_router};
use nexus_protocol::ws::{
    RunCompletedPayload, UiServerFrame, WorkerClientFrame, WorkerHeartbeatPayload,
    WorkerRegisterPayload, WorkerServerFrame,
};
use nexus_protocol::{
    AcquireLockRequest, AdapterKind, ContextMetricKind, ErrorCode, HumanRole, KillSwitchRequest,
    KillSwitchScope, PostMessageRequest, ReleaseLockRequest, SecretToken, ThreadDetailResponse,
    ThreadResponseStatus, ThreadStatus, WorkerListResponse, WorkerMode, WorkerRunStatus,
    WorkerStatus, new_uuid_v7,
};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_util::sync::CancellationToken;

fn make_temp_nexus_dir(prefix: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("{prefix}-{}", new_uuid_v7()))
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
    auth_enabled: bool,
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
        auth_enabled,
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

fn sample_register(worker_id: &str, instance_id: &str) -> WorkerRegisterPayload {
    WorkerRegisterPayload {
        worker_id: worker_id.to_owned(),
        display_name: format!("Worker {worker_id}"),
        mode: WorkerMode::Daemon,
        adapter_kind: AdapterKind::ClaudeCode,
        model_id: "claude-sonnet-4-6".to_owned(),
        supports_readonly_plan: true,
        host_name: "test-host".to_owned(),
        os_arch: "windows/x86_64".to_owned(),
        worktree_path: Some("/tmp/wt".to_owned()),
        instance_id: instance_id.to_owned(),
        takeover_ticket: None,
        active_run_ids: Vec::new(),
    }
}

#[tokio::test]
async fn blind_parallel_ask_keeps_failures_private_and_publishes_committed_terminal_events() {
    let dir = make_temp_nexus_dir("dot-nexus-ask-terminal");
    let (state, http_base, ws_url, admin_token, worker_token, shutdown, server) =
        start_test_hub(dir, true).await;
    let admin_token = admin_token.unwrap();
    let worker_token = worker_token.unwrap();
    let client = reqwest::Client::new();
    let mut ui_req = ws_url
        .replace("/ws/worker", "/ws/ui")
        .into_client_request()
        .unwrap();
    ui_req.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", admin_token.expose()).parse().unwrap(),
    );
    let (mut ui, _) = tokio_tungstenite::connect_async(ui_req).await.unwrap();
    let mut workers = Vec::new();
    for id in ["ask-alpha", "ask-beta"] {
        let mut request = ws_url.as_str().into_client_request().unwrap();
        request.headers_mut().insert(
            "Authorization",
            format!("Bearer {}", worker_token.expose()).parse().unwrap(),
        );
        let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();
        send_worker_frame(
            &mut socket,
            &WorkerClientFrame::Register(sample_register(id, id)),
        )
        .await;
        let WorkerServerFrame::Registered(session) = next_worker_frame(&mut socket).await else {
            panic!("expected worker registration");
        };
        workers.push((socket, session));
    }
    let (mut beta, beta_session) = workers.pop().unwrap();
    let (mut alpha, alpha_session) = workers.pop().unwrap();

    for disconnect in [false, true] {
        let created: nexus_protocol::CreateThreadResponse = client
            .post(format!("{http_base}/api/v1/rooms/general/threads"))
            .bearer_auth(admin_token.expose())
            .json(&serde_json::json!({ "kind": "parallel_ask", "prompt_md": "Shared question" }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let thread_id = created.thread.summary.thread_id;
        let WorkerServerFrame::DispatchRequest(alpha_run) = next_worker_frame(&mut alpha).await
        else {
            panic!("expected Alpha dispatch");
        };
        let WorkerServerFrame::DispatchRequest(beta_run) = next_worker_frame(&mut beta).await
        else {
            panic!("expected Beta dispatch");
        };
        send_worker_frame(
            &mut alpha,
            &WorkerClientFrame::RunFailed {
                run_id: alpha_run.run_id,
                conn_epoch: alpha_session.conn_epoch,
                generation: alpha_run.generation,
                error_message: "Private adapter failure".to_owned(),
            },
        )
        .await;
        assert!(matches!(
            next_worker_frame(&mut alpha).await,
            WorkerServerFrame::RunAcked(ack) if ack.status == WorkerRunStatus::Failed
        ));
        let detail_url = format!("{http_base}/api/v1/threads/{thread_id}");
        let human: ThreadDetailResponse = client
            .get(&detail_url)
            .bearer_auth(admin_token.expose())
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(
            human.messages.is_empty(),
            "new failures belong in participant progress"
        );
        assert_eq!(
            human.thread.participants[0].response_status,
            ThreadResponseStatus::Failed
        );
        assert_eq!(
            human.thread.participants[0].error_message.as_deref(),
            Some("Private adapter failure")
        );

        // A database written before the fix can already contain a public system notice.
        let legacy_thread = thread_id.clone();
        state
            .store
            .write(move |tx| {
                tx.execute(
                    "INSERT INTO messages (message_id, room_id, thread_id, sender_type, sender_id,
                                       kind, body_md, created_at)
                 VALUES (?1, 'general', ?2, 'system', 'system', 'system_event',
                         'Worker @ask-alpha failed to answer.', '2026-12-08T00:00:00Z')",
                    rusqlite::params![new_uuid_v7(), legacy_thread],
                )
                .unwrap();
                Ok(())
            })
            .await
            .unwrap();
        let peer: ThreadDetailResponse = client
            .get(&detail_url)
            .bearer_auth(beta_session.conn_token.expose())
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(peer.messages.is_empty());
        assert_eq!(
            peer.thread.participants[0].response_status,
            ThreadResponseStatus::Pending
        );
        assert!(peer.thread.participants[0].error_message.is_none());
        for query in [
            format!("thread_id={thread_id}"),
            "include_threads=true".to_owned(),
        ] {
            let page: nexus_protocol::MessageListResponse = client
                .get(format!("{http_base}/api/v1/rooms/general/messages?{query}"))
                .bearer_auth(beta_session.conn_token.expose())
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            assert!(!page.messages.iter().any(|message| {
                message.thread_id.as_deref() == Some(thread_id.as_str())
                    && message.body_md.contains("failed to answer")
            }));
        }

        let expected_status = if disconnect {
            // Simulate a failed transaction before letting the actual disconnect take effect.
            let mut events = state.events.subscribe_events().unwrap();
            let rolled_back = state
                .store
                .write(|tx| {
                    tx.execute(
                        "UPDATE workers SET status = 'offline' WHERE worker_id = 'ask-beta'",
                        [],
                    )
                    .unwrap();
                    Err::<(), _>(nexus_protocol::DomainError::validation("test rollback"))
                })
                .await;
            assert!(rolled_back.is_err());
            assert!(events.try_recv().is_err());
            beta.close(None).await.unwrap();
            WorkerRunStatus::Failed
        } else {
            send_worker_frame(
                &mut beta,
                &WorkerClientFrame::RunCompleted(RunCompletedPayload {
                    run_id: beta_run.run_id.clone(),
                    conn_epoch: beta_session.conn_epoch,
                    generation: beta_run.generation,
                    final_text: "Beta answer".to_owned(),
                    reasoning_text: None,
                    session_handle: None,
                    usage: None,
                    context_pct: None,
                    context_metric_kind: None,
                    request_handoff: false,
                }),
            )
            .await;
            assert!(matches!(
                next_worker_frame(&mut beta).await,
                WorkerServerFrame::RunAcked(_)
            ));
            WorkerRunStatus::Succeeded
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut run_published = false;
            while let Some(frame) = ui.next().await {
                if let WsMessage::Text(text) = frame.unwrap() {
                    match serde_json::from_str::<UiServerFrame>(&text).unwrap() {
                        UiServerFrame::WorkerRunUpdated(run)
                            if run.run_id == beta_run.run_id && run.status == expected_status =>
                        {
                            run_published = true;
                        }
                        UiServerFrame::ThreadUpdated(thread) if thread.thread_id == thread_id => {
                            assert!(
                                run_published,
                                "the terminal run must precede thread completion"
                            );
                            assert_eq!(thread.status, ThreadStatus::Completed);
                            return;
                        }
                        _ => {}
                    }
                }
            }
            panic!("UI socket closed before publishing thread completion");
        })
        .await
        .expect("missing terminal Parallel Ask events");
    }
    alpha.close(None).await.unwrap();
    ui.close(None).await.unwrap();
    shutdown.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn human_chair_can_end_rounds_and_pin_a_single_conclusion() {
    let (state, base, _, admin, _, shutdown, server) =
        start_test_hub(make_temp_nexus_dir("dot-nexus-chair"), true).await;
    let admin = admin.unwrap();
    state.store.write(|tx|{
        for id in ["offline-a","offline-b"] {
            tx.execute("INSERT INTO workers(worker_id,display_name,mode,adapter_kind,model_id,host_name,os_arch,status,last_heartbeat_at,updated_at)
                VALUES (?1,?1,'daemon','openai_compatible','test','host','arch','offline','now','now')",[id]).map_err(nexus_core::infra::store::map_sqlite_error)?;
        }
        Ok(())
    }).await.unwrap();
    let client = reqwest::Client::new();
    let post = |url: &str| client.post(url).bearer_auth(admin.expose());
    let created:nexus_protocol::CreateThreadResponse=post(&format!("{base}/api/v1/rooms/general/threads"))
        .json(&serde_json::json!({"kind":"debate","prompt_md":"Choose","participant_worker_ids":["offline-a","offline-b"]}))
        .send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    let config = created.thread.summary.debate.unwrap();
    assert_eq!((config.max_rounds, config.time_limit_sec), (3, 300));
    let id = created.thread.summary.thread_id;
    let url = format!("{base}/api/v1/threads/{id}/conclude");
    let member: nexus_protocol::HumanWithTokenResponse = post(&format!("{base}/api/v1/admin/humans"))
        .json(&serde_json::json!({"human_id":"other-member","display_name":"Other member","role":"member"}))
        .send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    let before = state
        .orchestrator
        .read_thread(&admin_actor(), &id)
        .await
        .unwrap();
    for body in [
        "",
        "{",
        r#"{"summary_md":"Plan","conclusion_md":"Option B"}"#,
    ] {
        let response = client
            .post(&url)
            .bearer_auth(member.token.expose())
            .header("content-type", "application/json")
            .body(body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::FORBIDDEN);
    }
    let after = state
        .orchestrator
        .read_thread(&admin_actor(), &id)
        .await
        .unwrap();
    assert!(matches!(
        after.thread.summary.status,
        ThreadStatus::Executing | ThreadStatus::Summarizing
    ));
    assert!(
        after
            .thread
            .summary
            .debate
            .unwrap()
            .conclusion_message_id
            .is_none()
    );
    assert_eq!(after.messages.len(), before.messages.len());
    let summary: nexus_protocol::ThreadSummary = post(&url)
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(summary.status, ThreadStatus::Summarizing);
    assert!(summary.debate.unwrap().summary_deadline_at.is_some());
    let mut pinned = None;
    for conclusion in ["Option A", "A retry cannot replace the pin"] {
        let summary: nexus_protocol::ThreadSummary = post(&url)
            .json(&serde_json::json!({"summary_md":"Plan","conclusion_md":conclusion}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(summary.status, ThreadStatus::Completed);
        let current = summary.debate.unwrap().conclusion_message_id.unwrap();
        assert_eq!(&current, pinned.get_or_insert(current.clone()));
    }
    let detail = state
        .orchestrator
        .read_thread(&admin_actor(), &id)
        .await
        .unwrap();
    assert_eq!(detail.messages.len(), 1);
    assert!(detail.messages[0].body_md.contains("Option A"));
    assert_eq!(
        detail.messages[0].sender_type,
        nexus_protocol::SenderType::Human
    );
    assert_eq!(detail.messages[0].sender_id, "admin");
    shutdown.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn debate_shares_rounds_and_reserves_exactly_one_moderator_call() {
    let (state, base, ws_url, admin, token, shutdown, server) =
        start_test_hub(make_temp_nexus_dir("dot-nexus-debate"), true).await;
    let admin = admin.unwrap();
    let token = token.unwrap();
    let client = reqwest::Client::new();
    let mut workers = Vec::new();
    for id in ["chair", "speaker"] {
        let mut req = ws_url.as_str().into_client_request().unwrap();
        req.headers_mut().insert(
            "Authorization",
            format!("Bearer {}", token.expose()).parse().unwrap(),
        );
        let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
        send_worker_frame(
            &mut ws,
            &WorkerClientFrame::Register(sample_register(id, id)),
        )
        .await;
        let WorkerServerFrame::Registered(reg) = next_worker_frame(&mut ws).await else {
            panic!("expected registration")
        };
        workers.push((ws, reg));
    }
    let create = |rounds: u32| {
        client.post(format!("{base}/api/v1/rooms/general/threads")).bearer_auth(admin.expose())
        .json(&serde_json::json!({"kind":"debate","prompt_md":"Pick a strategy","moderator_id":"chair",
            "max_rounds":rounds,"participant_worker_ids":["chair","speaker"],"completion_criteria":"Include costs"}))
    };
    assert_eq!(create(21).send().await.unwrap().status(), 400);
    let respond = |run: nexus_protocol::ws::DispatchRequestPayload, conn_epoch, text: &str| {
        WorkerClientFrame::RunCompleted(RunCompletedPayload {
            run_id: run.run_id,
            conn_epoch,
            generation: run.generation,
            final_text: text.to_owned(),
            reasoning_text: None,
            session_handle: None,
            usage: None,
            context_pct: None,
            context_metric_kind: None,
            request_handoff: false,
        })
    };
    for (fallback, direct) in [(false, false), (true, false), (false, true)] {
        let created: nexus_protocol::CreateThreadResponse = create(2)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let id = created.thread.summary.thread_id;
        assert_eq!(created.thread.summary.debate.unwrap().current_round, 1);
        let url = format!("{base}/api/v1/threads/{id}");
        let denied = client
            .post(format!("{url}/conclude"))
            .bearer_auth(workers[1].1.conn_token.expose())
            .send()
            .await
            .unwrap();
        assert_eq!(denied.status(), 403);
        for round in 1..=2 {
            for (ws, reg) in &mut workers {
                let WorkerServerFrame::DispatchRequest(run) = next_worker_frame(ws).await else {
                    panic!("expected turn")
                };
                assert!(run.prompt_md.contains(&format!("Round {round} of 2")));
                assert!(run.prompt_md.contains("Include costs"));
                if round == 2 {
                    assert!(run.recent_context.len() >= 2);
                }
                send_worker_frame(ws, &respond(run, reg.conn_epoch, "Compare costs @chair")).await;
                assert!(matches!(
                    next_worker_frame(ws).await,
                    WorkerServerFrame::RunAcked(_)
                ));
            }
        }
        let (ws, reg) = &mut workers[0];
        let WorkerServerFrame::DispatchRequest(run) = next_worker_frame(ws).await else {
            panic!("expected conclusion")
        };
        assert!(run.prompt_md.contains("nexus-conclude"));
        let run_id = run.run_id.clone();
        let report = serde_json::json!({
            "summary_md": "Cost review\n```rust\nlet cost = 1;\n```",
            "conclusion_md": "Plan A",
        });
        if direct {
            client
                .post(format!("{url}/conclude"))
                .bearer_auth(reg.conn_token.expose())
                .json(&report)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
        }
        let output = if fallback {
            "Unstructured notes".to_owned()
        } else {
            format!("```nexus-conclude\n{report}\n```")
        };
        send_worker_frame(ws, &respond(run, reg.conn_epoch, &output)).await;
        assert!(matches!(
            next_worker_frame(ws).await,
            WorkerServerFrame::RunAcked(_)
        ));
        state.dispatch.tick_debates().await.unwrap();
        state.dispatch.tick_debates().await.unwrap();
        let detail: ThreadDetailResponse = client
            .get(&url)
            .bearer_auth(admin.expose())
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(detail.thread.summary.status, ThreadStatus::Completed);
        assert_eq!(
            detail
                .debate_rounds
                .iter()
                .map(Vec::len)
                .collect::<Vec<_>>(),
            vec![2, 2]
        );
        let info = detail.thread.summary.debate.unwrap();
        assert_eq!(info.conclusion_fallback, fallback);
        let pin = info.conclusion_message_id.unwrap();
        assert_eq!(detail.messages.len(), 5);
        assert!(detail.messages.iter().any(|m| {
            m.message_id == pin
                && m.sender_id == "chair"
                && m.sender_type == nexus_protocol::SenderType::Worker
                && !m.body_md.contains("nexus-conclude")
                && m.body_md
                    .contains(if fallback { "Warning" } else { "Plan A" })
        }));
        let result: (String, String) = state
            .store
            .read(move |db| {
                db.query_row(
                    "SELECT status,result_message_id FROM worker_runs WHERE run_id=?1",
                    [run_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .map_err(nexus_core::infra::store::map_sqlite_error)
            })
            .await
            .unwrap();
        assert_eq!(result, ("succeeded".into(), pin));
        let calls: i64 = state
            .store
            .read(move |db| {
                db.query_row(
                    "SELECT count(*) FROM worker_runs WHERE thread_id=?1",
                    [id],
                    |r| r.get(0),
                )
                .map_err(nexus_core::infra::store::map_sqlite_error)
            })
            .await
            .unwrap();
        assert_eq!(calls, 5);
    }
    drop(workers);
    shutdown.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn debate_mcp_participant_continues_after_peer_disconnects() {
    let (state, base, ws_url, admin, token, shutdown, server) =
        start_test_hub(make_temp_nexus_dir("dot-nexus-debate-mcp"), true).await;
    let admin = admin.unwrap();
    let token = token.unwrap();
    let client = reqwest::Client::new();
    let mut workers = Vec::new();
    for (id, mode) in [
        ("mcp-speaker", WorkerMode::McpOnly),
        ("peer", WorkerMode::Daemon),
    ] {
        let mut request = ws_url.as_str().into_client_request().unwrap();
        request.headers_mut().insert(
            "Authorization",
            format!("Bearer {}", token.expose()).parse().unwrap(),
        );
        let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();
        let mut registration = sample_register(id, id);
        registration.mode = mode;
        send_worker_frame(&mut socket, &WorkerClientFrame::Register(registration)).await;
        let WorkerServerFrame::Registered(session) = next_worker_frame(&mut socket).await else {
            panic!("expected registration")
        };
        workers.push((socket, session));
    }
    let (mut peer, _) = workers.pop().unwrap();
    let (mcp_socket, mcp) = workers.pop().unwrap();
    let created: nexus_protocol::CreateThreadResponse = client.post(format!("{base}/api/v1/rooms/general/threads"))
        .bearer_auth(admin.expose())
        .json(&serde_json::json!({"kind":"debate","prompt_md":"Discuss","participant_worker_ids":["mcp-speaker","peer"],"moderator_id":"mcp-speaker","moderator_type":"worker","max_rounds":2}))
        .send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    let id = created.thread.summary.thread_id;
    assert!(matches!(
        next_worker_frame(&mut peer).await,
        WorkerServerFrame::DispatchRequest(_)
    ));
    peer.close(None).await.unwrap();
    drop(peer);
    let post_answer = |body: &str| {
        client
            .post(format!("{base}/api/v1/rooms/general/messages"))
            .bearer_auth(mcp.conn_token.expose())
            .json(&serde_json::json!({"body_md":body,"thread_id":id}))
    };
    post_answer("MCP first round")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    for _ in 0..50 {
        state.dispatch.tick_debates().await.unwrap();
        let detail = state
            .orchestrator
            .read_thread(&admin_actor(), &id)
            .await
            .unwrap();
        if detail.thread.summary.debate.unwrap().current_round == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    post_answer("MCP second round")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    for _ in 0..50 {
        state.dispatch.tick_debates().await.unwrap();
        if state
            .orchestrator
            .read_thread(&admin_actor(), &id)
            .await
            .unwrap()
            .thread
            .summary
            .status
            == ThreadStatus::Summarizing
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let detail = state
        .orchestrator
        .read_thread(&admin_actor(), &id)
        .await
        .unwrap();
    assert_eq!(detail.thread.summary.status, ThreadStatus::Summarizing);
    let final_report: nexus_protocol::MessageDto = post_answer(
        "```nexus-conclude\n{\"summary_md\":\"MCP summary\",\"conclusion_md\":\"Continue\"}\n```",
    )
    .send()
    .await
    .unwrap()
    .error_for_status()
    .unwrap()
    .json()
    .await
    .unwrap();
    let detail = state
        .orchestrator
        .read_thread(&admin_actor(), &id)
        .await
        .unwrap();
    assert_eq!(detail.thread.summary.status, ThreadStatus::Completed);
    assert_eq!(
        detail
            .thread
            .summary
            .debate
            .unwrap()
            .conclusion_message_id
            .as_deref(),
        Some(final_report.message_id.as_str())
    );
    assert_eq!(detail.messages.len(), 3);
    assert_eq!(final_report.sender_id, "mcp-speaker");
    assert!(final_report.body_md.contains("MCP summary"));
    assert!(!final_report.body_md.contains("nexus-conclude"));
    let stored: (String, String) = state.store.read(move |db| {
        db.query_row("SELECT p.role,r.status FROM thread_participants p JOIN worker_runs r USING(thread_id,worker_id)
          WHERE r.thread_id=?1 AND r.result_message_id=?2", [id, final_report.message_id], |row| Ok((row.get(0)?,row.get(1)?)))
            .map_err(nexus_core::infra::store::map_sqlite_error)
    }).await.unwrap();
    assert_eq!(stored, ("moderator".into(), "succeeded".into()));
    assert!(
        detail
            .messages
            .iter()
            .any(|m| m.body_md == "MCP first round")
    );
    assert!(
        detail
            .messages
            .iter()
            .any(|m| m.body_md == "MCP second round")
    );
    assert_eq!(
        detail
            .debate_rounds
            .iter()
            .map(Vec::len)
            .collect::<Vec<_>>(),
        vec![1, 1]
    );
    drop(mcp_socket);
    shutdown.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn debate_rejects_worker_result_after_deadline() {
    let (state, base, ws_url, admin, token, shutdown, server) =
        start_test_hub(make_temp_nexus_dir("dot-nexus-debate-late"), true).await;
    let admin = admin.unwrap();
    let token = token.unwrap();
    let mut workers = Vec::new();
    for id in ["late-a", "late-b"] {
        let mut request = ws_url.as_str().into_client_request().unwrap();
        request.headers_mut().insert(
            "Authorization",
            format!("Bearer {}", token.expose()).parse().unwrap(),
        );
        let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();
        send_worker_frame(
            &mut socket,
            &WorkerClientFrame::Register(sample_register(id, id)),
        )
        .await;
        let WorkerServerFrame::Registered(session) = next_worker_frame(&mut socket).await else {
            panic!("expected registration")
        };
        workers.push((socket, session));
    }
    let client = reqwest::Client::new();
    let created: nexus_protocol::CreateThreadResponse = client.post(format!("{base}/api/v1/rooms/general/threads"))
        .bearer_auth(admin.expose())
        .json(&serde_json::json!({"kind":"debate","prompt_md":"Discuss","participant_worker_ids":["late-a","late-b"],"max_rounds":1}))
        .send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    let id = created.thread.summary.thread_id;
    let (socket, session) = &mut workers[0];
    let WorkerServerFrame::DispatchRequest(run) = next_worker_frame(socket).await else {
        panic!("expected dispatch")
    };
    let db_id = id.clone();
    state
        .store
        .write(move |tx| {
            tx.execute(
                "UPDATE threads SET deadline_at='2000-01-01T00:00:00.000Z' WHERE thread_id=?1",
                [db_id],
            )
            .map_err(nexus_core::infra::store::map_sqlite_error)
        })
        .await
        .unwrap();
    send_worker_frame(
        socket,
        &WorkerClientFrame::RunCompleted(RunCompletedPayload {
            run_id: run.run_id,
            conn_epoch: session.conn_epoch,
            generation: run.generation,
            final_text: "late debate answer".into(),
            reasoning_text: None,
            session_handle: None,
            usage: None,
            context_pct: None,
            context_metric_kind: None,
            request_handoff: false,
        }),
    )
    .await;
    loop {
        match next_worker_frame(socket).await {
            WorkerServerFrame::DispatchCancel(_) => continue,
            WorkerServerFrame::Error(error) => {
                assert_eq!(error.code, ErrorCode::ErrRunCancelled);
                break;
            }
            other => panic!("expected cancellation error, got {other:?}"),
        }
    }
    state.dispatch.tick_debates().await.unwrap();
    let detail = state
        .orchestrator
        .read_thread(&admin_actor(), &id)
        .await
        .unwrap();
    assert_eq!(detail.thread.summary.status, ThreadStatus::TimedOut);
    assert!(
        detail
            .messages
            .iter()
            .all(|m| m.body_md != "late debate answer")
    );
    drop(workers);
    shutdown.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn parallel_ask_dispatches_and_only_releases_peer_answers_at_conclusion() {
    let dir = make_temp_nexus_dir("dot-nexus-parallel-ask");
    let (state, http_base, ws_url, admin_token, worker_token, shutdown, server) =
        start_test_hub(dir, true).await;
    let admin_token = admin_token.unwrap();
    let worker_token = worker_token.unwrap();
    let client = reqwest::Client::new();
    #[cfg(feature = "embedded-ui")]
    {
        let page = client
            .get(&http_base)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .text()
            .await
            .unwrap();
        let script = page
            .split("src=\"/assets/")
            .nth(1)
            .unwrap()
            .split('"')
            .next()
            .unwrap();
        let bundle = client
            .get(format!("{http_base}/assets/{script}"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(bundle.contains("Open Parallel Ask"));
    }
    let mut workers = Vec::new();
    for id in ["ask-alpha", "ask-beta", "ask-offline"] {
        let mut req = ws_url.as_str().into_client_request().unwrap();
        req.headers_mut().insert(
            "Authorization",
            format!("Bearer {}", worker_token.expose()).parse().unwrap(),
        );
        let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
        send_worker_frame(
            &mut ws,
            &WorkerClientFrame::Register(sample_register(id, id)),
        )
        .await;
        let WorkerServerFrame::Registered(registration) = next_worker_frame(&mut ws).await else {
            panic!("expected worker registration");
        };
        workers.push((ws, registration));
    }
    let (mut offline, _) = workers.pop().unwrap();
    offline.close(None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let workers = state.worker.list_workers(&admin_actor()).await.unwrap();
            if workers.iter().any(|worker| {
                worker.worker_id == "ask-offline" && worker.status == WorkerStatus::Offline
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();
    let (mut beta, beta_session) = workers.pop().unwrap();
    let (mut alpha, alpha_session) = workers.pop().unwrap();

    // Keep Beta busy so its question payload is assembled after Alpha answers.
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "Hold this slot @ask-beta".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .unwrap();
    let WorkerServerFrame::DispatchRequest(busy) = next_worker_frame(&mut beta).await else {
        panic!("expected dispatch occupying Beta");
    };
    let created: nexus_protocol::CreateThreadResponse = client
        .post(format!("{http_base}/api/v1/rooms/general/threads"))
        .bearer_auth(admin_token.expose())
        .json(&serde_json::json!({
            "kind": "parallel_ask", "prompt_md": "Shared question",
            "participant_worker_ids": ["ask-alpha", "ask-beta", "ask-offline"]
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = &created.thread.summary.thread_id;
    assert!(created.thread.blind_mode);
    assert_eq!(created.thread.summary.status, ThreadStatus::Open);
    let offline = created
        .thread
        .participants
        .iter()
        .find(|p| p.worker_id == "ask-offline")
        .unwrap();
    assert_eq!(offline.response_status, ThreadResponseStatus::Failed);
    assert!(offline.error_message.is_some());
    let WorkerServerFrame::DispatchRequest(alpha_run) = next_worker_frame(&mut alpha).await else {
        panic!("expected question dispatch");
    };
    assert_eq!(alpha_run.thread_id.as_deref(), Some(id.as_str()));
    assert!(alpha_run.blind_mode);
    assert_eq!(alpha_run.prompt_md, "Shared question");

    let response = |run: &nexus_protocol::ws::DispatchRequestPayload, conn_epoch, text: &str| {
        WorkerClientFrame::RunCompleted(RunCompletedPayload {
            run_id: run.run_id.clone(),
            conn_epoch,
            generation: run.generation,
            final_text: text.to_owned(),
            reasoning_text: None,
            session_handle: None,
            usage: None,
            context_pct: None,
            context_metric_kind: None,
            request_handoff: false,
        })
    };
    send_worker_frame(
        &mut alpha,
        &response(&alpha_run, alpha_session.conn_epoch, "Private Alpha answer"),
    )
    .await;
    assert!(matches!(next_worker_frame(&mut alpha).await,
        WorkerServerFrame::RunAcked(ack) if ack.status == WorkerRunStatus::Succeeded));
    let detail = |token: &SecretToken| {
        client
            .get(format!("{http_base}/api/v1/threads/{id}"))
            .bearer_auth(token.expose())
    };
    let human: ThreadDetailResponse = detail(&admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let peer: ThreadDetailResponse = detail(&beta_session.conn_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(human.messages[0].body_md, "Private Alpha answer");
    assert!(peer.messages.is_empty());
    assert_eq!(peer.root_message.unwrap().body_md, "Shared question");

    send_worker_frame(
        &mut beta,
        &response(&busy, beta_session.conn_epoch, "finished busy slot"),
    )
    .await;
    let beta_run = loop {
        match next_worker_frame(&mut beta).await {
            WorkerServerFrame::RunAcked(_) => {}
            WorkerServerFrame::DispatchRequest(run) => break run,
            other => panic!("unexpected worker frame: {other:?}"),
        }
    };
    assert_eq!(beta_run.thread_id.as_deref(), Some(id.as_str()));
    assert!(beta_run.blind_mode);
    assert!(beta_run.recent_context.is_empty());

    // Concluding releases existing answers while cancelling the outstanding run in the worker FIFO.
    let concluded: nexus_protocol::ThreadSummary = client
        .post(format!("{http_base}/api/v1/threads/{id}/conclude"))
        .bearer_auth(admin_token.expose())
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(concluded.status, ThreadStatus::Completed);
    assert!(matches!(next_worker_frame(&mut beta).await,
        WorkerServerFrame::DispatchCancel(cancel) if cancel.run_id == beta_run.run_id));
    let released: ThreadDetailResponse = detail(&beta_session.conn_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(released.messages[0].body_md, "Private Alpha answer");
    assert_eq!(
        released
            .thread
            .participants
            .iter()
            .find(|p| p.worker_id == "ask-beta")
            .unwrap()
            .response_status,
        ThreadResponseStatus::Cancelled
    );

    let next: nexus_protocol::CreateThreadResponse = client
        .post(format!("{http_base}/api/v1/rooms/general/threads"))
        .bearer_auth(admin_token.expose())
        .json(&serde_json::json!({ "kind": "parallel_ask", "prompt_md": "Second question" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let WorkerServerFrame::DispatchRequest(alpha_run) = next_worker_frame(&mut alpha).await else {
        panic!("expected second dispatch to Alpha");
    };
    assert!(matches!(
        next_worker_frame(&mut beta).await,
        WorkerServerFrame::DispatchRequest(_)
    ));
    beta.close(None).await.unwrap();
    let detail_url = format!(
        "{http_base}/api/v1/threads/{}",
        next.thread.summary.thread_id
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let detail: ThreadDetailResponse = client
                .get(&detail_url)
                .bearer_auth(admin_token.expose())
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if detail.thread.participants.iter().any(|p| {
                p.worker_id == "ask-beta" && p.response_status == ThreadResponseStatus::Failed
            }) {
                assert_eq!(detail.thread.summary.status, ThreadStatus::Open);
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();

    state
        .dispatch
        .trigger_kill_switch(
            &admin_actor(),
            KillSwitchRequest {
                scope: KillSwitchScope::Room,
                room_id: Some("general".to_owned()),
                reason: None,
            },
        )
        .await
        .unwrap();
    assert!(matches!(next_worker_frame(&mut alpha).await,
        WorkerServerFrame::DispatchCancel(cancel) if cancel.run_id == alpha_run.run_id));
    let stopped: ThreadDetailResponse = client
        .get(detail_url)
        .bearer_auth(admin_token.expose())
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stopped.thread.summary.status, ThreadStatus::Cancelled);
    assert_eq!(
        stopped.thread.participants[0].response_status,
        ThreadResponseStatus::Cancelled
    );
    assert_eq!(
        stopped.thread.participants[1].response_status,
        ThreadResponseStatus::Failed
    );

    alpha.close(None).await.unwrap();
    shutdown.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn ws_worker_enforces_token_isolation_dedicated_tokens_and_dnx_c_scope() {
    let dir = make_temp_nexus_dir("dot-nexus-worker-auth");
    let (state, http_base, ws_url, admin_tok, worker_tok, shutdown, server_handle) =
        start_test_hub(dir.clone(), true).await;
    let admin_tok = admin_tok.expect("admin token");
    let cluster_tok = worker_tok.expect("cluster worker token");

    // 1. Query-string `?token=...` MUST be rejected.
    let bad_query = format!("{ws_url}?token={}", cluster_tok.expose())
        .into_client_request()
        .expect("bad query req");
    assert!(
        tokio_tungstenite::connect_async(bad_query).await.is_err(),
        "WS /ws/worker must reject ?token= query param"
    );

    // 2. Missing Authorization header MUST be rejected (401).
    let no_auth_req = ws_url.as_str().into_client_request().expect("no auth req");
    assert!(
        tokio_tungstenite::connect_async(no_auth_req).await.is_err(),
        "WS /ws/worker must reject missing Authorization header"
    );

    // 3. Human token (`dnx_h_`) MUST be rejected on WS /ws/worker (401).
    let mut human_req = ws_url.as_str().into_client_request().expect("human req");
    human_req.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", admin_tok.expose()).parse().unwrap(),
    );
    assert!(
        tokio_tungstenite::connect_async(human_req).await.is_err(),
        "WS /ws/worker must reject Human dnx_h_ token"
    );

    // 4. Valid cluster `dnx_w_` token succeeds and mints ephemeral `dnx_c_`.
    let mut ok_req = ws_url.as_str().into_client_request().expect("ok req");
    ok_req.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", cluster_tok.expose()).parse().unwrap(),
    );
    let (mut ws1, _) = tokio_tungstenite::connect_async(ok_req)
        .await
        .expect("connect ws1");
    send_worker_frame(
        &mut ws1,
        &WorkerClientFrame::Register(sample_register("alpha", "inst-1")),
    )
    .await;
    let reg1 = match next_worker_frame(&mut ws1).await {
        WorkerServerFrame::Registered(p) => p,
        other => panic!("expected Registered, got {other:?}"),
    };
    assert_eq!(reg1.conn_epoch, 1);
    assert!(reg1.conn_token.expose().starts_with("dnx_c_"));

    // 5. `dnx_c_` works on shared REST (`GET /api/v1/workers`) and is blocked on `/api/v1/admin/*` (403).
    let client = reqwest::Client::new();
    let workers_resp = client
        .get(format!("{http_base}/api/v1/workers"))
        .bearer_auth(reg1.conn_token.expose())
        .send()
        .await
        .expect("GET /api/v1/workers");
    assert_eq!(workers_resp.status(), reqwest::StatusCode::OK);
    let list: WorkerListResponse = workers_resp.json().await.expect("parse workers");
    assert_eq!(list.workers.len(), 1);
    assert_eq!(list.workers[0].worker_id, "alpha");
    assert_eq!(list.workers[0].status, WorkerStatus::Idle);

    let admin_denied = client
        .post(format!("{http_base}/api/v1/admin/kill-switch"))
        .bearer_auth(reg1.conn_token.expose())
        .json(&KillSwitchRequest {
            scope: KillSwitchScope::Global,
            room_id: None,
            reason: None,
        })
        .send()
        .await
        .expect("admin kill-switch with dnx_c_");
    assert_eq!(admin_denied.status(), reqwest::StatusCode::FORBIDDEN);

    // 6. `dnx_c_` MUST be rejected on WS /ws/worker upgrade (401).
    let mut conn_tok_req = ws_url.as_str().into_client_request().expect("conn tok req");
    conn_tok_req.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", reg1.conn_token.expose())
            .parse()
            .unwrap(),
    );
    assert!(
        tokio_tungstenite::connect_async(conn_tok_req)
            .await
            .is_err(),
        "WS /ws/worker must reject ephemeral dnx_c_ token"
    );

    // 7. Issuing a worker-specific token revokes ws1 (Close 4001), invalidates old `dnx_c_` (409),
    //    rejects cluster token for `alpha`, and accepts the new dedicated `dnx_w_alpha_...` token.
    let dedicated = state
        .auth
        .issue_worker_token(&admin_actor(), "alpha")
        .await
        .expect("issue dedicated token");
    assert_eq!(dedicated.conn_epoch, 2);

    // Old socket receives Close 4001 promptly.
    let closed_frame = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match ws1.next().await {
                Some(Ok(WsMessage::Close(f))) => return f,
                Some(Ok(_)) => continue,
                _ => return None,
            }
        }
    })
    .await
    .expect("ws1 closed on token rotation");
    if let Some(cf) = closed_frame {
        assert_eq!(u16::from(cf.code), 4001);
    }

    // Old `dnx_c_` now yields 409 ERR_STALE_CONNECTION.
    let stale_resp = client
        .get(format!("{http_base}/api/v1/workers"))
        .bearer_auth(reg1.conn_token.expose())
        .send()
        .await
        .expect("stale dnx_c_");
    assert_eq!(stale_resp.status(), reqwest::StatusCode::CONFLICT);

    // Cluster token now fails during `worker.register` for `alpha`.
    let mut cluster_retry = ws_url
        .as_str()
        .into_client_request()
        .expect("cluster retry");
    cluster_retry.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", cluster_tok.expose()).parse().unwrap(),
    );
    let (mut ws_bad, _) = tokio_tungstenite::connect_async(cluster_retry)
        .await
        .expect("upgrade with cluster token");
    send_worker_frame(
        &mut ws_bad,
        &WorkerClientFrame::Register(sample_register("alpha", "inst-2")),
    )
    .await;
    match next_worker_frame(&mut ws_bad).await {
        WorkerServerFrame::Error(e) => assert_eq!(e.code, ErrorCode::ErrUnauthorized),
        other => {
            panic!("expected ErrUnauthorized for cluster token on dedicated worker, got {other:?}")
        }
    }

    // Dedicated token succeeds and increments epoch to 3.
    let mut ded_req = ws_url.as_str().into_client_request().expect("ded req");
    ded_req.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", dedicated.token.expose())
            .parse()
            .unwrap(),
    );
    let (mut ws2, _) = tokio_tungstenite::connect_async(ded_req)
        .await
        .expect("connect with dedicated token");
    send_worker_frame(
        &mut ws2,
        &WorkerClientFrame::Register(sample_register("alpha", "inst-2")),
    )
    .await;
    let reg2 = match next_worker_frame(&mut ws2).await {
        WorkerServerFrame::Registered(p) => p,
        other => panic!("expected Registered with dedicated token, got {other:?}"),
    };
    assert_eq!(reg2.conn_epoch, 3);

    shutdown.cancel();
    let _ = server_handle.await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ws_worker_conflict_takeover_stale_generation_and_cancelled_completion_guards() {
    let dir = make_temp_nexus_dir("dot-nexus-worker-guards");
    let (state, _http_base, ws_url, _admin_tok, worker_tok, shutdown, server_handle) =
        start_test_hub(dir.clone(), true).await;
    let cluster_tok = worker_tok.expect("cluster token");

    let connect_ws = || {
        let mut req = ws_url.as_str().into_client_request().expect("req");
        req.headers_mut().insert(
            "Authorization",
            format!("Bearer {}", cluster_tok.expose()).parse().unwrap(),
        );
        req
    };

    // Connect instance 1 as `beta`.
    let (mut ws1, _) = tokio_tungstenite::connect_async(connect_ws())
        .await
        .expect("ws1");
    send_worker_frame(
        &mut ws1,
        &WorkerClientFrame::Register(sample_register("beta", "inst-1")),
    )
    .await;
    let reg1 = match next_worker_frame(&mut ws1).await {
        WorkerServerFrame::Registered(p) => p,
        other => panic!("expected Registered, got {other:?}"),
    };
    assert_eq!(reg1.conn_epoch, 1);

    // Instance 2 without takeover ticket gets ERR_WORKER_ID_CONFLICT.
    let (mut ws_conflict, _) = tokio_tungstenite::connect_async(connect_ws())
        .await
        .expect("ws_conflict");
    send_worker_frame(
        &mut ws_conflict,
        &WorkerClientFrame::Register(sample_register("beta", "inst-2")),
    )
    .await;
    match next_worker_frame(&mut ws_conflict).await {
        WorkerServerFrame::Error(e) => assert_eq!(e.code, ErrorCode::ErrWorkerIdConflict),
        other => panic!("expected ErrWorkerIdConflict, got {other:?}"),
    }

    // Issue one-time takeover ticket -> instance 2 succeeds, ws1 is closed with 4001.
    let ticket = state
        .auth
        .issue_takeover_ticket(&admin_actor(), "beta")
        .await
        .expect("issue ticket");
    let (mut ws2, _) = tokio_tungstenite::connect_async(connect_ws())
        .await
        .expect("ws2");
    let mut reg_takeover = sample_register("beta", "inst-2");
    reg_takeover.takeover_ticket = Some(ticket.ticket);
    send_worker_frame(&mut ws2, &WorkerClientFrame::Register(reg_takeover)).await;
    let reg2 = match next_worker_frame(&mut ws2).await {
        WorkerServerFrame::Registered(p) => p,
        other => panic!("expected Registered after takeover, got {other:?}"),
    };
    assert_eq!(reg2.conn_epoch, 2);

    // Advance worker active_generation to 2 with handle "gen2-handle" and context_pct=40 in SQLite,
    // then send a stale generation=1 heartbeat (context_pct=99) -> must NOT overwrite gen 2 metrics (`R4`).
    state
        .store
        .write(|tx| {
            tx.execute(
                "UPDATE workers
                 SET active_generation = 2, active_session_handle = 'gen2-handle', context_pct = 40
                 WHERE worker_id = 'beta'",
                [],
            )
            .expect("bump gen");
            Ok(())
        })
        .await
        .expect("write gen 2");

    send_worker_frame(
        &mut ws2,
        &WorkerClientFrame::Heartbeat(WorkerHeartbeatPayload {
            conn_epoch: reg2.conn_epoch,
            generation: 1, // stale!
            status: WorkerStatus::Busy,
            context_pct: Some(99.0),
            context_metric_kind: Some(ContextMetricKind::Exact),
            turn_count_in_gen: 77,
        }),
    )
    .await;

    // Trigger a mention run for `beta`, receive `dispatch.request`, then Kill Switch cancels it.
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@beta run this task".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post mention");

    let dispatched = match next_worker_frame(&mut ws2).await {
        WorkerServerFrame::DispatchRequest(req) => req,
        other => panic!("expected DispatchRequest, got {other:?}"),
    };
    assert_eq!(dispatched.generation, 2);

    // Verify stale heartbeat did not clobber context_pct=40 or status.
    let (ctx_pct, handle): (i64, Option<String>) = state
        .store
        .read(|conn| {
            conn.query_row(
                "SELECT context_pct, active_session_handle FROM workers WHERE worker_id = 'beta'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(|e| nexus_protocol::DomainError::validation(e.to_string()))
        })
        .await
        .expect("read worker");
    assert_eq!(ctx_pct, 40);
    assert_eq!(handle.as_deref(), Some("gen2-handle"));

    // Activate Kill Switch -> ws2 receives `dispatch.cancel`.
    state
        .dispatch
        .trigger_kill_switch(
            &admin_actor(),
            KillSwitchRequest {
                scope: KillSwitchScope::Room,
                room_id: Some("general".to_owned()),
                reason: Some("abort test".to_owned()),
            },
        )
        .await
        .expect("kill switch");
    match next_worker_frame(&mut ws2).await {
        WorkerServerFrame::DispatchCancel(c) => assert_eq!(c.run_id, dispatched.run_id),
        other => panic!("expected DispatchCancel, got {other:?}"),
    }

    // Late `run.completed` for the cancelled run MUST be rejected with ERR_RUN_CANCELLED and post NO message.
    send_worker_frame(
        &mut ws2,
        &WorkerClientFrame::RunCompleted(RunCompletedPayload {
            run_id: dispatched.run_id.clone(),
            conn_epoch: reg2.conn_epoch,
            generation: dispatched.generation,
            final_text: "late zombie output that must never appear".to_owned(),
            reasoning_text: None,
            session_handle: Some("bad-handle".to_owned()),
            usage: None,
            context_pct: Some(50.0),
            context_metric_kind: Some(ContextMetricKind::Exact),
            request_handoff: false,
        }),
    )
    .await;
    match next_worker_frame(&mut ws2).await {
        WorkerServerFrame::Error(e) => {
            assert_eq!(e.code, ErrorCode::ErrRunCancelled);
            assert_eq!(
                e.details.get("run_id").and_then(serde_json::Value::as_str),
                Some(dispatched.run_id.as_str())
            );
            assert_eq!(
                e.details
                    .get("retryable")
                    .and_then(serde_json::Value::as_bool),
                Some(false)
            );
        }
        other => panic!("expected ErrRunCancelled, got {other:?}"),
    }

    let msgs = state
        .room
        .list_messages(&admin_actor(), "general", Default::default())
        .await
        .expect("list messages");
    assert!(
        !msgs
            .messages
            .iter()
            .any(|m| m.body_md.contains("late zombie output")),
        "cancelled run must never persist a reply message"
    );

    // Heartbeat with wrong `conn_epoch` returns ERR_STALE_CONNECTION and closes the socket.
    send_worker_frame(
        &mut ws2,
        &WorkerClientFrame::Heartbeat(WorkerHeartbeatPayload {
            conn_epoch: 1, // stale!
            generation: 2,
            status: WorkerStatus::Idle,
            context_pct: None,
            context_metric_kind: None,
            turn_count_in_gen: 0,
        }),
    )
    .await;
    match next_worker_frame(&mut ws2).await {
        WorkerServerFrame::Error(e) => assert_eq!(e.code, ErrorCode::ErrStaleConnection),
        other => panic!("expected ErrStaleConnection, got {other:?}"),
    }

    shutdown.cancel();
    let _ = server_handle.await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ws_worker_receives_lock_promoted_and_cleans_waiters_on_disconnect() {
    let dir = make_temp_nexus_dir("dot-nexus-worker-lock-promoted");
    let (state, http_base, ws_url, _admin_tok, worker_tok, shutdown, server_handle) =
        start_test_hub(dir.clone(), true).await;
    let cluster_tok = worker_tok.expect("cluster token");

    let connect_ws = || {
        let mut req = ws_url.as_str().into_client_request().expect("req");
        req.headers_mut().insert(
            "Authorization",
            format!("Bearer {}", cluster_tok.expose()).parse().unwrap(),
        );
        req
    };

    let (mut ws_a, _) = tokio_tungstenite::connect_async(connect_ws())
        .await
        .expect("ws_a");
    send_worker_frame(
        &mut ws_a,
        &WorkerClientFrame::Register(sample_register("worker-a", "inst-a")),
    )
    .await;
    let reg_a = match next_worker_frame(&mut ws_a).await {
        WorkerServerFrame::Registered(p) => p,
        other => panic!("expected Registered A, got {other:?}"),
    };

    let (mut ws_b, _) = tokio_tungstenite::connect_async(connect_ws())
        .await
        .expect("ws_b");
    send_worker_frame(
        &mut ws_b,
        &WorkerClientFrame::Register(sample_register("worker-b", "inst-b")),
    )
    .await;
    let reg_b = match next_worker_frame(&mut ws_b).await {
        WorkerServerFrame::Registered(p) => p,
        other => panic!("expected Registered B, got {other:?}"),
    };

    // Worker A acquires `docker`, Worker B queues (wait_timeout_sec=0), Worker A releases -> Worker B gets `lock.promoted` over WS!
    let client = reqwest::Client::new();
    let acq_a = client
        .post(format!("{http_base}/api/v1/locks/docker/acquire"))
        .bearer_auth(reg_a.conn_token.expose())
        .json(&AcquireLockRequest {
            reason: Some("build".to_owned()),
            ttl_sec: Some(60),
            wait_timeout_sec: Some(0),
            queue_timeout_sec: Some(60),
            request_id: None,
            require_delivery_ack: false,
        })
        .send()
        .await
        .expect("acq A");
    assert_eq!(acq_a.status(), reqwest::StatusCode::OK);
    let acq_a_json: serde_json::Value = acq_a.json().await.expect("json A");
    let lease_a = acq_a_json["lock"]["lease_id"].as_u64().expect("lease_a");

    let acq_b = client
        .post(format!("{http_base}/api/v1/locks/docker/acquire"))
        .bearer_auth(reg_b.conn_token.expose())
        .json(&AcquireLockRequest {
            reason: Some("test".to_owned()),
            ttl_sec: Some(60),
            wait_timeout_sec: Some(0),
            queue_timeout_sec: Some(60),
            request_id: None,
            require_delivery_ack: false,
        })
        .send()
        .await
        .expect("acq B");
    assert_eq!(acq_b.status(), reqwest::StatusCode::OK);

    let rel_a = client
        .post(format!("{http_base}/api/v1/locks/docker/release"))
        .bearer_auth(reg_a.conn_token.expose())
        .json(&ReleaseLockRequest { lease_id: lease_a })
        .send()
        .await
        .expect("rel A");
    assert_eq!(rel_a.status(), reqwest::StatusCode::OK);

    match next_worker_frame(&mut ws_b).await {
        WorkerServerFrame::LockPromoted {
            resource_name,
            lock,
        } => {
            assert_eq!(resource_name, "docker");
            assert_eq!(lock.owner_worker_id, "worker-b");
            assert!(lock.lease_id > lease_a);
        }
        other => panic!("expected LockPromoted on ws_b, got {other:?}"),
    }

    // Disconnect ws_a -> worker-a transitions to offline and its dnx_c_ is invalidated.
    ws_a.close(None).await.expect("close ws_a");
    drop(ws_a);
    tokio::time::sleep(Duration::from_millis(150)).await;

    let workers = state
        .worker
        .list_workers(&admin_actor())
        .await
        .expect("list workers");
    let wa = workers
        .iter()
        .find(|w| w.worker_id == "worker-a")
        .expect("worker-a");
    assert_eq!(wa.status, WorkerStatus::Offline);

    let stale = client
        .get(format!("{http_base}/api/v1/workers"))
        .bearer_auth(reg_a.conn_token.expose())
        .send()
        .await
        .expect("stale check");
    assert_eq!(stale.status(), reqwest::StatusCode::CONFLICT);

    shutdown.cancel();
    let _ = server_handle.await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ws_worker_reconciles_unknown_runs_and_cleans_orphaned_running_rows_on_reconnect() {
    let dir = make_temp_nexus_dir("dot-nexus-worker-unknown-orphan");
    let (state, _http_base, ws_url, _admin_tok, worker_tok, shutdown, server_handle) =
        start_test_hub(dir.clone(), true).await;
    let cluster_tok = worker_tok.expect("cluster token");

    let connect_ws = || {
        let mut req = ws_url.as_str().into_client_request().expect("req");
        req.headers_mut().insert(
            "Authorization",
            format!("Bearer {}", cluster_tok.expose()).parse().unwrap(),
        );
        req
    };

    // Initial connect + dispatch a run so SQLite has a `running` row for `gamma`.
    let (mut ws1, _) = tokio_tungstenite::connect_async(connect_ws())
        .await
        .expect("ws1");
    send_worker_frame(
        &mut ws1,
        &WorkerClientFrame::Register(sample_register("gamma", "inst-gamma-1")),
    )
    .await;
    let _ = next_worker_frame(&mut ws1).await;

    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@gamma orphan candidate".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post mention");

    let dispatched = match next_worker_frame(&mut ws1).await {
        WorkerServerFrame::DispatchRequest(req) => req,
        other => panic!("expected DispatchRequest, got {other:?}"),
    };

    // Simulate daemon crash/restart (disconnect without completing `dispatched.run_id`).
    ws1.close(None).await.expect("close ws1");
    drop(ws1);
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Reconnect reporting only a bogus unknown run ID (and NOT `dispatched.run_id`).
    let (mut ws2, _) = tokio_tungstenite::connect_async(connect_ws())
        .await
        .expect("ws2");
    let mut reg = sample_register("gamma", "inst-gamma-1");
    reg.active_run_ids = vec!["nonexistent-run-id".to_owned()];
    send_worker_frame(&mut ws2, &WorkerClientFrame::Register(reg)).await;

    let reg2 = match next_worker_frame(&mut ws2).await {
        WorkerServerFrame::Registered(p) => p,
        other => panic!("expected Registered, got {other:?}"),
    };
    assert!(reg2.rebound_runs.is_empty());
    assert!(reg2.cancelled_run_ids.is_empty());
    assert_eq!(reg2.unknown_run_ids, vec!["nonexistent-run-id".to_owned()]);

    // The unmentioned orphaned `running` run MUST have been cleaned up to `failed`.
    let orphan_status: String = state
        .store
        .read(move |conn| {
            conn.query_row(
                "SELECT status FROM worker_runs WHERE run_id = ?1",
                [&dispatched.run_id],
                |r| r.get(0),
            )
            .map_err(|e| nexus_protocol::DomainError::validation(e.to_string()))
        })
        .await
        .expect("read orphan run status");
    assert_eq!(orphan_status, "failed");

    shutdown.cancel();
    let _ = server_handle.await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ws_worker_emits_run_acked_and_idempotently_acknowledges_committed_runs_on_reconnect() {
    let dir = make_temp_nexus_dir("dot-nexus-worker-run-ack");
    let (state, _http_base, ws_url, _admin_tok, worker_tok, shutdown, server_handle) =
        start_test_hub(dir.clone(), true).await;
    let cluster_tok = worker_tok.expect("cluster token");

    let connect_ws = || {
        let mut req = ws_url.as_str().into_client_request().expect("req");
        req.headers_mut().insert(
            "Authorization",
            format!("Bearer {}", cluster_tok.expose()).parse().unwrap(),
        );
        req
    };

    let (mut ws1, _) = tokio_tungstenite::connect_async(connect_ws())
        .await
        .expect("ws1");
    send_worker_frame(
        &mut ws1,
        &WorkerClientFrame::Register(sample_register("ack-worker", "inst-ack-1")),
    )
    .await;
    let reg1 = match next_worker_frame(&mut ws1).await {
        WorkerServerFrame::Registered(p) => p,
        other => panic!("expected Registered, got {other:?}"),
    };

    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@ack-worker finish once".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post mention");

    let dispatched = match next_worker_frame(&mut ws1).await {
        WorkerServerFrame::DispatchRequest(req) => req,
        other => panic!("expected DispatchRequest, got {other:?}"),
    };

    let completed_payload = RunCompletedPayload {
        run_id: dispatched.run_id.clone(),
        conn_epoch: reg1.conn_epoch,
        generation: dispatched.generation,
        final_text: "single-committed-reply".to_owned(),
        reasoning_text: None,
        session_handle: Some("sess-ack".to_owned()),
        usage: None,
        context_pct: Some(15.0),
        context_metric_kind: Some(ContextMetricKind::Exact),
        request_handoff: false,
    };

    // 1. First `run.completed` commits and emits `run.acked(succeeded)`.
    send_worker_frame(
        &mut ws1,
        &WorkerClientFrame::RunCompleted(completed_payload.clone()),
    )
    .await;
    match next_worker_frame(&mut ws1).await {
        WorkerServerFrame::RunAcked(ack) => {
            assert_eq!(ack.run_id, dispatched.run_id);
            assert_eq!(ack.status, nexus_protocol::WorkerRunStatus::Succeeded);
        }
        other => panic!("expected RunAcked, got {other:?}"),
    }

    // 2. Duplicate `run.completed` on the same connection idempotently returns `run.acked` with
    //    ZERO duplicate room messages.
    send_worker_frame(
        &mut ws1,
        &WorkerClientFrame::RunCompleted(completed_payload),
    )
    .await;
    match next_worker_frame(&mut ws1).await {
        WorkerServerFrame::RunAcked(ack) => {
            assert_eq!(ack.run_id, dispatched.run_id);
            assert_eq!(ack.status, nexus_protocol::WorkerRunStatus::Succeeded);
        }
        other => panic!("expected idempotent RunAcked, got {other:?}"),
    }

    let msgs = state
        .room
        .list_messages(&admin_actor(), "general", Default::default())
        .await
        .expect("list messages");
    assert_eq!(
        msgs.messages
            .iter()
            .filter(|m| m.body_md == "single-committed-reply")
            .count(),
        1
    );

    // 3. Reconnecting with the same `instance_id` reporting the already-committed `run_id`
    //    classifies it in `acknowledged_run_ids` (NOT `unknown_run_ids` or `rebound_runs`).
    ws1.close(None).await.expect("close ws1");
    drop(ws1);
    tokio::time::sleep(Duration::from_millis(100)).await;

    let (mut ws2, _) = tokio_tungstenite::connect_async(connect_ws())
        .await
        .expect("ws2");
    let mut reg = sample_register("ack-worker", "inst-ack-1");
    reg.active_run_ids = vec![dispatched.run_id.clone()];
    send_worker_frame(&mut ws2, &WorkerClientFrame::Register(reg)).await;
    let reg2 = match next_worker_frame(&mut ws2).await {
        WorkerServerFrame::Registered(p) => p,
        other => panic!("expected Registered, got {other:?}"),
    };
    assert_eq!(reg2.acknowledged_run_ids, vec![dispatched.run_id.clone()]);
    assert_eq!(
        reg2.acknowledged_runs,
        vec![nexus_protocol::ws::RunAckedPayload {
            run_id: dispatched.run_id,
            status: nexus_protocol::WorkerRunStatus::Succeeded,
        }]
    );
    assert!(reg2.rebound_runs.is_empty());
    assert!(reg2.unknown_run_ids.is_empty());
    assert!(reg2.cancelled_run_ids.is_empty());

    // 4. Direct oversized `run.completed` (>256 KiB) closes the authorized run as `failed`,
    //    emits `run.acked(failed)`, and reports `Failed` in `acknowledged_runs` on reconnect.
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "@ack-worker oversized direct".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post oversized mention");
    let oversized_run = match next_worker_frame(&mut ws2).await {
        WorkerServerFrame::DispatchRequest(req) => req,
        other => panic!("expected DispatchRequest, got {other:?}"),
    };
    send_worker_frame(
        &mut ws2,
        &WorkerClientFrame::RunCompleted(RunCompletedPayload {
            run_id: oversized_run.run_id.clone(),
            conn_epoch: reg2.conn_epoch,
            generation: oversized_run.generation,
            final_text: "y".repeat(256 * 1024 + 16),
            reasoning_text: None,
            session_handle: Some("must-not-stick".to_owned()),
            usage: None,
            context_pct: Some(88.0),
            context_metric_kind: Some(ContextMetricKind::Exact),
            request_handoff: false,
        }),
    )
    .await;
    match next_worker_frame(&mut ws2).await {
        WorkerServerFrame::RunAcked(ack) => {
            assert_eq!(ack.run_id, oversized_run.run_id);
            assert_eq!(ack.status, nexus_protocol::WorkerRunStatus::Failed);
        }
        other => panic!("expected RunAcked(Failed) for oversized result, got {other:?}"),
    }

    ws2.close(None).await.expect("close ws2");
    drop(ws2);
    tokio::time::sleep(Duration::from_millis(100)).await;

    let (mut ws3, _) = tokio_tungstenite::connect_async(connect_ws())
        .await
        .expect("ws3");
    let mut reg3_req = sample_register("ack-worker", "inst-ack-1");
    reg3_req.active_run_ids = vec![oversized_run.run_id.clone()];
    send_worker_frame(&mut ws3, &WorkerClientFrame::Register(reg3_req)).await;
    let reg3 = match next_worker_frame(&mut ws3).await {
        WorkerServerFrame::Registered(p) => p,
        other => panic!("expected Registered, got {other:?}"),
    };
    assert_eq!(
        reg3.acknowledged_run_ids,
        vec![oversized_run.run_id.clone()]
    );
    assert_eq!(
        reg3.acknowledged_runs,
        vec![nexus_protocol::ws::RunAckedPayload {
            run_id: oversized_run.run_id,
            status: nexus_protocol::WorkerRunStatus::Failed,
        }]
    );
    assert_eq!(
        reg3.active_session_handle.as_deref(),
        Some("sess-ack"),
        "failed oversized completion must not overwrite committed active_session_handle"
    );

    // Same-generation heartbeat carrying a stale lower `turn_count_in_gen` and `None` context
    // metric MUST NOT regress committed turns or overwrite committed `context_pct` (`REQ-051 R1`).
    send_worker_frame(
        &mut ws3,
        &WorkerClientFrame::Heartbeat(WorkerHeartbeatPayload {
            conn_epoch: reg3.conn_epoch,
            generation: reg3.active_generation,
            status: nexus_protocol::WorkerStatus::Idle,
            context_pct: None,
            context_metric_kind: None,
            turn_count_in_gen: 0,
        }),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    let (turns_after_stale_hb, ctx_after_stale_hb): (i64, Option<f64>) = state
        .store
        .read(|conn| {
            conn.query_row(
                "SELECT turn_count_in_gen, context_pct FROM workers WHERE worker_id = 'ack-worker'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(|e| nexus_protocol::DomainError::validation(e.to_string()))
        })
        .await
        .expect("query ack-worker metrics");
    assert_eq!(
        turns_after_stale_hb, 1,
        "stale heartbeat must not regress committed turn_count_in_gen within the same generation"
    );
    assert!(
        ctx_after_stale_hb.is_some_and(|v| (v - 15.0).abs() < 0.01),
        "None context_pct heartbeat must preserve committed context_pct, got {ctx_after_stale_hb:?}"
    );

    shutdown.cancel();
    let _ = server_handle.await;
    let _ = std::fs::remove_dir_all(&dir);
}
