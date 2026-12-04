//! Comprehensive integration and concurrency tests for `TASK-007`:
//! - Dynamic room leader (`PUT /api/v1/admin/rooms/{id}/leader`, `POST /api/v1/rooms/{id}/leader/transfer`,
//!   non-leader `403 ERR_NOT_LEADER`, 3-tier RBAC across normal and `--no-auth`, `BR-003`, `US-004 AC-1`)
//! - Pure Markdown mention parsing + Fan-out cap `4` + Per-Dispatch room turn budget + Human reset
//!   without auto-resuming blocked work (`BR-006`, `ADR-006` §1, `US-004 AC-2`)
//! - Room & Global Kill Switch (`Summarizing` threads included) + explicit Admin Resume + Worker
//!   channel `403` isolation across normal and `--no-auth` (`BR-006`, `BR-007`, `US-004 AC-3`)
//! - `DispatchFence (RwLock)` + per-worker `WorkerOutboundGate` single serialization boundaries:
//!   Boundary A (cancel wins even paused right after DB commit & before gate registration -> 0 launches)
//!   and Boundary B (request wins -> strict FIFO `[dispatch.request, dispatch.cancel]`) (`REQ-009 R2`, `REQ-010 R1`)
//! - Transport send failure (`ERR_DISPATCH_SEND_FAILED`, zero retries) & real `WS /ws/ui` broadcasts

use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration as StdDuration;

use chrono::{TimeZone, Utc};
use futures_util::StreamExt;
use nexus_core::domain::model::{ActorContext, DomainEvent, HubConfig};
use nexus_core::infra::store::{HubStore, format_utc_ts};
use nexus_core::ports::{EventPublisher, FixedClock, RecordingEventPublisher};
use nexus_core::service::dispatch::{DispatchStartOutcome, WorkerRecvError};
use nexus_core::service::room::MessageListQuery;
use nexus_core::{AppState, BoundHubServer, build_router};
use nexus_protocol::ws::{CancelReason, DispatchRequestPayload, UiServerFrame, WorkerServerFrame};
use nexus_protocol::{
    CreateHumanRequest, CreateRoomRequest, ErrorCode, ErrorEnvelope, ExecutionMode, HumanRole,
    HumanWithTokenResponse, KillSwitchRequest, KillSwitchResponse, KillSwitchScope,
    KillSwitchStateDto, LeaderType, PostMessageRequest, ResumeKillSwitchRequest, RoomSummary,
    RunTriggerKind, SenderType, SetRoomBudgetRequest, SetRoomLeaderRequest, TransferLeaderRequest,
    WorkerRunStatus, new_uuid_v7,
};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_util::sync::CancellationToken;

fn admin_actor() -> ActorContext {
    ActorContext::Human {
        human_id: "admin".to_owned(),
        display_name: "Admin".to_owned(),
        role: HumanRole::Admin,
    }
}

fn member_actor(id: &str) -> ActorContext {
    ActorContext::Human {
        human_id: id.to_owned(),
        display_name: id.to_owned(),
        role: HumanRole::Member,
    }
}

async fn seed_daemon_workers(store: &HubStore, now_str: &str, worker_ids: &[&str]) {
    let ids: Vec<String> = worker_ids.iter().map(|s| (*s).to_owned()).collect();
    let ts = now_str.to_owned();
    store
        .write(move |tx| {
            for wid in ids {
                tx.execute(
                    "INSERT INTO workers (
                        worker_id, display_name, mode, adapter_kind, model_id,
                        supports_readonly_plan, host_name, os_arch, worktree_path,
                        status, active_generation, context_pct, context_metric_kind,
                        turn_count_in_gen, handoff_requested, last_heartbeat_at, updated_at
                     ) VALUES (
                        ?1, ?1, 'daemon', 'claude_code', 'claude-sonnet-4-6',
                        1, 'test-host', 'windows/x86_64', '',
                        'offline', 1, 0, 'exact', 0, 0, ?2, ?2
                     )",
                    rusqlite::params![wid, ts],
                )
                .expect("seed worker");
            }
            Ok(())
        })
        .await
        .expect("seed workers");
}

async fn connect_worker(
    state: &AppState,
    worker_id: &str,
    instance_id: &str,
    worker_token: &nexus_protocol::SecretToken,
) -> (ActorContext, nexus_protocol::SecretToken) {
    let reg = state
        .auth
        .establish_worker_session(worker_id, instance_id, Some(worker_token), None)
        .await
        .expect("register worker connection");
    (
        ActorContext::Worker {
            worker_id: worker_id.to_owned(),
            connection_id: reg.connection_id,
            conn_epoch: reg.conn_epoch,
        },
        reg.conn_token,
    )
}

fn sample_dispatch_payload(run_id: &str, room_id: &str) -> DispatchRequestPayload {
    DispatchRequestPayload {
        run_id: run_id.to_owned(),
        generation: 1,
        execution_mode: ExecutionMode::Normal,
        room_id: room_id.to_owned(),
        thread_id: None,
        trigger_kind: RunTriggerKind::Mention,
        mission_phase: None,
        mission_task_id: None,
        mission_task_revision: None,
        prompt_md: "Check build status".to_owned(),
        ambient_policy_md: None,
        recent_context: Vec::new(),
        assigned_skills: Vec::new(),
        session_handle: None,
        blind_mode: false,
    }
}

#[tokio::test]
async fn dynamic_leader_set_transfer_and_non_leader_403_across_normal_and_no_auth() {
    let start = Utc.with_ymd_and_hms(2026, 12, 3, 12, 0, 0).unwrap();
    let clock = Arc::new(FixedClock::new(start));
    let recorder = Arc::new(RecordingEventPublisher::new());
    let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
    let state = Arc::new(AppState::new(
        HubConfig::default(),
        Arc::clone(&store),
        clock.clone(),
        recorder.clone(),
    ));
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_tok = boot.initial_worker_token.expect("worker token");
    let ts = format_utc_ts(start);
    seed_daemon_workers(&store, &ts, &["w-a", "w-b"]).await;

    let alice_created = state
        .auth
        .create_human(
            &admin_actor(),
            CreateHumanRequest {
                human_id: "alice".to_owned(),
                display_name: "Alice".to_owned(),
                role: HumanRole::Member,
            },
        )
        .await
        .expect("create alice");
    assert_eq!(alice_created.human.human_id, "alice");
    let (actor_a, _tok_a) = connect_worker(&state, "w-a", "inst-a", &worker_tok).await;
    let (actor_b, _tok_b) = connect_worker(&state, "w-b", "inst-b", &worker_tok).await;

    // Member & Worker cannot force-set leader (`403 ERR_ADMIN_PRIVILEGE_REQUIRED` vs `ERR_HUMAN_PRIVILEGE_REQUIRED`).
    let member_set_err = state
        .room
        .set_room_leader(
            &member_actor("alice"),
            "general",
            SetRoomLeaderRequest {
                leader_type: LeaderType::Worker,
                leader_id: Some("w-a".to_owned()),
                reason: None,
            },
        )
        .await
        .expect_err("member cannot force-set leader");
    assert_eq!(member_set_err.code, ErrorCode::ErrAdminPrivilegeRequired);

    let worker_set_err = state
        .room
        .set_room_leader(
            &actor_a,
            "general",
            SetRoomLeaderRequest {
                leader_type: LeaderType::Worker,
                leader_id: Some("w-a".to_owned()),
                reason: None,
            },
        )
        .await
        .expect_err("worker cannot force-set leader");
    assert_eq!(worker_set_err.code, ErrorCode::ErrHumanPrivilegeRequired);

    // Non-leader Worker cannot transfer leadership (`403 ERR_NOT_LEADER`).
    let not_leader_err = state
        .room
        .transfer_room_leader(
            &actor_a,
            "general",
            TransferLeaderRequest {
                target_type: LeaderType::Worker,
                target_id: "w-b".to_owned(),
                reason: None,
            },
        )
        .await
        .expect_err("non-leader worker must get 403 ERR_NOT_LEADER");
    assert_eq!(not_leader_err.code, ErrorCode::ErrNotLeader);

    // Admin sets leader to Human `alice`.
    let r1 = state
        .room
        .set_room_leader(
            &admin_actor(),
            "general",
            SetRoomLeaderRequest {
                leader_type: LeaderType::Human,
                leader_id: Some("alice".to_owned()),
                reason: Some("lead triage".to_owned()),
            },
        )
        .await
        .expect("admin sets leader to alice");
    assert_eq!(r1.leader_type, LeaderType::Human);
    assert_eq!(r1.leader_id.as_deref(), Some("alice"));

    // Even Admin is NOT the current leader on `/leader/transfer` (Admin uses `/admin/rooms/:id/leader`).
    let admin_transfer_err = state
        .room
        .transfer_room_leader(
            &admin_actor(),
            "general",
            TransferLeaderRequest {
                target_type: LeaderType::Worker,
                target_id: "w-a".to_owned(),
                reason: None,
            },
        )
        .await
        .expect_err("non-leader admin on transfer endpoint must get 403 ERR_NOT_LEADER");
    assert_eq!(admin_transfer_err.code, ErrorCode::ErrNotLeader);

    // Current leader `alice` transfers leadership to Worker `@w-a` (Human -> AI).
    let r2 = state
        .room
        .transfer_room_leader(
            &member_actor("alice"),
            "general",
            TransferLeaderRequest {
                target_type: LeaderType::Worker,
                target_id: "w-a".to_owned(),
                reason: Some("implement patch".to_owned()),
            },
        )
        .await
        .expect("alice transfers leadership to w-a");
    assert_eq!(r2.leader_type, LeaderType::Worker);
    assert_eq!(r2.leader_id.as_deref(), Some("w-a"));

    // Current leader `@w-a` transfers leadership to Worker `@w-b` (AI -> AI).
    let r3 = state
        .room
        .transfer_room_leader(
            &actor_a,
            "general",
            TransferLeaderRequest {
                target_type: LeaderType::Worker,
                target_id: "w-b".to_owned(),
                reason: Some("review handoff".to_owned()),
            },
        )
        .await
        .expect("w-a transfers leadership to w-b");
    assert_eq!(r3.leader_type, LeaderType::Worker);
    assert_eq!(r3.leader_id.as_deref(), Some("w-b"));

    // Former leader `@w-a` is now rejected with `403 ERR_NOT_LEADER`.
    let stale_leader_err = state
        .room
        .transfer_room_leader(
            &actor_a,
            "general",
            TransferLeaderRequest {
                target_type: LeaderType::Human,
                target_id: "alice".to_owned(),
                reason: None,
            },
        )
        .await
        .expect_err("former leader w-a must be rejected");
    assert_eq!(stale_leader_err.code, ErrorCode::ErrNotLeader);

    // Kick current leader `@w-b`: stale connection trying to transfer gets `409 ERR_STALE_CONNECTION`.
    state
        .auth
        .kick_worker(&admin_actor(), "w-b")
        .await
        .expect("kick w-b");
    let kicked_err = state
        .room
        .transfer_room_leader(
            &actor_b,
            "general",
            TransferLeaderRequest {
                target_type: LeaderType::Human,
                target_id: "alice".to_owned(),
                reason: None,
            },
        )
        .await
        .expect_err("kicked worker connection must be rejected");
    assert_eq!(kicked_err.code, ErrorCode::ErrStaleConnection);

    // Admin clears leader (`none`).
    let r4 = state
        .room
        .set_room_leader(
            &admin_actor(),
            "general",
            SetRoomLeaderRequest {
                leader_type: LeaderType::None,
                leader_id: None,
                reason: None,
            },
        )
        .await
        .expect("admin clears leader");
    assert_eq!(r4.leader_type, LeaderType::None);
    assert!(r4.leader_id.is_none());

    // Verify `--no-auth` mode STILL enforces Worker channel `403 ERR_HUMAN_PRIVILEGE_REQUIRED`
    // on HTTP Admin leader/budget/kill/resume endpoints (`US-004 AC-1`, `AC-3`, `BR-007`).
    let no_auth_store = Arc::new(HubStore::in_memory().expect("no-auth store"));
    let no_auth_state = Arc::new(AppState::new(
        HubConfig {
            auth_enabled: false,
            ..HubConfig::default()
        },
        Arc::clone(&no_auth_store),
        clock.clone(),
        Arc::new(RecordingEventPublisher::new()),
    ));
    let no_auth_boot = no_auth_state.auth.bootstrap().await.expect("boot no-auth");
    let no_auth_wtok = no_auth_boot
        .initial_worker_token
        .unwrap_or_else(|| nexus_protocol::SecretToken::new("dnx_w_no_auth_ignored"));
    seed_daemon_workers(&no_auth_store, &ts, &["w-na"]).await;
    let (_, w_na_conn_tok) = connect_worker(&no_auth_state, "w-na", "inst-na", &no_auth_wtok).await;

    let router = build_router(Arc::clone(&no_auth_state));
    let srv = BoundHubServer::bind("127.0.0.1", 0, router, None)
        .await
        .expect("bind no-auth");
    let base = format!("http://{}", srv.local_addr());
    let shutdown = CancellationToken::new();
    let shutdown_srv = shutdown.clone();
    let srv_task = tokio::spawn(async move { srv.serve_until(shutdown_srv).await });

    let http = reqwest::Client::new();
    for (method, path, body) in [
        (
            reqwest::Method::PUT,
            "/api/v1/admin/rooms/general/leader",
            serde_json::json!({"leader_type": "worker", "leader_id": "w-na"}),
        ),
        (
            reqwest::Method::PUT,
            "/api/v1/admin/rooms/general/budget",
            serde_json::json!({"turn_budget": 10}),
        ),
        (
            reqwest::Method::POST,
            "/api/v1/admin/kill-switch",
            serde_json::json!({"scope": "global"}),
        ),
        (
            reqwest::Method::POST,
            "/api/v1/admin/resume",
            serde_json::json!({"scope": "global"}),
        ),
    ] {
        let resp = http
            .request(method, format!("{base}{path}"))
            .bearer_auth(w_na_conn_tok.expose())
            .json(&body)
            .send()
            .await
            .expect("send worker admin probe");
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::FORBIDDEN,
            "worker must get 403 on {path} even under --no-auth"
        );
        let env: ErrorEnvelope = resp.json().await.expect("decode error envelope");
        assert_eq!(env.error.code, ErrorCode::ErrHumanPrivilegeRequired);
    }

    shutdown.cancel();
    srv_task.await.expect("join").expect("clean exit");
}

#[tokio::test]
async fn mention_parser_fanout_cap_4_per_dispatch_budget_and_human_reset_no_auto_resume() {
    let start = Utc.with_ymd_and_hms(2026, 12, 3, 13, 0, 0).unwrap();
    let clock = Arc::new(FixedClock::new(start));
    let recorder = Arc::new(RecordingEventPublisher::new());
    let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
    let state = Arc::new(AppState::new(
        HubConfig::default(),
        Arc::clone(&store),
        clock.clone(),
        recorder.clone(),
    ));
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_tok = boot.initial_worker_token.expect("worker token");
    let ts = format_utc_ts(start);
    seed_daemon_workers(
        &store,
        &ts,
        &[
            "w-a", "w-1", "w-2", "w-3", "w-4", "w-5", "w-code", "w-quote",
        ],
    )
    .await;
    let (actor_a, _) = connect_worker(&state, "w-a", "inst-a", &worker_tok).await;

    // Create a second independent room to verify per-room budget isolation (`US-004 AC-2`).
    let room2 = state
        .room
        .create_room(
            &admin_actor(),
            CreateRoomRequest {
                name: "other-room".to_owned(),
                description: None,
                turn_budget: Some(6),
            },
        )
        .await
        .expect("create room2");

    // Seed one queued autonomous run in `room2` and one `running` autonomous run in `general`.
    let room2_queued_id = new_uuid_v7();
    let general_running_id = new_uuid_v7();
    {
        let r2_id = room2.room_id.clone();
        let q_id = room2_queued_id.clone();
        let run_id = general_running_id.clone();
        let ts_c = ts.clone();
        store
            .write(move |tx| {
                tx.execute(
                    "INSERT INTO worker_runs (
                        run_id, worker_id, generation, connection_id, adapter_kind, model_id,
                        room_id, thread_id, trigger_kind, origin_actor_type, status,
                        suppressed_no_reply, prompt_preview, created_at
                     ) VALUES (
                        ?1, 'w-1', 1, NULL, 'claude_code', 'claude',
                        ?2, NULL, 'mention', 'worker', 'queued', 0, 'other room queued', ?3
                     )",
                    rusqlite::params![q_id, r2_id, ts_c],
                )
                .expect("insert room2 queued");
                tx.execute(
                    "INSERT INTO worker_runs (
                        run_id, worker_id, generation, connection_id, adapter_kind, model_id,
                        room_id, thread_id, trigger_kind, origin_actor_type, status,
                        suppressed_no_reply, prompt_preview, started_at, created_at
                     ) VALUES (
                        ?1, 'w-2', 1, NULL, 'claude_code', 'claude',
                        'general', NULL, 'mention', 'worker', 'running', 0, 'in-flight', ?2, ?2
                     )",
                    rusqlite::params![run_id, ts_c],
                )
                .expect("insert general running");
                Ok(())
            })
            .await
            .expect("seed baseline runs");
    }

    // Message 1 by Worker `@w-a` in `#general` (turn_budget=6, auto_turn_count=0):
    // Includes self-mention `@w-a`, inline code `` `@w-code` ``, blockquote `> @w-quote`,
    // fenced block `@w-code`, and 5 real targets `@w-1..@w-5`.
    let m1 = state
        .room
        .post_message(
            &actor_a,
            "general",
            PostMessageRequest {
                body_md: "\
Self @w-a and inline `@w-code` should not dispatch.
> Quoted @w-quote should not dispatch.
```text
@w-code
```
Real fanout targets: @w-1 @w-2 @w-3 @w-4 @w-5"
                    .to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post worker msg 1");

    // Verify `mentions_json` excluded self/code/quote and `auto_fanout_used == 4`.
    let (mentions_json, fanout_used): (String, i64) = store
        .read({
            let mid = m1.message_id.clone();
            move |conn| {
                Ok(conn
                    .query_row(
                        "SELECT mentions_json, auto_fanout_used FROM messages WHERE message_id = ?1",
                        rusqlite::params![mid],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .unwrap())
            }
        })
        .await
        .expect("query msg 1");
    assert_eq!(mentions_json, r#"["w-1","w-2","w-3","w-4","w-5"]"#);
    assert_eq!(fanout_used, 4);

    let g1 = state
        .room
        .get_room(&admin_actor(), "general")
        .await
        .expect("get general");
    assert_eq!(g1.auto_turn_count, 4);
    assert_eq!(g1.turn_budget, 6);

    let m1_runs: Vec<(String, String)> = store
        .read({
            let mid = m1.message_id.clone();
            move |conn| {
                let mut stmt = conn
                    .prepare(
                        "SELECT worker_id, status FROM worker_runs
                         WHERE trigger_message_id = ?1
                         ORDER BY rowid ASC",
                    )
                    .unwrap();
                let rows = stmt
                    .query_map(rusqlite::params![mid], |r| Ok((r.get(0)?, r.get(1)?)))
                    .unwrap()
                    .map(|r| r.unwrap())
                    .collect();
                Ok(rows)
            }
        })
        .await
        .expect("query m1 runs");
    assert_eq!(
        m1_runs,
        vec![
            ("w-1".to_owned(), "queued".to_owned()),
            ("w-2".to_owned(), "queued".to_owned()),
            ("w-3".to_owned(), "queued".to_owned()),
            ("w-4".to_owned(), "queued".to_owned()),
            ("w-5".to_owned(), "blocked_budget".to_owned()),
        ]
    );

    // Message 2 by Worker `@w-a` mentions 3 workers while remaining budget is `6 - 4 = 2`:
    // First 2 (`w-1`, `w-2`) admitted (`auto_turn_count = 6/6`), `w-3` -> `blocked_budget`,
    // pre-existing queued autonomous runs in `#general` (from m1) -> `blocked_budget`,
    // while `general_running_id` (`running`) and `room2_queued_id` (other room!) stay untouched!
    let m2 = state
        .room
        .post_message(
            &actor_a,
            "general",
            PostMessageRequest {
                body_md: "Continue with @w-1 @w-2 @w-3".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post worker msg 2");

    let g2 = state
        .room
        .get_room(&admin_actor(), "general")
        .await
        .expect("get general");
    assert_eq!(g2.auto_turn_count, 6);

    let m2_runs: Vec<(String, String)> = store
        .read({
            let mid = m2.message_id.clone();
            move |conn| {
                let mut stmt = conn
                    .prepare(
                        "SELECT worker_id, status FROM worker_runs
                         WHERE trigger_message_id = ?1
                         ORDER BY rowid ASC",
                    )
                    .unwrap();
                let rows = stmt
                    .query_map(rusqlite::params![mid], |r| Ok((r.get(0)?, r.get(1)?)))
                    .unwrap()
                    .map(|r| r.unwrap())
                    .collect();
                Ok(rows)
            }
        })
        .await
        .expect("query m2 runs");
    assert_eq!(
        m2_runs,
        vec![
            ("w-1".to_owned(), "queued".to_owned()),
            ("w-2".to_owned(), "queued".to_owned()),
            ("w-3".to_owned(), "blocked_budget".to_owned()),
        ]
    );

    // Verify in-flight `general_running_id` stayed `running`, other room's `room2_queued_id`
    // stayed `queued`, and m1's stale queued autonomous runs were blocked.
    let (running_status, room2_status, m1_queued_remaining): (String, String, i64) = store
        .read({
            let run_id = general_running_id.clone();
            let q_id = room2_queued_id.clone();
            let m1_id = m1.message_id.clone();
            move |conn| {
                let rs: String = conn
                    .query_row(
                        "SELECT status FROM worker_runs WHERE run_id = ?1",
                        rusqlite::params![run_id],
                        |r| r.get(0),
                    )
                    .unwrap();
                let r2s: String = conn
                    .query_row(
                        "SELECT status FROM worker_runs WHERE run_id = ?1",
                        rusqlite::params![q_id],
                        |r| r.get(0),
                    )
                    .unwrap();
                let m1q: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM worker_runs WHERE trigger_message_id = ?1 AND status = 'queued'",
                        rusqlite::params![m1_id],
                        |r| r.get(0),
                    )
                    .unwrap();
                Ok((rs, r2s, m1q))
            }
        })
        .await
        .expect("query statuses");
    assert_eq!(running_status, "running");
    assert_eq!(room2_status, "queued");
    assert_eq!(m1_queued_remaining, 0);

    // System message alerting Human confirmation required must have been posted.
    assert!(recorder.snapshot().iter().any(|ev| matches!(
        ev,
        DomainEvent::MessagePosted(msg)
            if msg.room_id == "general" && msg.body_md.contains("Turn budget reached (6/6)")
    )));

    // Human message resets `auto_turn_count` to `0`, dispatches Human mention without consuming
    // autonomous budget, and NEVER auto-resumes previously `blocked_budget` runs (`US-004 AC-2`).
    let m_human = state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "Human check-in for @w-1".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("human posts");
    let g3 = state
        .room
        .get_room(&admin_actor(), "general")
        .await
        .expect("get general");
    assert_eq!(g3.auto_turn_count, 0);

    let (human_run_count, blocked_still_blocked): (i64, i64) = store
        .read({
            let hm_id = m_human.message_id.clone();
            let m1_id = m1.message_id.clone();
            move |conn| {
                let hc: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM worker_runs
                         WHERE trigger_message_id = ?1 AND origin_actor_type = 'human' AND status = 'queued'",
                        rusqlite::params![hm_id],
                        |r| r.get(0),
                    )
                    .unwrap();
                let bc: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM worker_runs
                         WHERE trigger_message_id = ?1 AND status = 'blocked_budget'",
                        rusqlite::params![m1_id],
                        |r| r.get(0),
                    )
                    .unwrap();
                Ok((hc, bc))
            }
        })
        .await
        .expect("verify human reset");
    assert_eq!(human_run_count, 1);
    assert_eq!(
        blocked_still_blocked, 5,
        "blocked runs must NEVER auto-resume"
    );

    // Admin sets `turn_budget = 0`: worker-to-worker chains are completely disabled.
    let g_zero = state
        .room
        .set_room_budget(
            &admin_actor(),
            "general",
            SetRoomBudgetRequest { turn_budget: 0 },
        )
        .await
        .expect("set budget 0");
    assert_eq!(g_zero.turn_budget, 0);

    let m_zero = state
        .room
        .post_message(
            &actor_a,
            "general",
            PostMessageRequest {
                body_md: "Ping @w-1 when budget is zero".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post under zero budget");
    let zero_statuses: Vec<String> = store
        .read({
            let zid = m_zero.message_id.clone();
            move |conn| {
                let mut stmt = conn
                    .prepare("SELECT status FROM worker_runs WHERE trigger_message_id = ?1")
                    .unwrap();
                let rows = stmt
                    .query_map(rusqlite::params![zid], |r| r.get(0))
                    .unwrap()
                    .map(|r| r.unwrap())
                    .collect();
                Ok(rows)
            }
        })
        .await
        .expect("query zero budget runs");
    assert_eq!(zero_statuses, vec!["blocked_budget".to_owned()]);
}

#[tokio::test]
async fn kill_switch_cancels_runs_and_summarizing_threads_and_requires_explicit_admin_resume() {
    let start = Utc.with_ymd_and_hms(2026, 12, 3, 14, 0, 0).unwrap();
    let clock = Arc::new(FixedClock::new(start));
    let recorder = Arc::new(RecordingEventPublisher::new());
    let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
    let state = Arc::new(AppState::new(
        HubConfig::default(),
        Arc::clone(&store),
        clock.clone(),
        recorder.clone(),
    ));
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_tok = boot.initial_worker_token.expect("worker token");
    let ts = format_utc_ts(start);
    seed_daemon_workers(&store, &ts, &["w-a", "w-b"]).await;
    let (actor_a, _) = connect_worker(&state, "w-a", "inst-a", &worker_tok).await;
    let conn_a = match &actor_a {
        ActorContext::Worker { connection_id, .. } => connection_id.clone(),
        ActorContext::Human { .. } => unreachable!(),
    };
    let mut out_rx = state
        .dispatch
        .attach_worker_channel("w-a", &conn_a, CancellationToken::new())
        .await
        .expect("attach w-a");

    let room2 = state
        .room
        .create_room(
            &admin_actor(),
            CreateRoomRequest {
                name: "room-two".to_owned(),
                description: None,
                turn_budget: Some(6),
            },
        )
        .await
        .expect("create room2");

    // Seed active threads (including `summarizing`!) and `queued`/`running` runs in both rooms.
    let t_gen_sum = new_uuid_v7();
    let t_r2_exec = new_uuid_v7();
    let r_gen_running = new_uuid_v7();
    let r_gen_queued = new_uuid_v7();
    let r_r2_running = new_uuid_v7();
    {
        let r2_id = room2.room_id.clone();
        let t1 = t_gen_sum.clone();
        let t2 = t_r2_exec.clone();
        let rr1 = r_gen_running.clone();
        let rq1 = r_gen_queued.clone();
        let rr2 = r_r2_running.clone();
        let ts_c = ts.clone();
        store
            .write(move |tx| {
                tx.execute(
                    "INSERT INTO threads (
                        thread_id, room_id, root_message_id, kind, title, status,
                        moderator_type, moderator_id, max_turns, used_turns,
                        require_plan_approval, plan_version, created_by, created_at, updated_at
                     ) VALUES (
                        ?1, 'general', NULL, 'debate', 'Summarizing Debate', 'summarizing',
                        'worker', 'w-a', NULL, 3, 0, 0, 'admin', ?2, ?2
                     )",
                    rusqlite::params![t1, ts_c],
                )
                .expect("seed summarizing thread");
                tx.execute(
                    "INSERT INTO thread_participants (thread_id, worker_id, role, response_status, joined_at)
                     VALUES (?1, 'w-a', 'moderator', 'pending', ?2)",
                    rusqlite::params![t1, ts_c],
                )
                .expect("seed participant");
                tx.execute(
                    "INSERT INTO threads (
                        thread_id, room_id, root_message_id, kind, title, status,
                        moderator_type, moderator_id, max_turns, used_turns,
                        require_plan_approval, plan_version, created_by, created_at, updated_at
                     ) VALUES (
                        ?1, ?2, NULL, 'mission', 'Room2 Mission', 'executing',
                        'worker', 'w-b', 10, 2, 0, 1, 'admin', ?3, ?3
                     )",
                    rusqlite::params![t2, r2_id, ts_c],
                )
                .expect("seed room2 thread");
                tx.execute(
                    "INSERT INTO worker_runs (
                        run_id, worker_id, generation, connection_id, adapter_kind, model_id,
                        room_id, thread_id, trigger_kind, origin_actor_type, status,
                        suppressed_no_reply, prompt_preview, started_at, created_at
                     ) VALUES (
                        ?1, 'w-a', 1, NULL, 'claude_code', 'claude',
                        'general', ?2, 'debate', 'orchestrator', 'running', 0, 'summarize', ?3, ?3
                     )",
                    rusqlite::params![rr1, t1, ts_c],
                )
                .expect("seed running run");
                tx.execute(
                    "INSERT INTO worker_runs (
                        run_id, worker_id, generation, connection_id, adapter_kind, model_id,
                        room_id, thread_id, trigger_kind, origin_actor_type, status,
                        suppressed_no_reply, prompt_preview, created_at
                     ) VALUES (
                        ?1, 'w-a', 1, NULL, 'claude_code', 'claude',
                        'general', NULL, 'mention', 'worker', 'queued', 0, 'queued', ?2
                     )",
                    rusqlite::params![rq1, ts_c],
                )
                .expect("seed queued run");
                tx.execute(
                    "INSERT INTO worker_runs (
                        run_id, worker_id, generation, connection_id, adapter_kind, model_id,
                        room_id, thread_id, trigger_kind, origin_actor_type, status,
                        suppressed_no_reply, prompt_preview, started_at, created_at
                     ) VALUES (
                        ?1, 'w-b', 1, NULL, 'claude_code', 'claude',
                        ?2, NULL, 'mention', 'worker', 'running', 0, 'room2 run', ?3, ?3
                     )",
                    rusqlite::params![rr2, r2_id, ts_c],
                )
                .expect("seed room2 run");
                Ok(())
            })
            .await
            .expect("seed");
    }

    // RBAC checks: Member & Worker denied Kill Switch and Resume.
    assert_eq!(
        state
            .dispatch
            .trigger_kill_switch(
                &member_actor("alice"),
                KillSwitchRequest {
                    scope: KillSwitchScope::Global,
                    room_id: None,
                    reason: None,
                },
            )
            .await
            .expect_err("member denied kill switch")
            .code,
        ErrorCode::ErrAdminPrivilegeRequired
    );
    assert_eq!(
        state
            .dispatch
            .trigger_kill_switch(
                &actor_a,
                KillSwitchRequest {
                    scope: KillSwitchScope::Global,
                    room_id: None,
                    reason: None,
                },
            )
            .await
            .expect_err("worker denied kill switch")
            .code,
        ErrorCode::ErrHumanPrivilegeRequired
    );

    // 1. Trigger Room-scoped Kill Switch on `#general`.
    let ks_res = state
        .dispatch
        .trigger_kill_switch(
            &admin_actor(),
            KillSwitchRequest {
                scope: KillSwitchScope::Room,
                room_id: Some("general".to_owned()),
                reason: Some("halt runaway loop".to_owned()),
            },
        )
        .await
        .expect("room kill switch");
    assert!(!ks_res.state.global);
    assert_eq!(ks_res.state.rooms, vec!["general".to_owned()]);
    assert_eq!(ks_res.state.revision, 1);
    assert_eq!(ks_res.cancelled_runs, 2);
    assert_eq!(ks_res.cancelled_threads, 1);

    // Worker `@w-a` receives `dispatch.cancel` for the running run, and both runs are tombstoned.
    let cancel_frame = out_rx
        .try_recv()
        .expect("running run must emit dispatch.cancel");
    match cancel_frame {
        WorkerServerFrame::DispatchCancel(payload) => {
            assert_eq!(payload.run_id, r_gen_running);
            assert_eq!(payload.reason, CancelReason::KillSwitch);
        }
        other => panic!("expected DispatchCancel, got {other:?}"),
    }
    assert!(
        out_rx.try_recv().is_err(),
        "queued run should not emit cancel frame"
    );
    assert!(
        state
            .dispatch
            .is_run_cancelled_in_gate("w-a", &r_gen_queued)
            .await
    );

    // Verify `summarizing` thread in `#general` is `cancelled`, while `room2` is untouched!
    let (t1_status, t2_status, r2_run_status): (String, String, String) = store
        .read({
            let t1 = t_gen_sum.clone();
            let t2 = t_r2_exec.clone();
            let rr2 = r_r2_running.clone();
            move |conn| {
                let s1: String = conn
                    .query_row(
                        "SELECT status FROM threads WHERE thread_id = ?1",
                        rusqlite::params![t1],
                        |r| r.get(0),
                    )
                    .unwrap();
                let s2: String = conn
                    .query_row(
                        "SELECT status FROM threads WHERE thread_id = ?1",
                        rusqlite::params![t2],
                        |r| r.get(0),
                    )
                    .unwrap();
                let rs2: String = conn
                    .query_row(
                        "SELECT status FROM worker_runs WHERE run_id = ?1",
                        rusqlite::params![rr2],
                        |r| r.get(0),
                    )
                    .unwrap();
                Ok((s1, s2, rs2))
            }
        })
        .await
        .expect("check statuses");
    assert_eq!(t1_status, "cancelled");
    assert_eq!(t2_status, "executing");
    assert_eq!(r2_run_status, "running");

    // 2. Human posting a normal chat message while Kill Switch is active MUST NOT clear Kill
    //    Switch and MUST create 0 `worker_runs` (`US-004 AC-3`, `BR-006`).
    let m_during_ks = state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "Hello @w-a while kill switch is active".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("human message still posts during kill switch");
    assert_eq!(
        state.dispatch.kill_switch_state().await.expect("ks").rooms,
        vec!["general".to_owned()]
    );
    let runs_during_ks: i64 = store
        .read({
            let mid = m_during_ks.message_id.clone();
            move |conn| {
                Ok(conn
                    .query_row(
                        "SELECT COUNT(*) FROM worker_runs WHERE trigger_message_id = ?1",
                        rusqlite::params![mid],
                        |r| r.get(0),
                    )
                    .unwrap())
            }
        })
        .await
        .expect("count runs during ks");
    assert_eq!(runs_during_ks, 0);

    // 3. Explicit Admin Resume clears `#general` Kill Switch; new mentions work again.
    let resumed = state
        .dispatch
        .resume_kill_switch(
            &admin_actor(),
            ResumeKillSwitchRequest {
                scope: KillSwitchScope::Room,
                room_id: Some("general".to_owned()),
            },
        )
        .await
        .expect("resume general");
    assert!(resumed.rooms.is_empty());
    assert_eq!(resumed.revision, 2);

    let m_after_resume = state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "Now resumed @w-a".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post after resume");
    let runs_after_resume: i64 = store
        .read({
            let mid = m_after_resume.message_id.clone();
            move |conn| {
                Ok(conn
                    .query_row(
                        "SELECT COUNT(*) FROM worker_runs WHERE trigger_message_id = ?1 AND status = 'queued'",
                        rusqlite::params![mid],
                        |r| r.get(0),
                    )
                    .unwrap())
            }
        })
        .await
        .expect("count runs after resume");
    assert_eq!(runs_after_resume, 1);

    // 4. Global Kill Switch cancels `room-two`'s remaining thread & run too.
    let gks = state
        .dispatch
        .trigger_kill_switch(
            &admin_actor(),
            KillSwitchRequest {
                scope: KillSwitchScope::Global,
                room_id: None,
                reason: Some("global stop".to_owned()),
            },
        )
        .await
        .expect("global kill switch");
    assert!(gks.state.global);
    assert_eq!(gks.state.revision, 3);
    assert_eq!(gks.cancelled_runs, 2); // `r_r2_running` + `m_after_resume`'s queued run
    assert_eq!(gks.cancelled_threads, 1); // `t_r2_exec`
}

/// Regression test for `REQ-009 R2` & `REQ-010 R1` **Boundary A (Cancel wins first)**:
/// Pauses `trigger_kill_switch` synchronously right AFTER its SQLite cancel `COMMIT` and strictly
/// BEFORE `WorkerOutboundGate` registration (via `DomainEvent::KillSwitchChanged` in `post_commit`)
/// while `DispatchFence.write()` is STILL held. Proves a concurrent `dispatch_start` is blocked
/// until gate registration finishes, emits ZERO `dispatch.request` frames (0 worker launches),
/// and preserves exact 1-reservation / 1-budget accounting.
#[tokio::test]
async fn dispatch_fence_boundary_a_cancel_wins_even_paused_after_db_commit_before_gate_registration()
 {
    struct GateOnKillSwitchEvent {
        inner: Arc<RecordingEventPublisher>,
        hit_tx: StdMutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release_rx: StdMutex<Option<std::sync::mpsc::Receiver<()>>>,
    }

    impl EventPublisher for GateOnKillSwitchEvent {
        fn publish(&self, event: DomainEvent) {
            let is_ks = matches!(event, DomainEvent::KillSwitchChanged { .. });
            self.inner.publish(event);
            if is_ks {
                if let Some(tx) = self.hit_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = self.release_rx.lock().unwrap().take() {
                    let _ = rx.recv();
                }
            }
        }
    }

    let start = Utc.with_ymd_and_hms(2026, 12, 3, 15, 0, 0).unwrap();
    let clock = Arc::new(FixedClock::new(start));
    let recorder = Arc::new(RecordingEventPublisher::new());
    let (hit_tx, hit_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let events: Arc<dyn EventPublisher> = Arc::new(GateOnKillSwitchEvent {
        inner: Arc::clone(&recorder),
        hit_tx: StdMutex::new(Some(hit_tx)),
        release_rx: StdMutex::new(Some(release_rx)),
    });

    let store = Arc::new(HubStore::in_memory().expect("store"));
    let state = Arc::new(AppState::new(
        HubConfig::default(),
        Arc::clone(&store),
        clock.clone(),
        events,
    ));
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_tok = boot.initial_worker_token.expect("worker token");
    let ts = format_utc_ts(start);
    seed_daemon_workers(&store, &ts, &["w-sender", "w-target"]).await;
    let (actor_sender, _) = connect_worker(&state, "w-sender", "inst-s", &worker_tok).await;
    let (actor_target, _) = connect_worker(&state, "w-target", "inst-t", &worker_tok).await;
    let target_conn = match &actor_target {
        ActorContext::Worker { connection_id, .. } => connection_id.clone(),
        ActorContext::Human { .. } => unreachable!(),
    };
    let mut out_rx = state
        .dispatch
        .attach_worker_channel("w-target", &target_conn, CancellationToken::new())
        .await
        .expect("attach w-target");

    // Worker `@w-sender` mentions `@w-target`, atomically creating 1 `queued` run + 1 fanout + 1 budget.
    let msg = state
        .room
        .post_message(
            &actor_sender,
            "general",
            PostMessageRequest {
                body_md: "Please inspect @w-target".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post worker mention");
    let run_id: String = store
        .read({
            let mid = msg.message_id.clone();
            move |conn| {
                Ok(conn
                    .query_row(
                        "SELECT run_id FROM worker_runs WHERE trigger_message_id = ?1",
                        rusqlite::params![mid],
                        |r| r.get(0),
                    )
                    .unwrap())
            }
        })
        .await
        .expect("fetch queued run_id");

    // 1. Start `trigger_kill_switch` and wait until it pauses RIGHT AFTER DB cancel commit and
    //    strictly BEFORE `WorkerOutboundGate` registration.
    let dispatch_ks = state.dispatch.clone();
    let ks_task = tokio::spawn(async move {
        dispatch_ks
            .trigger_kill_switch(
                &admin_actor(),
                KillSwitchRequest {
                    scope: KillSwitchScope::Room,
                    room_id: Some("general".to_owned()),
                    reason: Some("boundary A".to_owned()),
                },
            )
            .await
    });
    tokio::time::timeout(StdDuration::from_secs(2), hit_rx)
        .await
        .expect("kill switch hit post-commit pause point")
        .expect("recv hit");

    // 2. Launch concurrent `dispatch_start` at the exact breakpoint: it MUST block on
    //    `DispatchFence.read()` and MUST NOT enqueue `dispatch.request`.
    let dispatch_start_svc = state.dispatch.clone();
    let rid_clone = run_id.clone();
    let mut ds_task = tokio::spawn(async move {
        dispatch_start_svc
            .dispatch_start(
                "w-target",
                &rid_clone,
                sample_dispatch_payload(&rid_clone, "general"),
            )
            .await
    });
    assert!(
        tokio::time::timeout(StdDuration::from_millis(40), &mut ds_task)
            .await
            .is_err(),
        "dispatch_start MUST stay blocked while DispatchFence.write() holds across DB commit + gate registration"
    );
    assert!(
        out_rx.try_recv().is_err(),
        "zero dispatch.request frames may be enqueued while paused before gate registration"
    );

    // 3. Release the Kill Switch breakpoint -> gate registers `run_id` -> `DispatchFence.write()` drops
    //    -> `dispatch_start` unblocks and immediately sees `SkippedCancelled`.
    release_tx.send(()).expect("release breakpoint");
    let ks_resp = ks_task.await.expect("join ks").expect("ks succeeds");
    assert_eq!(ks_resp.cancelled_runs, 1);

    let ds_outcome = tokio::time::timeout(StdDuration::from_secs(2), ds_task)
        .await
        .expect("dispatch_start finishes promptly")
        .expect("join ds")
        .expect("ds ok");
    assert_eq!(ds_outcome, DispatchStartOutcome::SkippedCancelled);
    assert!(
        out_rx.try_recv().is_err(),
        "Boundary A: 0 dispatch.request frames delivered -> 0 worker launches"
    );

    // Conservative monotonic accounting: run is `cancelled`, 1 reservation, 1 fanout, 1 auto_turn_count.
    let (status, fanout, auto_turns): (String, i64, i64) = store
        .read({
            let rid = run_id.clone();
            let mid = msg.message_id.clone();
            move |conn| {
                let st: String = conn
                    .query_row(
                        "SELECT status FROM worker_runs WHERE run_id = ?1",
                        rusqlite::params![rid],
                        |r| r.get(0),
                    )
                    .unwrap();
                let fo: i64 = conn
                    .query_row(
                        "SELECT auto_fanout_used FROM messages WHERE message_id = ?1",
                        rusqlite::params![mid],
                        |r| r.get(0),
                    )
                    .unwrap();
                let at: i64 = conn
                    .query_row(
                        "SELECT auto_turn_count FROM rooms WHERE room_id = 'general'",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap();
                Ok((st, fo, at))
            }
        })
        .await
        .expect("query final state");
    assert_eq!(status, "cancelled");
    assert_eq!(fanout, 1);
    assert_eq!(auto_turns, 1);
}

/// Regression test for `REQ-009 R2` & `REQ-010 R1` **Boundary B (Request wins first)**:
/// Pauses `dispatch_start` synchronously right AFTER its SQLite `queued -> running` CAS commit
/// and strictly BEFORE `outbound_tx.try_send(DispatchRequest)` (via `DomainEvent::WorkerRunUpdated(Running)`),
/// while `DispatchFence.read()` + `WorkerOutboundGate` are STILL held. Proves a concurrent
/// `trigger_kill_switch` blocks on `DispatchFence.write()` until `dispatch.request` is enqueued,
/// then appends `dispatch.cancel` onto the exact same single FIFO channel in strict order:
/// `[DispatchRequest(run_id), DispatchCancel(run_id, KillSwitch)]`.
#[tokio::test]
async fn dispatch_fence_boundary_b_request_wins_and_cancel_follows_in_strict_fifo_order() {
    struct GateOnRunRunningEvent {
        inner: Arc<RecordingEventPublisher>,
        hit_tx: StdMutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release_rx: StdMutex<Option<std::sync::mpsc::Receiver<()>>>,
    }

    impl EventPublisher for GateOnRunRunningEvent {
        fn publish(&self, event: DomainEvent) {
            let is_running = matches!(
                &event,
                DomainEvent::WorkerRunUpdated(run) if run.status == WorkerRunStatus::Running
            );
            self.inner.publish(event);
            if is_running {
                if let Some(tx) = self.hit_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = self.release_rx.lock().unwrap().take() {
                    let _ = rx.recv();
                }
            }
        }
    }

    let start = Utc.with_ymd_and_hms(2026, 12, 3, 15, 30, 0).unwrap();
    let clock = Arc::new(FixedClock::new(start));
    let recorder = Arc::new(RecordingEventPublisher::new());
    let (hit_tx, hit_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let events: Arc<dyn EventPublisher> = Arc::new(GateOnRunRunningEvent {
        inner: Arc::clone(&recorder),
        hit_tx: StdMutex::new(Some(hit_tx)),
        release_rx: StdMutex::new(Some(release_rx)),
    });

    let store = Arc::new(HubStore::in_memory().expect("store"));
    let state = Arc::new(AppState::new(
        HubConfig::default(),
        Arc::clone(&store),
        clock.clone(),
        events,
    ));
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_tok = boot.initial_worker_token.expect("worker token");
    let ts = format_utc_ts(start);
    seed_daemon_workers(&store, &ts, &["w-sender", "w-target"]).await;
    let (actor_sender, _) = connect_worker(&state, "w-sender", "inst-s", &worker_tok).await;
    let (actor_target, _) = connect_worker(&state, "w-target", "inst-t", &worker_tok).await;
    let target_conn = match &actor_target {
        ActorContext::Worker { connection_id, .. } => connection_id.clone(),
        ActorContext::Human { .. } => unreachable!(),
    };
    let mut out_rx = state
        .dispatch
        .attach_worker_channel("w-target", &target_conn, CancellationToken::new())
        .await
        .expect("attach w-target");

    let msg = state
        .room
        .post_message(
            &actor_sender,
            "general",
            PostMessageRequest {
                body_md: "Run task @w-target".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post mention");
    let run_id: String = store
        .read({
            let mid = msg.message_id.clone();
            move |conn| {
                Ok(conn
                    .query_row(
                        "SELECT run_id FROM worker_runs WHERE trigger_message_id = ?1",
                        rusqlite::params![mid],
                        |r| r.get(0),
                    )
                    .unwrap())
            }
        })
        .await
        .expect("fetch run_id");

    // 1. Start `dispatch_start` and wait until it pauses right after SQLite CAS (`running`)
    //    and strictly BEFORE pushing `dispatch.request`.
    let ds_svc = state.dispatch.clone();
    let rid_c = run_id.clone();
    let ds_task = tokio::spawn(async move {
        ds_svc
            .dispatch_start(
                "w-target",
                &rid_c,
                sample_dispatch_payload(&rid_c, "general"),
            )
            .await
    });
    tokio::time::timeout(StdDuration::from_secs(2), hit_rx)
        .await
        .expect("dispatch_start hit post-CAS pause")
        .expect("recv hit");

    // 2. Launch concurrent `trigger_kill_switch`: MUST block on `DispatchFence.write()` until
    //    `dispatch_start` finishes enqueuing `dispatch.request`!
    let ks_svc = state.dispatch.clone();
    let mut ks_task = tokio::spawn(async move {
        ks_svc
            .trigger_kill_switch(
                &admin_actor(),
                KillSwitchRequest {
                    scope: KillSwitchScope::Room,
                    room_id: Some("general".to_owned()),
                    reason: Some("boundary B".to_owned()),
                },
            )
            .await
    });
    assert!(
        tokio::time::timeout(StdDuration::from_millis(40), &mut ks_task)
            .await
            .is_err(),
        "trigger_kill_switch MUST wait on DispatchFence.write() until dispatch.request FIFO enqueue finishes"
    );

    // 3. Release `dispatch_start` -> pushes `DispatchRequest`, drops locks -> `trigger_kill_switch`
    //    commits `running -> cancelled` and pushes `DispatchCancel` strictly AFTER `DispatchRequest`!
    release_tx.send(()).expect("release dispatch_start");
    let ds_res = ds_task.await.expect("join ds").expect("ds ok");
    assert_eq!(ds_res, DispatchStartOutcome::Dispatched);
    let ks_res = tokio::time::timeout(StdDuration::from_secs(2), ks_task)
        .await
        .expect("ks finishes promptly")
        .expect("join ks")
        .expect("ks ok");
    assert_eq!(ks_res.cancelled_runs, 1);

    let first = out_rx.try_recv().expect("first FIFO frame");
    let second = out_rx.try_recv().expect("second FIFO frame");
    assert!(out_rx.try_recv().is_err(), "no extra frames");

    match first {
        WorkerServerFrame::DispatchRequest(req) => assert_eq!(req.run_id, run_id),
        other => panic!("first FIFO frame must be DispatchRequest, got {other:?}"),
    }
    match second {
        WorkerServerFrame::DispatchCancel(cancel) => {
            assert_eq!(cancel.run_id, run_id);
            assert_eq!(cancel.reason, CancelReason::KillSwitch);
        }
        other => panic!("second FIFO frame must be DispatchCancel, got {other:?}"),
    }

    let final_status: String = store
        .read({
            let rid = run_id.clone();
            move |conn| {
                Ok(conn
                    .query_row(
                        "SELECT status FROM worker_runs WHERE run_id = ?1",
                        rusqlite::params![rid],
                        |r| r.get(0),
                    )
                    .unwrap())
            }
        })
        .await
        .expect("query final run status");
    assert_eq!(final_status, "cancelled");
}

#[tokio::test]
async fn dispatch_start_closed_channel_marks_failed_without_retry_and_http_ws_ui_broadcasts_end_to_end()
 {
    let start = Utc.with_ymd_and_hms(2026, 12, 3, 16, 0, 0).unwrap();
    let clock = Arc::new(FixedClock::new(start));
    let store = Arc::new(HubStore::in_memory().expect("store"));
    let (state, _bus) =
        AppState::with_defaults(HubConfig::default(), HubStore::in_memory().expect("unused"));
    drop(state);

    let bus = Arc::new(nexus_core::ports::BroadcastEventPublisher::new(128));
    let state = Arc::new(AppState::new(
        HubConfig::default(),
        Arc::clone(&store),
        clock.clone(),
        bus,
    ));
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let admin_tok = boot.initial_admin_token.expect("admin token");
    let worker_tok = boot.initial_worker_token.expect("worker token");
    let ts = format_utc_ts(start);
    seed_daemon_workers(&store, &ts, &["w-dead"]).await;
    let (actor_dead, _) = connect_worker(&state, "w-dead", "inst-dead", &worker_tok).await;
    let conn_dead = match &actor_dead {
        ActorContext::Worker { connection_id, .. } => connection_id.clone(),
        ActorContext::Human { .. } => unreachable!(),
    };

    // Attach a channel whose receiver is immediately dropped -> `dispatch_start` must record
    // `failed (ERR_DISPATCH_SEND_FAILED)` with zero automatic retries (`ADR-006` §4).
    let dead_rx = state
        .dispatch
        .attach_worker_channel("w-dead", &conn_dead, CancellationToken::new())
        .await
        .expect("attach w-dead");
    drop(dead_rx);

    let msg = state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "Wake @w-dead".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post mention");
    let run_id: String = store
        .read({
            let mid = msg.message_id.clone();
            move |conn| {
                Ok(conn
                    .query_row(
                        "SELECT run_id FROM worker_runs WHERE trigger_message_id = ?1",
                        rusqlite::params![mid],
                        |r| r.get(0),
                    )
                    .unwrap())
            }
        })
        .await
        .expect("run_id");

    let send_res = state
        .dispatch
        .dispatch_start(
            "w-dead",
            &run_id,
            sample_dispatch_payload(&run_id, "general"),
        )
        .await
        .expect("dispatch_start returns SendFailed cleanly");
    assert_eq!(send_res, DispatchStartOutcome::SendFailed);

    let (failed_status, err_msg): (String, Option<String>) = store
        .read({
            let rid = run_id.clone();
            move |conn| {
                Ok(conn
                    .query_row(
                        "SELECT status, error_message FROM worker_runs WHERE run_id = ?1",
                        rusqlite::params![rid],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .unwrap())
            }
        })
        .await
        .expect("query failed run");
    assert_eq!(failed_status, "failed");
    assert_eq!(err_msg.as_deref(), Some("ERR_DISPATCH_SEND_FAILED"));

    // Real HTTP + WS /ws/ui end-to-end verification for leader, budget, kill-switch, and resume.
    let router = build_router(Arc::clone(&state));
    let server = BoundHubServer::bind("127.0.0.1", 0, router, None)
        .await
        .expect("bind");
    let addr = server.local_addr();
    let base_url = format!("http://{addr}");
    let shutdown = CancellationToken::new();
    let shutdown_srv = shutdown.clone();
    let srv_task = tokio::spawn(async move { server.serve_until(shutdown_srv).await });

    let mut ws_req = format!("ws://{addr}/ws/ui")
        .into_client_request()
        .expect("ws req");
    ws_req.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", admin_tok.expose()).parse().unwrap(),
    );
    let (mut ws_stream, _) = tokio_tungstenite::connect_async(ws_req)
        .await
        .expect("connect ws/ui");
    let init_text = tokio::time::timeout(StdDuration::from_secs(2), ws_stream.next())
        .await
        .expect("init frame")
        .expect("some")
        .expect("ok")
        .into_text()
        .expect("text");
    let init_frame: UiServerFrame = serde_json::from_str(&init_text).expect("parse init");
    assert!(matches!(init_frame, UiServerFrame::SnapshotInit(_)));

    let http = reqwest::Client::new();
    let set_leader_resp: RoomSummary = http
        .put(format!("{base_url}/api/v1/admin/rooms/general/leader"))
        .bearer_auth(admin_tok.expose())
        .json(&SetRoomLeaderRequest {
            leader_type: LeaderType::Worker,
            leader_id: Some("w-dead".to_owned()),
            reason: None,
        })
        .send()
        .await
        .expect("set leader")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("json");
    assert_eq!(set_leader_resp.leader_id.as_deref(), Some("w-dead"));

    let set_budget_resp: RoomSummary = http
        .put(format!("{base_url}/api/v1/admin/rooms/general/budget"))
        .bearer_auth(admin_tok.expose())
        .json(&SetRoomBudgetRequest { turn_budget: 9 })
        .send()
        .await
        .expect("set budget")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("json");
    assert_eq!(set_budget_resp.turn_budget, 9);

    let ks_resp: KillSwitchResponse = http
        .post(format!("{base_url}/api/v1/admin/kill-switch"))
        .bearer_auth(admin_tok.expose())
        .json(&KillSwitchRequest {
            scope: KillSwitchScope::Room,
            room_id: Some("general".to_owned()),
            reason: Some("ws verify".to_owned()),
        })
        .send()
        .await
        .expect("kill switch")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("json");
    assert_eq!(ks_resp.state.rooms, vec!["general".to_owned()]);

    let resume_resp: KillSwitchStateDto = http
        .post(format!("{base_url}/api/v1/admin/resume"))
        .bearer_auth(admin_tok.expose())
        .json(&ResumeKillSwitchRequest {
            scope: KillSwitchScope::Room,
            room_id: Some("general".to_owned()),
        })
        .send()
        .await
        .expect("resume")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("json");
    assert!(resume_resp.rooms.is_empty());

    // Confirm WS /ws/ui observed `room.updated` (leader + budget) AND `kill_switch.updated` (activate + resume).
    let mut saw_leader_room = false;
    let mut saw_budget_room = false;
    let mut saw_ks_on = false;
    let mut saw_ks_off = false;
    for _ in 0..16 {
        if saw_leader_room && saw_budget_room && saw_ks_on && saw_ks_off {
            break;
        }
        let Ok(Some(Ok(msg))) =
            tokio::time::timeout(StdDuration::from_secs(2), ws_stream.next()).await
        else {
            break;
        };
        if let WsMessage::Text(txt) = msg {
            if let Ok(frame) = serde_json::from_str::<UiServerFrame>(&txt) {
                match frame {
                    UiServerFrame::RoomUpdated(r) => {
                        if r.leader_id.as_deref() == Some("w-dead") {
                            saw_leader_room = true;
                        }
                        if r.turn_budget == 9 {
                            saw_budget_room = true;
                        }
                    }
                    UiServerFrame::KillSwitchUpdated(ks) => {
                        if ks.rooms.contains(&"general".to_owned()) {
                            saw_ks_on = true;
                        } else if !ks.global && ks.rooms.is_empty() {
                            saw_ks_off = true;
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    assert!(
        saw_leader_room,
        "WS /ws/ui must receive room.updated for leader"
    );
    assert!(
        saw_budget_room,
        "WS /ws/ui must receive room.updated for budget"
    );
    assert!(
        saw_ks_on,
        "WS /ws/ui must receive kill_switch.updated on activation"
    );
    assert!(
        saw_ks_off,
        "WS /ws/ui must receive kill_switch.updated on resume"
    );

    // Verify Human Member creation token works for `/leader/transfer` over HTTP too (403 ERR_NOT_LEADER).
    let alice: HumanWithTokenResponse = http
        .post(format!("{base_url}/api/v1/admin/humans"))
        .bearer_auth(admin_tok.expose())
        .json(&CreateHumanRequest {
            human_id: "alice".to_owned(),
            display_name: "Alice".to_owned(),
            role: HumanRole::Member,
        })
        .send()
        .await
        .expect("create alice")
        .error_for_status()
        .expect("201")
        .json()
        .await
        .expect("json");
    let bad_transfer = http
        .post(format!("{base_url}/api/v1/rooms/general/leader/transfer"))
        .bearer_auth(alice.token.expose())
        .json(&TransferLeaderRequest {
            target_type: LeaderType::Human,
            target_id: "alice".to_owned(),
            reason: None,
        })
        .send()
        .await
        .expect("non-leader transfer");
    assert_eq!(bad_transfer.status(), reqwest::StatusCode::FORBIDDEN);
    let env: ErrorEnvelope = bad_transfer.json().await.expect("decode env");
    assert_eq!(env.error.code, ErrorCode::ErrNotLeader);

    shutdown.cancel();
    srv_task.await.expect("join").expect("clean shutdown");
}

/// Regression test for `REQ-038 R1`:
/// Aborting the caller future of `trigger_kill_switch` right AFTER SQLite cancel `COMMIT` and
/// BEFORE `WorkerOutboundGate` registration MUST NOT drop `DispatchFence.write()` prematurely or
/// lose worker tombstones / `dispatch.cancel` FIFO frames.
#[tokio::test]
async fn kill_switch_caller_abort_after_db_commit_still_completes_tombstones_and_fifo_cancel() {
    struct GateOnKillSwitchEvent {
        inner: Arc<RecordingEventPublisher>,
        hit_tx: StdMutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release_rx: StdMutex<Option<std::sync::mpsc::Receiver<()>>>,
    }

    impl EventPublisher for GateOnKillSwitchEvent {
        fn publish(&self, event: DomainEvent) {
            let is_ks = matches!(event, DomainEvent::KillSwitchChanged { .. });
            self.inner.publish(event);
            if is_ks {
                if let Some(tx) = self.hit_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = self.release_rx.lock().unwrap().take() {
                    let _ = rx.recv();
                }
            }
        }
    }

    let start = Utc.with_ymd_and_hms(2026, 12, 3, 17, 0, 0).unwrap();
    let clock = Arc::new(FixedClock::new(start));
    let recorder = Arc::new(RecordingEventPublisher::new());
    let (hit_tx, hit_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let events: Arc<dyn EventPublisher> = Arc::new(GateOnKillSwitchEvent {
        inner: Arc::clone(&recorder),
        hit_tx: StdMutex::new(Some(hit_tx)),
        release_rx: StdMutex::new(Some(release_rx)),
    });

    let store = Arc::new(HubStore::in_memory().expect("store"));
    let state = Arc::new(AppState::new(
        HubConfig::default(),
        Arc::clone(&store),
        clock.clone(),
        events,
    ));
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_tok = boot.initial_worker_token.expect("worker token");
    let ts = format_utc_ts(start);
    seed_daemon_workers(&store, &ts, &["w-sender", "w-target"]).await;
    let (actor_sender, _) = connect_worker(&state, "w-sender", "inst-s", &worker_tok).await;
    let (actor_target, _) = connect_worker(&state, "w-target", "inst-t", &worker_tok).await;
    let target_conn = match &actor_target {
        ActorContext::Worker { connection_id, .. } => connection_id.clone(),
        ActorContext::Human { .. } => unreachable!(),
    };
    let mut out_rx = state
        .dispatch
        .attach_worker_channel("w-target", &target_conn, CancellationToken::new())
        .await
        .expect("attach w-target");

    // Seed run 1 (`running`, already dispatched) and run 2 (`queued`).
    let m1 = state
        .room
        .post_message(
            &actor_sender,
            "general",
            PostMessageRequest {
                body_md: "Run 1 @w-target".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post m1");
    let m2 = state
        .room
        .post_message(
            &actor_sender,
            "general",
            PostMessageRequest {
                body_md: "Run 2 @w-target".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post m2");

    let (r1, r2): (String, String) = store
        .read({
            let m1_id = m1.message_id.clone();
            let m2_id = m2.message_id.clone();
            move |conn| {
                let r1: String = conn
                    .query_row(
                        "SELECT run_id FROM worker_runs WHERE trigger_message_id = ?1",
                        rusqlite::params![m1_id],
                        |r| r.get(0),
                    )
                    .unwrap();
                let r2: String = conn
                    .query_row(
                        "SELECT run_id FROM worker_runs WHERE trigger_message_id = ?1",
                        rusqlite::params![m2_id],
                        |r| r.get(0),
                    )
                    .unwrap();
                Ok((r1, r2))
            }
        })
        .await
        .expect("fetch run ids");

    assert_eq!(
        state
            .dispatch
            .dispatch_start("w-target", &r1, sample_dispatch_payload(&r1, "general"))
            .await
            .expect("start r1"),
        DispatchStartOutcome::Dispatched
    );

    // Trigger Kill Switch and wait until DB commit finishes while paused before gate registration.
    let dispatch_ks = state.dispatch.clone();
    let ks_caller = tokio::spawn(async move {
        dispatch_ks
            .trigger_kill_switch(
                &admin_actor(),
                KillSwitchRequest {
                    scope: KillSwitchScope::Room,
                    room_id: Some("general".to_owned()),
                    reason: Some("abort caller after commit".to_owned()),
                },
            )
            .await
    });
    tokio::time::timeout(StdDuration::from_secs(2), hit_rx)
        .await
        .expect("timeout waiting for kill switch commit")
        .expect("hit channel");

    // Abort the caller task completely (simulating HTTP client disconnect mid-request).
    ks_caller.abort();
    let join_err = ks_caller.await.expect_err("caller task must be cancelled");
    assert!(join_err.is_cancelled());

    // A concurrent `dispatch_start` on `r2` MUST remain blocked on `DispatchFence.write()` while
    // the detached Kill Switch critical task finishes gate registration.
    let dispatch_start_r2 = state.dispatch.clone();
    let r2_clone = r2.clone();
    let start_r2_task = tokio::spawn(async move {
        dispatch_start_r2
            .dispatch_start(
                "w-target",
                &r2_clone,
                sample_dispatch_payload(&r2_clone, "general"),
            )
            .await
    });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert!(
        !start_r2_task.is_finished(),
        "detached Kill Switch task must still hold DispatchFence.write() after caller abort"
    );

    // Release the post-commit barrier; detached task must register tombstones + enqueue cancel.
    release_tx.send(()).expect("release barrier");
    let r2_outcome = tokio::time::timeout(StdDuration::from_secs(2), start_r2_task)
        .await
        .expect("start_r2 finishes after fence release")
        .expect("join start_r2")
        .expect("start_r2 ok");
    assert_eq!(r2_outcome, DispatchStartOutcome::SkippedCancelled);

    // Tombstones for BOTH runs and FIFO frames `[DispatchRequest(r1), DispatchCancel(r1)]` must exist.
    assert!(
        state
            .dispatch
            .is_run_cancelled_in_gate("w-target", &r1)
            .await
    );
    assert!(
        state
            .dispatch
            .is_run_cancelled_in_gate("w-target", &r2)
            .await
    );
    match out_rx.try_recv().expect("frame 1") {
        WorkerServerFrame::DispatchRequest(req) => assert_eq!(req.run_id, r1),
        other => panic!("expected DispatchRequest(r1), got {other:?}"),
    }
    match out_rx.try_recv().expect("frame 2") {
        WorkerServerFrame::DispatchCancel(cancel) => {
            assert_eq!(cancel.run_id, r1);
            assert_eq!(cancel.reason, CancelReason::KillSwitch);
        }
        other => panic!("expected DispatchCancel(r1), got {other:?}"),
    }
    assert!(
        out_rx.try_recv().is_err(),
        "r2 must never enqueue a DispatchRequest after aborted Kill Switch"
    );
}

/// Regression test for `REQ-038 R1`:
/// Aborting the caller future of `dispatch_start` right AFTER SQLite `queued -> running` CAS
/// MUST still complete FIFO `dispatch.request` enqueue (before a subsequent Kill Switch enqueues
/// `dispatch.cancel`), and when the worker channel is closed it MUST still persist `failed
/// (ERR_DISPATCH_SEND_FAILED)` instead of stranding a `running` row without a frame.
#[tokio::test]
async fn dispatch_start_caller_abort_completes_fifo_push_or_send_failed_rollup() {
    struct GateOnRunningEvent {
        inner: Arc<RecordingEventPublisher>,
        hit_tx: StdMutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release_rx: StdMutex<Option<std::sync::mpsc::Receiver<()>>>,
    }

    impl EventPublisher for GateOnRunningEvent {
        fn publish(&self, event: DomainEvent) {
            let is_running = matches!(
                &event,
                DomainEvent::WorkerRunUpdated(dto) if dto.status == WorkerRunStatus::Running
            );
            self.inner.publish(event);
            if is_running {
                if let Some(tx) = self.hit_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = self.release_rx.lock().unwrap().take() {
                    let _ = rx.recv();
                }
            }
        }
    }

    // Subcase A: channel stays open -> aborted `dispatch_start` still pushes `DispatchRequest`
    // before Kill Switch acquires `DispatchFence.write()` and pushes `DispatchCancel`.
    {
        let start = Utc.with_ymd_and_hms(2026, 12, 3, 17, 10, 0).unwrap();
        let clock = Arc::new(FixedClock::new(start));
        let recorder = Arc::new(RecordingEventPublisher::new());
        let (hit_tx, hit_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let events: Arc<dyn EventPublisher> = Arc::new(GateOnRunningEvent {
            inner: Arc::clone(&recorder),
            hit_tx: StdMutex::new(Some(hit_tx)),
            release_rx: StdMutex::new(Some(release_rx)),
        });

        let store = Arc::new(HubStore::in_memory().expect("store"));
        let state = Arc::new(AppState::new(
            HubConfig::default(),
            Arc::clone(&store),
            clock.clone(),
            events,
        ));
        let boot = state.auth.bootstrap().await.expect("bootstrap");
        let worker_tok = boot.initial_worker_token.expect("worker token");
        let ts = format_utc_ts(start);
        seed_daemon_workers(&store, &ts, &["w-target"]).await;
        let (actor_target, _) = connect_worker(&state, "w-target", "inst-t", &worker_tok).await;
        let target_conn = match &actor_target {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let mut out_rx = state
            .dispatch
            .attach_worker_channel("w-target", &target_conn, CancellationToken::new())
            .await
            .expect("attach w-target");

        let msg = state
            .room
            .post_message(
                &admin_actor(),
                "general",
                PostMessageRequest {
                    body_md: "Start @w-target".to_owned(),
                    thread_id: None,
                    attachment_ids: Vec::new(),
                },
            )
            .await
            .expect("post");
        let run_id: String = store
            .read({
                let mid = msg.message_id.clone();
                move |conn| {
                    Ok(conn
                        .query_row(
                            "SELECT run_id FROM worker_runs WHERE trigger_message_id = ?1",
                            rusqlite::params![mid],
                            |r| r.get(0),
                        )
                        .unwrap())
                }
            })
            .await
            .expect("run id");

        let dispatch_start_svc = state.dispatch.clone();
        let run_id_c = run_id.clone();
        let start_caller = tokio::spawn(async move {
            dispatch_start_svc
                .dispatch_start(
                    "w-target",
                    &run_id_c,
                    sample_dispatch_payload(&run_id_c, "general"),
                )
                .await
        });
        tokio::time::timeout(StdDuration::from_secs(2), hit_rx)
            .await
            .expect("hit running barrier")
            .expect("hit channel");

        // Abort the `dispatch_start` caller mid-flight.
        start_caller.abort();
        assert!(start_caller.await.expect_err("aborted").is_cancelled());

        // Start Kill Switch concurrently; it must wait for detached `dispatch_start` to finish.
        let dispatch_ks = state.dispatch.clone();
        let ks_task = tokio::spawn(async move {
            dispatch_ks
                .trigger_kill_switch(
                    &admin_actor(),
                    KillSwitchRequest {
                        scope: KillSwitchScope::Room,
                        room_id: Some("general".to_owned()),
                        reason: Some("after aborted dispatch_start".to_owned()),
                    },
                )
                .await
        });
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert!(
            !ks_task.is_finished(),
            "Kill Switch must wait on DispatchFence.write() until detached dispatch_start finishes"
        );

        release_tx.send(()).expect("release");
        let ks_resp = tokio::time::timeout(StdDuration::from_secs(2), ks_task)
            .await
            .expect("ks finishes")
            .expect("join ks")
            .expect("ks ok");
        assert_eq!(ks_resp.cancelled_runs, 1);

        match out_rx.try_recv().expect("frame 1") {
            WorkerServerFrame::DispatchRequest(req) => assert_eq!(req.run_id, run_id),
            other => panic!("expected DispatchRequest first, got {other:?}"),
        }
        match out_rx.try_recv().expect("frame 2") {
            WorkerServerFrame::DispatchCancel(cancel) => {
                assert_eq!(cancel.run_id, run_id);
                assert_eq!(cancel.reason, CancelReason::KillSwitch);
            }
            other => panic!("expected DispatchCancel second, got {other:?}"),
        }
        assert!(out_rx.try_recv().is_err());
    }

    // Subcase B: receiver drops right before `try_send` after caller abort -> detached task must
    // still transition `running -> failed (ERR_DISPATCH_SEND_FAILED)` instead of stranding `running`.
    {
        let start = Utc.with_ymd_and_hms(2026, 12, 3, 17, 20, 0).unwrap();
        let clock = Arc::new(FixedClock::new(start));
        let recorder = Arc::new(RecordingEventPublisher::new());
        let (hit_tx, hit_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let events: Arc<dyn EventPublisher> = Arc::new(GateOnRunningEvent {
            inner: Arc::clone(&recorder),
            hit_tx: StdMutex::new(Some(hit_tx)),
            release_rx: StdMutex::new(Some(release_rx)),
        });

        let store = Arc::new(HubStore::in_memory().expect("store"));
        let state = Arc::new(AppState::new(
            HubConfig::default(),
            Arc::clone(&store),
            clock.clone(),
            events,
        ));
        let boot = state.auth.bootstrap().await.expect("bootstrap");
        let worker_tok = boot.initial_worker_token.expect("worker token");
        let ts = format_utc_ts(start);
        seed_daemon_workers(&store, &ts, &["w-target"]).await;
        let (actor_target, _) = connect_worker(&state, "w-target", "inst-t2", &worker_tok).await;
        let target_conn = match &actor_target {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let out_rx = state
            .dispatch
            .attach_worker_channel("w-target", &target_conn, CancellationToken::new())
            .await
            .expect("attach w-target");

        let msg = state
            .room
            .post_message(
                &admin_actor(),
                "general",
                PostMessageRequest {
                    body_md: "Start then disconnect @w-target".to_owned(),
                    thread_id: None,
                    attachment_ids: Vec::new(),
                },
            )
            .await
            .expect("post");
        let run_id: String = store
            .read({
                let mid = msg.message_id.clone();
                move |conn| {
                    Ok(conn
                        .query_row(
                            "SELECT run_id FROM worker_runs WHERE trigger_message_id = ?1",
                            rusqlite::params![mid],
                            |r| r.get(0),
                        )
                        .unwrap())
                }
            })
            .await
            .expect("run id");

        let dispatch_start_svc = state.dispatch.clone();
        let run_id_c = run_id.clone();
        let start_caller = tokio::spawn(async move {
            dispatch_start_svc
                .dispatch_start(
                    "w-target",
                    &run_id_c,
                    sample_dispatch_payload(&run_id_c, "general"),
                )
                .await
        });
        tokio::time::timeout(StdDuration::from_secs(2), hit_rx)
            .await
            .expect("hit running barrier")
            .expect("hit channel");

        // Abort caller AND drop receiver before releasing barrier.
        start_caller.abort();
        assert!(start_caller.await.expect_err("aborted").is_cancelled());
        drop(out_rx);
        release_tx.send(()).expect("release");

        // Acquiring `DispatchFence.write()` via `resume_kill_switch` synchronizes with the
        // detached `dispatch_start` task exiting after its fallback DB update.
        state
            .dispatch
            .resume_kill_switch(
                &admin_actor(),
                ResumeKillSwitchRequest {
                    scope: KillSwitchScope::Room,
                    room_id: Some("general".to_owned()),
                },
            )
            .await
            .expect("barrier sync via resume");

        let (status, err_msg): (String, Option<String>) = store
            .read({
                let rid = run_id.clone();
                move |conn| {
                    Ok(conn
                        .query_row(
                            "SELECT status, error_message FROM worker_runs WHERE run_id = ?1",
                            rusqlite::params![rid],
                            |r| Ok((r.get(0)?, r.get(1)?)),
                        )
                        .unwrap())
                }
            })
            .await
            .expect("read run");
        assert_eq!(status, "failed");
        assert_eq!(err_msg.as_deref(), Some("ERR_DISPATCH_SEND_FAILED"));
    }
}

/// Regression test for `REQ-038 R2`:
/// Reaching the room turn budget *exactly* (with zero overflow mentions on the triggering message)
/// MUST block pre-existing queued worker-originated autonomous runs in the same room and emit the
/// budget-exhausted system notification, while preserving already-`running` turns, Human-triggered
/// runs, other rooms, and the current message's admitted run; a subsequent Human message resets
/// `auto_turn_count = 0` without auto-resuming the blocked pre-existing run.
#[tokio::test]
async fn exact_turn_budget_reach_blocks_preexisting_queued_autonomous_runs_and_posts_notice() {
    let start = Utc.with_ymd_and_hms(2026, 12, 3, 17, 30, 0).unwrap();
    let clock = Arc::new(FixedClock::new(start));
    let recorder = Arc::new(RecordingEventPublisher::new());
    let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
    let state = Arc::new(AppState::new(
        HubConfig::default(),
        Arc::clone(&store),
        clock.clone(),
        recorder.clone(),
    ));
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_tok = boot.initial_worker_token.expect("worker token");
    let ts = format_utc_ts(start);
    seed_daemon_workers(&store, &ts, &["w-sender", "w-1", "w-2", "w-3", "w-run"]).await;
    let (actor_sender, _) = connect_worker(&state, "w-sender", "inst-s", &worker_tok).await;
    let (actor_w1, _) = connect_worker(&state, "w-1", "inst-1", &worker_tok).await;
    let (actor_wrun, _) = connect_worker(&state, "w-run", "inst-r", &worker_tok).await;

    let w1_conn = match &actor_w1 {
        ActorContext::Worker { connection_id, .. } => connection_id.clone(),
        ActorContext::Human { .. } => unreachable!(),
    };
    let _w1_rx = state
        .dispatch
        .attach_worker_channel("w-1", &w1_conn, CancellationToken::new())
        .await
        .expect("attach w-1");

    let wrun_conn = match &actor_wrun {
        ActorContext::Worker { connection_id, .. } => connection_id.clone(),
        ActorContext::Human { .. } => unreachable!(),
    };
    let _wrun_rx = state
        .dispatch
        .attach_worker_channel("w-run", &wrun_conn, CancellationToken::new())
        .await
        .expect("attach w-run");

    // Create a second room to verify room isolation.
    let room2 = state
        .room
        .create_room(
            &admin_actor(),
            CreateRoomRequest {
                name: "other-room".to_owned(),
                description: None,
                turn_budget: Some(5),
            },
        )
        .await
        .expect("create other-room");

    // Set `#general` budget to 2.
    state
        .room
        .set_room_budget(
            &admin_actor(),
            "general",
            SetRoomBudgetRequest { turn_budget: 2 },
        )
        .await
        .expect("set budget 2");

    // Seed a Human-originated queued run in `#general`, an already-running run in `#general`,
    // and a worker-originated queued run in `other-room`.
    let m_human = state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "Human direct @w-3 and @w-run".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("human direct");
    let m_other = state
        .room
        .post_message(
            &actor_sender,
            &room2.room_id,
            PostMessageRequest {
                body_md: "Other room @w-1".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("other room worker msg");

    let (human_w3_run, running_run_id, other_room_run): (String, String, String) = store
        .read({
            let mh = m_human.message_id.clone();
            let mo = m_other.message_id.clone();
            move |conn| {
                let hw3: String = conn
                    .query_row(
                        "SELECT run_id FROM worker_runs WHERE trigger_message_id = ?1 AND worker_id = 'w-3'",
                        rusqlite::params![mh],
                        |r| r.get(0),
                    )
                    .unwrap();
                let wr: String = conn
                    .query_row(
                        "SELECT run_id FROM worker_runs WHERE trigger_message_id = ?1 AND worker_id = 'w-run'",
                        rusqlite::params![mh],
                        |r| r.get(0),
                    )
                    .unwrap();
                let orun: String = conn
                    .query_row(
                        "SELECT run_id FROM worker_runs WHERE trigger_message_id = ?1",
                        rusqlite::params![mo],
                        |r| r.get(0),
                    )
                    .unwrap();
                Ok((hw3, wr, orun))
            }
        })
        .await
        .expect("fetch baseline runs");

    assert_eq!(
        state
            .dispatch
            .dispatch_start(
                "w-run",
                &running_run_id,
                sample_dispatch_payload(&running_run_id, "general"),
            )
            .await
            .expect("start running turn"),
        DispatchStartOutcome::Dispatched
    );

    // M1 (worker): mentions `@w-1` -> `auto_turn_count` becomes 1/2, M1's run stays `queued`.
    let m1 = state
        .room
        .post_message(
            &actor_sender,
            "general",
            PostMessageRequest {
                body_md: "First hop @w-1".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("m1");

    // M2 (worker): mentions `@w-2` -> EXACTLY reaches 2/2 with zero overflow targets!
    let m2 = state
        .room
        .post_message(
            &actor_sender,
            "general",
            PostMessageRequest {
                body_md: "Exact limit hop @w-2".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("m2");

    let (m1_run_id, m1_status, m2_status, hw3_status, running_status, other_status): (
        String,
        String,
        String,
        String,
        String,
        String,
    ) = store
        .read({
            let m1_id = m1.message_id.clone();
            let m2_id = m2.message_id.clone();
            let hw3 = human_w3_run.clone();
            let wr = running_run_id.clone();
            let orun = other_room_run.clone();
            move |conn| {
                let (r1, s1): (String, String) = conn
                    .query_row(
                        "SELECT run_id, status FROM worker_runs WHERE trigger_message_id = ?1",
                        rusqlite::params![m1_id],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .unwrap();
                let s2: String = conn
                    .query_row(
                        "SELECT status FROM worker_runs WHERE trigger_message_id = ?1",
                        rusqlite::params![m2_id],
                        |r| r.get(0),
                    )
                    .unwrap();
                let sh: String = conn
                    .query_row(
                        "SELECT status FROM worker_runs WHERE run_id = ?1",
                        rusqlite::params![hw3],
                        |r| r.get(0),
                    )
                    .unwrap();
                let srun: String = conn
                    .query_row(
                        "SELECT status FROM worker_runs WHERE run_id = ?1",
                        rusqlite::params![wr],
                        |r| r.get(0),
                    )
                    .unwrap();
                let sother: String = conn
                    .query_row(
                        "SELECT status FROM worker_runs WHERE run_id = ?1",
                        rusqlite::params![orun],
                        |r| r.get(0),
                    )
                    .unwrap();
                Ok((r1, s1, s2, sh, srun, sother))
            }
        })
        .await
        .expect("inspect run statuses");

    assert_eq!(
        m1_status, "blocked_budget",
        "pre-existing queued autonomous run M1 must be blocked when M2 reaches 2/2"
    );
    assert_eq!(
        m2_status, "queued",
        "current message M2's admitted run must be preserved"
    );
    assert_eq!(
        hw3_status, "queued",
        "Human-triggered queued run must remain untouched"
    );
    assert_eq!(
        running_status, "running",
        "already-running turn must remain untouched"
    );
    assert_eq!(
        other_status, "queued",
        "other room queued autonomous run must remain untouched"
    );

    // Exhaustion system notice must be posted in `#general`.
    let msgs = state
        .room
        .list_messages(&admin_actor(), "general", MessageListQuery::default())
        .await
        .expect("list messages");
    assert!(
        msgs.messages.iter().any(|m| {
            m.sender_type == SenderType::System && m.body_md.contains("Turn budget reached (2/2)")
        }),
        "expected budget exhaustion system notice in #general"
    );

    // Attempting `dispatch_start` on M1's blocked run must return `SkippedBlockedBudget`.
    assert_eq!(
        state
            .dispatch
            .dispatch_start(
                "w-1",
                &m1_run_id,
                sample_dispatch_payload(&m1_run_id, "general"),
            )
            .await
            .expect("dispatch_start m1"),
        DispatchStartOutcome::SkippedBlockedBudget
    );

    // Human message resets `auto_turn_count = 0`, but M1 MUST remain `blocked_budget`.
    state
        .room
        .post_message(
            &admin_actor(),
            "general",
            PostMessageRequest {
                body_md: "Human reset check".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("human reset");
    let room_after = state
        .room
        .get_room(&admin_actor(), "general")
        .await
        .expect("get room");
    assert_eq!(room_after.auto_turn_count, 0);
    let m1_status_after: String = store
        .read({
            let r1 = m1_run_id.clone();
            move |conn| {
                Ok(conn
                    .query_row(
                        "SELECT status FROM worker_runs WHERE run_id = ?1",
                        rusqlite::params![r1],
                        |r| r.get(0),
                    )
                    .unwrap())
            }
        })
        .await
        .expect("recheck m1");
    assert_eq!(m1_status_after, "blocked_budget");
}

/// Regression test for `REQ-038 R3`:
/// CommonMark lazy blockquote continuations (`> quote\n@w-target`) and document-leading indented
/// code blocks (`    @w-target`) posted by a worker MUST reserve 0 runs and consume 0 budget,
/// while the same mention in normal paragraph text reserves 1 run and increments `auto_turn_count`.
#[tokio::test]
async fn lazy_blockquote_and_indented_code_mentions_reserve_zero_runs_and_budget() {
    let start = Utc.with_ymd_and_hms(2026, 12, 3, 17, 45, 0).unwrap();
    let clock = Arc::new(FixedClock::new(start));
    let recorder = Arc::new(RecordingEventPublisher::new());
    let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
    let state = Arc::new(AppState::new(
        HubConfig::default(),
        Arc::clone(&store),
        clock.clone(),
        recorder.clone(),
    ));
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_tok = boot.initial_worker_token.expect("worker token");
    let ts = format_utc_ts(start);
    seed_daemon_workers(&store, &ts, &["w-sender", "w-target"]).await;
    let (actor_sender, _) = connect_worker(&state, "w-sender", "inst-s", &worker_tok).await;

    let m_lazy_quote = state
        .room
        .post_message(
            &actor_sender,
            "general",
            PostMessageRequest {
                body_md: "> 인용 시작\n@w-target".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post lazy quote");
    let m_indented = state
        .room
        .post_message(
            &actor_sender,
            "general",
            PostMessageRequest {
                body_md: "    @w-target".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post indented code");
    let m_cr_quote = state
        .room
        .post_message(
            &actor_sender,
            "general",
            PostMessageRequest {
                body_md: "설명\r> @w-target".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post CR quote");
    let m_cr_indented = state
        .room
        .post_message(
            &actor_sender,
            "general",
            PostMessageRequest {
                body_md: "설명\r\r    @w-target".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post CR indented code");

    let (q_runs, i_runs, crq_runs, cri_runs): (i64, i64, i64, i64) = store
        .read({
            let mq = m_lazy_quote.message_id.clone();
            let mi = m_indented.message_id.clone();
            let mcrq = m_cr_quote.message_id.clone();
            let mcri = m_cr_indented.message_id.clone();
            move |conn| {
                let q: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM worker_runs WHERE trigger_message_id = ?1",
                        rusqlite::params![mq],
                        |r| r.get(0),
                    )
                    .unwrap();
                let i: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM worker_runs WHERE trigger_message_id = ?1",
                        rusqlite::params![mi],
                        |r| r.get(0),
                    )
                    .unwrap();
                let crq: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM worker_runs WHERE trigger_message_id = ?1",
                        rusqlite::params![mcrq],
                        |r| r.get(0),
                    )
                    .unwrap();
                let cri: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM worker_runs WHERE trigger_message_id = ?1",
                        rusqlite::params![mcri],
                        |r| r.get(0),
                    )
                    .unwrap();
                Ok((q, i, crq, cri))
            }
        })
        .await
        .expect("count ignored runs");
    assert_eq!(
        q_runs, 0,
        "lazy blockquote continuation must reserve 0 runs"
    );
    assert_eq!(i_runs, 0, "indented code block must reserve 0 runs");
    assert_eq!(
        crq_runs, 0,
        "standalone CR blockquote must reserve 0 runs (`REQ-039 R2`)"
    );
    assert_eq!(
        cri_runs, 0,
        "standalone CR indented code block must reserve 0 runs (`REQ-039 R2`)"
    );

    let room_before = state
        .room
        .get_room(&admin_actor(), "general")
        .await
        .expect("room before");
    assert_eq!(room_before.auto_turn_count, 0);

    // Same `@w-target` in normal text after CR/CRLF/LF indented code DOES reserve 1 run & 1 turn.
    let m_real = state
        .room
        .post_message(
            &actor_sender,
            "general",
            PostMessageRequest {
                body_md: "    @w-target\r\rNormal call @w-target".to_owned(),
                thread_id: None,
                attachment_ids: Vec::new(),
            },
        )
        .await
        .expect("post real mention");
    let real_runs: i64 = store
        .read({
            let mr = m_real.message_id.clone();
            move |conn| {
                Ok(conn
                    .query_row(
                        "SELECT COUNT(*) FROM worker_runs WHERE trigger_message_id = ?1 AND status = 'queued'",
                        rusqlite::params![mr],
                        |r| r.get(0),
                    )
                    .unwrap())
            }
        })
        .await
        .expect("count real runs");
    assert_eq!(real_runs, 1);
    let room_after = state
        .room
        .get_room(&admin_actor(), "general")
        .await
        .expect("room after");
    assert_eq!(room_after.auto_turn_count, 1);
}

/// Regression test for `REQ-039 R1`:
/// When a worker's single-FIFO outbound channel is saturated (e.g., capacity=1 with receiver
/// stalled), BOTH `trigger_kill_switch` and `cancel_single_run` MUST purge unsent queued
/// `DispatchRequest` frames, close the outbound channel, cancel the mandatory `CancellationToken`,
/// detach the saturated connection from `WorkerOutboundGate`, and mark any purged other-run
/// requests `failed (ERR_DISPATCH_SEND_FAILED)` so no stale request can be delivered and no
/// already-delivered execution escapes cancellation.
#[tokio::test]
async fn saturated_worker_fifo_purges_unsent_requests_and_forces_disconnect_on_kill_and_single_cancel()
 {
    let start = Utc.with_ymd_and_hms(2026, 12, 3, 18, 0, 0).unwrap();
    let clock = Arc::new(FixedClock::new(start));
    let recorder = Arc::new(RecordingEventPublisher::new());
    let store = Arc::new(HubStore::in_memory().expect("store"));
    let state = Arc::new(AppState::new(
        HubConfig::default(),
        Arc::clone(&store),
        clock.clone(),
        recorder.clone(),
    ));
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_tok = boot.initial_worker_token.expect("worker token");
    let ts = format_utc_ts(start);
    seed_daemon_workers(&store, &ts, &["w-target"]).await;

    // Subcase A: Kill Switch on saturated capacity=1 channel holding unsent `DispatchRequest(r1)`.
    {
        let (actor_target, _) = connect_worker(&state, "w-target", "inst-sat-1", &worker_tok).await;
        let conn_id = match &actor_target {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let disconnect_token = CancellationToken::new();
        let mut out_rx = state
            .dispatch
            .attach_worker_channel_with_capacity("w-target", &conn_id, 1, disconnect_token.clone())
            .await
            .expect("attach capacity 1");

        let m1 = state
            .room
            .post_message(
                &admin_actor(),
                "general",
                PostMessageRequest {
                    body_md: "Fill queue @w-target".to_owned(),
                    thread_id: None,
                    attachment_ids: Vec::new(),
                },
            )
            .await
            .expect("post m1");
        let r1: String = store
            .read({
                let mid = m1.message_id.clone();
                move |conn| {
                    Ok(conn
                        .query_row(
                            "SELECT run_id FROM worker_runs WHERE trigger_message_id = ?1",
                            rusqlite::params![mid],
                            |r| r.get(0),
                        )
                        .unwrap())
                }
            })
            .await
            .expect("r1");

        // Fill capacity=1 without draining `out_rx`.
        assert_eq!(
            state
                .dispatch
                .dispatch_start("w-target", &r1, sample_dispatch_payload(&r1, "general"))
                .await
                .expect("dispatch r1"),
            DispatchStartOutcome::Dispatched
        );

        let ks = state
            .dispatch
            .trigger_kill_switch(
                &admin_actor(),
                KillSwitchRequest {
                    scope: KillSwitchScope::Room,
                    room_id: Some("general".to_owned()),
                    reason: Some("saturated FIFO kill".to_owned()),
                },
            )
            .await
            .expect("kill switch");
        assert_eq!(ks.cancelled_runs, 1);

        // Mandatory disconnect token cancelled, channel closed, and unsent `DispatchRequest(r1)` purged!
        assert!(disconnect_token.is_cancelled());
        assert!(out_rx.is_closed());
        assert_eq!(out_rx.try_recv(), Err(WorkerRecvError::Disconnected));
        assert!(out_rx.recv().await.is_none());
        assert!(
            state
                .dispatch
                .is_run_cancelled_in_gate("w-target", &r1)
                .await
        );

        state
            .dispatch
            .resume_kill_switch(
                &admin_actor(),
                ResumeKillSwitchRequest {
                    scope: KillSwitchScope::Room,
                    room_id: Some("general".to_owned()),
                },
            )
            .await
            .expect("resume");
    }

    // Subcase B: `cancel_single_run` on saturated capacity=1 channel where `r1` was already
    // delivered to the worker and unsent `r2` fills the buffer -> forces disconnect for `r1`,
    // purges unsent `r2` from FIFO, and marks `r2` `failed (ERR_DISPATCH_SEND_FAILED)` in DB.
    {
        let (actor_target, _) = connect_worker(&state, "w-target", "inst-sat-1", &worker_tok).await;
        let conn_id = match &actor_target {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let disconnect_token = CancellationToken::new();
        let mut out_rx = state
            .dispatch
            .attach_worker_channel_with_capacity("w-target", &conn_id, 1, disconnect_token.clone())
            .await
            .expect("attach capacity 1");

        let m1 = state
            .room
            .post_message(
                &admin_actor(),
                "general",
                PostMessageRequest {
                    body_md: "Delivered run @w-target".to_owned(),
                    thread_id: None,
                    attachment_ids: Vec::new(),
                },
            )
            .await
            .expect("post m1");
        let m2 = state
            .room
            .post_message(
                &admin_actor(),
                "general",
                PostMessageRequest {
                    body_md: "Queued in FIFO @w-target".to_owned(),
                    thread_id: None,
                    attachment_ids: Vec::new(),
                },
            )
            .await
            .expect("post m2");
        let (r1, r2): (String, String) = store
            .read({
                let m1_id = m1.message_id.clone();
                let m2_id = m2.message_id.clone();
                move |conn| {
                    let r1: String = conn
                        .query_row(
                            "SELECT run_id FROM worker_runs WHERE trigger_message_id = ?1",
                            rusqlite::params![m1_id],
                            |r| r.get(0),
                        )
                        .unwrap();
                    let r2: String = conn
                        .query_row(
                            "SELECT run_id FROM worker_runs WHERE trigger_message_id = ?1",
                            rusqlite::params![m2_id],
                            |r| r.get(0),
                        )
                        .unwrap();
                    Ok((r1, r2))
                }
            })
            .await
            .expect("fetch r1/r2");

        // Dispatch `r1` and consume it so `r1` is live on the worker.
        assert_eq!(
            state
                .dispatch
                .dispatch_start("w-target", &r1, sample_dispatch_payload(&r1, "general"))
                .await
                .expect("dispatch r1"),
            DispatchStartOutcome::Dispatched
        );
        match out_rx.try_recv().expect("consume r1") {
            WorkerServerFrame::DispatchRequest(req) => assert_eq!(req.run_id, r1),
            other => panic!("expected DispatchRequest(r1), got {other:?}"),
        }

        // Dispatch `r2` to saturate capacity=1 (not consumed by worker).
        assert_eq!(
            state
                .dispatch
                .dispatch_start("w-target", &r2, sample_dispatch_payload(&r2, "general"))
                .await
                .expect("dispatch r2"),
            DispatchStartOutcome::Dispatched
        );

        // Cancel `r1` while channel is saturated with `r2`.
        assert!(
            state
                .dispatch
                .cancel_single_run("w-target", &r1, CancelReason::Timeout)
                .await
                .expect("cancel r1")
        );

        assert!(disconnect_token.is_cancelled());
        assert_eq!(out_rx.try_recv(), Err(WorkerRecvError::Disconnected));
        assert!(
            state
                .dispatch
                .is_run_cancelled_in_gate("w-target", &r1)
                .await
        );

        let (r1_status, r2_status, r2_err): (String, String, Option<String>) = store
            .read({
                let r1_c = r1.clone();
                let r2_c = r2.clone();
                move |conn| {
                    let s1: String = conn
                        .query_row(
                            "SELECT status FROM worker_runs WHERE run_id = ?1",
                            rusqlite::params![r1_c],
                            |r| r.get(0),
                        )
                        .unwrap();
                    let (s2, e2): (String, Option<String>) = conn
                        .query_row(
                            "SELECT status, error_message FROM worker_runs WHERE run_id = ?1",
                            rusqlite::params![r2_c],
                            |r| Ok((r.get(0)?, r.get(1)?)),
                        )
                        .unwrap();
                    Ok((s1, s2, e2))
                }
            })
            .await
            .expect("check DB statuses");
        assert_eq!(r1_status, "cancelled");
        assert_eq!(r2_status, "failed");
        assert_eq!(r2_err.as_deref(), Some("ERR_DISPATCH_SEND_FAILED"));

        // Saturated connection was detached, so a new dispatch fails fast with `SendFailed`.
        let m3 = state
            .room
            .post_message(
                &admin_actor(),
                "general",
                PostMessageRequest {
                    body_md: "After detach @w-target".to_owned(),
                    thread_id: None,
                    attachment_ids: Vec::new(),
                },
            )
            .await
            .expect("post m3");
        let r3: String = store
            .read({
                let m3_id = m3.message_id.clone();
                move |conn| {
                    Ok(conn
                        .query_row(
                            "SELECT run_id FROM worker_runs WHERE trigger_message_id = ?1",
                            rusqlite::params![m3_id],
                            |r| r.get(0),
                        )
                        .unwrap())
                }
            })
            .await
            .expect("r3");
        assert_eq!(
            state
                .dispatch
                .dispatch_start("w-target", &r3, sample_dispatch_payload(&r3, "general"))
                .await
                .expect("dispatch r3"),
            DispatchStartOutcome::SendFailed
        );
    }
}

/// Regression test for `REQ-040 R1`:
/// Normal `detach_worker_channel`, replacement `attach_worker_channel`, direct receiver `Drop`,
/// and explicit `WorkerOutboundReceiver::close` MUST all transition every unsent `DispatchRequest`
/// still buffered in the FIFO to `failed (ERR_DISPATCH_SEND_FAILED)` with `WorkerRunUpdated`
/// events, while preserving any run whose frame was already delivered to the receiver as `running`.
#[tokio::test]
async fn normal_detach_replace_and_receiver_drop_fail_unsent_runs_while_preserving_delivered_runs()
{
    let start = Utc.with_ymd_and_hms(2026, 12, 3, 18, 15, 0).unwrap();
    let clock = Arc::new(FixedClock::new(start));
    let recorder = Arc::new(RecordingEventPublisher::new());
    let store = Arc::new(HubStore::in_memory().expect("store"));
    let state = Arc::new(AppState::new(
        HubConfig::default(),
        Arc::clone(&store),
        clock.clone(),
        recorder.clone(),
    ));
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_tok = boot.initial_worker_token.expect("worker token");
    let ts = format_utc_ts(start);
    seed_daemon_workers(&store, &ts, &["w-term"]).await;

    let seed_two_runs = |label: &str| {
        let state = Arc::clone(&state);
        let store = Arc::clone(&store);
        let label = label.to_owned();
        async move {
            let m_deliv = state
                .room
                .post_message(
                    &admin_actor(),
                    "general",
                    PostMessageRequest {
                        body_md: format!("{label} delivered @w-term"),
                        thread_id: None,
                        attachment_ids: Vec::new(),
                    },
                )
                .await
                .expect("post delivered");
            let m_unsent = state
                .room
                .post_message(
                    &admin_actor(),
                    "general",
                    PostMessageRequest {
                        body_md: format!("{label} unsent @w-term"),
                        thread_id: None,
                        attachment_ids: Vec::new(),
                    },
                )
                .await
                .expect("post unsent");
            store
                .read({
                    let d = m_deliv.message_id;
                    let u = m_unsent.message_id;
                    move |conn| {
                        let rd: String = conn
                            .query_row(
                                "SELECT run_id FROM worker_runs WHERE trigger_message_id = ?1",
                                rusqlite::params![d],
                                |r| r.get(0),
                            )
                            .unwrap();
                        let ru: String = conn
                            .query_row(
                                "SELECT run_id FROM worker_runs WHERE trigger_message_id = ?1",
                                rusqlite::params![u],
                                |r| r.get(0),
                            )
                            .unwrap();
                        Ok((rd, ru))
                    }
                })
                .await
                .expect("fetch runs")
        }
    };

    let read_run = |run_id: String| {
        let store = Arc::clone(&store);
        async move {
            store
                .read(move |conn| {
                    Ok(conn
                        .query_row(
                            "SELECT status, error_message FROM worker_runs WHERE run_id = ?1",
                            rusqlite::params![run_id],
                            |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)),
                        )
                        .unwrap())
                })
                .await
                .expect("read run")
        }
    };

    let assert_failed_event_published = |run_id: &str| {
        let events = recorder.snapshot();
        assert!(
            events.iter().any(|ev| matches!(
                ev,
                DomainEvent::WorkerRunUpdated(dto)
                    if dto.run_id == run_id && dto.status == WorkerRunStatus::Failed
            )),
            "expected WorkerRunUpdated(Failed) for {run_id}"
        );
    };

    // 1. Normal `detach_worker_channel`: delivered run stays `running`; unsent run becomes `failed`.
    {
        let (actor, _) = connect_worker(&state, "w-term", "inst-term", &worker_tok).await;
        let conn_id = match &actor {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let mut rx = state
            .dispatch
            .attach_worker_channel("w-term", &conn_id, CancellationToken::new())
            .await
            .expect("attach w-term");

        let (r_deliv, r_unsent) = seed_two_runs("detach").await;
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-term",
                    &r_deliv,
                    sample_dispatch_payload(&r_deliv, "general")
                )
                .await
                .expect("dispatch deliv"),
            DispatchStartOutcome::Dispatched
        );
        match rx.try_recv().expect("deliver r_deliv") {
            WorkerServerFrame::DispatchRequest(req) => assert_eq!(req.run_id, r_deliv),
            other => panic!("expected DispatchRequest, got {other:?}"),
        }
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-term",
                    &r_unsent,
                    sample_dispatch_payload(&r_unsent, "general")
                )
                .await
                .expect("dispatch unsent"),
            DispatchStartOutcome::Dispatched
        );

        state
            .dispatch
            .detach_worker_channel("w-term", &conn_id)
            .await
            .expect("detach w-term");
        assert_eq!(rx.try_recv(), Err(WorkerRecvError::Disconnected));

        assert_eq!(
            read_run(r_deliv.clone()).await,
            ("running".to_owned(), None)
        );
        assert_eq!(
            read_run(r_unsent.clone()).await,
            (
                "failed".to_owned(),
                Some("ERR_DISPATCH_SEND_FAILED".to_owned())
            )
        );
        assert_failed_event_published(&r_unsent);
    }

    // 2. Replacement `attach_worker_channel`: old delivered stays `running`; old unsent becomes `failed`.
    {
        let (actor1, _) = connect_worker(&state, "w-term", "inst-term", &worker_tok).await;
        let conn1 = match &actor1 {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let mut rx1 = state
            .dispatch
            .attach_worker_channel("w-term", &conn1, CancellationToken::new())
            .await
            .expect("attach rx1");

        let (r_deliv, r_unsent) = seed_two_runs("replace").await;
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-term",
                    &r_deliv,
                    sample_dispatch_payload(&r_deliv, "general")
                )
                .await
                .expect("dispatch deliv"),
            DispatchStartOutcome::Dispatched
        );
        match rx1.try_recv().expect("deliver r_deliv") {
            WorkerServerFrame::DispatchRequest(req) => assert_eq!(req.run_id, r_deliv),
            other => panic!("expected DispatchRequest, got {other:?}"),
        }
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-term",
                    &r_unsent,
                    sample_dispatch_payload(&r_unsent, "general")
                )
                .await
                .expect("dispatch unsent"),
            DispatchStartOutcome::Dispatched
        );

        // Attach a replacement connection on the same worker without calling detach first.
        let (actor2, _) = connect_worker(&state, "w-term", "inst-term", &worker_tok).await;
        let conn2 = match &actor2 {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let mut rx2 = state
            .dispatch
            .attach_worker_channel("w-term", &conn2, CancellationToken::new())
            .await
            .expect("attach rx2");

        assert_eq!(rx1.try_recv(), Err(WorkerRecvError::Disconnected));
        assert_eq!(
            read_run(r_deliv.clone()).await,
            ("running".to_owned(), None)
        );
        assert_eq!(
            read_run(r_unsent.clone()).await,
            (
                "failed".to_owned(),
                Some("ERR_DISPATCH_SEND_FAILED".to_owned())
            )
        );
        assert_failed_event_published(&r_unsent);

        // New replacement channel works normally.
        let (r_new, _) = seed_two_runs("after-replace").await;
        assert_eq!(
            state
                .dispatch
                .dispatch_start("w-term", &r_new, sample_dispatch_payload(&r_new, "general"))
                .await
                .expect("dispatch on new channel"),
            DispatchStartOutcome::Dispatched
        );
        match rx2.try_recv().expect("receive on rx2") {
            WorkerServerFrame::DispatchRequest(req) => assert_eq!(req.run_id, r_new),
            other => panic!("expected DispatchRequest on new channel, got {other:?}"),
        }
    }

    // 3. Direct receiver `Drop` (without calling `detach_worker_channel` or `close`):
    //    delivered stays `running`; unsent is preserved and failed asynchronously by the Drop
    //    cleanup task (synchronized via `DispatchFence.write()` barrier on `resume_kill_switch`).
    {
        let (actor, _) = connect_worker(&state, "w-term", "inst-term", &worker_tok).await;
        let conn_id = match &actor {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let mut rx = state
            .dispatch
            .attach_worker_channel("w-term", &conn_id, CancellationToken::new())
            .await
            .expect("attach w-term");

        let (r_deliv, r_unsent) = seed_two_runs("drop").await;
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-term",
                    &r_deliv,
                    sample_dispatch_payload(&r_deliv, "general")
                )
                .await
                .expect("dispatch deliv"),
            DispatchStartOutcome::Dispatched
        );
        match rx.try_recv().expect("deliver r_deliv") {
            WorkerServerFrame::DispatchRequest(req) => assert_eq!(req.run_id, r_deliv),
            other => panic!("expected DispatchRequest, got {other:?}"),
        }
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-term",
                    &r_unsent,
                    sample_dispatch_payload(&r_unsent, "general")
                )
                .await
                .expect("dispatch unsent"),
            DispatchStartOutcome::Dispatched
        );

        // Drop receiver directly without calling `detach_worker_channel`.
        drop(rx);

        // Wait until the Drop-spawned cleanup task completes (bounded deterministic poll via
        // `yield_now` + fence barrier).
        let deadline = tokio::time::Instant::now() + StdDuration::from_secs(2);
        loop {
            let (status, _) = read_run(r_unsent.clone()).await;
            if status == "failed" {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "receiver Drop cleanup did not transition unsent run to failed in time"
            );
            tokio::task::yield_now().await;
        }

        assert_eq!(
            read_run(r_deliv.clone()).await,
            ("running".to_owned(), None)
        );
        assert_eq!(
            read_run(r_unsent.clone()).await,
            (
                "failed".to_owned(),
                Some("ERR_DISPATCH_SEND_FAILED".to_owned())
            )
        );
        assert_failed_event_published(&r_unsent);
    }

    // 4. Explicit `WorkerOutboundReceiver::close().await`: deterministic inline rollup before return.
    {
        let (actor, _) = connect_worker(&state, "w-term", "inst-term", &worker_tok).await;
        let conn_id = match &actor {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let mut rx = state
            .dispatch
            .attach_worker_channel("w-term", &conn_id, CancellationToken::new())
            .await
            .expect("attach w-term");

        let (r_deliv, r_unsent) = seed_two_runs("close").await;
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-term",
                    &r_deliv,
                    sample_dispatch_payload(&r_deliv, "general")
                )
                .await
                .expect("dispatch deliv"),
            DispatchStartOutcome::Dispatched
        );
        match rx.try_recv().expect("deliver r_deliv") {
            WorkerServerFrame::DispatchRequest(req) => assert_eq!(req.run_id, r_deliv),
            other => panic!("expected DispatchRequest, got {other:?}"),
        }
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-term",
                    &r_unsent,
                    sample_dispatch_payload(&r_unsent, "general")
                )
                .await
                .expect("dispatch unsent"),
            DispatchStartOutcome::Dispatched
        );

        rx.close().await.expect("close rx");

        assert_eq!(
            read_run(r_deliv.clone()).await,
            ("running".to_owned(), None)
        );
        assert_eq!(
            read_run(r_unsent.clone()).await,
            (
                "failed".to_owned(),
                Some("ERR_DISPATCH_SEND_FAILED".to_owned())
            )
        );
        assert_failed_event_published(&r_unsent);
    }
}

/// Regression test for `REQ-041 R1`:
/// When `mark_purged_runs_send_failed` rolls back due to a SQLite statement-level `ABORT`
/// failure, unsent `DispatchRequest` run IDs MUST remain retained in `WorkerOutboundGate`
/// (never discarded before `COMMIT`), the failure MUST be observable by callers (or handled by
/// background reconciliation for synchronous receiver `Drop`), and once the fault clears, recovery
/// MUST transition the unsent run to `failed (ERR_DISPATCH_SEND_FAILED)` with exactly ONE
/// `WorkerRunUpdated(Failed)` event while preserving any already-delivered run as `running`.
#[tokio::test]
async fn unsent_failure_cleanup_retains_ids_across_sqlite_abort_rollback_and_recovers_all_paths() {
    let start = Utc.with_ymd_and_hms(2026, 12, 4, 9, 0, 0).unwrap();
    let clock = Arc::new(FixedClock::new(start));
    let recorder = Arc::new(RecordingEventPublisher::new());
    let store = Arc::new(HubStore::in_memory().expect("store"));
    let state = Arc::new(AppState::new(
        HubConfig::default(),
        Arc::clone(&store),
        clock.clone(),
        recorder.clone(),
    ));
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_tok = boot.initial_worker_token.expect("worker token");
    let ts = format_utc_ts(start);
    seed_daemon_workers(&store, &ts, &["w-rb"]).await;

    let room2 = state
        .room
        .create_room(
            &admin_actor(),
            CreateRoomRequest {
                name: "rb-room-2".to_owned(),
                description: None,
                turn_budget: Some(6),
            },
        )
        .await
        .expect("create room2");

    let seed_run_in_room = |room_id: String, label: &str| {
        let state = Arc::clone(&state);
        let store = Arc::clone(&store);
        let label = label.to_owned();
        async move {
            let msg = state
                .room
                .post_message(
                    &admin_actor(),
                    &room_id,
                    PostMessageRequest {
                        body_md: format!("{label} @w-rb"),
                        thread_id: None,
                        attachment_ids: Vec::new(),
                    },
                )
                .await
                .expect("post mention");
            store
                .read({
                    let mid = msg.message_id;
                    move |conn| {
                        Ok(conn
                            .query_row(
                                "SELECT run_id FROM worker_runs WHERE trigger_message_id = ?1",
                                rusqlite::params![mid],
                                |r| r.get::<_, String>(0),
                            )
                            .unwrap())
                    }
                })
                .await
                .expect("fetch run_id")
        }
    };

    let read_run = |run_id: String| {
        let store = Arc::clone(&store);
        async move {
            store
                .read(move |conn| {
                    Ok(conn
                        .query_row(
                            "SELECT status, error_message FROM worker_runs WHERE run_id = ?1",
                            rusqlite::params![run_id],
                            |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)),
                        )
                        .unwrap())
                })
                .await
                .expect("read run")
        }
    };

    let failed_event_count = |run_id: &str| -> usize {
        recorder
            .snapshot()
            .into_iter()
            .filter(|ev| {
                matches!(
                    ev,
                    DomainEvent::WorkerRunUpdated(dto)
                        if dto.run_id == run_id && dto.status == WorkerRunStatus::Failed
                )
            })
            .count()
    };

    let install_abort_trigger = |target_run_id: String| {
        let store = Arc::clone(&store);
        async move {
            store
                .write(move |tx| {
                    let sql = format!(
                        "CREATE TRIGGER trg_inject_fail_abort
                         BEFORE UPDATE ON worker_runs
                         WHEN NEW.run_id = '{}' AND NEW.status = 'failed'
                         BEGIN
                             SELECT RAISE(ABORT, 'injected_send_failed_abort');
                         END;",
                        target_run_id.replace('\'', "''")
                    );
                    tx.execute_batch(&sql).expect("create abort trigger");
                    Ok(())
                })
                .await
                .expect("install trigger");
        }
    };

    let drop_abort_trigger = || {
        let store = Arc::clone(&store);
        async move {
            store
                .write(|tx| {
                    tx.execute_batch("DROP TRIGGER IF EXISTS trg_inject_fail_abort;")
                        .expect("drop abort trigger");
                    Ok(())
                })
                .await
                .expect("drop trigger");
        }
    };

    // 1. Normal `detach_worker_channel` rolls back on SQLite ABORT -> retrying `detach_worker_channel`
    //    recovers the retained unsent run with exactly 1 Failed event while preserving delivered run.
    {
        let (actor, _) = connect_worker(&state, "w-rb", "inst-rb", &worker_tok).await;
        let conn_id = match &actor {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let mut rx = state
            .dispatch
            .attach_worker_channel("w-rb", &conn_id, CancellationToken::new())
            .await
            .expect("attach");
        let r_deliv = seed_run_in_room("general".to_owned(), "detach-deliv").await;
        let r_unsent = seed_run_in_room("general".to_owned(), "detach-unsent").await;

        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-rb",
                    &r_deliv,
                    sample_dispatch_payload(&r_deliv, "general")
                )
                .await
                .expect("dispatch deliv"),
            DispatchStartOutcome::Dispatched
        );
        match rx.try_recv().expect("deliver r_deliv") {
            WorkerServerFrame::DispatchRequest(req) => assert_eq!(req.run_id, r_deliv),
            other => panic!("expected DispatchRequest, got {other:?}"),
        }
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-rb",
                    &r_unsent,
                    sample_dispatch_payload(&r_unsent, "general")
                )
                .await
                .expect("dispatch unsent"),
            DispatchStartOutcome::Dispatched
        );

        install_abort_trigger(r_unsent.clone()).await;
        let err = state
            .dispatch
            .detach_worker_channel("w-rb", &conn_id)
            .await
            .expect_err("detach must surface SQLite rollback error");
        assert_eq!(err.code, ErrorCode::ErrInternal);
        assert_eq!(rx.try_recv(), Err(WorkerRecvError::Disconnected));
        assert_eq!(
            read_run(r_unsent.clone()).await,
            ("running".to_owned(), None)
        );
        assert_eq!(
            read_run(r_deliv.clone()).await,
            ("running".to_owned(), None)
        );
        assert_eq!(failed_event_count(&r_unsent), 0);
        assert_eq!(state.dispatch.pending_send_failure_count("w-rb").await, 1);

        drop_abort_trigger().await;
        state
            .dispatch
            .detach_worker_channel("w-rb", &conn_id)
            .await
            .expect("retry detach must commit retained unsent run");

        assert_eq!(
            read_run(r_unsent.clone()).await,
            (
                "failed".to_owned(),
                Some("ERR_DISPATCH_SEND_FAILED".to_owned())
            )
        );
        assert_eq!(
            read_run(r_deliv.clone()).await,
            ("running".to_owned(), None)
        );
        assert_eq!(failed_event_count(&r_unsent), 1);
        assert_eq!(failed_event_count(&r_deliv), 0);
        assert_eq!(state.dispatch.pending_send_failure_count("w-rb").await, 0);
    }

    // 2. Explicit `WorkerOutboundReceiver::close()` rolls back on SQLite ABORT -> subsequent
    //    reconnect `attach_worker_channel` recovers the retained run and activates the new channel.
    {
        let (actor1, _) = connect_worker(&state, "w-rb", "inst-rb", &worker_tok).await;
        let conn1 = match &actor1 {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let mut rx1 = state
            .dispatch
            .attach_worker_channel("w-rb", &conn1, CancellationToken::new())
            .await
            .expect("attach rx1");
        let r_deliv = seed_run_in_room("general".to_owned(), "close-deliv").await;
        let r_unsent = seed_run_in_room("general".to_owned(), "close-unsent").await;

        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-rb",
                    &r_deliv,
                    sample_dispatch_payload(&r_deliv, "general")
                )
                .await
                .expect("dispatch deliv"),
            DispatchStartOutcome::Dispatched
        );
        let _ = rx1.try_recv().expect("deliver r_deliv");
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-rb",
                    &r_unsent,
                    sample_dispatch_payload(&r_unsent, "general")
                )
                .await
                .expect("dispatch unsent"),
            DispatchStartOutcome::Dispatched
        );

        install_abort_trigger(r_unsent.clone()).await;
        let err = rx1
            .close()
            .await
            .expect_err("explicit close must surface SQLite rollback error");
        assert_eq!(err.code, ErrorCode::ErrInternal);
        assert_eq!(
            read_run(r_unsent.clone()).await,
            ("running".to_owned(), None)
        );
        assert_eq!(failed_event_count(&r_unsent), 0);
        assert_eq!(state.dispatch.pending_send_failure_count("w-rb").await, 1);

        drop_abort_trigger().await;
        let (actor2, _) = connect_worker(&state, "w-rb", "inst-rb", &worker_tok).await;
        let conn2 = match &actor2 {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let mut rx2 = state
            .dispatch
            .attach_worker_channel("w-rb", &conn2, CancellationToken::new())
            .await
            .expect("reconnect attach must flush retained unsent run");

        assert_eq!(
            read_run(r_unsent.clone()).await,
            (
                "failed".to_owned(),
                Some("ERR_DISPATCH_SEND_FAILED".to_owned())
            )
        );
        assert_eq!(
            read_run(r_deliv.clone()).await,
            ("running".to_owned(), None)
        );
        assert_eq!(failed_event_count(&r_unsent), 1);
        assert_eq!(failed_event_count(&r_deliv), 0);
        assert_eq!(state.dispatch.pending_send_failure_count("w-rb").await, 0);

        // Fresh dispatch on the reconnected channel works normally.
        let r_fresh = seed_run_in_room("general".to_owned(), "after-close-reconnect").await;
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-rb",
                    &r_fresh,
                    sample_dispatch_payload(&r_fresh, "general")
                )
                .await
                .expect("dispatch fresh"),
            DispatchStartOutcome::Dispatched
        );
        match rx2.try_recv().expect("recv fresh") {
            WorkerServerFrame::DispatchRequest(req) => assert_eq!(req.run_id, r_fresh),
            other => panic!("expected DispatchRequest(r_fresh), got {other:?}"),
        }
        rx2.close().await.expect("clean close rx2");
    }

    // 3. Replacement `attach_worker_channel` rolls back on SQLite ABORT -> retrying replacement
    //    `attach_worker_channel` commits the retained unsent run and installs the new channel.
    {
        let (actor1, _) = connect_worker(&state, "w-rb", "inst-rb", &worker_tok).await;
        let conn1 = match &actor1 {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let mut rx1 = state
            .dispatch
            .attach_worker_channel("w-rb", &conn1, CancellationToken::new())
            .await
            .expect("attach rx1");
        let r_deliv = seed_run_in_room("general".to_owned(), "replace-deliv").await;
        let r_unsent = seed_run_in_room("general".to_owned(), "replace-unsent").await;

        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-rb",
                    &r_deliv,
                    sample_dispatch_payload(&r_deliv, "general")
                )
                .await
                .expect("dispatch deliv"),
            DispatchStartOutcome::Dispatched
        );
        let _ = rx1.try_recv().expect("deliver r_deliv");
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-rb",
                    &r_unsent,
                    sample_dispatch_payload(&r_unsent, "general")
                )
                .await
                .expect("dispatch unsent"),
            DispatchStartOutcome::Dispatched
        );

        let (actor2, _) = connect_worker(&state, "w-rb", "inst-rb", &worker_tok).await;
        let conn2 = match &actor2 {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };

        install_abort_trigger(r_unsent.clone()).await;
        let err = state
            .dispatch
            .attach_worker_channel("w-rb", &conn2, CancellationToken::new())
            .await
            .expect_err("replacement attach must surface SQLite rollback error");
        assert_eq!(err.code, ErrorCode::ErrInternal);
        assert_eq!(rx1.try_recv(), Err(WorkerRecvError::Disconnected));
        assert_eq!(
            read_run(r_unsent.clone()).await,
            ("running".to_owned(), None)
        );
        assert_eq!(failed_event_count(&r_unsent), 0);
        assert_eq!(state.dispatch.pending_send_failure_count("w-rb").await, 1);

        drop_abort_trigger().await;
        let rx2 = state
            .dispatch
            .attach_worker_channel("w-rb", &conn2, CancellationToken::new())
            .await
            .expect("retry replacement attach must succeed");

        assert_eq!(
            read_run(r_unsent.clone()).await,
            (
                "failed".to_owned(),
                Some("ERR_DISPATCH_SEND_FAILED".to_owned())
            )
        );
        assert_eq!(
            read_run(r_deliv.clone()).await,
            ("running".to_owned(), None)
        );
        assert_eq!(failed_event_count(&r_unsent), 1);
        assert_eq!(state.dispatch.pending_send_failure_count("w-rb").await, 0);
        rx2.close().await.expect("close rx2");
    }

    // 4. Saturated `cancel_single_run` rolls back on purged sibling run -> re-calling
    //    `cancel_single_run` recovers the retained unsent sibling run.
    {
        let (actor, _) = connect_worker(&state, "w-rb", "inst-rb", &worker_tok).await;
        let conn_id = match &actor {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let mut rx = state
            .dispatch
            .attach_worker_channel_with_capacity("w-rb", &conn_id, 1, CancellationToken::new())
            .await
            .expect("attach cap 1");
        let r_cancel = seed_run_in_room("general".to_owned(), "sat-cancel-target").await;
        let r_unsent = seed_run_in_room("general".to_owned(), "sat-cancel-unsent").await;

        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-rb",
                    &r_cancel,
                    sample_dispatch_payload(&r_cancel, "general")
                )
                .await
                .expect("dispatch r_cancel"),
            DispatchStartOutcome::Dispatched
        );
        let _ = rx.try_recv().expect("deliver r_cancel");
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-rb",
                    &r_unsent,
                    sample_dispatch_payload(&r_unsent, "general")
                )
                .await
                .expect("dispatch r_unsent"),
            DispatchStartOutcome::Dispatched
        );

        install_abort_trigger(r_unsent.clone()).await;
        let err = state
            .dispatch
            .cancel_single_run("w-rb", &r_cancel, CancelReason::Timeout)
            .await
            .expect_err("saturated cancel must surface purged-run rollback error");
        assert_eq!(err.code, ErrorCode::ErrInternal);
        assert_eq!(
            read_run(r_cancel.clone()).await,
            ("cancelled".to_owned(), Some("timeout".to_owned()))
        );
        assert_eq!(
            read_run(r_unsent.clone()).await,
            ("running".to_owned(), None)
        );
        assert_eq!(failed_event_count(&r_unsent), 0);
        assert_eq!(state.dispatch.pending_send_failure_count("w-rb").await, 1);

        drop_abort_trigger().await;
        let second = state
            .dispatch
            .cancel_single_run("w-rb", &r_cancel, CancelReason::Timeout)
            .await
            .expect("re-calling cancel_single_run must flush retained unsent sibling run");
        assert!(!second, "r_cancel was already cancelled in first call");
        assert_eq!(
            read_run(r_unsent.clone()).await,
            (
                "failed".to_owned(),
                Some("ERR_DISPATCH_SEND_FAILED".to_owned())
            )
        );
        assert_eq!(failed_event_count(&r_unsent), 1);
        assert_eq!(state.dispatch.pending_send_failure_count("w-rb").await, 0);
    }

    // 5. Saturated room-scoped `trigger_kill_switch` hits ABORT on cross-room purged sibling ->
    //    returns the already-committed `Ok(KillSwitchResponse)` (no error, no duplicate audit
    //    event/message), retains the sibling ID in `w-rb`'s gate, and background reconciliation
    //    recovers the sibling once the fault clears (`REQ-042 R1`).
    {
        let (actor, _) = connect_worker(&state, "w-rb", "inst-rb", &worker_tok).await;
        let conn_id = match &actor {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let mut rx = state
            .dispatch
            .attach_worker_channel_with_capacity("w-rb", &conn_id, 1, CancellationToken::new())
            .await
            .expect("attach cap 1");
        let r_ks = seed_run_in_room("general".to_owned(), "sat-ks-general").await;
        let r_other = seed_run_in_room(room2.room_id.clone(), "sat-ks-other-room").await;

        assert_eq!(
            state
                .dispatch
                .dispatch_start("w-rb", &r_ks, sample_dispatch_payload(&r_ks, "general"))
                .await
                .expect("dispatch r_ks"),
            DispatchStartOutcome::Dispatched
        );
        let _ = rx.try_recv().expect("deliver r_ks");
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-rb",
                    &r_other,
                    sample_dispatch_payload(&r_other, &room2.room_id)
                )
                .await
                .expect("dispatch r_other"),
            DispatchStartOutcome::Dispatched
        );

        let ks_events_before = recorder
            .snapshot()
            .into_iter()
            .filter(|ev| matches!(ev, DomainEvent::KillSwitchChanged { .. }))
            .count();
        let ks_sys_msgs_before = recorder
            .snapshot()
            .into_iter()
            .filter(|ev| {
                matches!(
                    ev,
                    DomainEvent::MessagePosted(m)
                        if m.room_id == "general" && m.body_md.contains("Room Kill Switch (general) activated")
                )
            })
            .count();

        let expected_cancelled_runs: usize = store
            .read(|conn| {
                let cnt: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM worker_runs WHERE room_id = 'general' AND status IN ('queued', 'running')",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap();
                Ok(usize::try_from(cnt).unwrap())
            })
            .await
            .expect("count active general runs");

        install_abort_trigger(r_other.clone()).await;
        let ks_resp = state
            .dispatch
            .trigger_kill_switch(
                &admin_actor(),
                KillSwitchRequest {
                    scope: KillSwitchScope::Room,
                    room_id: Some("general".to_owned()),
                    reason: Some("saturated ks rollback".to_owned()),
                },
            )
            .await
            .expect(
                "committed kill switch must return Ok even when post-commit sibling flush fails",
            );
        assert_eq!(ks_resp.cancelled_runs, expected_cancelled_runs);
        assert_eq!(ks_resp.state.rooms, vec!["general".to_owned()]);
        assert_eq!(
            read_run(r_ks.clone()).await,
            ("cancelled".to_owned(), Some("kill_switch".to_owned()))
        );
        assert_eq!(
            read_run(r_other.clone()).await,
            ("running".to_owned(), None)
        );
        assert_eq!(failed_event_count(&r_other), 0);
        assert_eq!(state.dispatch.pending_send_failure_count("w-rb").await, 1);

        // Clear the fault WITHOUT re-calling `trigger_kill_switch`; background reconciliation must
        // commit `r_other -> failed` while Kill Switch audit events stay at exactly 1.
        drop_abort_trigger().await;
        let recover_deadline = tokio::time::Instant::now() + StdDuration::from_secs(3);
        loop {
            let (status, _) = read_run(r_other.clone()).await;
            if status == "failed" {
                break;
            }
            assert!(
                tokio::time::Instant::now() < recover_deadline,
                "background reconciliation after saturated kill switch did not recover r_other"
            );
            tokio::time::sleep(StdDuration::from_millis(10)).await;
        }
        assert_eq!(
            read_run(r_other.clone()).await,
            (
                "failed".to_owned(),
                Some("ERR_DISPATCH_SEND_FAILED".to_owned())
            )
        );
        assert_eq!(failed_event_count(&r_other), 1);
        assert_eq!(state.dispatch.pending_send_failure_count("w-rb").await, 0);

        let ks_events_after = recorder
            .snapshot()
            .into_iter()
            .filter(|ev| matches!(ev, DomainEvent::KillSwitchChanged { .. }))
            .count();
        let ks_sys_msgs_after = recorder
            .snapshot()
            .into_iter()
            .filter(|ev| {
                matches!(
                    ev,
                    DomainEvent::MessagePosted(m)
                        if m.room_id == "general" && m.body_md.contains("Room Kill Switch (general) activated")
                )
            })
            .count();
        assert_eq!(ks_events_after - ks_events_before, 1);
        assert_eq!(ks_sys_msgs_after - ks_sys_msgs_before, 1);

        state
            .dispatch
            .resume_kill_switch(
                &admin_actor(),
                ResumeKillSwitchRequest {
                    scope: KillSwitchScope::Room,
                    room_id: Some("general".to_owned()),
                },
            )
            .await
            .expect("resume general");
    }

    // 6. Dead channel detected inside `dispatch_start` rolls back -> retrying `dispatch_start`
    //    recovers the retained unsent run while preserving the already-delivered run.
    {
        let (actor, _) = connect_worker(&state, "w-rb", "inst-rb", &worker_tok).await;
        let conn_id = match &actor {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let token = CancellationToken::new();
        let mut rx = state
            .dispatch
            .attach_worker_channel("w-rb", &conn_id, token.clone())
            .await
            .expect("attach");
        let r_deliv = seed_run_in_room("general".to_owned(), "dead-ds-deliv").await;
        let r_unsent = seed_run_in_room("general".to_owned(), "dead-ds-unsent").await;
        let r_next = seed_run_in_room("general".to_owned(), "dead-ds-next").await;

        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-rb",
                    &r_deliv,
                    sample_dispatch_payload(&r_deliv, "general")
                )
                .await
                .expect("dispatch deliv"),
            DispatchStartOutcome::Dispatched
        );
        let _ = rx.try_recv().expect("deliver r_deliv");
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-rb",
                    &r_unsent,
                    sample_dispatch_payload(&r_unsent, "general")
                )
                .await
                .expect("dispatch unsent"),
            DispatchStartOutcome::Dispatched
        );

        // Kill channel via disconnect token without dropping `rx` yet so `dispatch_start` is the
        // first path to observe `!o.is_live()`.
        token.cancel();

        install_abort_trigger(r_unsent.clone()).await;
        let err = state
            .dispatch
            .dispatch_start("w-rb", &r_next, sample_dispatch_payload(&r_next, "general"))
            .await
            .expect_err("dead-channel flush inside dispatch_start must surface rollback error");
        assert_eq!(err.code, ErrorCode::ErrInternal);
        assert_eq!(
            read_run(r_unsent.clone()).await,
            ("running".to_owned(), None)
        );
        assert_eq!(read_run(r_next.clone()).await, ("queued".to_owned(), None));
        assert_eq!(failed_event_count(&r_unsent), 0);
        assert_eq!(state.dispatch.pending_send_failure_count("w-rb").await, 1);

        drop_abort_trigger().await;
        let outcome = state
            .dispatch
            .dispatch_start("w-rb", &r_next, sample_dispatch_payload(&r_next, "general"))
            .await
            .expect("retrying dispatch_start must flush retained unsent run and fail r_next");
        assert_eq!(outcome, DispatchStartOutcome::SendFailed);
        assert_eq!(
            read_run(r_unsent.clone()).await,
            (
                "failed".to_owned(),
                Some("ERR_DISPATCH_SEND_FAILED".to_owned())
            )
        );
        assert_eq!(
            read_run(r_next.clone()).await,
            (
                "failed".to_owned(),
                Some("ERR_DISPATCH_SEND_FAILED".to_owned())
            )
        );
        assert_eq!(
            read_run(r_deliv.clone()).await,
            ("running".to_owned(), None)
        );
        assert_eq!(failed_event_count(&r_unsent), 1);
        assert_eq!(failed_event_count(&r_deliv), 0);
        assert_eq!(state.dispatch.pending_send_failure_count("w-rb").await, 0);
        drop(rx);
    }

    // 7. Direct receiver `Drop` rolls back on SQLite ABORT -> background reconciliation loop
    //    retains the ID across rollback and automatically recovers once the fault clears.
    {
        let (actor, _) = connect_worker(&state, "w-rb", "inst-rb", &worker_tok).await;
        let conn_id = match &actor {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let mut rx = state
            .dispatch
            .attach_worker_channel("w-rb", &conn_id, CancellationToken::new())
            .await
            .expect("attach");
        let r_deliv = seed_run_in_room("general".to_owned(), "drop-rb-deliv").await;
        let r_unsent = seed_run_in_room("general".to_owned(), "drop-rb-unsent").await;

        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-rb",
                    &r_deliv,
                    sample_dispatch_payload(&r_deliv, "general")
                )
                .await
                .expect("dispatch deliv"),
            DispatchStartOutcome::Dispatched
        );
        let _ = rx.try_recv().expect("deliver r_deliv");
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-rb",
                    &r_unsent,
                    sample_dispatch_payload(&r_unsent, "general")
                )
                .await
                .expect("dispatch unsent"),
            DispatchStartOutcome::Dispatched
        );

        install_abort_trigger(r_unsent.clone()).await;
        drop(rx);

        // Wait until Drop's task harvests the unsent ID into `WorkerOutboundGate` (and hits ABORT).
        let harvest_deadline = tokio::time::Instant::now() + StdDuration::from_secs(2);
        loop {
            if state.dispatch.pending_send_failure_count("w-rb").await == 1 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < harvest_deadline,
                "receiver Drop did not retain unsent run in pending_send_fail_run_ids"
            );
            tokio::task::yield_now().await;
        }
        // Give Drop's spawned cleanup task time to execute against the active ABORT trigger and
        // arm the background reconciliation retry loop while the fault is still injected.
        tokio::time::sleep(StdDuration::from_millis(50)).await;
        assert_eq!(state.dispatch.pending_send_failure_count("w-rb").await, 1);
        assert_eq!(
            read_run(r_unsent.clone()).await,
            ("running".to_owned(), None)
        );
        assert_eq!(failed_event_count(&r_unsent), 0);

        // Remove the fault WITHOUT calling any manual reconcile/detach/attach; the background
        // retry loop spawned on Drop's rollback must automatically commit the transition.
        drop_abort_trigger().await;
        let recover_deadline = tokio::time::Instant::now() + StdDuration::from_secs(3);
        loop {
            let (status, _) = read_run(r_unsent.clone()).await;
            if status == "failed" {
                break;
            }
            assert!(
                tokio::time::Instant::now() < recover_deadline,
                "background reconciliation after Drop rollback did not recover unsent run in time"
            );
            tokio::time::sleep(StdDuration::from_millis(10)).await;
        }

        assert_eq!(
            read_run(r_unsent.clone()).await,
            (
                "failed".to_owned(),
                Some("ERR_DISPATCH_SEND_FAILED".to_owned())
            )
        );
        assert_eq!(
            read_run(r_deliv.clone()).await,
            ("running".to_owned(), None)
        );
        assert_eq!(failed_event_count(&r_unsent), 1);
        assert_eq!(failed_event_count(&r_deliv), 0);
        assert_eq!(state.dispatch.pending_send_failure_count("w-rb").await, 0);
    }

    // 8. Post-CAS FIFO `GateSendOutcome::Full` rollback inside `dispatch_start`:
    //    `r_overflow` promotes `queued -> running`, fails to push onto full capacity=1 FIFO,
    //    and hits SQLite ABORT during `failed` rollup -> ID is retained and recovered cleanly
    //    without touching the buffered `r_fill` frame.
    {
        let (actor, _) = connect_worker(&state, "w-rb", "inst-rb", &worker_tok).await;
        let conn_id = match &actor {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let mut rx = state
            .dispatch
            .attach_worker_channel_with_capacity("w-rb", &conn_id, 1, CancellationToken::new())
            .await
            .expect("attach cap 1");
        let r_fill = seed_run_in_room("general".to_owned(), "full-cas-fill").await;
        let r_overflow = seed_run_in_room("general".to_owned(), "full-cas-overflow").await;

        assert_eq!(
            state
                .dispatch
                .dispatch_start("w-rb", &r_fill, sample_dispatch_payload(&r_fill, "general"))
                .await
                .expect("dispatch fill"),
            DispatchStartOutcome::Dispatched
        );

        install_abort_trigger(r_overflow.clone()).await;
        let err = state
            .dispatch
            .dispatch_start(
                "w-rb",
                &r_overflow,
                sample_dispatch_payload(&r_overflow, "general"),
            )
            .await
            .expect_err("post-CAS FIFO-full rollback must surface error");
        assert_eq!(err.code, ErrorCode::ErrInternal);
        assert_eq!(
            read_run(r_overflow.clone()).await,
            ("running".to_owned(), None)
        );
        assert_eq!(failed_event_count(&r_overflow), 0);
        assert_eq!(state.dispatch.pending_send_failure_count("w-rb").await, 1);

        drop_abort_trigger().await;
        let reconciled = state
            .dispatch
            .reconcile_pending_send_failures()
            .await
            .expect("reconcile post-CAS full run");
        assert_eq!(reconciled, 1);
        assert_eq!(
            read_run(r_overflow.clone()).await,
            (
                "failed".to_owned(),
                Some("ERR_DISPATCH_SEND_FAILED".to_owned())
            )
        );
        assert_eq!(failed_event_count(&r_overflow), 1);
        assert_eq!(state.dispatch.pending_send_failure_count("w-rb").await, 0);

        // `r_fill` remained intact in the live FIFO and delivers cleanly.
        match rx.try_recv().expect("deliver r_fill") {
            WorkerServerFrame::DispatchRequest(req) => assert_eq!(req.run_id, r_fill),
            other => panic!("expected DispatchRequest(r_fill), got {other:?}"),
        }
        assert_eq!(read_run(r_fill).await, ("running".to_owned(), None));
        rx.close().await.expect("close rx");
    }
}

/// Regression test for `REQ-042 R1`:
/// 1. A pending send-failure cleanup error on an unrelated worker in Room B MUST NOT cause a Room A
///    Kill Switch to return an API error or force a retry that duplicates audit messages/events;
///    Room B's pending ID stays retained until reconciliation.
/// 2. When a Kill Switch touches multiple workers whose FIFOs purge sibling runs, a SQLite rollback
///    on one worker gate MUST NOT roll back the other worker gate's cleanup.
#[tokio::test]
async fn kill_switch_isolates_unrelated_worker_cleanup_errors_and_avoids_duplicate_audit_events() {
    let start = Utc.with_ymd_and_hms(2026, 12, 4, 10, 0, 0).unwrap();
    let clock = Arc::new(FixedClock::new(start));
    let recorder = Arc::new(RecordingEventPublisher::new());
    let store = Arc::new(HubStore::in_memory().expect("store"));
    let state = Arc::new(AppState::new(
        HubConfig::default(),
        Arc::clone(&store),
        clock.clone(),
        recorder.clone(),
    ));
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_tok = boot.initial_worker_token.expect("worker token");
    let ts = format_utc_ts(start);
    seed_daemon_workers(&store, &ts, &["w-a", "w-b", "w-c"]).await;

    let room_a = state
        .room
        .create_room(
            &admin_actor(),
            CreateRoomRequest {
                name: "iso-room-a".to_owned(),
                description: None,
                turn_budget: Some(6),
            },
        )
        .await
        .expect("create room_a");
    let room_b = state
        .room
        .create_room(
            &admin_actor(),
            CreateRoomRequest {
                name: "iso-room-b".to_owned(),
                description: None,
                turn_budget: Some(6),
            },
        )
        .await
        .expect("create room_b");
    let room_a2 = state
        .room
        .create_room(
            &admin_actor(),
            CreateRoomRequest {
                name: "iso-room-a2".to_owned(),
                description: None,
                turn_budget: Some(6),
            },
        )
        .await
        .expect("create room_a2");

    let seed_run = |room_id: String, worker_id: &str, label: &str| {
        let state = Arc::clone(&state);
        let store = Arc::clone(&store);
        let worker_id = worker_id.to_owned();
        let label = label.to_owned();
        async move {
            let msg = state
                .room
                .post_message(
                    &admin_actor(),
                    &room_id,
                    PostMessageRequest {
                        body_md: format!("{label} @{worker_id}"),
                        thread_id: None,
                        attachment_ids: Vec::new(),
                    },
                )
                .await
                .expect("post mention");
            store
                .read({
                    let mid = msg.message_id;
                    move |conn| {
                        Ok(conn
                            .query_row(
                                "SELECT run_id FROM worker_runs WHERE trigger_message_id = ?1",
                                rusqlite::params![mid],
                                |r| r.get::<_, String>(0),
                            )
                            .unwrap())
                    }
                })
                .await
                .expect("fetch run_id")
        }
    };

    let read_run = |run_id: String| {
        let store = Arc::clone(&store);
        async move {
            store
                .read(move |conn| {
                    Ok(conn
                        .query_row(
                            "SELECT status, error_message FROM worker_runs WHERE run_id = ?1",
                            rusqlite::params![run_id],
                            |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)),
                        )
                        .unwrap())
                })
                .await
                .expect("read run")
        }
    };

    let failed_event_count = |run_id: &str| -> usize {
        recorder
            .snapshot()
            .into_iter()
            .filter(|ev| {
                matches!(
                    ev,
                    DomainEvent::WorkerRunUpdated(dto)
                        if dto.run_id == run_id && dto.status == WorkerRunStatus::Failed
                )
            })
            .count()
    };

    let install_abort_trigger = |target_run_id: String| {
        let store = Arc::clone(&store);
        async move {
            store
                .write(move |tx| {
                    let sql = format!(
                        "CREATE TRIGGER trg_iso_fail_abort
                         BEFORE UPDATE ON worker_runs
                         WHEN NEW.run_id = '{}' AND NEW.status = 'failed'
                         BEGIN
                             SELECT RAISE(ABORT, 'injected_iso_abort');
                         END;",
                        target_run_id.replace('\'', "''")
                    );
                    tx.execute_batch(&sql).expect("create abort trigger");
                    Ok(())
                })
                .await
                .expect("install trigger");
        }
    };

    let drop_abort_trigger = || {
        let store = Arc::clone(&store);
        async move {
            store
                .write(|tx| {
                    tx.execute_batch("DROP TRIGGER IF EXISTS trg_iso_fail_abort;")
                        .expect("drop abort trigger");
                    Ok(())
                })
                .await
                .expect("drop trigger");
        }
    };

    // Part A: Room B worker `w-b` fails detach cleanup -> unrelated Room A Kill Switch succeeds
    // cleanly with exact committed count and 1 audit message/event, preserving `w-b`'s pending ID.
    {
        let (actor_b, _) = connect_worker(&state, "w-b", "inst-b", &worker_tok).await;
        let conn_b = match &actor_b {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let _rx_b = state
            .dispatch
            .attach_worker_channel("w-b", &conn_b, CancellationToken::new())
            .await
            .expect("attach w-b");
        let r_b_unsent = seed_run(room_b.room_id.clone(), "w-b", "room-b-unsent").await;
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-b",
                    &r_b_unsent,
                    sample_dispatch_payload(&r_b_unsent, &room_b.room_id)
                )
                .await
                .expect("dispatch r_b_unsent"),
            DispatchStartOutcome::Dispatched
        );

        install_abort_trigger(r_b_unsent.clone()).await;
        let detach_err = state
            .dispatch
            .detach_worker_channel("w-b", &conn_b)
            .await
            .expect_err("w-b detach hits injected ABORT");
        assert_eq!(detach_err.code, ErrorCode::ErrInternal);
        assert_eq!(state.dispatch.pending_send_failure_count("w-b").await, 1);

        // Now set up Room A with independent worker `w-a`.
        let (actor_a, _) = connect_worker(&state, "w-a", "inst-a", &worker_tok).await;
        let conn_a = match &actor_a {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let mut rx_a = state
            .dispatch
            .attach_worker_channel("w-a", &conn_a, CancellationToken::new())
            .await
            .expect("attach w-a");
        let r_a = seed_run(room_a.room_id.clone(), "w-a", "room-a-running").await;
        assert_eq!(
            state
                .dispatch
                .dispatch_start("w-a", &r_a, sample_dispatch_payload(&r_a, &room_a.room_id))
                .await
                .expect("dispatch r_a"),
            DispatchStartOutcome::Dispatched
        );
        let _ = rx_a.try_recv().expect("deliver r_a");

        // Trigger Kill Switch on Room A while `w-b`'s ABORT trigger is STILL active!
        let ks_a = state
            .dispatch
            .trigger_kill_switch(
                &admin_actor(),
                KillSwitchRequest {
                    scope: KillSwitchScope::Room,
                    room_id: Some(room_a.room_id.clone()),
                    reason: Some("halt room A only".to_owned()),
                },
            )
            .await
            .expect(
                "Room A kill switch must not fail due to unrelated Room B worker pending error",
            );
        assert_eq!(ks_a.cancelled_runs, 1);
        assert_eq!(ks_a.state.rooms, vec![room_a.room_id.clone()]);
        assert_eq!(
            read_run(r_a.clone()).await,
            ("cancelled".to_owned(), Some("kill_switch".to_owned()))
        );
        // `w-b`'s pending ID stays intact and untouched.
        assert_eq!(state.dispatch.pending_send_failure_count("w-b").await, 1);
        assert_eq!(
            read_run(r_b_unsent.clone()).await,
            ("running".to_owned(), None)
        );

        // Clear fault and reconcile `w-b`; Room A audit events/messages must stay at exactly 1.
        drop_abort_trigger().await;
        assert_eq!(
            state
                .dispatch
                .reconcile_pending_send_failures()
                .await
                .expect("reconcile w-b"),
            1
        );
        assert_eq!(
            read_run(r_b_unsent.clone()).await,
            (
                "failed".to_owned(),
                Some("ERR_DISPATCH_SEND_FAILED".to_owned())
            )
        );
        assert_eq!(failed_event_count(&r_b_unsent), 1);
        assert_eq!(state.dispatch.pending_send_failure_count("w-b").await, 0);

        let room_a_ks_msgs = recorder
            .snapshot()
            .into_iter()
            .filter(|ev| {
                matches!(
                    ev,
                    DomainEvent::MessagePosted(m)
                        if m.room_id == room_a.room_id
                            && m.body_md.contains("Room Kill Switch")
                )
            })
            .count();
        let room_a_ks_events = recorder
            .snapshot()
            .into_iter()
            .filter(|ev| {
                matches!(
                    ev,
                    DomainEvent::KillSwitchChanged { state, .. }
                        if state.rooms.contains(&room_a.room_id)
                )
            })
            .count();
        assert_eq!(room_a_ks_msgs, 1);
        assert_eq!(room_a_ks_events, 1);

        rx_a.close().await.expect("close rx_a");
    }

    // Part B: Two touched workers (`w-a`, `w-c`) in Room A2 both have saturated capacity=1 FIFOs
    // holding cross-room sibling runs. Blocking `w-a`'s sibling with ABORT must NOT roll back
    // `w-c`'s sibling cleanup or fail the Kill Switch response.
    {
        let (actor_a, _) = connect_worker(&state, "w-a", "inst-a", &worker_tok).await;
        let conn_a = match &actor_a {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let mut rx_a = state
            .dispatch
            .attach_worker_channel_with_capacity("w-a", &conn_a, 1, CancellationToken::new())
            .await
            .expect("attach w-a cap 1");

        let (actor_c, _) = connect_worker(&state, "w-c", "inst-c2", &worker_tok).await;
        let conn_c = match &actor_c {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let mut rx_c = state
            .dispatch
            .attach_worker_channel_with_capacity("w-c", &conn_c, 1, CancellationToken::new())
            .await
            .expect("attach w-c cap 1");

        let r_a_ks = seed_run(room_a2.room_id.clone(), "w-a", "a2-ks-wa").await;
        let r_a_sib = seed_run(room_b.room_id.clone(), "w-a", "a2-sib-wa").await;
        let r_c_ks = seed_run(room_a2.room_id.clone(), "w-c", "a2-ks-wc").await;
        let r_c_sib = seed_run(room_b.room_id.clone(), "w-c", "a2-sib-wc").await;

        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-a",
                    &r_a_ks,
                    sample_dispatch_payload(&r_a_ks, &room_a2.room_id)
                )
                .await
                .expect("dispatch r_a_ks"),
            DispatchStartOutcome::Dispatched
        );
        let _ = rx_a.try_recv().expect("deliver r_a_ks");
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-a",
                    &r_a_sib,
                    sample_dispatch_payload(&r_a_sib, &room_b.room_id)
                )
                .await
                .expect("dispatch r_a_sib"),
            DispatchStartOutcome::Dispatched
        );

        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-c",
                    &r_c_ks,
                    sample_dispatch_payload(&r_c_ks, &room_a2.room_id)
                )
                .await
                .expect("dispatch r_c_ks"),
            DispatchStartOutcome::Dispatched
        );
        let _ = rx_c.try_recv().expect("deliver r_c_ks");
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-c",
                    &r_c_sib,
                    sample_dispatch_payload(&r_c_sib, &room_b.room_id)
                )
                .await
                .expect("dispatch r_c_sib"),
            DispatchStartOutcome::Dispatched
        );

        install_abort_trigger(r_a_sib.clone()).await;
        let ks_a2 = state
            .dispatch
            .trigger_kill_switch(
                &admin_actor(),
                KillSwitchRequest {
                    scope: KillSwitchScope::Room,
                    room_id: Some(room_a2.room_id.clone()),
                    reason: Some("per-gate isolation".to_owned()),
                },
            )
            .await
            .expect("Kill Switch must succeed even when one touched gate hits ABORT");
        assert_eq!(ks_a2.cancelled_runs, 2);

        // `w-c`'s sibling committed immediately (NOT rolled back by `w-a`'s ABORT!).
        assert_eq!(
            read_run(r_c_sib.clone()).await,
            (
                "failed".to_owned(),
                Some("ERR_DISPATCH_SEND_FAILED".to_owned())
            )
        );
        assert_eq!(failed_event_count(&r_c_sib), 1);
        assert_eq!(state.dispatch.pending_send_failure_count("w-c").await, 0);

        // `w-a`'s sibling stays retained and recovers automatically once the ABORT trigger clears.
        assert_eq!(
            read_run(r_a_sib.clone()).await,
            ("running".to_owned(), None)
        );
        assert_eq!(failed_event_count(&r_a_sib), 0);
        assert_eq!(state.dispatch.pending_send_failure_count("w-a").await, 1);

        drop_abort_trigger().await;
        let deadline = tokio::time::Instant::now() + StdDuration::from_secs(3);
        loop {
            let (status, _) = read_run(r_a_sib.clone()).await;
            if status == "failed" {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "background reconciliation did not recover w-a sibling run"
            );
            tokio::time::sleep(StdDuration::from_millis(10)).await;
        }
        assert_eq!(
            read_run(r_a_sib.clone()).await,
            (
                "failed".to_owned(),
                Some("ERR_DISPATCH_SEND_FAILED".to_owned())
            )
        );
        assert_eq!(failed_event_count(&r_a_sib), 1);
        assert_eq!(state.dispatch.pending_send_failure_count("w-a").await, 0);

        let room_a2_ks_msgs = recorder
            .snapshot()
            .into_iter()
            .filter(|ev| {
                matches!(
                    ev,
                    DomainEvent::MessagePosted(m)
                        if m.room_id == room_a2.room_id
                            && m.body_md.contains("Room Kill Switch")
                )
            })
            .count();
        assert_eq!(room_a2_ks_msgs, 1);
    }
}

/// Regression test for `REQ-042 R2`:
/// Dropping a [`WorkerOutboundReceiver`] on a plain OS thread OUTSIDE any Tokio runtime context
/// (`std::thread::spawn(move || drop(rx))`) MUST still schedule cleanup onto the hub's captured
/// Tokio runtime handle without any reconnect, manual reconciliation, or pending-count poll:
/// - Part A: healthy SQLite -> unsent run transitions to `failed (ERR_DISPATCH_SEND_FAILED)` with
///   exactly 1 `WorkerRunUpdated(Failed)` event while the already-delivered run stays `running`.
/// - Part B: active SQLite `ABORT` -> unsent run stays `running` with 0 events while fault is
///   active, then automatically recovers to `failed` with 1 event once the fault clears.
#[tokio::test]
async fn receiver_drop_outside_tokio_runtime_automatically_fails_unsent_runs_and_recovers_after_sqlite_abort()
 {
    struct CountingClock {
        inner: FixedClock,
        ticks: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl nexus_core::ports::Clock for CountingClock {
        fn now_utc(&self) -> chrono::DateTime<Utc> {
            self.ticks.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.now_utc()
        }
    }

    let start = Utc.with_ymd_and_hms(2026, 12, 4, 11, 0, 0).unwrap();
    let clock_ticks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let clock: Arc<dyn nexus_core::ports::Clock> = Arc::new(CountingClock {
        inner: FixedClock::new(start),
        ticks: Arc::clone(&clock_ticks),
    });
    let recorder = Arc::new(RecordingEventPublisher::new());
    let store = Arc::new(HubStore::in_memory().expect("store"));
    let state = Arc::new(AppState::new(
        HubConfig::default(),
        Arc::clone(&store),
        clock,
        recorder.clone(),
    ));
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_tok = boot.initial_worker_token.expect("worker token");
    let ts = format_utc_ts(start);
    seed_daemon_workers(&store, &ts, &["w-osdrop"]).await;

    let seed_run = |label: &str| {
        let state = Arc::clone(&state);
        let store = Arc::clone(&store);
        let label = label.to_owned();
        async move {
            let msg = state
                .room
                .post_message(
                    &admin_actor(),
                    "general",
                    PostMessageRequest {
                        body_md: format!("{label} @w-osdrop"),
                        thread_id: None,
                        attachment_ids: Vec::new(),
                    },
                )
                .await
                .expect("post mention");
            store
                .read({
                    let mid = msg.message_id;
                    move |conn| {
                        Ok(conn
                            .query_row(
                                "SELECT run_id FROM worker_runs WHERE trigger_message_id = ?1",
                                rusqlite::params![mid],
                                |r| r.get::<_, String>(0),
                            )
                            .unwrap())
                    }
                })
                .await
                .expect("fetch run_id")
        }
    };

    let read_run = |run_id: String| {
        let store = Arc::clone(&store);
        async move {
            store
                .read(move |conn| {
                    Ok(conn
                        .query_row(
                            "SELECT status, error_message FROM worker_runs WHERE run_id = ?1",
                            rusqlite::params![run_id],
                            |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)),
                        )
                        .unwrap())
                })
                .await
                .expect("read run")
        }
    };

    let failed_event_count = |run_id: &str| -> usize {
        recorder
            .snapshot()
            .into_iter()
            .filter(|ev| {
                matches!(
                    ev,
                    DomainEvent::WorkerRunUpdated(dto)
                        if dto.run_id == run_id && dto.status == WorkerRunStatus::Failed
                )
            })
            .count()
    };

    // Part A: Healthy SQLite + drop on plain OS thread outside Tokio.
    {
        let (actor, _) = connect_worker(&state, "w-osdrop", "inst-os-1", &worker_tok).await;
        let conn_id = match &actor {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let mut rx = state
            .dispatch
            .attach_worker_channel("w-osdrop", &conn_id, CancellationToken::new())
            .await
            .expect("attach");

        let r_deliv = seed_run("osdrop-ok-deliv").await;
        let r_unsent = seed_run("osdrop-ok-unsent").await;
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-osdrop",
                    &r_deliv,
                    sample_dispatch_payload(&r_deliv, "general")
                )
                .await
                .expect("dispatch deliv"),
            DispatchStartOutcome::Dispatched
        );
        let _ = rx.try_recv().expect("deliver r_deliv");
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-osdrop",
                    &r_unsent,
                    sample_dispatch_payload(&r_unsent, "general")
                )
                .await
                .expect("dispatch unsent"),
            DispatchStartOutcome::Dispatched
        );

        // Drop `rx` on a completely detached OS thread with NO Tokio runtime context.
        std::thread::spawn(move || {
            assert!(
                tokio::runtime::Handle::try_current().is_err(),
                "drop thread must be outside any Tokio runtime context"
            );
            drop(rx);
        })
        .join()
        .expect("join drop thread");

        // Observe ONLY SQLite + events (zero reconnect, zero reconcile, zero pending_count calls).
        let deadline = tokio::time::Instant::now() + StdDuration::from_secs(2);
        loop {
            let (status, _) = read_run(r_unsent.clone()).await;
            if status == "failed" {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "non-Tokio receiver Drop did not automatically fail unsent run"
            );
            tokio::time::sleep(StdDuration::from_millis(10)).await;
        }
        assert_eq!(
            read_run(r_unsent.clone()).await,
            (
                "failed".to_owned(),
                Some("ERR_DISPATCH_SEND_FAILED".to_owned())
            )
        );
        assert_eq!(
            read_run(r_deliv.clone()).await,
            ("running".to_owned(), None)
        );
        assert_eq!(failed_event_count(&r_unsent), 1);
        assert_eq!(failed_event_count(&r_deliv), 0);
    }

    // Part B: SQLite ABORT active during non-Tokio OS-thread drop -> automatic background recovery.
    {
        let (actor, _) = connect_worker(&state, "w-osdrop", "inst-os-1", &worker_tok).await;
        let conn_id = match &actor {
            ActorContext::Worker { connection_id, .. } => connection_id.clone(),
            ActorContext::Human { .. } => unreachable!(),
        };
        let mut rx = state
            .dispatch
            .attach_worker_channel("w-osdrop", &conn_id, CancellationToken::new())
            .await
            .expect("attach");

        let r_deliv = seed_run("osdrop-rb-deliv").await;
        let r_unsent = seed_run("osdrop-rb-unsent").await;
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-osdrop",
                    &r_deliv,
                    sample_dispatch_payload(&r_deliv, "general")
                )
                .await
                .expect("dispatch deliv"),
            DispatchStartOutcome::Dispatched
        );
        let _ = rx.try_recv().expect("deliver r_deliv");
        assert_eq!(
            state
                .dispatch
                .dispatch_start(
                    "w-osdrop",
                    &r_unsent,
                    sample_dispatch_payload(&r_unsent, "general")
                )
                .await
                .expect("dispatch unsent"),
            DispatchStartOutcome::Dispatched
        );

        {
            let target = r_unsent.clone();
            store
                .write(move |tx| {
                    let sql = format!(
                        "CREATE TRIGGER trg_osdrop_abort
                         BEFORE UPDATE ON worker_runs
                         WHEN NEW.run_id = '{}' AND NEW.status = 'failed'
                         BEGIN
                             SELECT RAISE(ABORT, 'injected_osdrop_abort');
                         END;",
                        target.replace('\'', "''")
                    );
                    tx.execute_batch(&sql).expect("create trigger");
                    Ok(())
                })
                .await
                .expect("install trigger");
        }

        let ticks_before_drop = clock_ticks.load(std::sync::atomic::Ordering::SeqCst);
        std::thread::spawn(move || {
            assert!(tokio::runtime::Handle::try_current().is_err());
            drop(rx);
        })
        .join()
        .expect("join drop thread");

        // Deterministically wait for BOTH the initial Drop cleanup SQLite tx (tick +1) AND at
        // least one background reconciliation retry attempt (tick +2) to hit the active ABORT
        // trigger before clearing the fault (`REQ-043 R1`), without calling reconnect/reconcile/count.
        let abort_deadline = tokio::time::Instant::now() + StdDuration::from_secs(3);
        loop {
            if clock_ticks.load(std::sync::atomic::Ordering::SeqCst) >= ticks_before_drop + 2 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < abort_deadline,
                "scheduled Drop cleanup + background retry did not execute against active ABORT trigger in time"
            );
            tokio::time::sleep(StdDuration::from_millis(5)).await;
        }
        assert_eq!(
            read_run(r_unsent.clone()).await,
            ("running".to_owned(), None)
        );
        assert_eq!(failed_event_count(&r_unsent), 0);

        // Drop the trigger WITHOUT calling reconnect/reconcile/pending_count.
        store
            .write(|tx| {
                tx.execute_batch("DROP TRIGGER IF EXISTS trg_osdrop_abort;")
                    .expect("drop trigger");
                Ok(())
            })
            .await
            .expect("drop trigger");

        let deadline = tokio::time::Instant::now() + StdDuration::from_secs(3);
        loop {
            let (status, _) = read_run(r_unsent.clone()).await;
            if status == "failed" {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "non-Tokio receiver Drop background retry did not recover unsent run after ABORT cleared"
            );
            tokio::time::sleep(StdDuration::from_millis(10)).await;
        }

        assert_eq!(
            read_run(r_unsent.clone()).await,
            (
                "failed".to_owned(),
                Some("ERR_DISPATCH_SEND_FAILED".to_owned())
            )
        );
        assert_eq!(
            read_run(r_deliv.clone()).await,
            ("running".to_owned(), None)
        );
        assert_eq!(failed_event_count(&r_unsent), 1);
        assert_eq!(failed_event_count(&r_deliv), 0);
    }
}

/// Regression test for `REQ-045 R1`:
/// On a file-backed SQLite WAL database, `RoomService::build_ui_snapshot` MUST read `rooms` and
/// `hub_state.kill_switch_revision` (and `lock_revision`) inside ONE consistent SQLite read
/// transaction (`BEGIN DEFERRED`). If another connection commits `resume_kill_switch` right after
/// `build_ui_snapshot` queries `rooms` and before it queries `hub_state`, the snapshot MUST still
/// observe the pre-resume revision paired with the pre-resume room flag — never the new revision
/// paired with the stale `kill_switch = true` room flag.
#[tokio::test]
async fn file_db_ui_snapshot_reads_rooms_and_kill_switch_revision_from_single_wal_snapshot() {
    let tmp_dir = std::env::temp_dir().join(format!("dot-nexus-snapshot-wal-{}", new_uuid_v7()));
    let data_dir = nexus_core::infra::fs::NexusDataDir::new(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).expect("mkdir temp dir");

    let start = Utc.with_ymd_and_hms(2026, 12, 4, 10, 0, 0).unwrap();
    let clock = Arc::new(FixedClock::new(start));
    let recorder = Arc::new(RecordingEventPublisher::new());
    let store = Arc::new(HubStore::open_file(data_dir.db_path()).expect("open file store"));
    let cfg = HubConfig {
        data_dir: tmp_dir.clone(),
        ..HubConfig::default()
    };
    let state = Arc::new(AppState::new(
        cfg,
        Arc::clone(&store),
        clock.clone(),
        recorder.clone(),
    ));
    state.auth.bootstrap().await.expect("bootstrap");

    // Step 1: Kill `#general` so `rooms.kill_switch = true` at `revision = 1`.
    let killed = state
        .dispatch
        .trigger_kill_switch(
            &admin_actor(),
            KillSwitchRequest {
                scope: KillSwitchScope::Room,
                room_id: Some("general".to_owned()),
                reason: Some("wal snapshot isolation test".to_owned()),
            },
        )
        .await
        .expect("kill #general");
    assert_eq!(killed.state.revision, 1);
    assert_eq!(killed.state.rooms, vec!["general".to_owned()]);

    // Step 2: Start `build_ui_snapshot` on the file DB and pause RIGHT AFTER `query_all_rooms`
    // before reading `hub_state`.
    let (rooms_read_tx, rooms_read_rx) = tokio::sync::oneshot::channel::<()>();
    let (resume_done_tx, resume_done_rx) = std::sync::mpsc::channel::<()>();

    let state_snap = Arc::clone(&state);
    let me = nexus_protocol::HumanIdentity {
        human_id: "admin".to_owned(),
        display_name: "Admin".to_owned(),
        role: HumanRole::Admin,
    };
    let me_for_first = me.clone();
    let snap_task = tokio::spawn(async move {
        state_snap
            .room
            .build_ui_snapshot_with_hook_for_test(
                &admin_actor(),
                me_for_first,
                Vec::new(),
                move || {
                    let _ = rooms_read_tx.send(());
                    resume_done_rx
                        .recv_timeout(StdDuration::from_secs(5))
                        .expect("wait for concurrent resume commit");
                },
            )
            .await
    });

    // Wait until the file-DB read connection has executed `query_all_rooms` (pinning the WAL read mark).
    tokio::time::timeout(StdDuration::from_secs(5), rooms_read_rx)
        .await
        .expect("snapshot reached after-rooms hook")
        .expect("hook signal");

    // Step 3: While the snapshot read is paused mid-flight, commit `resume_kill_switch` (`revision = 2`).
    let resumed = state
        .dispatch
        .resume_kill_switch(
            &admin_actor(),
            ResumeKillSwitchRequest {
                scope: KillSwitchScope::Room,
                room_id: Some("general".to_owned()),
            },
        )
        .await
        .expect("resume #general");
    assert_eq!(resumed.revision, 2);
    assert!(resumed.rooms.is_empty());

    // Step 4: Let the paused snapshot finish reading `hub_state`.
    resume_done_tx.send(()).expect("release snapshot hook");

    let snap_mid = snap_task
        .await
        .expect("join snapshot task")
        .expect("mid-flight snapshot ok");
    let general_mid = snap_mid
        .rooms
        .iter()
        .find(|r| r.room_id == "general")
        .expect("general room");
    assert!(
        general_mid.kill_switch,
        "mid-flight snapshot read #general before resume"
    );
    assert_eq!(
        snap_mid.kill_switch.revision, 1,
        "single-transaction WAL snapshot MUST pair pre-resume rooms with pre-resume revision=1 (never torn revision=2)"
    );
    assert_eq!(snap_mid.kill_switch.rooms, vec!["general".to_owned()]);

    // Step 5: Subsequent snapshot observes the committed post-resume state (`revision = 2`, `kill_switch = false`).
    let snap_after = state
        .room
        .build_ui_snapshot(&admin_actor(), me, Vec::new())
        .await
        .expect("post-resume snapshot");
    let general_after = snap_after
        .rooms
        .iter()
        .find(|r| r.room_id == "general")
        .expect("general room after");
    assert!(!general_after.kill_switch);
    assert_eq!(snap_after.kill_switch.revision, 2);
    assert!(snap_after.kill_switch.rooms.is_empty());

    drop(state);
    drop(store);
    let _ = std::fs::remove_dir_all(&tmp_dir);
}
