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
use nexus_core::service::dispatch::{DispatchStartOutcome, WORKER_OUTBOUND_QUEUE_CAPACITY};
use nexus_core::{AppState, BoundHubServer, build_router};
use nexus_protocol::ws::{CancelReason, DispatchRequestPayload, UiServerFrame, WorkerServerFrame};
use nexus_protocol::{
    CreateHumanRequest, CreateRoomRequest, ErrorCode, ErrorEnvelope, ExecutionMode, HumanRole,
    HumanWithTokenResponse, KillSwitchRequest, KillSwitchResponse, KillSwitchScope,
    KillSwitchStateDto, LeaderType, PostMessageRequest, ResumeKillSwitchRequest, RoomSummary,
    RunTriggerKind, SetRoomBudgetRequest, SetRoomLeaderRequest, TransferLeaderRequest,
    WorkerRunStatus, new_uuid_v7,
};
use tokio::sync::mpsc;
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
    let (out_tx, mut out_rx) = mpsc::channel(WORKER_OUTBOUND_QUEUE_CAPACITY);
    state
        .dispatch
        .attach_worker_channel("w-a", &conn_a, out_tx, None)
        .await;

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
    let (out_tx, mut out_rx) = mpsc::channel(WORKER_OUTBOUND_QUEUE_CAPACITY);
    state
        .dispatch
        .attach_worker_channel("w-target", &target_conn, out_tx, None)
        .await;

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
    let (out_tx, mut out_rx) = mpsc::channel(WORKER_OUTBOUND_QUEUE_CAPACITY);
    state
        .dispatch
        .attach_worker_channel("w-target", &target_conn, out_tx, None)
        .await;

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
    let (dead_tx, dead_rx) = mpsc::channel(4);
    drop(dead_rx);
    state
        .dispatch
        .attach_worker_channel("w-dead", &conn_dead, dead_tx, None)
        .await;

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
