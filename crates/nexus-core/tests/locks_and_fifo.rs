//! Comprehensive integration and concurrency tests for `TASK-006`:
//! - Shared resource locks, monotonic Fencing Tokens (`lease_id`), server-side FIFO queue,
//!   atomic promotion (`ADR-004`, `BR-004`, `US-003 AC-1..AC-4`)
//! - Same-worker reacquire delayed `renew`/`release` `409 ERR_STALE_LEASE` (`R3`) and non-owner
//!   `403 ERR_NOT_LOCK_OWNER`, ensuring lazy expiry promotions are never rolled back on error
//! - No queue-jumping under concurrent `release`, TTL expiry, and Admin `force-release`
//! - Disconnect orphan waiter auto-removal, Bounded Wait wake/timeout/cancel
//! - Gated mission `Planning`/`AwaitingApproval` lock acquisition block (`409 ERR_PLAN_LOCKED`, `R5`)
//! - HTTP 3-tier RBAC & `--no-auth` Worker isolation + real `WS /ws/ui` `lock.updated` broadcast
//! - Persistent file-backed hub restart boot recovery (`NFR-006`)

use std::sync::Arc;
use std::time::Duration as StdDuration;

use chrono::{Duration, TimeZone, Utc};
use futures_util::StreamExt;
use nexus_core::domain::model::{ActorContext, DomainEvent, HubConfig};
use nexus_core::infra::fs::NexusDataDir;
use nexus_core::infra::store::{HubStore, format_utc_ts};
use nexus_core::ports::{FixedClock, RecordingEventPublisher};
use nexus_core::{AppState, BoundHubServer, build_router};
use nexus_protocol::ws::UiServerFrame;
use nexus_protocol::{
    AcquireLockRequest, AcquireLockResponse, CancelLockWaitResponse, CreateHumanRequest, ErrorCode,
    ErrorEnvelope, HumanRole, HumanWithTokenResponse, LockListResponse, ReleaseLockRequest,
    ReleaseLockResponse, RenewLockRequest, ResourceLockDto, new_uuid_v7,
};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_util::sync::CancellationToken;

fn make_temp_nexus_dir(prefix: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("{prefix}-{}", new_uuid_v7()))
}

async fn seed_workers(store: &HubStore, now_str: &str, worker_ids: &[&str]) {
    let ids: Vec<String> = worker_ids.iter().map(|s| (*s).to_owned()).collect();
    let ts = now_str.to_owned();
    store
        .write(move |tx| {
            for wid in ids {
                tx.execute(
                    "INSERT INTO workers (
                        worker_id, display_name, mode, adapter_kind, model_id,
                        supports_readonly_plan, host_name, os_arch, worktree_path,
                        status, instance_id, connection_id, conn_epoch,
                        active_generation, context_pct, context_metric_kind,
                        turn_count_in_gen, handoff_requested, last_heartbeat_at, updated_at
                    ) VALUES (
                        ?1, ?1, 'daemon', 'claude_code', 'claude',
                        1, 'host-1', 'windows/x86_64', 'C:/repo',
                        'offline', NULL, NULL, 0,
                        1, 0, 'estimated',
                        0, 0, ?2, ?2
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
) -> (ActorContext, nexus_core::service::auth::WorkerSessionGrant) {
    let grant = state
        .auth
        .establish_worker_session(worker_id, instance_id, Some(worker_token), None)
        .await
        .expect("establish worker session");
    let actor = ActorContext::Worker {
        worker_id: worker_id.to_owned(),
        connection_id: grant.connection_id.clone(),
        conn_epoch: grant.conn_epoch,
    };
    (actor, grant)
}

fn admin_actor() -> ActorContext {
    ActorContext::Human {
        human_id: "admin".to_owned(),
        display_name: "Admin".to_owned(),
        role: HumanRole::Admin,
    }
}

fn member_actor() -> ActorContext {
    ActorContext::Human {
        human_id: "alice".to_owned(),
        display_name: "Alice".to_owned(),
        role: HumanRole::Member,
    }
}

#[tokio::test]
async fn concurrent_acquire_contention_grants_single_owner_and_preserves_fifo_and_idempotency() {
    let start = Utc.with_ymd_and_hms(2026, 12, 2, 10, 0, 0).unwrap();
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

    let worker_names = ["w1", "w2", "w3", "w4", "w5", "w6", "w7", "w8"];
    seed_workers(&store, &format_utc_ts(start), &worker_names).await;

    let mut actors = Vec::new();
    for wid in worker_names {
        let (actor, _grant) =
            connect_worker(&state, wid, &format!("inst-{wid}"), &worker_tok).await;
        actors.push((wid.to_owned(), actor));
    }

    // 8 concurrent `acquire_lock` attempts on `docker` via `BEGIN IMMEDIATE` serialization (`US-003 AC-1`).
    let mut handles = Vec::new();
    for (wid, actor) in actors.clone() {
        let svc = state.lock.clone();
        handles.push(tokio::spawn(async move {
            let res = svc
                .acquire_lock(
                    &actor,
                    "docker",
                    AcquireLockRequest {
                        reason: Some(format!("build-{wid}")),
                        ttl_sec: Some(60),
                        wait_timeout_sec: Some(0),
                        queue_timeout_sec: Some(600),
                        request_id: None,
                        require_delivery_ack: false,
                    },
                )
                .await
                .expect("acquire");
            (wid, res)
        }));
    }

    let mut winners = Vec::new();
    let mut queued_positions = Vec::new();
    for h in handles {
        let (wid, res) = h.await.expect("join");
        match res {
            AcquireLockResponse::Acquired { lock } => winners.push((wid, lock)),
            AcquireLockResponse::Queued { position, .. } => queued_positions.push((wid, position)),
        }
    }

    assert_eq!(winners.len(), 1, "exactly one worker must acquire the lock");
    assert_eq!(queued_positions.len(), 7, "remaining 7 workers must queue");
    let (owner_id, owner_lock) = &winners[0];
    assert_eq!(owner_lock.lease_id, 1);

    let mut positions: Vec<usize> = queued_positions.iter().map(|(_, p)| *p).collect();
    positions.sort_unstable();
    assert_eq!(positions, vec![1, 2, 3, 4, 5, 6, 7]);

    // Owner duplicate `acquire` is idempotent: keeps same `lease_id` and extends TTL without enqueuing.
    clock.advance(Duration::seconds(15));
    let owner_actor = actors
        .iter()
        .find(|(w, _)| w == owner_id)
        .expect("owner actor")
        .1
        .clone();
    let reacquired = state
        .lock
        .acquire_lock(
            &owner_actor,
            "docker",
            AcquireLockRequest {
                reason: None,
                ttl_sec: Some(120),
                wait_timeout_sec: Some(0),
                queue_timeout_sec: None,
                request_id: None,
                require_delivery_ack: false,
            },
        )
        .await
        .expect("idempotent reacquire");
    match reacquired {
        AcquireLockResponse::Acquired { lock } => {
            assert_eq!(lock.lease_id, owner_lock.lease_id);
            assert_eq!(lock.reason, format!("build-{owner_id}"));
            assert_eq!(lock.expires_at, start + Duration::seconds(135));
        }
        AcquireLockResponse::Queued { .. } => panic!("owner must stay acquired"),
    }

    // Waiter duplicate `acquire` preserves its original FIFO position and creates zero duplicate rows.
    let (second_waiter_id, _) = queued_positions
        .iter()
        .find(|(_, p)| *p == 2)
        .expect("position 2 waiter");
    let second_actor = actors
        .iter()
        .find(|(w, _)| w == second_waiter_id)
        .expect("second actor")
        .1
        .clone();
    let re_queued = state
        .lock
        .acquire_lock(
            &second_actor,
            "docker",
            AcquireLockRequest {
                reason: Some("duplicate".to_owned()),
                ttl_sec: Some(90),
                wait_timeout_sec: Some(0),
                queue_timeout_sec: Some(600),
                request_id: None,
                require_delivery_ack: false,
            },
        )
        .await
        .expect("duplicate wait");
    match re_queued {
        AcquireLockResponse::Queued { position, .. } => assert_eq!(position, 2),
        AcquireLockResponse::Acquired { .. } => panic!("waiter must remain queued"),
    }

    let snapshot = state
        .lock
        .list_locks(&admin_actor())
        .await
        .expect("list locks");
    assert_eq!(snapshot.locks.len(), 1);
    assert_eq!(snapshot.waiters.len(), 7);
    let head_waiter_id = snapshot.waiters[0].worker_id.clone();

    // Release by owner atomically promotes head FIFO waiter with monotonic `lease_id = 2` and posts system event.
    let rel = state
        .lock
        .release_lock(
            &owner_actor,
            "docker",
            ReleaseLockRequest {
                lease_id: owner_lock.lease_id,
            },
        )
        .await
        .expect("release");
    assert!(rel.released);
    assert_eq!(
        rel.promoted_worker_id.as_deref(),
        Some(head_waiter_id.as_str())
    );
    assert_eq!(rel.promoted_lease_id, Some(2));

    let events = recorder.snapshot();
    assert!(events.iter().any(|ev| matches!(
        ev,
        DomainEvent::LockPromoted { worker_id, resource_name, lock, .. }
            if worker_id == &head_waiter_id && resource_name == "docker" && lock.lease_id == 2
    )));
    assert!(events.iter().any(|ev| matches!(
        ev,
        DomainEvent::MessagePosted(msg)
            if msg.room_id == "general" && msg.body_md.contains("promoted @")
    )));
}

#[tokio::test]
async fn fencing_token_rejects_stale_same_worker_reacquire_and_preserves_lazy_sweep_promotion() {
    let start = Utc.with_ymd_and_hms(2026, 12, 2, 11, 0, 0).unwrap();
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

    seed_workers(&store, &format_utc_ts(start), &["worker-a", "worker-b"]).await;
    let (actor_a, _) = connect_worker(&state, "worker-a", "inst-a", &worker_tok).await;
    let (actor_b, _) = connect_worker(&state, "worker-b", "inst-b", &worker_tok).await;

    // 1. Worker A acquires `robot-rig` (lease #1, 30s TTL).
    let lease_1 = match state
        .lock
        .acquire_lock(
            &actor_a,
            "robot-rig",
            AcquireLockRequest {
                reason: Some("calib-1".to_owned()),
                ttl_sec: Some(30),
                wait_timeout_sec: Some(0),
                queue_timeout_sec: None,
                request_id: None,
                require_delivery_ack: false,
            },
        )
        .await
        .expect("acquire lease 1")
    {
        AcquireLockResponse::Acquired { lock } => lock.lease_id,
        AcquireLockResponse::Queued { .. } => panic!("expected immediate acquire"),
    };
    assert_eq!(lease_1, 1);

    // Non-owner Worker B is rejected with `403 ERR_NOT_LOCK_OWNER` on both renew and release.
    let err_b_renew = state
        .lock
        .renew_lock(
            &actor_b,
            "robot-rig",
            RenewLockRequest {
                lease_id: lease_1,
                ttl_sec: Some(60),
            },
        )
        .await
        .expect_err("non-owner renew must fail");
    assert_eq!(err_b_renew.code, ErrorCode::ErrNotLockOwner);

    let err_b_release = state
        .lock
        .release_lock(
            &actor_b,
            "robot-rig",
            ReleaseLockRequest { lease_id: lease_1 },
        )
        .await
        .expect_err("non-owner release must fail");
    assert_eq!(err_b_release.code, ErrorCode::ErrNotLockOwner);

    // 2. Lease #1 expires; Worker A reacquires same resource (lease #2).
    clock.advance(Duration::seconds(31));
    let lease_2 = match state
        .lock
        .acquire_lock(
            &actor_a,
            "robot-rig",
            AcquireLockRequest {
                reason: Some("calib-2".to_owned()),
                ttl_sec: Some(60),
                wait_timeout_sec: Some(0),
                queue_timeout_sec: None,
                request_id: None,
                require_delivery_ack: false,
            },
        )
        .await
        .expect("reacquire lease 2")
    {
        AcquireLockResponse::Acquired { lock } => lock.lease_id,
        AcquireLockResponse::Queued { .. } => panic!("expected reacquire"),
    };
    assert_eq!(lease_2, 2);

    // 3. Delayed renew & release from Worker A carrying stale `lease_1` MUST return `409 ERR_STALE_LEASE`
    //    and MUST NOT touch active `lease_2` (`R3`).
    let stale_renew = state
        .lock
        .renew_lock(
            &actor_a,
            "robot-rig",
            RenewLockRequest {
                lease_id: lease_1,
                ttl_sec: Some(60),
            },
        )
        .await
        .expect_err("stale renew must fail");
    assert_eq!(stale_renew.code, ErrorCode::ErrStaleLease);

    let stale_release = state
        .lock
        .release_lock(
            &actor_a,
            "robot-rig",
            ReleaseLockRequest { lease_id: lease_1 },
        )
        .await
        .expect_err("stale release must fail");
    assert_eq!(stale_release.code, ErrorCode::ErrStaleLease);

    // Verify `lease_2` is still held by Worker A.
    let list_after_stale = state.lock.list_locks(&actor_a).await.expect("list");
    assert_eq!(list_after_stale.locks.len(), 1);
    assert_eq!(list_after_stale.locks[0].owner_worker_id, "worker-a");
    assert_eq!(list_after_stale.locks[0].lease_id, lease_2);

    // 4. Worker B queues behind Worker A. Then lease #2 expires, and Worker A sends a delayed `renew`
    //    BEFORE any background sweep runs: lazy sweep MUST commit B's promotion (lease #3) even while
    //    returning `409 ERR_STALE_LEASE` to Worker A!
    let queued_b = state
        .lock
        .acquire_lock(
            &actor_b,
            "robot-rig",
            AcquireLockRequest {
                reason: Some("b-run".to_owned()),
                ttl_sec: Some(120),
                wait_timeout_sec: Some(0),
                queue_timeout_sec: Some(600),
                request_id: None,
                require_delivery_ack: false,
            },
        )
        .await
        .expect("b queues");
    assert!(matches!(
        queued_b,
        AcquireLockResponse::Queued { position: 1, .. }
    ));

    clock.advance(Duration::seconds(61));
    let delayed_a_renew = state
        .lock
        .renew_lock(
            &actor_a,
            "robot-rig",
            RenewLockRequest {
                lease_id: lease_2,
                ttl_sec: Some(60),
            },
        )
        .await
        .expect_err("expired lease renew must fail with ERR_STALE_LEASE");
    assert_eq!(delayed_a_renew.code, ErrorCode::ErrStaleLease);

    // Promotion of Worker B MUST have been committed (NOT rolled back by Worker A's error).
    let list_promoted = state.lock.list_locks(&admin_actor()).await.expect("list");
    assert_eq!(list_promoted.locks.len(), 1);
    assert_eq!(list_promoted.locks[0].owner_worker_id, "worker-b");
    assert_eq!(list_promoted.locks[0].lease_id, 3);
    assert!(list_promoted.waiters.is_empty());

    // Even after sweep already completed, another delayed release from A with `lease_2` still returns
    // deterministic `409 ERR_STALE_LEASE` without disturbing Worker B's lease #3.
    let delayed_a_release = state
        .lock
        .release_lock(
            &actor_a,
            "robot-rig",
            ReleaseLockRequest { lease_id: lease_2 },
        )
        .await
        .expect_err("delayed release after promotion must return ERR_STALE_LEASE");
    assert_eq!(delayed_a_release.code, ErrorCode::ErrStaleLease);

    let still_b = state.lock.list_locks(&admin_actor()).await.expect("list");
    assert_eq!(still_b.locks[0].owner_worker_id, "worker-b");
    assert_eq!(still_b.locks[0].lease_id, 3);
}

#[tokio::test]
async fn no_queue_jumping_on_release_ttl_expiry_and_admin_force_release() {
    let start = Utc.with_ymd_and_hms(2026, 12, 2, 12, 0, 0).unwrap();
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

    seed_workers(
        &store,
        &format_utc_ts(start),
        &["worker-a", "worker-b", "worker-c"],
    )
    .await;
    let (actor_a, _) = connect_worker(&state, "worker-a", "inst-a", &worker_tok).await;
    let (actor_b, _) = connect_worker(&state, "worker-b", "inst-b", &worker_tok).await;
    let (actor_c, _) = connect_worker(&state, "worker-c", "inst-c", &worker_tok).await;

    // Case A: TTL expiry racing against newcomer C's `acquire_lock` (`US-003 AC-3`).
    let _ = state
        .lock
        .acquire_lock(
            &actor_a,
            "db-migrate",
            AcquireLockRequest {
                reason: Some("a".to_owned()),
                ttl_sec: Some(20),
                wait_timeout_sec: Some(0),
                queue_timeout_sec: None,
                request_id: None,
                require_delivery_ack: false,
            },
        )
        .await
        .expect("a acquires");
    let _ = state
        .lock
        .acquire_lock(
            &actor_b,
            "db-migrate",
            AcquireLockRequest {
                reason: Some("b".to_owned()),
                ttl_sec: Some(60),
                wait_timeout_sec: Some(0),
                queue_timeout_sec: Some(600),
                request_id: None,
                require_delivery_ack: false,
            },
        )
        .await
        .expect("b queues");

    // Advance past A's TTL (20s) while B's queue entry (600s) is still alive, then C calls acquire.
    clock.advance(Duration::seconds(25));
    let c_outcome = state
        .lock
        .acquire_lock(
            &actor_c,
            "db-migrate",
            AcquireLockRequest {
                reason: Some("c-jumper".to_owned()),
                ttl_sec: Some(60),
                wait_timeout_sec: Some(0),
                queue_timeout_sec: Some(600),
                request_id: None,
                require_delivery_ack: false,
            },
        )
        .await
        .expect("c attempts acquire");

    // B MUST have been promoted ahead of C, and C MUST be queued at position 1 behind B!
    match c_outcome {
        AcquireLockResponse::Queued {
            position, owner, ..
        } => {
            assert_eq!(position, 1);
            assert_eq!(owner.owner_worker_id, "worker-b");
            assert_eq!(owner.lease_id, 2);
        }
        AcquireLockResponse::Acquired { .. } => {
            panic!("newcomer C must NEVER jump ahead of active FIFO waiter B on TTL expiry")
        }
    }

    // Case B: Admin `force_release` racing concurrently with newcomer A trying to reacquire.
    // Currently B owns `db-migrate` (lease #2) and C is queued at position 1.
    let lock_for_admin = state.lock.clone();
    let lock_for_a = state.lock.clone();
    let actor_a_clone = actor_a.clone();
    let admin = admin_actor();
    let (force_res, a_res) = tokio::join!(
        lock_for_admin.force_release_lock(&admin, "db-migrate"),
        lock_for_a.acquire_lock(
            &actor_a_clone,
            "db-migrate",
            AcquireLockRequest {
                reason: Some("a-jumper".to_owned()),
                ttl_sec: Some(60),
                wait_timeout_sec: Some(0),
                queue_timeout_sec: Some(600),
                request_id: None,
                require_delivery_ack: false,
            },
        )
    );
    let force_out = force_res.expect("force release");
    assert!(force_out.released);
    assert_eq!(force_out.promoted_worker_id.as_deref(), Some("worker-c"));
    assert_eq!(force_out.promoted_lease_id, Some(3));
    assert!(
        matches!(
            a_res.expect("a acquires"),
            AcquireLockResponse::Queued { .. }
        ),
        "newcomer A must queue behind promoted waiter C"
    );

    // Case C: Owner C releases concurrently with newcomer B trying to jump ahead of queued A.
    let lock_for_c = state.lock.clone();
    let lock_for_b = state.lock.clone();
    let actor_c_clone = actor_c.clone();
    let actor_b_clone = actor_b.clone();
    let (rel_c, b_res) = tokio::join!(
        lock_for_c.release_lock(
            &actor_c_clone,
            "db-migrate",
            ReleaseLockRequest { lease_id: 3 }
        ),
        lock_for_b.acquire_lock(
            &actor_b_clone,
            "db-migrate",
            AcquireLockRequest {
                reason: Some("b-jumper".to_owned()),
                ttl_sec: Some(60),
                wait_timeout_sec: Some(0),
                queue_timeout_sec: Some(600),
                request_id: None,
                require_delivery_ack: false,
            },
        )
    );
    let rel_out = rel_c.expect("release c");
    assert_eq!(rel_out.promoted_worker_id.as_deref(), Some("worker-a"));
    assert_eq!(rel_out.promoted_lease_id, Some(4));
    assert!(matches!(
        b_res.expect("b acquires"),
        AcquireLockResponse::Queued { .. }
    ));
}

#[tokio::test]
async fn disconnect_purges_orphan_waiter_while_preserving_owner_lock_and_wakes_bounded_wait() {
    let base_tmp = make_temp_nexus_dir("dot-nexus-t6-disconnect");
    let data_dir = base_tmp.join("nexus");
    let store = HubStore::open_file(NexusDataDir::new(&data_dir).db_path()).expect("open db");
    let config = HubConfig {
        data_dir: data_dir.clone(),
        ..HubConfig::default()
    };
    let (state, _bus) = AppState::with_defaults(config, store);
    let state = Arc::new(state);
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_tok = boot.initial_worker_token.expect("worker token");

    let now_str = format_utc_ts(state.clock.now_utc());
    seed_workers(
        &state.store,
        &now_str,
        &["worker-a", "worker-b", "worker-c"],
    )
    .await;
    let (actor_a, grant_a) = connect_worker(&state, "worker-a", "inst-a", &worker_tok).await;
    let (actor_b, grant_b) = connect_worker(&state, "worker-b", "inst-b", &worker_tok).await;
    let (actor_c, grant_c) = connect_worker(&state, "worker-c", "inst-c", &worker_tok).await;

    // A acquires `gpu-0`, B queues at #1, C starts bounded wait (`wait_timeout_sec = 10`) at #2.
    let lease_a = match state
        .lock
        .acquire_lock(
            &actor_a,
            "gpu-0",
            AcquireLockRequest {
                reason: Some("train".to_owned()),
                ttl_sec: Some(120),
                wait_timeout_sec: Some(0),
                queue_timeout_sec: None,
                request_id: None,
                require_delivery_ack: false,
            },
        )
        .await
        .expect("a acquires")
    {
        AcquireLockResponse::Acquired { lock } => lock.lease_id,
        AcquireLockResponse::Queued { .. } => panic!("expected acquire"),
    };

    let b_q = state
        .lock
        .acquire_lock(
            &actor_b,
            "gpu-0",
            AcquireLockRequest {
                reason: Some("b-job".to_owned()),
                ttl_sec: Some(60),
                wait_timeout_sec: Some(0),
                queue_timeout_sec: Some(600),
                request_id: None,
                require_delivery_ack: false,
            },
        )
        .await
        .expect("b queues");
    assert!(matches!(
        b_q,
        AcquireLockResponse::Queued { position: 1, .. }
    ));

    let c_lock_svc = state.lock.clone();
    let c_actor_clone = actor_c.clone();
    let c_cancel = grant_c.cancel_token.clone();
    let c_wait_task = tokio::spawn(async move {
        c_lock_svc
            .acquire_lock_with_cancel(
                &c_actor_clone,
                "gpu-0",
                AcquireLockRequest {
                    reason: Some("c-job".to_owned()),
                    ttl_sec: Some(90),
                    wait_timeout_sec: Some(10),
                    queue_timeout_sec: Some(600),
                    request_id: None,
                    require_delivery_ack: false,
                },
                Some(c_cancel),
            )
            .await
    });

    // Wait briefly until C is visibly queued at position 2.
    let mut c_queued = false;
    for _ in 0..50 {
        let snap = state.lock.list_locks(&admin_actor()).await.expect("list");
        if snap.waiters.iter().any(|w| w.worker_id == "worker-c") {
            assert_eq!(snap.waiters.len(), 2);
            c_queued = true;
            break;
        }
        tokio::time::sleep(StdDuration::from_millis(10)).await;
    }
    assert!(c_queued, "worker-c should be queued");

    // B disconnects: orphan waiter B MUST be purged immediately (`US-003 AC-2`).
    state
        .auth
        .disconnect_worker_session(&grant_b.connection_id)
        .await
        .expect("disconnect b");
    let snap_after_b = state.lock.list_locks(&admin_actor()).await.expect("list");
    assert_eq!(snap_after_b.waiters.len(), 1);
    assert_eq!(snap_after_b.waiters[0].worker_id, "worker-c");

    // A releases -> C's bounded wait MUST wake immediately and return `Acquired` with lease #2!
    let rel_a = state
        .lock
        .release_lock(&actor_a, "gpu-0", ReleaseLockRequest { lease_id: lease_a })
        .await
        .expect("release a");
    assert_eq!(rel_a.promoted_worker_id.as_deref(), Some("worker-c"));
    assert_eq!(rel_a.promoted_lease_id, Some(2));

    let c_res = tokio::time::timeout(StdDuration::from_secs(2), c_wait_task)
        .await
        .expect("bounded wait must wake promptly")
        .expect("join c")
        .expect("c acquired");
    match c_res {
        AcquireLockResponse::Acquired { lock } => {
            assert_eq!(lock.owner_worker_id, "worker-c");
            assert_eq!(lock.lease_id, 2);
        }
        AcquireLockResponse::Queued { .. } => panic!("C must be promoted"),
    }

    // Owner C disconnects: active lock ownership MUST survive until TTL expiry or force-release
    // (`data_model.md` §1.12), while A waiting on `gpu-0` gets kicked and immediately returns
    // `409 ERR_STALE_CONNECTION`.
    state
        .auth
        .disconnect_worker_session(&grant_c.connection_id)
        .await
        .expect("disconnect c");
    let snap_after_c_dc = state.lock.list_locks(&admin_actor()).await.expect("list");
    assert_eq!(snap_after_c_dc.locks.len(), 1);
    assert_eq!(snap_after_c_dc.locks[0].owner_worker_id, "worker-c");

    let a_lock_svc = state.lock.clone();
    let a_actor_clone = actor_a.clone();
    let a_cancel = grant_a.cancel_token.clone();
    let a_wait_task = tokio::spawn(async move {
        a_lock_svc
            .acquire_lock_with_cancel(
                &a_actor_clone,
                "gpu-0",
                AcquireLockRequest {
                    reason: Some("a-wait".to_owned()),
                    ttl_sec: Some(60),
                    wait_timeout_sec: Some(15),
                    queue_timeout_sec: Some(600),
                    request_id: None,
                    require_delivery_ack: false,
                },
                Some(a_cancel),
            )
            .await
    });

    for _ in 0..50 {
        let snap = state.lock.list_locks(&admin_actor()).await.expect("list");
        if snap.waiters.iter().any(|w| w.worker_id == "worker-a") {
            break;
        }
        tokio::time::sleep(StdDuration::from_millis(10)).await;
    }

    state
        .auth
        .kick_worker(&admin_actor(), "worker-a")
        .await
        .expect("kick worker-a");

    let kicked_err = tokio::time::timeout(StdDuration::from_secs(2), a_wait_task)
        .await
        .expect("kicked bounded wait must abort immediately")
        .expect("join a")
        .expect_err("must fail with stale connection");
    assert_eq!(kicked_err.code, ErrorCode::ErrStaleConnection);

    let snap_final = state.lock.list_locks(&admin_actor()).await.expect("list");
    assert!(snap_final.waiters.is_empty());

    drop(state);
    let _ = std::fs::remove_dir_all(&base_tmp);
}

#[tokio::test]
async fn running_readonly_plan_blocks_lock_acquire_in_autonomous_mission() {
    let start = Utc.with_ymd_and_hms(2026, 12, 2, 13, 0, 0).unwrap();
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
    let now_str = format_utc_ts(start);
    seed_workers(&store, &now_str, &["worker-plan"]).await;
    let (actor_plan, _) = connect_worker(&state, "worker-plan", "inst-p", &worker_tok).await;

    let thread_id = new_uuid_v7();
    let run_id = new_uuid_v7();
    let tid_c = thread_id.clone();
    let rid_c = run_id.clone();
    let ts_c = now_str.clone();
    store
        .write(move |tx| {
            tx.execute(
                "INSERT INTO threads (
                    thread_id, room_id, root_message_id, kind, title, status,
                    moderator_type, moderator_id, max_turns, used_turns,
                    require_plan_approval, plan_version, created_by, created_at, updated_at
                 ) VALUES (
                    ?1, 'general', NULL, 'mission', 'Plan Gate Test', 'planning',
                    'worker', 'worker-plan', 10, 0, 0, 0, 'admin', ?2, ?2
                 )",
                rusqlite::params![tid_c, ts_c],
            )
            .expect("insert thread");
            tx.execute(
                "INSERT INTO worker_runs (
                    run_id, worker_id, generation, connection_id, adapter_kind, model_id,
                    room_id, thread_id, trigger_kind, mission_phase,
                    origin_actor_type, status, created_at
                 ) VALUES (
                    ?1, 'worker-plan', 1, NULL, 'claude_code', 'claude',
                    'general', ?2, 'mission', 'planning',
                    'orchestrator', 'running', ?3
                 )",
                rusqlite::params![rid_c, tid_c, ts_c],
            )
            .expect("insert planning run");
            Ok(())
        })
        .await
        .expect("seed planning mission");

    // Blocked while in `planning` (`R5`, `interface_contract.md` §2.4).
    let plan_err = state
        .lock
        .acquire_lock(
            &actor_plan,
            "build-slot",
            AcquireLockRequest {
                reason: Some("should fail".to_owned()),
                ttl_sec: Some(60),
                wait_timeout_sec: Some(0),
                queue_timeout_sec: None,
                request_id: None,
                require_delivery_ack: false,
            },
        )
        .await
        .expect_err("planning mission must block lock acquisition");
    assert_eq!(plan_err.code, ErrorCode::ErrPlanLocked);

    // Transition to `executing` -> lock acquisition succeeds!
    let tid_u = thread_id.clone();
    let rid_u = run_id.clone();
    store
        .write(move |tx| {
            tx.execute(
                "UPDATE threads SET status = 'executing' WHERE thread_id = ?1",
                rusqlite::params![tid_u],
            )
            .expect("update thread");
            tx.execute(
                "UPDATE worker_runs SET mission_phase = 'executing' WHERE run_id = ?1",
                rusqlite::params![rid_u],
            )
            .expect("update run");
            Ok(())
        })
        .await
        .expect("transition to executing");

    let ok_res = state
        .lock
        .acquire_lock(
            &actor_plan,
            "build-slot",
            AcquireLockRequest {
                reason: Some("now executing".to_owned()),
                ttl_sec: Some(60),
                wait_timeout_sec: Some(0),
                queue_timeout_sec: None,
                request_id: None,
                require_delivery_ack: false,
            },
        )
        .await
        .expect("executing mission may acquire lock");
    assert!(matches!(ok_res, AcquireLockResponse::Acquired { .. }));
}

#[tokio::test]
async fn gated_mission_locks_participants_until_approval_after_the_planning_run_completes() {
    let start = Utc.with_ymd_and_hms(2026, 12, 19, 9, 0, 0).unwrap();
    let now = format_utc_ts(start);
    let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
    let state = AppState::new(
        HubConfig::default(),
        store.clone(),
        Arc::new(FixedClock::new(start)),
        Arc::new(RecordingEventPublisher::new()),
    );
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_tok = boot.initial_worker_token.expect("worker token");
    seed_workers(&store, &now, &["planner", "peer", "outsider"]).await;
    let (planner, _) = connect_worker(&state, "planner", "planner-inst", &worker_tok).await;
    let (peer, _) = connect_worker(&state, "peer", "peer-inst", &worker_tok).await;
    let (outsider, _) = connect_worker(&state, "outsider", "outside-inst", &worker_tok).await;

    let mission = state
        .orchestrator
        .create_thread(
            &admin_actor(),
            "general",
            serde_json::from_value(serde_json::json!({
                "kind": "mission",
                "prompt_md": "Plan the shared build",
                "moderator_id": "planner",
                "participant_worker_ids": ["planner", "peer"],
            }))
            .expect("valid mission request"),
        )
        .await
        .expect("create gated mission");
    let thread_id = mission.thread.summary.thread_id;
    let request = || AcquireLockRequest {
        wait_timeout_sec: Some(0),
        ..AcquireLockRequest::default()
    };

    for actor in [&planner, &peer] {
        let err = state
            .lock
            .acquire_lock(actor, "planning-slot", request())
            .await
            .expect_err("a participant is blocked while planning");
        assert_eq!(err.code, ErrorCode::ErrPlanLocked);
    }
    let id = thread_id.clone();
    store
        .write(move |tx| {
            tx.execute(
                "UPDATE worker_runs SET status = 'succeeded' WHERE thread_id = ?1",
                [&id],
            )
            .expect("finish planning run");
            tx.execute(
                "UPDATE threads SET status = 'awaiting_approval', plan_version = 1 WHERE thread_id = ?1",
                [&id],
            )
            .expect("freeze plan for approval");
            Ok(())
        })
        .await
        .expect("complete planning");

    for actor in [&planner, &peer] {
        let err = state
            .lock
            .acquire_lock(actor, "planning-slot", request())
            .await
            .expect_err("a participant is blocked after planning and before approval");
        assert_eq!(err.code, ErrorCode::ErrPlanLocked);
    }
    assert!(matches!(
        state
            .lock
            .acquire_lock(&outsider, "unrelated-slot", request())
            .await
            .unwrap(),
        AcquireLockResponse::Acquired { .. }
    ));

    store
        .write(move |tx| {
            tx.execute(
                "UPDATE threads SET status = 'executing', approved_plan_version = plan_version,
                    approved_by_human_id = 'admin', approved_at = ?2 WHERE thread_id = ?1",
                rusqlite::params![thread_id, now],
            )
            .expect("approve plan");
            Ok(())
        })
        .await
        .expect("commit approval");
    assert!(matches!(
        state
            .lock
            .acquire_lock(&peer, "planning-slot", request())
            .await
            .unwrap(),
        AcquireLockResponse::Acquired { .. }
    ));
}

#[tokio::test]
async fn http_rest_rbac_no_auth_isolation_and_ws_lock_updated_end_to_end() {
    let base_tmp = make_temp_nexus_dir("dot-nexus-t6-http");
    let data_dir = base_tmp.join("nexus");
    let store = HubStore::open_file(NexusDataDir::new(&data_dir).db_path()).expect("open db");
    let config = HubConfig {
        data_dir: data_dir.clone(),
        auth_enabled: true,
        ..HubConfig::default()
    };
    let (state, _bus) = AppState::with_defaults(config, store);
    let state = Arc::new(state);
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let admin_tok = boot.initial_admin_token.expect("admin token");
    let worker_tok = boot.initial_worker_token.expect("worker token");

    let now_str = format_utc_ts(state.clock.now_utc());
    seed_workers(&state.store, &now_str, &["worker-a", "worker-b"]).await;
    let (_, grant_a) = connect_worker(&state, "worker-a", "inst-a", &worker_tok).await;
    let (_, grant_b) = connect_worker(&state, "worker-b", "inst-b", &worker_tok).await;

    let server = BoundHubServer::bind("127.0.0.1", 0, build_router(Arc::clone(&state)), None)
        .await
        .expect("bind");
    let addr = server.local_addr();
    let base_url = format!("http://{addr}");
    let shutdown = CancellationToken::new();
    let shutdown_srv = shutdown.clone();
    let srv_handle = tokio::spawn(async move {
        let _ = server.serve_until(shutdown_srv).await;
    });

    let client = reqwest::Client::builder()
        .use_rustls_tls()
        .build()
        .expect("client");

    // Create Member `alice`.
    let alice: HumanWithTokenResponse = client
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
        .expect("decode alice");

    // Connect Admin `WS /ws/ui` to verify live `lock.updated` frames (`interface_contract.md` §3.1).
    let mut ws_req = format!("ws://{addr}/ws/ui")
        .into_client_request()
        .expect("ws req");
    ws_req.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", admin_tok.expose())
            .parse()
            .expect("auth header"),
    );
    let (mut ws_stream, _) = tokio_tungstenite::connect_async(ws_req)
        .await
        .expect("ws connect");
    let first_msg = ws_stream.next().await.expect("init").expect("ok");
    let WsMessage::Text(init_text) = first_msg else {
        panic!("expected text frame");
    };
    let init_frame: UiServerFrame = serde_json::from_str(&init_text).expect("decode snapshot");
    assert!(matches!(init_frame, UiServerFrame::SnapshotInit(_)));

    // Worker A acquires `docker` via HTTP REST.
    let acq_a: AcquireLockResponse = client
        .post(format!("{base_url}/api/v1/locks/docker/acquire"))
        .bearer_auth(grant_a.conn_token.expose())
        .json(&AcquireLockRequest {
            reason: Some("compose up".to_owned()),
            ttl_sec: Some(120),
            wait_timeout_sec: Some(0),
            queue_timeout_sec: Some(600),
            request_id: None,
            require_delivery_ack: false,
        })
        .send()
        .await
        .expect("acquire a")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("decode acq a");
    let lease_a = match acq_a {
        AcquireLockResponse::Acquired { lock } => lock.lease_id,
        AcquireLockResponse::Queued { .. } => panic!("expected acquired"),
    };

    // WS /ws/ui MUST receive `lock.updated` containing `docker` owned by `worker-a` with monotonic `revision` (`REQ-045 R2`).
    let lock_event = tokio::time::timeout(StdDuration::from_secs(2), async {
        while let Some(Ok(WsMessage::Text(txt))) = ws_stream.next().await {
            if let Ok(UiServerFrame::LockUpdated {
                locks,
                waiters,
                revision,
            }) = serde_json::from_str(&txt)
            {
                return (locks, waiters, revision);
            }
        }
        panic!("ws closed without lock.updated");
    })
    .await
    .expect("receive lock.updated");
    assert_eq!(lock_event.0.len(), 1);
    assert_eq!(lock_event.0[0].owner_worker_id, "worker-a");
    let rev_after_acquire = lock_event.2;
    assert!(
        rev_after_acquire >= 1,
        "initial lock acquire must bump lock_revision"
    );

    // Worker A renews `docker`.
    let renewed: ResourceLockDto = client
        .post(format!("{base_url}/api/v1/locks/docker/renew"))
        .bearer_auth(grant_a.conn_token.expose())
        .json(&RenewLockRequest {
            lease_id: lease_a,
            ttl_sec: Some(240),
        })
        .send()
        .await
        .expect("renew a")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("decode renew");
    assert_eq!(renewed.lease_id, lease_a);

    // Worker B queues for `docker`.
    let acq_b: AcquireLockResponse = client
        .post(format!("{base_url}/api/v1/locks/docker/acquire"))
        .bearer_auth(grant_b.conn_token.expose())
        .json(&AcquireLockRequest {
            reason: Some("integration".to_owned()),
            ttl_sec: Some(60),
            wait_timeout_sec: Some(0),
            queue_timeout_sec: Some(600),
            request_id: None,
            require_delivery_ack: false,
        })
        .send()
        .await
        .expect("acquire b")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("decode acq b");
    assert!(matches!(
        acq_b,
        AcquireLockResponse::Queued { position: 1, .. }
    ));

    // Worker channel calling Admin force-release MUST be rejected with `403 ERR_HUMAN_PRIVILEGE_REQUIRED`.
    let worker_force = client
        .post(format!(
            "{base_url}/api/v1/admin/locks/docker/force-release"
        ))
        .bearer_auth(grant_b.conn_token.expose())
        .send()
        .await
        .expect("worker force");
    assert_eq!(worker_force.status(), reqwest::StatusCode::FORBIDDEN);
    let wf_env: ErrorEnvelope = worker_force.json().await.expect("env");
    assert_eq!(wf_env.error.code, ErrorCode::ErrHumanPrivilegeRequired);

    // Member calling Admin force-release MUST be rejected with `403 ERR_ADMIN_PRIVILEGE_REQUIRED`.
    let member_force = client
        .post(format!(
            "{base_url}/api/v1/admin/locks/docker/force-release"
        ))
        .bearer_auth(alice.token.expose())
        .send()
        .await
        .expect("member force");
    assert_eq!(member_force.status(), reqwest::StatusCode::FORBIDDEN);
    let mf_env: ErrorEnvelope = member_force.json().await.expect("env");
    assert_eq!(mf_env.error.code, ErrorCode::ErrAdminPrivilegeRequired);

    // Human calling Worker-only `acquire` directly returns `400 ERR_VALIDATION`.
    let human_acq = client
        .post(format!("{base_url}/api/v1/locks/docker/acquire"))
        .bearer_auth(admin_tok.expose())
        .json(&AcquireLockRequest::default())
        .send()
        .await
        .expect("human acq");
    assert_eq!(human_acq.status(), reqwest::StatusCode::BAD_REQUEST);

    // Invalid TTL returns `400 ERR_VALIDATION`.
    let bad_ttl = client
        .post(format!("{base_url}/api/v1/locks/docker/acquire"))
        .bearer_auth(grant_a.conn_token.expose())
        .json(&AcquireLockRequest {
            ttl_sec: Some(5),
            ..AcquireLockRequest::default()
        })
        .send()
        .await
        .expect("bad ttl");
    assert_eq!(bad_ttl.status(), reqwest::StatusCode::BAD_REQUEST);
    let bad_ttl_env: ErrorEnvelope = bad_ttl.json().await.expect("env");
    assert_eq!(bad_ttl_env.error.code, ErrorCode::ErrValidation);

    // Admin removes waiter B via `DELETE /api/v1/admin/locks/docker/waiters/worker-b`.
    let rm_waiter: CancelLockWaitResponse = client
        .delete(format!(
            "{base_url}/api/v1/admin/locks/docker/waiters/worker-b"
        ))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("admin remove waiter")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("decode cancel");
    assert!(rm_waiter.cancelled);

    // Worker B re-queues and then self-cancels via `DELETE /api/v1/locks/docker/wait`.
    let _ = client
        .post(format!("{base_url}/api/v1/locks/docker/acquire"))
        .bearer_auth(grant_b.conn_token.expose())
        .json(&AcquireLockRequest {
            wait_timeout_sec: Some(0),
            ..AcquireLockRequest::default()
        })
        .send()
        .await
        .expect("requeue b")
        .error_for_status()
        .expect("200");
    let self_cancel: CancelLockWaitResponse = client
        .delete(format!("{base_url}/api/v1/locks/docker/wait"))
        .bearer_auth(grant_b.conn_token.expose())
        .send()
        .await
        .expect("self cancel")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("decode self cancel");
    assert!(self_cancel.cancelled);

    // Worker B queues again; Admin force-releases `docker` -> B is atomically promoted.
    let _ = client
        .post(format!("{base_url}/api/v1/locks/docker/acquire"))
        .bearer_auth(grant_b.conn_token.expose())
        .json(&AcquireLockRequest {
            wait_timeout_sec: Some(0),
            ..AcquireLockRequest::default()
        })
        .send()
        .await
        .expect("queue b 3")
        .error_for_status()
        .expect("200");
    let forced: ReleaseLockResponse = client
        .post(format!(
            "{base_url}/api/v1/admin/locks/docker/force-release"
        ))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("admin force release")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("decode force");
    assert!(forced.released);
    assert_eq!(forced.promoted_worker_id.as_deref(), Some("worker-b"));
    assert_eq!(forced.promoted_lease_id, Some(2));

    let locks_resp: LockListResponse = client
        .get(format!("{base_url}/api/v1/locks"))
        .bearer_auth(alice.token.expose())
        .send()
        .await
        .expect("list locks")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("decode list");
    assert_eq!(locks_resp.locks.len(), 1);
    assert_eq!(locks_resp.locks[0].owner_worker_id, "worker-b");
    assert!(locks_resp.waiters.is_empty());
    assert!(
        locks_resp.revision > rev_after_acquire,
        "force-release + promotion must advance lock_revision beyond acquire revision ({} > {})",
        locks_resp.revision,
        rev_after_acquire
    );

    drop(ws_stream);
    shutdown.cancel();
    let _ = srv_handle.await;

    // Also verify `--no-auth` mode STILL blocks Worker channel from Admin `force-release` (`US-003 AC-4`).
    let no_auth_tmp = make_temp_nexus_dir("dot-nexus-t6-noauth");
    let no_auth_dir = no_auth_tmp.join("nexus");
    let no_auth_store =
        HubStore::open_file(NexusDataDir::new(&no_auth_dir).db_path()).expect("open no-auth db");
    let no_auth_cfg = HubConfig {
        data_dir: no_auth_dir.clone(),
        auth_enabled: false,
        ..HubConfig::default()
    };
    let (na_state, _na_bus) = AppState::with_defaults(no_auth_cfg, no_auth_store);
    let na_state = Arc::new(na_state);
    na_state.auth.bootstrap().await.expect("no-auth boot");
    seed_workers(
        &na_state.store,
        &format_utc_ts(na_state.clock.now_utc()),
        &["worker-na"],
    )
    .await;
    let na_grant = na_state
        .auth
        .establish_worker_session("worker-na", "inst-na", None, None)
        .await
        .expect("no-auth worker");
    let na_srv = BoundHubServer::bind("127.0.0.1", 0, build_router(Arc::clone(&na_state)), None)
        .await
        .expect("bind no-auth");
    let na_url = format!("http://{}", na_srv.local_addr());
    let na_shutdown = CancellationToken::new();
    let na_sd = na_shutdown.clone();
    let na_handle = tokio::spawn(async move {
        let _ = na_srv.serve_until(na_sd).await;
    });

    let na_worker_force = client
        .post(format!("{na_url}/api/v1/admin/locks/docker/force-release"))
        .bearer_auth(na_grant.conn_token.expose())
        .send()
        .await
        .expect("no-auth worker force");
    assert_eq!(na_worker_force.status(), reqwest::StatusCode::FORBIDDEN);
    let na_env: ErrorEnvelope = na_worker_force.json().await.expect("na env");
    assert_eq!(na_env.error.code, ErrorCode::ErrHumanPrivilegeRequired);

    na_shutdown.cancel();
    let _ = na_handle.await;
    drop(na_state);
    drop(state);
    let _ = std::fs::remove_dir_all(&base_tmp);
    let _ = std::fs::remove_dir_all(&no_auth_tmp);
}

#[tokio::test]
async fn restart_boot_recovery_sweeps_expired_locks_and_orphan_waiters_preserving_live_leases() {
    let base_tmp = make_temp_nexus_dir("dot-nexus-t6-restart");
    let data_dir = base_tmp.join("nexus");
    let db_path = NexusDataDir::new(&data_dir).db_path();
    let start = Utc.with_ymd_and_hms(2026, 12, 2, 14, 0, 0).unwrap();

    // Boot 1: acquire short-lived `short-res` (20s) + long-lived `long-res` (300s) and enqueue waiters.
    let worker_tok = {
        let clock = Arc::new(FixedClock::new(start));
        let store = Arc::new(HubStore::open_file(&db_path).expect("open boot 1"));
        let state = AppState::new(
            HubConfig {
                data_dir: data_dir.clone(),
                is_up_mode: false,
                ..HubConfig::default()
            },
            Arc::clone(&store),
            clock.clone(),
            Arc::new(RecordingEventPublisher::new()),
        );
        let boot = state.auth.bootstrap().await.expect("boot 1");
        let wtok = boot.initial_worker_token.expect("worker token");
        seed_workers(
            &store,
            &format_utc_ts(start),
            &["w-owner", "w-wait-1", "w-wait-2"],
        )
        .await;

        let (owner_actor, _) = connect_worker(&state, "w-owner", "inst-o", &wtok).await;
        let (wait1_actor, _) = connect_worker(&state, "w-wait-1", "inst-1", &wtok).await;
        let (wait2_actor, _) = connect_worker(&state, "w-wait-2", "inst-2", &wtok).await;

        let short_acq = state
            .lock
            .acquire_lock(
                &owner_actor,
                "short-res",
                AcquireLockRequest {
                    reason: Some("short".to_owned()),
                    ttl_sec: Some(20),
                    wait_timeout_sec: Some(0),
                    queue_timeout_sec: None,
                    request_id: None,
                    require_delivery_ack: false,
                },
            )
            .await
            .expect("short acquire");
        assert!(matches!(short_acq, AcquireLockResponse::Acquired { lock } if lock.lease_id == 1));

        let long_acq = state
            .lock
            .acquire_lock(
                &owner_actor,
                "long-res",
                AcquireLockRequest {
                    reason: Some("long".to_owned()),
                    ttl_sec: Some(300),
                    wait_timeout_sec: Some(0),
                    queue_timeout_sec: None,
                    request_id: None,
                    require_delivery_ack: false,
                },
            )
            .await
            .expect("long acquire");
        assert!(matches!(long_acq, AcquireLockResponse::Acquired { lock } if lock.lease_id == 2));

        let _ = state
            .lock
            .acquire_lock(
                &wait1_actor,
                "short-res",
                AcquireLockRequest {
                    wait_timeout_sec: Some(0),
                    ..AcquireLockRequest::default()
                },
            )
            .await
            .expect("wait1 queues");
        let _ = state
            .lock
            .acquire_lock(
                &wait2_actor,
                "long-res",
                AcquireLockRequest {
                    wait_timeout_sec: Some(0),
                    ..AcquireLockRequest::default()
                },
            )
            .await
            .expect("wait2 queues");
        wtok
    };

    // Boot 2 (+60s later): simulate abrupt hub restart (`NFR-006`, `US-003 AC-4`).
    let restart_time = start + Duration::seconds(60);
    let clock2 = Arc::new(FixedClock::new(restart_time));
    let store2 = Arc::new(HubStore::open_file(&db_path).expect("open boot 2"));
    let recovery = store2
        .recover_on_boot(restart_time)
        .await
        .expect("boot recovery");
    assert_eq!(
        recovery.cleared_waiters, 2,
        "all orphaned waiters must be cleared"
    );
    assert_eq!(
        recovery.expired_locks, 1,
        "expired `short-res` must be removed"
    );

    let state2 = AppState::new(
        HubConfig {
            data_dir: data_dir.clone(),
            is_up_mode: false,
            ..HubConfig::default()
        },
        Arc::clone(&store2),
        clock2.clone(),
        Arc::new(RecordingEventPublisher::new()),
    );
    state2.auth.bootstrap().await.expect("boot 2 auth");

    let list_after_restart = state2
        .lock
        .list_locks(&admin_actor())
        .await
        .expect("list after restart");
    assert!(list_after_restart.waiters.is_empty());
    assert_eq!(list_after_restart.locks.len(), 1);
    assert_eq!(list_after_restart.locks[0].resource_name, "long-res");
    assert_eq!(list_after_restart.locks[0].owner_worker_id, "w-owner");
    assert_eq!(list_after_restart.locks[0].lease_id, 2);

    // Verify `owner_connection_id` was cleared to NULL on boot.
    let saved_conn: Option<String> = store2
        .read(|conn| {
            conn.query_row(
                "SELECT owner_connection_id FROM locks WHERE resource_name = 'long-res'",
                [],
                |r| r.get(0),
            )
            .map_err(|err| {
                nexus_protocol::DomainError::new(ErrorCode::ErrInternal, err.to_string())
            })
        })
        .await
        .expect("query owner_connection_id");
    assert!(saved_conn.is_none());

    // Owner reconnects after restart and continues renewing/releasing `long-res` with preserved lease #2,
    // while acquiring `short-res` issues monotonic lease #3 (never resets to 1).
    let (owner_reconnected, _) = connect_worker(&state2, "w-owner", "inst-o2", &worker_tok).await;
    let renewed = state2
        .lock
        .renew_lock(
            &owner_reconnected,
            "long-res",
            RenewLockRequest {
                lease_id: 2,
                ttl_sec: Some(120),
            },
        )
        .await
        .expect("renew surviving lease after restart");
    assert_eq!(renewed.lease_id, 2);

    let reacquired_short = state2
        .lock
        .acquire_lock(
            &owner_reconnected,
            "short-res",
            AcquireLockRequest {
                wait_timeout_sec: Some(0),
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("acquire short-res after restart");
    match reacquired_short {
        AcquireLockResponse::Acquired { lock } => assert_eq!(lock.lease_id, 3),
        AcquireLockResponse::Queued { .. } => panic!("expected immediate acquire"),
    }

    // Also verify Member is denied Admin remove-waiter with `403 ERR_ADMIN_PRIVILEGE_REQUIRED`.
    let member_rm_err = state2
        .lock
        .admin_remove_waiter(&member_actor(), "long-res", "w-wait-2")
        .await
        .expect_err("member denied");
    assert_eq!(member_rm_err.code, ErrorCode::ErrAdminPrivilegeRequired);

    drop(state2);
    drop(store2);
    let _ = std::fs::remove_dir_all(&base_tmp);
}

#[tokio::test]
async fn bounded_wait_timeout_preserves_queue_position_and_background_sweeper_promotes_expired_lock()
 {
    let start = Utc.with_ymd_and_hms(2026, 12, 2, 15, 0, 0).unwrap();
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
    seed_workers(&store, &format_utc_ts(start), &["w-a", "w-b"]).await;
    let (actor_a, _) = connect_worker(&state, "w-a", "inst-a", &worker_tok).await;
    let (actor_b, _) = connect_worker(&state, "w-b", "inst-b", &worker_tok).await;

    let _ = state
        .lock
        .acquire_lock(
            &actor_a,
            "build-cache",
            AcquireLockRequest {
                reason: Some("compile".to_owned()),
                ttl_sec: Some(20),
                wait_timeout_sec: Some(0),
                queue_timeout_sec: None,
                request_id: None,
                require_delivery_ack: false,
            },
        )
        .await
        .expect("a acquires");

    // 1. Bounded wait (`wait_timeout_sec = 1`) times out cleanly while preserving FIFO queue position.
    let timed_out = state
        .lock
        .acquire_lock(
            &actor_b,
            "build-cache",
            AcquireLockRequest {
                reason: Some("test".to_owned()),
                ttl_sec: Some(60),
                wait_timeout_sec: Some(1),
                queue_timeout_sec: Some(600),
                request_id: None,
                require_delivery_ack: false,
            },
        )
        .await
        .expect("bounded wait returns queued on timeout");
    match timed_out {
        AcquireLockResponse::Queued {
            position, owner, ..
        } => {
            assert_eq!(position, 1);
            assert_eq!(owner.owner_worker_id, "w-a");
        }
        AcquireLockResponse::Acquired { .. } => panic!("lock should still be held by w-a"),
    }
    // `REQ-036 R3`: Bounded wait timeout MUST immediately reclaim the per-resource notifier entry
    // while keeping B's FIFO queue position intact.
    assert_eq!(
        state.lock.active_wait_notifier_count(),
        0,
        "bounded wait timeout must reclaim the notifier entry immediately"
    );
    let snap_after_timeout = state.lock.list_locks(&admin_actor()).await.expect("list");
    assert_eq!(snap_after_timeout.waiters.len(), 1);
    assert_eq!(snap_after_timeout.waiters[0].resource_name, "build-cache");
    assert_eq!(snap_after_timeout.waiters[0].worker_id, "w-b");

    // 2. Spawn the 1-second background sweeper, advance FixedClock past A's TTL, and verify
    //    the sweeper automatically expires A and promotes B without any API call (`ADR-004`).
    let shutdown = CancellationToken::new();
    let sweeper = state.lock.spawn_expiry_sweeper(shutdown.clone());
    clock.advance(Duration::seconds(25));

    let mut promoted_seen = false;
    for _ in 0..30 {
        let events = recorder.snapshot();
        if events.iter().any(|ev| {
            matches!(
                ev,
                DomainEvent::LockPromoted {
                    worker_id,
                    resource_name,
                    lock,
                    ..
                } if worker_id == "w-b" && resource_name == "build-cache" && lock.lease_id == 2
            )
        }) {
            promoted_seen = true;
            break;
        }
        tokio::time::sleep(StdDuration::from_millis(100)).await;
    }
    shutdown.cancel();
    let _ = sweeper.await;
    assert!(
        promoted_seen,
        "1-second background expiry sweeper must promote queued waiter w-b automatically"
    );
}

/// Regression test for `REQ-034 R1`:
/// Verifies `LockService` reads `Clock::now_utc()` INSIDE the serialized `BEGIN IMMEDIATE`
/// writer transaction rather than before enqueueing onto the SQLite writer queue.
#[tokio::test]
async fn writer_queue_delay_past_ttl_expires_lock_and_waiter_inside_tx() {
    let start = Utc.with_ymd_and_hms(2026, 12, 2, 16, 0, 0).unwrap();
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
    seed_workers(&store, &format_utc_ts(start), &["w-a", "w-b", "w-c"]).await;
    let (actor_a, _) = connect_worker(&state, "w-a", "inst-a", &worker_tok).await;
    let (actor_b, _) = connect_worker(&state, "w-b", "inst-b", &worker_tok).await;
    let (actor_c, _) = connect_worker(&state, "w-c", "inst-c", &worker_tok).await;

    // 1. Worker A acquires `gpu-1` (TTL = 20s).
    let lease_a = match state
        .lock
        .acquire_lock(
            &actor_a,
            "gpu-1",
            AcquireLockRequest {
                reason: Some("job".to_owned()),
                ttl_sec: Some(20),
                wait_timeout_sec: Some(0),
                queue_timeout_sec: None,
                request_id: None,
                require_delivery_ack: false,
            },
        )
        .await
        .expect("a acquires")
    {
        AcquireLockResponse::Acquired { lock } => lock.lease_id,
        AcquireLockResponse::Queued { .. } => panic!("expected acquire"),
    };

    // Pause the single SQLite writer thread deterministically right before submitting `renew_lock`.
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let store_blocker = Arc::clone(&store);
    let blocker = tokio::spawn(async move {
        store_blocker
            .write(move |_tx| {
                let _ = entered_tx.send(());
                let _ = release_rx.recv();
                Ok(())
            })
            .await
            .expect("blocker write");
    });
    entered_rx.await.expect("writer thread blocked");

    // Enqueue `renew_lock` while clock is still BEFORE expiry (t=0 < 20s).
    let lock_svc = state.lock.clone();
    let actor_a_clone = actor_a.clone();
    let queued_renew = tokio::spawn(async move {
        lock_svc
            .renew_lock(
                &actor_a_clone,
                "gpu-1",
                RenewLockRequest {
                    lease_id: lease_a,
                    ttl_sec: Some(120),
                },
            )
            .await
    });

    // Yield so `queued_renew` enters the writer channel queue before we advance the clock.
    tokio::time::sleep(StdDuration::from_millis(25)).await;
    clock.advance(Duration::seconds(25));
    release_tx.send(()).expect("unblock writer");
    blocker.await.expect("join blocker");

    // Because clock moved past TTL while queued, `renew_lock` MUST expire lease #1 and return `409 ERR_STALE_LEASE`.
    let renew_err = queued_renew
        .await
        .expect("join renew")
        .expect_err("delayed renew past TTL must NOT revive expired lease");
    assert_eq!(renew_err.code, ErrorCode::ErrStaleLease);
    assert!(
        state
            .lock
            .list_locks(&admin_actor())
            .await
            .expect("list")
            .locks
            .is_empty(),
        "expired lock must have been deleted inside tx"
    );

    // 2. Same check for waiter queue expiration racing with owner release:
    //    A holds `gpu-2` (120s), B waits with `queue_timeout_sec = 10`, C waits with `queue_timeout_sec = 600`.
    let lease_a2 = match state
        .lock
        .acquire_lock(
            &actor_a,
            "gpu-2",
            AcquireLockRequest {
                ttl_sec: Some(120),
                wait_timeout_sec: Some(0),
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("a acquires gpu-2")
    {
        AcquireLockResponse::Acquired { lock } => lock.lease_id,
        AcquireLockResponse::Queued { .. } => panic!("expected acquire"),
    };
    let _ = state
        .lock
        .acquire_lock(
            &actor_b,
            "gpu-2",
            AcquireLockRequest {
                ttl_sec: Some(60),
                wait_timeout_sec: Some(0),
                queue_timeout_sec: Some(10),
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("b queues");
    let _ = state
        .lock
        .acquire_lock(
            &actor_c,
            "gpu-2",
            AcquireLockRequest {
                ttl_sec: Some(60),
                wait_timeout_sec: Some(0),
                queue_timeout_sec: Some(600),
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("c queues");

    let (entered_tx2, entered_rx2) = tokio::sync::oneshot::channel::<()>();
    let (release_tx2, release_rx2) = std::sync::mpsc::channel::<()>();
    let store_blocker2 = Arc::clone(&store);
    let blocker2 = tokio::spawn(async move {
        store_blocker2
            .write(move |_tx| {
                let _ = entered_tx2.send(());
                let _ = release_rx2.recv();
                Ok(())
            })
            .await
            .expect("blocker2 write");
    });
    entered_rx2.await.expect("writer thread blocked 2");

    // Enqueue A's release BEFORE B's 10s queue timeout expires, then advance clock +15s while queued.
    let lock_svc2 = state.lock.clone();
    let actor_a_clone2 = actor_a.clone();
    let queued_release = tokio::spawn(async move {
        lock_svc2
            .release_lock(
                &actor_a_clone2,
                "gpu-2",
                ReleaseLockRequest { lease_id: lease_a2 },
            )
            .await
    });
    tokio::time::sleep(StdDuration::from_millis(25)).await;
    clock.advance(Duration::seconds(15));
    release_tx2.send(()).expect("unblock writer 2");
    blocker2.await.expect("join blocker 2");

    let rel_out = queued_release
        .await
        .expect("join release")
        .expect("release succeeds");
    assert_eq!(
        rel_out.promoted_worker_id.as_deref(),
        Some("w-c"),
        "expired waiter w-b must be swept inside tx and w-c promoted instead"
    );
}

/// Regression test for `REQ-034 R2`:
/// Verifies persistent `lock_leases` history keeps `409 ERR_STALE_LEASE` vs `403 ERR_NOT_LOCK_OWNER`
/// vs `404 ERR_NOT_FOUND` deterministic across both >512 ended leases and full hub restarts.
#[tokio::test]
async fn persisted_lease_history_survives_restart_and_exceeding_512_ended_leases() {
    let base_tmp = make_temp_nexus_dir("dot-nexus-t6-r2-history");
    let data_dir = base_tmp.join("nexus");
    let db_path = NexusDataDir::new(&data_dir).db_path();
    let start = Utc.with_ymd_and_hms(2026, 12, 2, 17, 0, 0).unwrap();

    // Boot 1: Worker A acquires & releases lease #1 on `res-main`, then acquires & expires lease #2
    // on `res-free`, then churns >520 additional ended leases on `res-churn`, and finally Worker B
    // acquires `res-main`.
    let (worker_tok, lease_a_released, lease_a_expired, lease_b_active) = {
        let clock = Arc::new(FixedClock::new(start));
        let store = Arc::new(HubStore::open_file(&db_path).expect("open boot 1"));
        let state = AppState::new(
            HubConfig {
                data_dir: data_dir.clone(),
                is_up_mode: false,
                ..HubConfig::default()
            },
            Arc::clone(&store),
            clock.clone(),
            Arc::new(RecordingEventPublisher::new()),
        );
        let boot = state.auth.bootstrap().await.expect("boot 1");
        let wtok = boot.initial_worker_token.expect("worker token");
        seed_workers(&store, &format_utc_ts(start), &["w-a", "w-b", "w-c"]).await;
        let (actor_a, _) = connect_worker(&state, "w-a", "inst-a1", &wtok).await;
        let (actor_b, _) = connect_worker(&state, "w-b", "inst-b1", &wtok).await;

        let l1 = match state
            .lock
            .acquire_lock(
                &actor_a,
                "res-main",
                AcquireLockRequest {
                    ttl_sec: Some(120),
                    wait_timeout_sec: Some(0),
                    ..AcquireLockRequest::default()
                },
            )
            .await
            .expect("acquire l1")
        {
            AcquireLockResponse::Acquired { lock } => lock.lease_id,
            AcquireLockResponse::Queued { .. } => panic!("expected acquire"),
        };
        state
            .lock
            .release_lock(&actor_a, "res-main", ReleaseLockRequest { lease_id: l1 })
            .await
            .expect("release l1");

        // Lease #2 on `res-free` left to expire on restart boot recovery.
        let l2 = match state
            .lock
            .acquire_lock(
                &actor_a,
                "res-free",
                AcquireLockRequest {
                    ttl_sec: Some(20),
                    wait_timeout_sec: Some(0),
                    ..AcquireLockRequest::default()
                },
            )
            .await
            .expect("acquire l2")
        {
            AcquireLockResponse::Acquired { lock } => lock.lease_id,
            AcquireLockResponse::Queued { .. } => panic!("expected acquire"),
        };

        // Insert 530 ended leases directly to exceed the old 512 in-memory cap quickly.
        let now_s = format_utc_ts(start);
        store
            .write(move |tx| {
                for id in 3_i64..=532_i64 {
                    tx.execute(
                        "INSERT INTO lock_leases
                            (lease_id, resource_name, owner_worker_id, status, acquired_at, ended_at)
                         VALUES (?1, 'res-churn', 'w-c', 'released', ?2, ?2)",
                        rusqlite::params![id, now_s],
                    )
                    .expect("seed churn lease");
                }
                tx.execute(
                    "UPDATE hub_state SET next_lease_id = 533 WHERE id = 1",
                    [],
                )
                .expect("advance next_lease_id");
                Ok(())
            })
            .await
            .expect("seed 530 churn leases");

        // Worker B acquires `res-main` (lease #533, long TTL so it survives restart).
        let lb = match state
            .lock
            .acquire_lock(
                &actor_b,
                "res-main",
                AcquireLockRequest {
                    ttl_sec: Some(600),
                    wait_timeout_sec: Some(0),
                    ..AcquireLockRequest::default()
                },
            )
            .await
            .expect("b acquires res-main")
        {
            AcquireLockResponse::Acquired { lock } => lock.lease_id,
            AcquireLockResponse::Queued { .. } => panic!("expected acquire"),
        };
        assert_eq!(lb, 533);

        // Even BEFORE restart and AFTER 530 churned leases, A retrying l1 gets `409 ERR_STALE_LEASE`.
        let pre_restart_stale = state
            .lock
            .renew_lock(
                &actor_a,
                "res-main",
                RenewLockRequest {
                    lease_id: l1,
                    ttl_sec: Some(60),
                },
            )
            .await
            .expect_err("a retrying l1 after >512 leases must still be ERR_STALE_LEASE");
        assert_eq!(pre_restart_stale.code, ErrorCode::ErrStaleLease);

        (wtok, l1, l2, lb)
    };

    // Boot 2 (+40s later): full hub restart + `recover_on_boot` expires `res-free` (lease #2).
    let restart_ts = start + Duration::seconds(40);
    let clock2 = Arc::new(FixedClock::new(restart_ts));
    let store2 = Arc::new(HubStore::open_file(&db_path).expect("open boot 2"));
    let rec = store2
        .recover_on_boot(restart_ts)
        .await
        .expect("boot 2 recovery");
    assert_eq!(rec.expired_locks, 1);

    let state2 = AppState::new(
        HubConfig {
            data_dir: data_dir.clone(),
            is_up_mode: false,
            ..HubConfig::default()
        },
        Arc::clone(&store2),
        clock2.clone(),
        Arc::new(RecordingEventPublisher::new()),
    );
    state2.auth.bootstrap().await.expect("boot 2 auth");

    let (actor_a2, _) = connect_worker(&state2, "w-a", "inst-a2", &worker_tok).await;
    let (actor_c2, _) = connect_worker(&state2, "w-c", "inst-c2", &worker_tok).await;

    // 1. After restart, original owner A retrying `l1` while B holds `res-main` -> `409 ERR_STALE_LEASE`.
    let post_restart_renew = state2
        .lock
        .renew_lock(
            &actor_a2,
            "res-main",
            RenewLockRequest {
                lease_id: lease_a_released,
                ttl_sec: Some(60),
            },
        )
        .await
        .expect_err("post-restart stale renew must be 409");
    assert_eq!(post_restart_renew.code, ErrorCode::ErrStaleLease);

    let post_restart_release = state2
        .lock
        .release_lock(
            &actor_a2,
            "res-main",
            ReleaseLockRequest {
                lease_id: lease_a_released,
            },
        )
        .await
        .expect_err("post-restart stale release must be 409");
    assert_eq!(post_restart_release.code, ErrorCode::ErrStaleLease);

    // 2. After restart, original owner A retrying boot-expired `l2` on now-free `res-free` -> `409 ERR_STALE_LEASE` (NOT 404!).
    let post_restart_free_stale = state2
        .lock
        .release_lock(
            &actor_a2,
            "res-free",
            ReleaseLockRequest {
                lease_id: lease_a_expired,
            },
        )
        .await
        .expect_err("post-restart boot-expired lease must be 409");
    assert_eq!(post_restart_free_stale.code, ErrorCode::ErrStaleLease);

    // 3. Non-owner C attempting to release B's active `res-main` (with B's or A's lease_id) -> `403 ERR_NOT_LOCK_OWNER`.
    let non_owner_err = state2
        .lock
        .release_lock(
            &actor_c2,
            "res-main",
            ReleaseLockRequest {
                lease_id: lease_b_active,
            },
        )
        .await
        .expect_err("non-owner must be 403");
    assert_eq!(non_owner_err.code, ErrorCode::ErrNotLockOwner);

    // 4. Non-owner C attempting to release never-held free `res-free` -> `404 ERR_NOT_FOUND`.
    let unknown_free_err = state2
        .lock
        .release_lock(
            &actor_c2,
            "res-free",
            ReleaseLockRequest {
                lease_id: lease_a_expired,
            },
        )
        .await
        .expect_err("non-owner on free resource must be 404");
    assert_eq!(unknown_free_err.code, ErrorCode::ErrNotFound);

    drop(state2);
    drop(store2);
    let _ = std::fs::remove_dir_all(&base_tmp);
}

/// Regression test for `REQ-034 R3`:
/// Verifies FIFO promotion re-checks gated mission `Planning` / `AwaitingApproval` phase at
/// promotion time across release, TTL expiry, and bounded-wait paths, pruning blocked candidates
/// and immediately promoting the next eligible FIFO waiter.
#[tokio::test]
async fn fifo_promotion_blocks_waiter_entering_gated_mission_plan_on_release_expiry_and_bounded_wait()
 {
    let start = Utc.with_ymd_and_hms(2026, 12, 2, 18, 0, 0).unwrap();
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
    let now_str = format_utc_ts(start);
    seed_workers(&store, &now_str, &["w-a", "w-b", "w-c"]).await;
    let (actor_a, _) = connect_worker(&state, "w-a", "inst-a", &worker_tok).await;
    let (actor_b, _) = connect_worker(&state, "w-b", "inst-b", &worker_tok).await;
    let (actor_c, _) = connect_worker(&state, "w-c", "inst-c", &worker_tok).await;

    // --- Path 1: Owner release promotes C when queued head B enters `planning` ---
    let lease_a1 = match state
        .lock
        .acquire_lock(
            &actor_a,
            "res-rel",
            AcquireLockRequest {
                ttl_sec: Some(120),
                wait_timeout_sec: Some(0),
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("a acquires res-rel")
    {
        AcquireLockResponse::Acquired { lock } => lock.lease_id,
        AcquireLockResponse::Queued { .. } => panic!("expected acquire"),
    };
    assert!(matches!(
        state
            .lock
            .acquire_lock(
                &actor_b,
                "res-rel",
                AcquireLockRequest {
                    ttl_sec: Some(60),
                    wait_timeout_sec: Some(0),
                    queue_timeout_sec: Some(600),
                    ..AcquireLockRequest::default()
                },
            )
            .await
            .expect("b queues"),
        AcquireLockResponse::Queued { position: 1, .. }
    ));
    assert!(matches!(
        state
            .lock
            .acquire_lock(
                &actor_c,
                "res-rel",
                AcquireLockRequest {
                    ttl_sec: Some(60),
                    wait_timeout_sec: Some(0),
                    queue_timeout_sec: Some(600),
                    ..AcquireLockRequest::default()
                },
            )
            .await
            .expect("c queues"),
        AcquireLockResponse::Queued { position: 2, .. }
    ));

    // After B is queued, B starts executing a gated mission in `planning` phase.
    let thread_id = new_uuid_v7();
    let run_id = new_uuid_v7();
    {
        let tid = thread_id.clone();
        let rid = run_id.clone();
        let ts = now_str.clone();
        store
            .write(move |tx| {
                tx.execute(
                    "INSERT INTO threads (
                        thread_id, room_id, root_message_id, kind, title, status,
                        moderator_type, moderator_id, max_turns, used_turns,
                        require_plan_approval, plan_version, created_by, created_at, updated_at
                     ) VALUES (
                        ?1, 'general', NULL, 'mission', 'Plan Promotion Guard', 'planning',
                        'worker', 'w-b', 10, 0, 1, 0, 'admin', ?2, ?2
                     )",
                    rusqlite::params![tid, ts],
                )
                .expect("insert thread");
                tx.execute(
                    "INSERT INTO worker_runs (
                        run_id, worker_id, generation, connection_id, adapter_kind, model_id,
                        room_id, thread_id, trigger_kind, mission_phase,
                        origin_actor_type, status, created_at
                     ) VALUES (
                        ?1, 'w-b', 1, NULL, 'claude_code', 'claude',
                        'general', ?2, 'mission', 'planning',
                        'orchestrator', 'running', ?3
                     )",
                    rusqlite::params![rid, tid, ts],
                )
                .expect("insert run");
                Ok(())
            })
            .await
            .expect("seed planning run for w-b");
    }

    // A releases `res-rel`: B MUST NOT be promoted (pruned from queue), and C MUST be promoted immediately.
    let rel1 = state
        .lock
        .release_lock(
            &actor_a,
            "res-rel",
            ReleaseLockRequest { lease_id: lease_a1 },
        )
        .await
        .expect("release res-rel");
    assert_eq!(rel1.promoted_worker_id.as_deref(), Some("w-c"));
    let snap1 = state.lock.list_locks(&admin_actor()).await.expect("list");
    assert!(
        snap1.waiters.is_empty(),
        "blocked waiter w-b must be pruned"
    );
    assert_eq!(snap1.locks[0].owner_worker_id, "w-c");

    // --- Path 2: TTL expiry sweep skips queued head B in `awaiting_approval` and promotes C ---
    // Finish the planning run and move out of the gate before B queues again.
    {
        let tid = thread_id.clone();
        let rid = run_id.clone();
        store
            .write(move |tx| {
                tx.execute(
                    "UPDATE worker_runs SET status = 'succeeded' WHERE run_id = ?1",
                    rusqlite::params![rid],
                )
                .expect("finish run");
                tx.execute(
                    "UPDATE threads SET status = 'executing' WHERE thread_id = ?1",
                    [&tid],
                )
                .expect("move thread out of the gate");
                Ok(())
            })
            .await
            .expect("finish run");
    }

    let _ = state
        .lock
        .acquire_lock(
            &actor_a,
            "res-exp",
            AcquireLockRequest {
                ttl_sec: Some(20),
                wait_timeout_sec: Some(0),
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("a acquires res-exp");

    // B starts bounded wait (`wait_timeout_sec = 10`) at position 1, C queues at position 2.
    let b_lock_svc = state.lock.clone();
    let b_actor_clone = actor_b.clone();
    let b_bounded = tokio::spawn(async move {
        b_lock_svc
            .acquire_lock(
                &b_actor_clone,
                "res-exp",
                AcquireLockRequest {
                    ttl_sec: Some(60),
                    wait_timeout_sec: Some(10),
                    queue_timeout_sec: Some(600),
                    ..AcquireLockRequest::default()
                },
            )
            .await
    });

    for _ in 0..50 {
        let snap = state.lock.list_locks(&admin_actor()).await.expect("list");
        if snap
            .waiters
            .iter()
            .any(|w| w.resource_name == "res-exp" && w.worker_id == "w-b")
        {
            break;
        }
        tokio::time::sleep(StdDuration::from_millis(10)).await;
    }

    assert!(matches!(
        state
            .lock
            .acquire_lock(
                &actor_c,
                "res-exp",
                AcquireLockRequest {
                    ttl_sec: Some(60),
                    wait_timeout_sec: Some(0),
                    queue_timeout_sec: Some(600),
                    ..AcquireLockRequest::default()
                },
            )
            .await
            .expect("c queues res-exp"),
        AcquireLockResponse::Queued { position: 2, .. }
    ));

    // B is a non-moderator participant in the frozen plan, with no active run.
    {
        let tid = thread_id.clone();
        let ts = now_str.clone();
        store
            .write(move |tx| {
                tx.execute(
                    "UPDATE threads SET status = 'awaiting_approval', moderator_id = 'w-a'
                     WHERE thread_id = ?1",
                    rusqlite::params![tid],
                )
                .expect("update thread awaiting_approval");
                tx.execute(
                    "INSERT INTO thread_participants (thread_id, worker_id, role, joined_at)
                     VALUES (?1, 'w-b', 'participant', ?2)",
                    rusqlite::params![tid, ts],
                )
                .expect("insert participant");
                Ok(())
            })
            .await
            .expect("seed awaiting_approval run");
    }

    // Advance past A's 20s TTL and run expiry sweep: B MUST be pruned (NOT promoted), C promoted,
    // and B's bounded wait MUST wake immediately with `409 ERR_PLAN_LOCKED`.
    clock.advance(Duration::seconds(25));
    let sweep = state.lock.sweep_expired().await.expect("sweep");
    assert_eq!(sweep.expired_locks, 1);
    assert_eq!(sweep.pruned_plan_blocked_waiters, 1);
    assert_eq!(sweep.promoted_waiters, 1);

    let b_err = tokio::time::timeout(StdDuration::from_secs(2), b_bounded)
        .await
        .expect("b bounded wait must wake promptly")
        .expect("join b")
        .expect_err("b must fail with ERR_PLAN_LOCKED");
    assert_eq!(b_err.code, ErrorCode::ErrPlanLocked);

    let snap2 = state.lock.list_locks(&admin_actor()).await.expect("list");
    let exp_lock = snap2
        .locks
        .iter()
        .find(|l| l.resource_name == "res-exp")
        .expect("res-exp lock");
    assert_eq!(exp_lock.owner_worker_id, "w-c");
    assert!(
        snap2.waiters.iter().all(|w| w.resource_name != "res-exp"),
        "no blocked waiter left behind on res-exp"
    );
}

/// Regression test for `REQ-035 R1`, `REQ-036 R2`, & `REQ-037 R1` (reverse order):
/// Drives B's bounded-wait future directly on the test task so neither `Notify` nor the 1s poll
/// timer can trigger `inspect_wait_state` until BOTH A's release (promoting eligible B to
/// `lease_b`) AND B's gated-mission `Planning` run have committed in SQLite. Verifies that B's
/// `acquire_lock` returns `Acquired { lock(lease_b) }` matching `ReleaseLockResponse`, active
/// `locks`, persistent `lock_leases`, and the recorded `DomainEvent::LockPromoted`.
#[tokio::test]
async fn promoted_waiter_entering_plan_before_inspect_returns_acquired_matching_ownership() {
    use std::future::Future;
    use std::task::{Context, Waker};

    let start = Utc.with_ymd_and_hms(2026, 12, 3, 9, 0, 0).unwrap();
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
    let now_str = format_utc_ts(start);
    seed_workers(&store, &now_str, &["w-a", "w-b", "w-c"]).await;
    let (actor_a, _) = connect_worker(&state, "w-a", "inst-a", &worker_tok).await;
    let (actor_b, _) = connect_worker(&state, "w-b", "inst-b", &worker_tok).await;
    let (actor_c, _) = connect_worker(&state, "w-c", "inst-c", &worker_tok).await;

    let lease_a = match state
        .lock
        .acquire_lock(
            &actor_a,
            "res-rev",
            AcquireLockRequest {
                ttl_sec: Some(120),
                wait_timeout_sec: Some(0),
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("a acquires res-rev")
    {
        AcquireLockResponse::Acquired { lock } => lock.lease_id,
        AcquireLockResponse::Queued { .. } => panic!("expected acquire"),
    };

    // Drive B's bounded-wait future directly on this task (NOT spawned) so polling is strictly
    // controlled: neither `Notify` nor the 1s poll timer can run `inspect_wait_state` while we
    // commit A's release and B's planning run (`REQ-037 R1`).
    let mut b_fut = Box::pin(state.lock.acquire_lock(
        &actor_b,
        "res-rev",
        AcquireLockRequest {
            ttl_sec: Some(60),
            wait_timeout_sec: Some(10),
            queue_timeout_sec: Some(600),
            ..AcquireLockRequest::default()
        },
    ));
    let mut noop_cx = Context::from_waker(Waker::noop());

    // Step 1: Advance `b_fut` until `try_acquire_once` commits and `subscribe("res-rev")` runs
    // (which synchronously enqueues B's initial `inspect_wait_state` onto the writer FIFO).
    for _ in 0..200 {
        assert!(
            b_fut.as_mut().poll(&mut noop_cx).is_pending(),
            "B must remain pending while A owns res-rev"
        );
        if state.lock.active_wait_notifier_count() == 1 {
            break;
        }
        tokio::time::sleep(StdDuration::from_millis(5)).await;
    }
    assert_eq!(state.lock.active_wait_notifier_count(), 1);

    // Step 2: Queue C at position 2 (also drains the FIFO writer past B's initial
    // `inspect_wait_state`), then poll `b_fut` once more so it parks on `select! { notified, sleep }`.
    assert!(matches!(
        state
            .lock
            .acquire_lock(
                &actor_c,
                "res-rev",
                AcquireLockRequest {
                    ttl_sec: Some(60),
                    wait_timeout_sec: Some(0),
                    queue_timeout_sec: Some(600),
                    ..AcquireLockRequest::default()
                },
            )
            .await
            .expect("c queues at pos 2"),
        AcquireLockResponse::Queued { position: 2, .. }
    ));
    assert!(
        b_fut.as_mut().poll(&mut noop_cx).is_pending(),
        "B must remain parked after initial inspect_wait_state"
    );

    // Step 3: While `b_fut` is NOT polled at all, commit A's release (promoting eligible B to
    // `lease_b`) AND THEN commit B entering a gated mission `planning` run.
    let rel_res = state
        .lock
        .release_lock(
            &actor_a,
            "res-rev",
            ReleaseLockRequest { lease_id: lease_a },
        )
        .await
        .expect("a release succeeds");
    assert_eq!(rel_res.promoted_worker_id.as_deref(), Some("w-b"));
    let promoted_lease_b = rel_res
        .promoted_lease_id
        .expect("promoted lease id for w-b");

    let ts_plan = now_str.clone();
    store
        .write(move |tx| {
            let tid = new_uuid_v7();
            let rid = new_uuid_v7();
            tx.execute(
                "INSERT INTO threads (
                    thread_id, room_id, root_message_id, kind, title, status,
                    moderator_type, moderator_id, max_turns, used_turns,
                    require_plan_approval, plan_version, created_by, created_at, updated_at
                 ) VALUES (
                    ?1, 'general', NULL, 'mission', 'Reverse Order Plan Entry', 'planning',
                    'worker', 'w-b', 10, 0, 1, 0, 'admin', ?2, ?2
                 )",
                rusqlite::params![tid, ts_plan],
            )
            .expect("insert planning thread");
            tx.execute(
                "INSERT INTO worker_runs (
                    run_id, worker_id, generation, connection_id, adapter_kind, model_id,
                    room_id, thread_id, trigger_kind, mission_phase,
                    origin_actor_type, status, created_at
                 ) VALUES (
                    ?1, 'w-b', 1, NULL, 'claude_code', 'claude',
                    'general', ?2, 'mission', 'planning',
                    'orchestrator', 'running', ?3
                 )",
                rusqlite::params![rid, tid, ts_plan],
            )
            .expect("insert planning run");
            Ok(())
        })
        .await
        .expect("commit planning run");

    // Step 4: Resume `b_fut` — its woken `inspect_wait_state` is strictly guaranteed to run
    // AFTER both promotion and planning committed (immune to 1s poll timer races).
    let b_resp = tokio::time::timeout(StdDuration::from_secs(2), b_fut)
        .await
        .expect("b bounded wait must resolve promptly")
        .expect("already-promoted waiter must receive Acquired, not 409 ERR_PLAN_LOCKED");
    match b_resp {
        AcquireLockResponse::Acquired { lock } => {
            assert_eq!(lock.resource_name, "res-rev");
            assert_eq!(lock.owner_worker_id, "w-b");
            assert_eq!(lock.lease_id, promoted_lease_b);
        }
        AcquireLockResponse::Queued { .. } => panic!("expected Acquired for promoted waiter"),
    }

    // Cross-check ALL 4 authoritative sources: ReleaseLockResponse, AcquireLockResponse,
    // recorded `DomainEvent::LockPromoted`, active `locks`, and persistent `lock_leases`.
    let promoted_events: Vec<(String, String, u64)> = recorder
        .snapshot()
        .into_iter()
        .filter_map(|ev| match ev {
            DomainEvent::LockPromoted {
                worker_id,
                resource_name,
                lock,
                ..
            } => Some((resource_name, worker_id, lock.lease_id)),
            _ => None,
        })
        .collect();
    assert_eq!(
        promoted_events,
        vec![("res-rev".to_owned(), "w-b".to_owned(), promoted_lease_b)]
    );

    let snap = state.lock.list_locks(&admin_actor()).await.expect("list");
    assert_eq!(snap.locks.len(), 1);
    assert_eq!(snap.locks[0].resource_name, "res-rev");
    assert_eq!(snap.locks[0].owner_worker_id, "w-b");
    assert_eq!(snap.locks[0].lease_id, promoted_lease_b);
    assert_eq!(snap.waiters.len(), 1);
    assert_eq!(snap.waiters[0].worker_id, "w-c");
    assert_eq!(state.lock.active_wait_notifier_count(), 0);

    let lease_b_row: (String, String, String, Option<String>) = store
        .read(move |conn| {
            conn.query_row(
                "SELECT resource_name, owner_worker_id, status, ended_at
                 FROM lock_leases WHERE lease_id = ?1",
                rusqlite::params![i64::try_from(promoted_lease_b).unwrap()],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .map_err(|err| {
                nexus_protocol::DomainError::new(ErrorCode::ErrInternal, err.to_string())
            })
        })
        .await
        .expect("query lock_leases for promoted_lease_b");
    assert_eq!(
        lease_b_row,
        (
            "res-rev".to_owned(),
            "w-b".to_owned(),
            "active".to_owned(),
            None
        )
    );

    // B can cleanly release its committed lease, transitioning `lock_leases` to `released` and
    // promoting C.
    let rel_b = state
        .lock
        .release_lock(
            &actor_b,
            "res-rev",
            ReleaseLockRequest {
                lease_id: promoted_lease_b,
            },
        )
        .await
        .expect("b releases committed lease cleanly");
    assert_eq!(rel_b.promoted_worker_id.as_deref(), Some("w-c"));
    let lease_b_after_status: String = store
        .read(move |conn| {
            conn.query_row(
                "SELECT status FROM lock_leases WHERE lease_id = ?1",
                rusqlite::params![i64::try_from(promoted_lease_b).unwrap()],
                |r| r.get(0),
            )
            .map_err(|err| {
                nexus_protocol::DomainError::new(ErrorCode::ErrInternal, err.to_string())
            })
        })
        .await
        .expect("query released lease status");
    assert_eq!(lease_b_after_status, "released");
}

/// Regression test for `REQ-036 R1`:
/// Injects statement-level SQLite `ABORT` failures on `lock_leases` insertion during immediate
/// `acquire_lock`, owner `release_lock` (FIFO promotion), and Admin `force_release_lock` (FIFO
/// promotion), verifying the entire SQLite transaction rolls back atomically (preserving active
/// lock, active lease history, and queued FIFO waiters with exact `seq`) and suppresses all
/// post-commit events.
#[tokio::test]
async fn sql_abort_during_acquire_release_and_force_release_rolls_back_atomically_without_events() {
    let start = Utc.with_ymd_and_hms(2026, 12, 3, 11, 0, 0).unwrap();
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
    let now_str = format_utc_ts(start);
    seed_workers(&store, &now_str, &["w-a", "w-b", "w-c"]).await;
    let (actor_a, _) = connect_worker(&state, "w-a", "inst-a", &worker_tok).await;
    let (actor_b, _) = connect_worker(&state, "w-b", "inst-b", &worker_tok).await;
    let (actor_c, _) = connect_worker(&state, "w-c", "inst-c", &worker_tok).await;

    // --- Case 1: Immediate acquire aborts on `lock_leases` INSERT ---
    store
        .write(|tx| {
            tx.execute_batch(
                "CREATE TRIGGER trg_test_abort_acq_lease
                 BEFORE INSERT ON lock_leases
                 WHEN NEW.resource_name = 'res-acq-fail'
                 BEGIN
                     SELECT RAISE(ABORT, 'injected_acquire_lease_abort');
                 END;",
            )
            .expect("create acquire abort trigger");
            Ok(())
        })
        .await
        .expect("install acquire trigger");

    let events_before_acq = recorder.snapshot().len();
    let acq_err = state
        .lock
        .acquire_lock(
            &actor_a,
            "res-acq-fail",
            AcquireLockRequest {
                ttl_sec: Some(60),
                wait_timeout_sec: Some(0),
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect_err("acquire must fail with ErrInternal on SQLite ABORT");
    assert_eq!(acq_err.code, ErrorCode::ErrInternal);
    assert_eq!(
        recorder.snapshot().len(),
        events_before_acq,
        "failed acquire must emit zero post-commit events"
    );

    let (acq_locks_cnt, acq_leases_cnt): (i64, i64) = store
        .read(|conn| {
            let l: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM locks WHERE resource_name = 'res-acq-fail'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            let h: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM lock_leases WHERE resource_name = 'res-acq-fail'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            Ok((l, h))
        })
        .await
        .expect("count acquire rows");
    assert_eq!(acq_locks_cnt, 0, "locks insert must be rolled back");
    assert_eq!(acq_leases_cnt, 0, "lock_leases must remain empty");

    store
        .write(|tx| {
            tx.execute_batch("DROP TRIGGER trg_test_abort_acq_lease;")
                .expect("drop acquire trigger");
            Ok(())
        })
        .await
        .expect("drop acquire trigger");

    // --- Setup for Cases 2 & 3: A holds `res-rel-fail`, B (pos 1) & C (pos 2) queued ---
    let lease_a = match state
        .lock
        .acquire_lock(
            &actor_a,
            "res-rel-fail",
            AcquireLockRequest {
                ttl_sec: Some(120),
                wait_timeout_sec: Some(0),
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("a acquires res-rel-fail")
    {
        AcquireLockResponse::Acquired { lock } => lock.lease_id,
        AcquireLockResponse::Queued { .. } => panic!("expected acquire"),
    };
    assert!(matches!(
        state
            .lock
            .acquire_lock(
                &actor_b,
                "res-rel-fail",
                AcquireLockRequest {
                    ttl_sec: Some(60),
                    wait_timeout_sec: Some(0),
                    queue_timeout_sec: Some(600),
                    ..AcquireLockRequest::default()
                },
            )
            .await
            .expect("b queues"),
        AcquireLockResponse::Queued { position: 1, .. }
    ));
    assert!(matches!(
        state
            .lock
            .acquire_lock(
                &actor_c,
                "res-rel-fail",
                AcquireLockRequest {
                    ttl_sec: Some(60),
                    wait_timeout_sec: Some(0),
                    queue_timeout_sec: Some(600),
                    ..AcquireLockRequest::default()
                },
            )
            .await
            .expect("c queues"),
        AcquireLockResponse::Queued { position: 2, .. }
    ));

    let snap_before = state.lock.list_locks(&admin_actor()).await.expect("list");
    let orig_waiters: Vec<(i64, String)> = snap_before
        .waiters
        .iter()
        .map(|w| (w.seq, w.worker_id.clone()))
        .collect();
    assert_eq!(orig_waiters.len(), 2);
    assert_eq!(orig_waiters[0].1, "w-b");
    assert_eq!(orig_waiters[1].1, "w-c");

    // Inject statement-level ABORT on the NEXT `lock_leases` INSERT for `res-rel-fail`
    // (triggered during FIFO promotion AFTER `DELETE FROM locks`, `UPDATE lock_leases`,
    // `DELETE FROM lock_waiters`, and `INSERT INTO locks` have already executed!).
    store
        .write(|tx| {
            tx.execute_batch(
                "CREATE TRIGGER trg_test_abort_promo_lease
                 BEFORE INSERT ON lock_leases
                 WHEN NEW.resource_name = 'res-rel-fail'
                 BEGIN
                     SELECT RAISE(ABORT, 'injected_promotion_lease_abort');
                 END;",
            )
            .expect("create promo abort trigger");
            Ok(())
        })
        .await
        .expect("install promo trigger");

    // --- Case 2: Owner `release_lock` fails atomically with full rollback and 0 events ---
    let events_before_rel = recorder.snapshot().len();
    let rel_err = state
        .lock
        .release_lock(
            &actor_a,
            "res-rel-fail",
            ReleaseLockRequest { lease_id: lease_a },
        )
        .await
        .expect_err("release must fail on injected promotion ABORT");
    assert_eq!(rel_err.code, ErrorCode::ErrInternal);
    assert_eq!(
        recorder.snapshot().len(),
        events_before_rel,
        "failed release must emit zero LockPromoted / LockStateChanged / MessagePosted events"
    );

    let snap_after_rel_fail = state.lock.list_locks(&admin_actor()).await.expect("list");
    assert_eq!(snap_after_rel_fail.locks.len(), 1);
    assert_eq!(snap_after_rel_fail.locks[0].owner_worker_id, "w-a");
    assert_eq!(snap_after_rel_fail.locks[0].lease_id, lease_a);
    let waiters_after_rel_fail: Vec<(i64, String)> = snap_after_rel_fail
        .waiters
        .iter()
        .map(|w| (w.seq, w.worker_id.clone()))
        .collect();
    assert_eq!(
        waiters_after_rel_fail, orig_waiters,
        "B and C FIFO waiter rows and seq numbers must remain untouched after release rollback"
    );
    let leases_after_rel_fail: Vec<(u64, String, String, Option<String>)> = store
        .read(|conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT lease_id, owner_worker_id, status, ended_at
                     FROM lock_leases
                     WHERE resource_name = 'res-rel-fail'
                     ORDER BY lease_id ASC",
                )
                .unwrap();
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        u64::try_from(r.get::<_, i64>(0)?).unwrap(),
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                    ))
                })
                .unwrap()
                .map(|r| r.unwrap())
                .collect();
            Ok(rows)
        })
        .await
        .expect("query lock_leases");
    assert_eq!(
        leases_after_rel_fail,
        vec![(lease_a, "w-a".to_owned(), "active".to_owned(), None)]
    );

    // --- Case 3: Admin `force_release_lock` fails atomically with full rollback and 0 events ---
    let events_before_force = recorder.snapshot().len();
    let force_err = state
        .lock
        .force_release_lock(&admin_actor(), "res-rel-fail")
        .await
        .expect_err("force-release must fail on injected promotion ABORT");
    assert_eq!(force_err.code, ErrorCode::ErrInternal);
    assert_eq!(
        recorder.snapshot().len(),
        events_before_force,
        "failed force-release must emit zero post-commit events"
    );

    let snap_after_force_fail = state.lock.list_locks(&admin_actor()).await.expect("list");
    assert_eq!(snap_after_force_fail.locks.len(), 1);
    assert_eq!(snap_after_force_fail.locks[0].owner_worker_id, "w-a");
    assert_eq!(snap_after_force_fail.locks[0].lease_id, lease_a);
    let waiters_after_force_fail: Vec<(i64, String)> = snap_after_force_fail
        .waiters
        .iter()
        .map(|w| (w.seq, w.worker_id.clone()))
        .collect();
    assert_eq!(
        waiters_after_force_fail, orig_waiters,
        "B and C FIFO waiter rows and seq numbers must remain untouched after force-release rollback"
    );
    // `REQ-037 R2`: Also assert persistent `lock_leases` history remained strictly `(active, NULL)`
    // after the failed Admin force-release (never left as `force_released`).
    let leases_after_force_fail: Vec<(u64, String, String, Option<String>)> = store
        .read(|conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT lease_id, owner_worker_id, status, ended_at
                     FROM lock_leases
                     WHERE resource_name = 'res-rel-fail'
                     ORDER BY lease_id ASC",
                )
                .unwrap();
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        u64::try_from(r.get::<_, i64>(0)?).unwrap(),
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                    ))
                })
                .unwrap()
                .map(|r| r.unwrap())
                .collect();
            Ok(rows)
        })
        .await
        .expect("query lock_leases after force-release rollback");
    assert_eq!(
        leases_after_force_fail,
        vec![(lease_a, "w-a".to_owned(), "active".to_owned(), None)]
    );

    // Drop trigger and confirm normal release + promotion still works cleanly afterward.
    store
        .write(|tx| {
            tx.execute_batch("DROP TRIGGER trg_test_abort_promo_lease;")
                .expect("drop promo trigger");
            Ok(())
        })
        .await
        .expect("drop promo trigger");

    let rel_ok = state
        .lock
        .release_lock(
            &actor_a,
            "res-rel-fail",
            ReleaseLockRequest { lease_id: lease_a },
        )
        .await
        .expect("release succeeds after fault cleared");
    assert_eq!(rel_ok.promoted_worker_id.as_deref(), Some("w-b"));
    let lease_b = rel_ok.promoted_lease_id.expect("promoted lease_b");
    assert!(recorder.snapshot().iter().any(|ev| matches!(
        ev,
        DomainEvent::LockPromoted {
            worker_id,
            resource_name,
            lock,
            ..
        } if resource_name == "res-rel-fail" && worker_id == "w-b" && lock.lease_id == lease_b
    )));
}

/// Regression test for `REQ-035 R2` & `REQ-036 R3`:
/// Verifies per-resource bounded-wait notifier entries are strictly reclaimed upon promotion,
/// cancellation, and future drop/abort across many distinct resource names (with bounded-wait
/// timeout reclamation also verified in
/// `bounded_wait_timeout_preserves_queue_position_and_background_sweeper_promotes_expired_lock`),
/// while concurrent waiters on the same resource never lose wakeups when one waiter exits early.
#[tokio::test]
async fn bounded_wait_notifier_entries_reclaimed_and_concurrent_waiters_do_not_lose_wakeups() {
    let start = Utc.with_ymd_and_hms(2026, 12, 3, 10, 0, 0).unwrap();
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
    let now_str = format_utc_ts(start);
    seed_workers(&store, &now_str, &["w-a", "w-b", "w-c"]).await;
    let (actor_a, _) = connect_worker(&state, "w-a", "inst-a", &worker_tok).await;
    let (actor_b, _) = connect_worker(&state, "w-b", "inst-b", &worker_tok).await;
    let (actor_c, _) = connect_worker(&state, "w-c", "inst-c", &worker_tok).await;

    assert_eq!(state.lock.active_wait_notifier_count(), 0);

    // --- Part 1: Churn 30 distinct resource names across promote / cancel / task-abort paths ---
    for i in 0..30_usize {
        let res = format!("res-churn-{i}");
        let lease_a = match state
            .lock
            .acquire_lock(
                &actor_a,
                &res,
                AcquireLockRequest {
                    ttl_sec: Some(60),
                    wait_timeout_sec: Some(0),
                    ..AcquireLockRequest::default()
                },
            )
            .await
            .expect("a acquires churn resource")
        {
            AcquireLockResponse::Acquired { lock } => lock.lease_id,
            AcquireLockResponse::Queued { .. } => panic!("expected acquire"),
        };

        let svc_b = state.lock.clone();
        let actor_b_clone = actor_b.clone();
        let res_clone = res.clone();
        let wait_task = tokio::spawn(async move {
            svc_b
                .acquire_lock(
                    &actor_b_clone,
                    &res_clone,
                    AcquireLockRequest {
                        ttl_sec: Some(60),
                        wait_timeout_sec: Some(10),
                        queue_timeout_sec: Some(600),
                        ..AcquireLockRequest::default()
                    },
                )
                .await
        });

        for _ in 0..100 {
            if state.lock.active_wait_notifier_count() == 1 {
                break;
            }
            tokio::time::sleep(StdDuration::from_millis(5)).await;
        }
        assert_eq!(state.lock.active_wait_notifier_count(), 1);

        match i % 3 {
            0 => {
                // Exit via atomic promotion on release.
                state
                    .lock
                    .release_lock(&actor_a, &res, ReleaseLockRequest { lease_id: lease_a })
                    .await
                    .expect("a releases");
                let b_res = tokio::time::timeout(StdDuration::from_secs(2), wait_task)
                    .await
                    .expect("b wakes on promote")
                    .expect("join b")
                    .expect("b acquired");
                let lease_b = match b_res {
                    AcquireLockResponse::Acquired { lock } => lock.lease_id,
                    AcquireLockResponse::Queued { .. } => panic!("expected promoted"),
                };
                state
                    .lock
                    .release_lock(&actor_b, &res, ReleaseLockRequest { lease_id: lease_b })
                    .await
                    .expect("b releases");
            }
            1 => {
                // Exit via explicit wait cancellation.
                state
                    .lock
                    .cancel_lock_wait(&actor_b, &res)
                    .await
                    .expect("b cancels wait");
                let b_err = tokio::time::timeout(StdDuration::from_secs(2), wait_task)
                    .await
                    .expect("b wakes on cancel")
                    .expect("join b")
                    .expect_err("cancelled wait returns 404");
                assert_eq!(b_err.code, ErrorCode::ErrNotFound);
                state
                    .lock
                    .release_lock(&actor_a, &res, ReleaseLockRequest { lease_id: lease_a })
                    .await
                    .expect("a releases");
            }
            _ => {
                // Exit via dropped / aborted future (RAII Drop must reclaim entry).
                wait_task.abort();
                let _ = wait_task.await;
                let _ = state.lock.cancel_lock_wait(&actor_b, &res).await;
                state
                    .lock
                    .release_lock(&actor_a, &res, ReleaseLockRequest { lease_id: lease_a })
                    .await
                    .expect("a releases");
            }
        }

        assert_eq!(
            state.lock.active_wait_notifier_count(),
            0,
            "notifier entry for {res} must be reclaimed immediately after waiter exit"
        );
    }

    // --- Part 2: Concurrent waiters on the SAME resource do not lose wakeups ---
    let lease_shared = match state
        .lock
        .acquire_lock(
            &actor_a,
            "res-shared",
            AcquireLockRequest {
                ttl_sec: Some(60),
                wait_timeout_sec: Some(0),
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("a acquires res-shared")
    {
        AcquireLockResponse::Acquired { lock } => lock.lease_id,
        AcquireLockResponse::Queued { .. } => panic!("expected acquire"),
    };

    let svc_b = state.lock.clone();
    let actor_b_clone = actor_b.clone();
    let wait_b = tokio::spawn(async move {
        svc_b
            .acquire_lock(
                &actor_b_clone,
                "res-shared",
                AcquireLockRequest {
                    ttl_sec: Some(60),
                    wait_timeout_sec: Some(10),
                    queue_timeout_sec: Some(600),
                    ..AcquireLockRequest::default()
                },
            )
            .await
    });
    for _ in 0..100 {
        let snap = state.lock.list_locks(&admin_actor()).await.expect("list");
        if snap.waiters.iter().any(|w| w.worker_id == "w-b")
            && state.lock.active_wait_notifier_count() == 1
        {
            break;
        }
        tokio::time::sleep(StdDuration::from_millis(5)).await;
    }

    let svc_c = state.lock.clone();
    let actor_c_clone = actor_c.clone();
    let wait_c = tokio::spawn(async move {
        svc_c
            .acquire_lock(
                &actor_c_clone,
                "res-shared",
                AcquireLockRequest {
                    ttl_sec: Some(60),
                    wait_timeout_sec: Some(10),
                    queue_timeout_sec: Some(600),
                    ..AcquireLockRequest::default()
                },
            )
            .await
    });
    for _ in 0..100 {
        let snap = state.lock.list_locks(&admin_actor()).await.expect("list");
        if snap.waiters.iter().any(|w| w.worker_id == "w-c") {
            break;
        }
        tokio::time::sleep(StdDuration::from_millis(5)).await;
    }
    // Single shared entry for `res-shared` with refcount 2.
    assert_eq!(state.lock.active_wait_notifier_count(), 1);

    // B cancels and exits early -> refcount drops 2 -> 1, entry MUST stay alive for C.
    state
        .lock
        .cancel_lock_wait(&actor_b, "res-shared")
        .await
        .expect("b cancels");
    let b_err = tokio::time::timeout(StdDuration::from_secs(2), wait_b)
        .await
        .expect("b wakes on cancel")
        .expect("join b")
        .expect_err("b cancelled");
    assert_eq!(b_err.code, ErrorCode::ErrNotFound);
    assert_eq!(
        state.lock.active_wait_notifier_count(),
        1,
        "shared notifier entry must remain alive while waiter C is still active"
    );

    // A releases `res-shared` -> C MUST wake immediately (no lost wakeup) and acquire the lock.
    let wake_started = tokio::time::Instant::now();
    let rel_shared = state
        .lock
        .release_lock(
            &actor_a,
            "res-shared",
            ReleaseLockRequest {
                lease_id: lease_shared,
            },
        )
        .await
        .expect("a releases res-shared");
    assert_eq!(rel_shared.promoted_worker_id.as_deref(), Some("w-c"));

    let c_res = tokio::time::timeout(StdDuration::from_secs(2), wait_c)
        .await
        .expect("c must wake immediately without lost wakeup")
        .expect("join c")
        .expect("c promoted");
    assert!(
        wake_started.elapsed() < StdDuration::from_millis(500),
        "c should wake via Notify rather than waiting for the 1s poll interval"
    );
    let lease_c = match c_res {
        AcquireLockResponse::Acquired { lock } => {
            assert_eq!(lock.owner_worker_id, "w-c");
            lock.lease_id
        }
        AcquireLockResponse::Queued { .. } => panic!("expected c promoted"),
    };
    assert_eq!(state.lock.active_wait_notifier_count(), 0);

    state
        .lock
        .release_lock(
            &actor_c,
            "res-shared",
            ReleaseLockRequest { lease_id: lease_c },
        )
        .await
        .expect("c releases");

    let final_snap = state.lock.list_locks(&admin_actor()).await.expect("list");
    assert!(final_snap.locks.is_empty());
    assert!(final_snap.waiters.is_empty());
    assert_eq!(state.lock.active_wait_notifier_count(), 0);
}

#[tokio::test]
async fn request_scoped_lock_cancel_preserves_prior_waiter_and_ownership_and_blocks_late_acquire() {
    let start = Utc.with_ymd_and_hms(2026, 12, 5, 14, 0, 0).unwrap();
    let clock = Arc::new(FixedClock::new(start));
    let recorder = Arc::new(RecordingEventPublisher::new());
    let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
    let state = Arc::new(AppState::new(
        HubConfig::default(),
        Arc::clone(&store),
        clock,
        recorder,
    ));
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_tok = boot.initial_worker_token.expect("worker token");
    seed_workers(&store, &format_utc_ts(start), &["w-a", "w-b", "w-c"]).await;
    let (actor_a, _grant_a) = connect_worker(&state, "w-a", "inst-a", &worker_tok).await;
    let (actor_b, _grant_b) = connect_worker(&state, "w-b", "inst-b", &worker_tok).await;
    let (actor_c, _grant_c) = connect_worker(&state, "w-c", "inst-c", &worker_tok).await;

    // 1. Worker A holds `docker`.
    let lease_a = match state
        .lock
        .acquire_lock(
            &actor_a,
            "docker",
            AcquireLockRequest {
                ttl_sec: Some(120),
                wait_timeout_sec: Some(0),
                request_id: Some("req-a-1".to_owned()),
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("a acquires docker")
    {
        AcquireLockResponse::Acquired { lock } => lock.lease_id,
        AcquireLockResponse::Queued { .. } => panic!("expected immediate acquire for A"),
    };

    // 2. Worker B queues via `req-b-1` (wait_timeout_sec=0) and receives a delivered `queued` turn.
    let queued_b1 = state
        .lock
        .acquire_lock(
            &actor_b,
            "docker",
            AcquireLockRequest {
                ttl_sec: Some(120),
                wait_timeout_sec: Some(0),
                queue_timeout_sec: Some(600),
                request_id: Some("req-b-1".to_owned()),
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("b1 queues");
    assert!(matches!(
        queued_b1,
        AcquireLockResponse::Queued { position: 1, .. }
    ));
    let initial_b1_seq = state
        .lock
        .list_locks(&admin_actor())
        .await
        .expect("list")
        .waiters
        .into_iter()
        .find(|w| w.resource_name == "docker" && w.worker_id == "w-b")
        .expect("w-b waiter row")
        .seq;

    // 3. Worker B starts a second bounded-wait re-wait `req-b-2` and cancels `req-b-2`:
    //    `req-b-2` MUST wake and fail immediately while `req-b-1`'s FIFO waiter row stays intact!
    let svc_b = state.lock.clone();
    let actor_b_clone = actor_b.clone();
    let wait_b2 = tokio::spawn(async move {
        svc_b
            .acquire_lock(
                &actor_b_clone,
                "docker",
                AcquireLockRequest {
                    ttl_sec: Some(120),
                    wait_timeout_sec: Some(30),
                    queue_timeout_sec: Some(600),
                    request_id: Some("req-b-2".to_owned()),
                    ..AcquireLockRequest::default()
                },
            )
            .await
    });
    for _ in 0..100 {
        if state.lock.active_wait_notifier_count() == 1 {
            break;
        }
        tokio::time::sleep(StdDuration::from_millis(5)).await;
    }

    let cancel_b2 = state
        .lock
        .cancel_lock_wait_for_request(&actor_b, "docker", "req-b-2", true)
        .await
        .expect("cancel req-b-2");
    assert!(
        !cancel_b2.cancelled,
        "req-b-2 did not create the preserved req-b-1 waiter row and must not delete it"
    );
    let err_b2 = tokio::time::timeout(StdDuration::from_secs(2), wait_b2)
        .await
        .expect("req-b-2 exits immediately on request-scoped cancel")
        .expect("join b2")
        .expect_err("req-b-2 cancelled");
    assert_eq!(err_b2.code, ErrorCode::ErrNotFound);

    let snap_after_b2 = state.lock.list_locks(&admin_actor()).await.expect("list");
    assert!(
        snap_after_b2
            .waiters
            .iter()
            .any(|w| w.resource_name == "docker"
                && w.worker_id == "w-b"
                && w.seq == initial_b1_seq),
        "req-b-1 waiter row (and original FIFO seq) MUST remain intact after cancelling req-b-2"
    );

    // 4. Worker A releases `docker` -> Worker B is promoted via `req-b-1` (`acquired_request_id = req-b-1`).
    let rel_a = state
        .lock
        .release_lock(&actor_a, "docker", ReleaseLockRequest { lease_id: lease_a })
        .await
        .expect("a releases");
    assert_eq!(rel_a.promoted_worker_id.as_deref(), Some("w-b"));

    // 5. Worker B idempotently re-acquires `docker` with `req-b-3` and then cancels `req-b-3`:
    //    existing ownership (`req-b-1`) MUST remain preserved!
    let renewed_b = state
        .lock
        .acquire_lock(
            &actor_b,
            "docker",
            AcquireLockRequest {
                reason: Some("renew-via-reacquire".to_owned()),
                ttl_sec: Some(180),
                wait_timeout_sec: Some(0),
                request_id: Some("req-b-3".to_owned()),
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("b idempotent reacquire");
    let lease_b = match renewed_b {
        AcquireLockResponse::Acquired { lock } => lock.lease_id,
        AcquireLockResponse::Queued { .. } => panic!("expected idempotent renewal"),
    };
    let cancel_b3 = state
        .lock
        .cancel_lock_wait_for_request(&actor_b, "docker", "req-b-3", true)
        .await
        .expect("cancel req-b-3");
    assert!(
        !cancel_b3.cancelled,
        "cancelling an idempotent re-acquire must NOT release already-owned lock"
    );
    let snap_after_b3 = state.lock.list_locks(&admin_actor()).await.expect("list");
    assert!(
        snap_after_b3.locks.iter().any(|l| {
            l.resource_name == "docker" && l.owner_worker_id == "w-b" && l.lease_id == lease_b
        }),
        "w-b's pre-existing lock lease must remain active"
    );

    // 6. Cancel arrives BEFORE `POST /acquire` (pre-cancellation tombstone):
    //    the late-arriving `acquire_lock` MUST fail without creating a lock or waiter row.
    let pre_cancel = state
        .lock
        .cancel_lock_wait_for_request(&actor_b, "build", "req-pre-cancelled", true)
        .await
        .expect("pre-cancel");
    assert!(!pre_cancel.cancelled);
    let late_err = state
        .lock
        .acquire_lock(
            &actor_b,
            "build",
            AcquireLockRequest {
                ttl_sec: Some(60),
                wait_timeout_sec: Some(0),
                request_id: Some("req-pre-cancelled".to_owned()),
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect_err("late acquire carrying pre-cancelled request_id must be rejected");
    assert_eq!(late_err.code, ErrorCode::ErrNotFound);
    let snap_build = state.lock.list_locks(&admin_actor()).await.expect("list");
    assert!(
        !snap_build.locks.iter().any(|l| l.resource_name == "build"),
        "pre-cancelled acquire must not mutate DB locks"
    );

    // 7. Undelivered new acquisition (`req-b-deploy`, `require_delivery_ack = true`) cancelled
    //    with `release_if_acquired=true` atomically releases the lock AND promotes queued Worker C!
    let deploy_b = state
        .lock
        .acquire_lock(
            &actor_b,
            "deploy",
            AcquireLockRequest {
                ttl_sec: Some(60),
                wait_timeout_sec: Some(0),
                request_id: Some("req-b-deploy".to_owned()),
                require_delivery_ack: true,
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("b acquires deploy");
    assert!(matches!(deploy_b, AcquireLockResponse::Acquired { .. }));

    let deploy_c_queued = state
        .lock
        .acquire_lock(
            &actor_c,
            "deploy",
            AcquireLockRequest {
                ttl_sec: Some(60),
                wait_timeout_sec: Some(0),
                request_id: Some("req-c-deploy".to_owned()),
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("c queues deploy");
    assert!(matches!(
        deploy_c_queued,
        AcquireLockResponse::Queued { position: 1, .. }
    ));

    let cancel_deploy = state
        .lock
        .cancel_lock_wait_for_request(&actor_b, "deploy", "req-b-deploy", true)
        .await
        .expect("cancel undelivered req-b-deploy");
    assert!(
        cancel_deploy.cancelled,
        "cancelling the originating request_id with release_if_acquired=true must release the lock"
    );
    let snap_deploy = state.lock.list_locks(&admin_actor()).await.expect("list");
    assert!(
        snap_deploy
            .locks
            .iter()
            .any(|l| l.resource_name == "deploy" && l.owner_worker_id == "w-c"),
        "queued worker w-c must be promoted atomically when req-b-deploy is rolled back"
    );
}

#[tokio::test]
async fn unconfirmed_lock_purged_on_disconnect_and_confirmed_lock_protected_from_origin_cancel() {
    let start = Utc.with_ymd_and_hms(2026, 12, 5, 14, 30, 0).unwrap();
    let clock = Arc::new(FixedClock::new(start));
    let recorder = Arc::new(RecordingEventPublisher::new());
    let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
    let state = Arc::new(AppState::new(
        HubConfig::default(),
        Arc::clone(&store),
        clock,
        recorder,
    ));
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_tok = boot.initial_worker_token.expect("worker token");
    seed_workers(&store, &format_utc_ts(start), &["w-a", "w-b", "w-c"]).await;
    let (actor_a, grant_a) = connect_worker(&state, "w-a", "inst-a", &worker_tok).await;
    let (actor_b, _grant_b) = connect_worker(&state, "w-b", "inst-b", &worker_tok).await;
    let (actor_c, grant_c) = connect_worker(&state, "w-c", "inst-c", &worker_tok).await;

    // 1. Worker A acquires `res-unconfirmed` with `require_delivery_ack = true` and NEVER confirms.
    let acq_a = state
        .lock
        .acquire_lock(
            &actor_a,
            "res-unconfirmed",
            AcquireLockRequest {
                ttl_sec: Some(120),
                wait_timeout_sec: Some(0),
                request_id: Some("req-a-unconfirmed".to_owned()),
                require_delivery_ack: true,
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("a acquires unconfirmed");
    assert!(matches!(acq_a, AcquireLockResponse::Acquired { .. }));

    // Worker B queues behind A on `res-unconfirmed`.
    let q_b = state
        .lock
        .acquire_lock(
            &actor_b,
            "res-unconfirmed",
            AcquireLockRequest {
                ttl_sec: Some(120),
                wait_timeout_sec: Some(0),
                request_id: Some("req-b-wait".to_owned()),
                require_delivery_ack: false,
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("b queues");
    assert!(matches!(
        q_b,
        AcquireLockResponse::Queued { position: 1, .. }
    ));

    // Worker A disconnects without confirming delivery -> hub MUST release the unconfirmed lock
    // and atomically promote queued Worker B (`REQ-058 R3`)!
    state
        .auth
        .disconnect_worker_session(&grant_a.connection_id)
        .await
        .expect("disconnect w-a");
    let snap_after_a = state.lock.list_locks(&admin_actor()).await.expect("list");
    assert!(
        snap_after_a
            .locks
            .iter()
            .any(|l| l.resource_name == "res-unconfirmed" && l.owner_worker_id == "w-b"),
        "disconnecting an unconfirmed owner must release its lock and promote queued w-b: {snap_after_a:?}"
    );

    // 2. Worker C acquires `res-confirmed` with `require_delivery_ack = true` and confirms delivery.
    let lease_c = match state
        .lock
        .acquire_lock(
            &actor_c,
            "res-confirmed",
            AcquireLockRequest {
                ttl_sec: Some(120),
                wait_timeout_sec: Some(0),
                request_id: Some("req-c-origin".to_owned()),
                require_delivery_ack: true,
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("c acquires")
    {
        AcquireLockResponse::Acquired { lock } => lock.lease_id,
        AcquireLockResponse::Queued { .. } => panic!("expected immediate acquire for c"),
    };
    let confirm = state
        .lock
        .confirm_lock_delivery(
            &actor_c,
            "res-confirmed",
            nexus_protocol::ConfirmLockDeliveryRequest {
                lease_id: lease_c,
                request_id: Some("req-c-origin".to_owned()),
                stage: nexus_protocol::ConfirmLockStage::Published,
            },
        )
        .await
        .expect("confirm delivery");
    assert!(confirm.confirmed);

    // Late origin cancellation (`req-c-origin`) MUST NOT release an already confirmed lease (`REQ-058 R1`).
    let late_cancel = state
        .lock
        .cancel_lock_wait_for_request(&actor_c, "res-confirmed", "req-c-origin", true)
        .await
        .expect("late origin cancel");
    assert!(
        !late_cancel.cancelled,
        "confirmed lease must be protected from late origin cancellation"
    );

    // And WS disconnect MUST preserve confirmed leases until TTL/release per `ADR-004`.
    state
        .auth
        .disconnect_worker_session(&grant_c.connection_id)
        .await
        .expect("disconnect w-c");
    let snap_after_c = state.lock.list_locks(&admin_actor()).await.expect("list");
    assert!(
        snap_after_c.locks.iter().any(|l| {
            l.resource_name == "res-confirmed"
                && l.owner_worker_id == "w-c"
                && l.lease_id == lease_c
        }),
        "confirmed lock must survive late origin cancel and WS disconnect: {snap_after_c:?}"
    );
}

#[tokio::test]
async fn boot_recovery_purging_only_unconfirmed_lock_increments_lock_revision_and_multi_ref_protects_lost_origin()
 {
    let tmp_dir = make_temp_nexus_dir("dot-nexus-r1-r4-boot");
    std::fs::create_dir_all(&tmp_dir).expect("mkdir");
    let data_dir = NexusDataDir::new(&tmp_dir);
    let db_path = data_dir.db_path();
    let start = Utc.with_ymd_and_hms(2026, 12, 5, 15, 0, 0).unwrap();

    // Part 1 (REQ-059 R1): Multiple overlapping unconfirmed acquisitions (`req-a-lost` then
    // `req-b-reacq`) share one `(resource, lease_id)` ref-set in `lock_request_refs`.
    let before_reboot_rev;
    {
        let clock = Arc::new(FixedClock::new(start));
        let recorder = Arc::new(RecordingEventPublisher::new());
        let store = Arc::new(HubStore::open_file(&db_path).expect("open file store"));
        let state = Arc::new(AppState::new(
            HubConfig {
                data_dir: tmp_dir.clone(),
                ..HubConfig::default()
            },
            Arc::clone(&store),
            clock,
            recorder,
        ));
        let boot = state.auth.bootstrap().await.expect("bootstrap");
        let worker_tok = boot.initial_worker_token.expect("worker token");
        seed_workers(&store, &format_utc_ts(start), &["w-a", "w-b"]).await;
        let (actor_a, _grant_a) = connect_worker(&state, "w-a", "inst-a", &worker_tok).await;
        let (actor_b, _grant_b) = connect_worker(&state, "w-b", "inst-b", &worker_tok).await;

        let lease_1 = match state
            .lock
            .acquire_lock(
                &actor_a,
                "res-overlap-ref",
                AcquireLockRequest {
                    ttl_sec: Some(300),
                    wait_timeout_sec: Some(0),
                    request_id: Some("req-a-lost".to_owned()),
                    require_delivery_ack: true,
                    ..AcquireLockRequest::default()
                },
            )
            .await
            .expect("req-a-lost acquires")
        {
            AcquireLockResponse::Acquired { lock } => lock.lease_id,
            AcquireLockResponse::Queued { .. } => panic!("expected acquire"),
        };

        let lease_2 = match state
            .lock
            .acquire_lock(
                &actor_a,
                "res-overlap-ref",
                AcquireLockRequest {
                    ttl_sec: Some(300),
                    wait_timeout_sec: Some(0),
                    request_id: Some("req-b-reacq".to_owned()),
                    require_delivery_ack: true,
                    ..AcquireLockRequest::default()
                },
            )
            .await
            .expect("req-b-reacq reacquires")
        {
            AcquireLockResponse::Acquired { lock } => lock.lease_id,
            AcquireLockResponse::Queued { .. } => panic!("expected reacquire"),
        };
        assert_eq!(lease_1, lease_2);

        let q_b = state
            .lock
            .acquire_lock(
                &actor_b,
                "res-overlap-ref",
                AcquireLockRequest {
                    ttl_sec: Some(300),
                    wait_timeout_sec: Some(0),
                    request_id: Some("req-waiter-b".to_owned()),
                    require_delivery_ack: false,
                    ..AcquireLockRequest::default()
                },
            )
            .await
            .expect("b queues");
        assert!(matches!(
            q_b,
            AcquireLockResponse::Queued { position: 1, .. }
        ));

        // Origin `req-a-lost` rolls back while `req-b-reacq` still holds an unconfirmed ref ->
        // lock MUST NOT be released yet!
        let cancel_a = state
            .lock
            .cancel_lock_wait_for_request(&actor_a, "res-overlap-ref", "req-a-lost", true)
            .await
            .expect("cancel req-a-lost");
        assert!(
            !cancel_a.cancelled,
            "origin rollback must preserve unconfirmed lease while req-b-reacq ref remains"
        );
        let snap_mid = state.lock.list_locks(&admin_actor()).await.expect("list");
        assert!(
            snap_mid.locks.iter().any(|l| {
                l.resource_name == "res-overlap-ref"
                    && l.owner_worker_id == "w-a"
                    && l.lease_id == lease_1
            }),
            "w-a lease must remain active until req-b-reacq also cancels or confirms"
        );

        // Now `req-b-reacq` also rolls back -> last ref drops to 0 -> lock releases and w-b promotes!
        let cancel_b = state
            .lock
            .cancel_lock_wait_for_request(&actor_a, "res-overlap-ref", "req-b-reacq", true)
            .await
            .expect("cancel req-b-reacq");
        assert!(cancel_b.cancelled);
        let snap_promoted = state.lock.list_locks(&admin_actor()).await.expect("list");
        assert!(
            snap_promoted
                .locks
                .iter()
                .any(|l| l.resource_name == "res-overlap-ref" && l.owner_worker_id == "w-b"),
            "dropping last ref must release lock and promote w-b"
        );

        // Part 2 (REQ-059 R4): Leave ONLY an unexpired unconfirmed (`delivery_confirmed = 0`) lock
        // with ZERO waiters and ZERO expired locks, then reboot!
        state
            .lock
            .release_lock(
                &actor_b,
                "res-overlap-ref",
                ReleaseLockRequest {
                    lease_id: snap_promoted
                        .locks
                        .iter()
                        .find(|l| l.resource_name == "res-overlap-ref")
                        .expect("w-b lock")
                        .lease_id,
                },
            )
            .await
            .expect("b releases");

        let unconf_boot = state
            .lock
            .acquire_lock(
                &actor_a,
                "res-boot-unconfirmed",
                AcquireLockRequest {
                    ttl_sec: Some(600),
                    wait_timeout_sec: Some(0),
                    request_id: Some("req-boot-unconf".to_owned()),
                    require_delivery_ack: true,
                    ..AcquireLockRequest::default()
                },
            )
            .await
            .expect("acquire unconfirmed boot lock");
        assert!(matches!(unconf_boot, AcquireLockResponse::Acquired { .. }));

        let snap_before_reboot = state.lock.list_locks(&admin_actor()).await.expect("list");
        assert_eq!(snap_before_reboot.locks.len(), 1);
        assert!(snap_before_reboot.waiters.is_empty());
        before_reboot_rev = snap_before_reboot.revision;
    }

    // Reopen + boot_recovery 5 seconds later (well before 600s TTL expiry!):
    // Only the unexpired unconfirmed lock is purged -> `lock_revision` MUST increment (`REQ-059 R4`).
    {
        let after = start + Duration::seconds(5);
        let clock = Arc::new(FixedClock::new(after));
        let recorder = Arc::new(RecordingEventPublisher::new());
        let store = Arc::new(HubStore::open_file(&db_path).expect("reopen file store"));
        let _report = store.recover_on_boot(after).await.expect("recover_on_boot");
        let state = Arc::new(AppState::new(
            HubConfig {
                data_dir: tmp_dir.clone(),
                ..HubConfig::default()
            },
            Arc::clone(&store),
            clock,
            recorder,
        ));
        let snap_after = state.lock.list_locks(&admin_actor()).await.expect("list");
        assert!(
            snap_after.locks.is_empty(),
            "unconfirmed lock must be purged during boot recovery"
        );
        assert!(
            snap_after.revision > before_reboot_rev,
            "boot recovery purging only unconfirmed lock MUST increment lock_revision (before={before_reboot_rev}, after={})",
            snap_after.revision
        );
    }

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn confirmed_by_request_id_allows_origin_rollback_only_and_protects_prior_confirmed_lease() {
    let start = Utc.with_ymd_and_hms(2026, 12, 6, 0, 30, 0).unwrap();
    let clock = Arc::new(FixedClock::new(start));
    let recorder = Arc::new(RecordingEventPublisher::new());
    let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
    let state = Arc::new(AppState::new(
        HubConfig::default(),
        Arc::clone(&store),
        clock,
        recorder,
    ));
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_tok = boot.initial_worker_token.expect("worker token");
    seed_workers(&store, &format_utc_ts(start), &["w-conf-a", "w-conf-b"]).await;
    let (actor_a, _grant_a) = connect_worker(&state, "w-conf-a", "inst-a", &worker_tok).await;
    let (actor_b, _grant_b) = connect_worker(&state, "w-conf-b", "inst-b", &worker_tok).await;

    // 1. Worker A acquires `res-conf-rollback` (`delivery_confirmed = 0`) and confirms with `req-a1`.
    //    Because this is the `0 -> 1` transition, `confirmed_by_request_id` records `req-a1`.
    let lease_1 = match state
        .lock
        .acquire_lock(
            &actor_a,
            "res-conf-rollback",
            AcquireLockRequest {
                ttl_sec: Some(120),
                wait_timeout_sec: Some(0),
                request_id: Some("req-a1".to_owned()),
                require_delivery_ack: true,
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("a acquires")
    {
        AcquireLockResponse::Acquired { lock } => lock.lease_id,
        AcquireLockResponse::Queued { .. } => panic!("expected immediate acquire"),
    };
    let c1 = state
        .lock
        .confirm_lock_delivery(
            &actor_a,
            "res-conf-rollback",
            nexus_protocol::ConfirmLockDeliveryRequest {
                lease_id: lease_1,
                request_id: Some("req-a1".to_owned()),
                stage: nexus_protocol::ConfirmLockStage::Publishing,
            },
        )
        .await
        .expect("confirm req-a1");
    assert!(c1.confirmed);

    // Worker B queues behind A.
    let q_b = state
        .lock
        .acquire_lock(
            &actor_b,
            "res-conf-rollback",
            AcquireLockRequest {
                ttl_sec: Some(120),
                wait_timeout_sec: Some(0),
                request_id: Some("req-b-wait".to_owned()),
                require_delivery_ack: false,
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("b queues");
    assert!(matches!(
        q_b,
        AcquireLockResponse::Queued { position: 1, .. }
    ));

    // A concurrently re-acquires the still-`Publishing` lease (`req-a2`) and calls `/confirm`
    // (`Publishing`). Both `req-a1` and `req-a2` remain tracked in `lock_request_refs` (`REQ-061 R1`).
    let reacq = state
        .lock
        .acquire_lock(
            &actor_a,
            "res-conf-rollback",
            AcquireLockRequest {
                ttl_sec: Some(120),
                wait_timeout_sec: Some(0),
                request_id: Some("req-a2".to_owned()),
                require_delivery_ack: true,
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("a reacquires");
    match reacq {
        AcquireLockResponse::Acquired { lock } => assert_eq!(lock.lease_id, lease_1),
        AcquireLockResponse::Queued { .. } => panic!("expected idempotent reacquire"),
    }
    let c2 = state
        .lock
        .confirm_lock_delivery(
            &actor_a,
            "res-conf-rollback",
            nexus_protocol::ConfirmLockDeliveryRequest {
                lease_id: lease_1,
                request_id: Some("req-a2".to_owned()),
                stage: nexus_protocol::ConfirmLockStage::Publishing,
            },
        )
        .await
        .expect("confirm req-a2");
    assert!(c2.confirmed);

    // Rolling back `req-a2` removes only its ref; `req-a1` is still active so lease MUST stay!
    let rb_a2 = state
        .lock
        .cancel_lock_wait_for_request_with_options(
            &actor_a,
            "res-conf-rollback",
            "req-a2",
            true,
            true,
        )
        .await
        .expect("rollback req-a2");
    assert!(
        !rb_a2.cancelled,
        "rolling back one of two overlapping Publishing refs must keep the lock alive"
    );
    let snap_preserved = state.lock.list_locks(&admin_actor()).await.expect("list");
    assert!(
        snap_preserved.locks.iter().any(|l| {
            l.resource_name == "res-conf-rollback"
                && l.owner_worker_id == "w-conf-a"
                && l.lease_id == lease_1
        }),
        "lock with remaining Publishing ref must remain owned by w-conf-a: {snap_preserved:?}"
    );

    // Rolling back `req-a1` with `rollback_confirmed = false` still preserves the `Publishing` lock
    // (though removing its ref, `rollback_confirmed = false` never releases a `Publishing` lock);
    // verify `req-a1` with `rollback_confirmed = true` releases the last ref and promotes Worker B!
    let rb_a1 = state
        .lock
        .cancel_lock_wait_for_request_with_options(
            &actor_a,
            "res-conf-rollback",
            "req-a1",
            true,
            true,
        )
        .await
        .expect("rollback req-a1 with rollback_confirmed");
    assert!(
        rb_a1.cancelled,
        "removing the last Publishing ref with rollback_confirmed=true must release and promote"
    );
    let snap_promoted = state.lock.list_locks(&admin_actor()).await.expect("list");
    assert!(
        snap_promoted
            .locks
            .iter()
            .any(|l| l.resource_name == "res-conf-rollback" && l.owner_worker_id == "w-conf-b"),
        "queued w-conf-b must be promoted atomically: {snap_promoted:?}"
    );

    // 2. A lock acquired WITHOUT `require_delivery_ack` (e.g., direct REST -> `Published (2)`)
    //    re-acquired by MCP (`req-mcp-1`) and rolled back with `rollback_confirmed = true` MUST be preserved.
    let rest_lease = match state
        .lock
        .acquire_lock(
            &actor_a,
            "res-rest-confirmed",
            AcquireLockRequest {
                ttl_sec: Some(120),
                wait_timeout_sec: Some(0),
                require_delivery_ack: false,
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("rest acquire")
    {
        AcquireLockResponse::Acquired { lock } => lock.lease_id,
        AcquireLockResponse::Queued { .. } => panic!("expected acquire"),
    };
    let _ = state
        .lock
        .acquire_lock(
            &actor_a,
            "res-rest-confirmed",
            AcquireLockRequest {
                ttl_sec: Some(120),
                wait_timeout_sec: Some(0),
                request_id: Some("req-mcp-1".to_owned()),
                require_delivery_ack: true,
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("mcp reacquire");
    let _ = state
        .lock
        .confirm_lock_delivery(
            &actor_a,
            "res-rest-confirmed",
            nexus_protocol::ConfirmLockDeliveryRequest {
                lease_id: rest_lease,
                request_id: Some("req-mcp-1".to_owned()),
                stage: nexus_protocol::ConfirmLockStage::Publishing,
            },
        )
        .await
        .expect("mcp confirm");
    let rb_rest = state
        .lock
        .cancel_lock_wait_for_request_with_options(
            &actor_a,
            "res-rest-confirmed",
            "req-mcp-1",
            true,
            true,
        )
        .await
        .expect("rollback rest lock");
    assert!(
        !rb_rest.cancelled,
        "REST-acquired Published lock must never be rolled back by MCP"
    );
}

#[tokio::test]
async fn publishing_grace_reclaims_abandoned_locks_while_published_and_concurrent_reacquires_survive()
 {
    let start = Utc.with_ymd_and_hms(2026, 12, 6, 1, 0, 0).unwrap();
    let clock = Arc::new(FixedClock::new(start));
    let recorder = Arc::new(RecordingEventPublisher::new());
    let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
    let state = Arc::new(AppState::new(
        HubConfig {
            lock_publishing_grace_sec: 5,
            ..HubConfig::default()
        },
        Arc::clone(&store),
        Arc::clone(&clock) as Arc<dyn nexus_core::Clock>,
        recorder,
    ));
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_tok = boot.initial_worker_token.expect("worker token");
    seed_workers(&store, &format_utc_ts(start), &["w-pub-a", "w-pub-b"]).await;
    let (actor_a, grant_a) = connect_worker(&state, "w-pub-a", "inst-a", &worker_tok).await;
    let (actor_b, _grant_b) = connect_worker(&state, "w-pub-b", "inst-b", &worker_tok).await;

    // 1. REQ-061 R1: A acquires & enters `Publishing`, B concurrently re-acquires in hub DB
    //    (before B's HTTP response even returns!), then A's delayed rollback arrives.
    let lease_r1 = match state
        .lock
        .acquire_lock(
            &actor_a,
            "res-r61-r1",
            AcquireLockRequest {
                ttl_sec: Some(300),
                wait_timeout_sec: Some(0),
                request_id: Some("req-a".to_owned()),
                require_delivery_ack: true,
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("a acq")
    {
        AcquireLockResponse::Acquired { lock } => lock.lease_id,
        AcquireLockResponse::Queued { .. } => panic!("expected acquire"),
    };
    assert!(
        state
            .lock
            .confirm_lock_delivery(
                &actor_a,
                "res-r61-r1",
                nexus_protocol::ConfirmLockDeliveryRequest {
                    lease_id: lease_r1,
                    request_id: Some("req-a".to_owned()),
                    stage: nexus_protocol::ConfirmLockStage::Publishing,
                },
            )
            .await
            .expect("a publishing")
            .confirmed
    );
    // Worker B queues as another worker so any bogus release would promote B.
    assert!(matches!(
        state
            .lock
            .acquire_lock(
                &actor_b,
                "res-r61-r1",
                AcquireLockRequest {
                    ttl_sec: Some(300),
                    wait_timeout_sec: Some(0),
                    ..AcquireLockRequest::default()
                },
            )
            .await
            .expect("b queues"),
        AcquireLockResponse::Queued { .. }
    ));
    // Same worker A issues concurrent reacquire `req-b` (inserted into `lock_request_refs`).
    assert!(matches!(
        state
            .lock
            .acquire_lock(
                &actor_a,
                "res-r61-r1",
                AcquireLockRequest {
                    ttl_sec: Some(300),
                    wait_timeout_sec: Some(0),
                    request_id: Some("req-b".to_owned()),
                    require_delivery_ack: true,
                    ..AcquireLockRequest::default()
                },
            )
            .await
            .expect("a reacq b"),
        AcquireLockResponse::Acquired { .. }
    ));
    // Even if `req-a` rollback arrives BEFORE `req-b` finalizes `Published`, `req-b` ref protects it!
    let rb_early = state
        .lock
        .cancel_lock_wait_for_request_with_options(&actor_a, "res-r61-r1", "req-a", true, true)
        .await
        .expect("early rollback a");
    assert!(!rb_early.cancelled);
    // Now `req-b` finishes `Published`!
    assert!(
        state
            .lock
            .confirm_lock_delivery(
                &actor_a,
                "res-r61-r1",
                nexus_protocol::ConfirmLockDeliveryRequest {
                    lease_id: lease_r1,
                    request_id: Some("req-b".to_owned()),
                    stage: nexus_protocol::ConfirmLockStage::Published,
                },
            )
            .await
            .expect("b published")
            .confirmed
    );
    // Delayed `req-a` (or `req-b`) rollback after `Published` MUST NEVER release it!
    let rb_late = state
        .lock
        .cancel_lock_wait_for_request_with_options(&actor_a, "res-r61-r1", "req-a", true, true)
        .await
        .expect("late rollback a");
    assert!(!rb_late.cancelled);

    // 2. REQ-061 R2: `res-r61-abandoned` enters `Publishing` (`grace = 5s`) and NEVER finalizes
    //    `Published` (simulating SIGKILL or permanent DELETE failure), while `res-r61-r1` is
    //    already `Published (2)` with 300s TTL.
    let lease_abandoned = match state
        .lock
        .acquire_lock(
            &actor_a,
            "res-r61-abandoned",
            AcquireLockRequest {
                ttl_sec: Some(300),
                wait_timeout_sec: Some(0),
                request_id: Some("req-abandoned".to_owned()),
                require_delivery_ack: true,
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("a acq abandoned")
    {
        AcquireLockResponse::Acquired { lock } => lock.lease_id,
        AcquireLockResponse::Queued { .. } => panic!("expected acquire"),
    };
    assert!(
        state
            .lock
            .confirm_lock_delivery(
                &actor_a,
                "res-r61-abandoned",
                nexus_protocol::ConfirmLockDeliveryRequest {
                    lease_id: lease_abandoned,
                    request_id: Some("req-abandoned".to_owned()),
                    stage: nexus_protocol::ConfirmLockStage::Publishing,
                },
            )
            .await
            .expect("abandoned publishing")
            .confirmed
    );
    assert!(matches!(
        state
            .lock
            .acquire_lock(
                &actor_b,
                "res-r61-abandoned",
                AcquireLockRequest {
                    ttl_sec: Some(300),
                    wait_timeout_sec: Some(0),
                    ..AcquireLockRequest::default()
                },
            )
            .await
            .expect("b queues abandoned"),
        AcquireLockResponse::Queued { position: 1, .. }
    ));

    // While `actor_a`'s WS connection stays LIVE, `Publishing` grace does NOT reclaim the lock
    // prematurely (`REQ-062 R1`): +6s sweep keeps both locks.
    clock.advance(Duration::seconds(6));
    let sweep_live = state.lock.sweep_expired().await.expect("sweep live");
    assert_eq!(sweep_live.expired_locks, 0);

    // Now `actor_a` disconnects without finalizing `Published`: hub starts the 5s grace countdown.
    state
        .auth
        .disconnect_worker_session(&grant_a.connection_id)
        .await
        .expect("disconnect w-pub-a");

    // At +3s after disconnect (within 5s grace), sweep keeps both locks.
    clock.advance(Duration::seconds(3));
    let sweep_3s = state.lock.sweep_expired().await.expect("sweep 3s");
    assert_eq!(sweep_3s.expired_locks, 0);

    // At +6s after disconnect (past 5s grace, well before 300s TTL), sweep MUST reclaim
    // `res-r61-abandoned` and atomically promote `w-pub-b`, while preserving `Published` `res-r61-r1`!
    clock.advance(Duration::seconds(3));
    let sweep_6s = state.lock.sweep_expired().await.expect("sweep 6s");
    assert_eq!(sweep_6s.expired_locks, 1);
    assert_eq!(sweep_6s.promoted_waiters, 1);

    let snap = state.lock.list_locks(&admin_actor()).await.expect("list");
    assert!(
        snap.locks
            .iter()
            .any(|l| l.resource_name == "res-r61-abandoned" && l.owner_worker_id == "w-pub-b"),
        "abandoned Publishing lock must promote head waiter after disconnect grace: {snap:?}"
    );
    assert!(
        snap.locks.iter().any(|l| {
            l.resource_name == "res-r61-r1"
                && l.owner_worker_id == "w-pub-a"
                && l.lease_id == lease_r1
        }),
        "Published control lock must survive past disconnect grace until TTL: {snap:?}"
    );
}

#[tokio::test]
async fn delayed_publishing_confirm_from_cancelled_request_is_rejected_and_does_not_resurrect_ref()
{
    let start = Utc.with_ymd_and_hms(2026, 12, 6, 1, 30, 0).unwrap();
    let clock = Arc::new(FixedClock::new(start));
    let recorder = Arc::new(RecordingEventPublisher::new());
    let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
    let state = Arc::new(AppState::new(
        HubConfig::default(),
        Arc::clone(&store),
        clock,
        recorder,
    ));
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_tok = boot.initial_worker_token.expect("worker token");
    seed_workers(&store, &format_utc_ts(start), &["w-r62-a", "w-r62-b"]).await;
    let (actor_a, _grant_a) = connect_worker(&state, "w-r62-a", "inst-a", &worker_tok).await;
    let (actor_b, _grant_b) = connect_worker(&state, "w-r62-b", "inst-b", &worker_tok).await;

    // 1. Worker A acquires `res-r62-r3` with `req-a`, then concurrently re-acquires with `req-b`.
    let lease_id = match state
        .lock
        .acquire_lock(
            &actor_a,
            "res-r62-r3",
            AcquireLockRequest {
                ttl_sec: Some(300),
                wait_timeout_sec: Some(0),
                request_id: Some("req-a".to_owned()),
                require_delivery_ack: true,
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("a acquires")
    {
        AcquireLockResponse::Acquired { lock } => lock.lease_id,
        AcquireLockResponse::Queued { .. } => panic!("expected acquire"),
    };
    assert!(matches!(
        state
            .lock
            .acquire_lock(
                &actor_a,
                "res-r62-r3",
                AcquireLockRequest {
                    ttl_sec: Some(300),
                    wait_timeout_sec: Some(0),
                    request_id: Some("req-b".to_owned()),
                    require_delivery_ack: true,
                    ..AcquireLockRequest::default()
                },
            )
            .await
            .expect("a reacquires b"),
        AcquireLockResponse::Acquired { .. }
    ));
    // Worker B queues behind A.
    assert!(matches!(
        state
            .lock
            .acquire_lock(
                &actor_b,
                "res-r62-r3",
                AcquireLockRequest {
                    ttl_sec: Some(300),
                    wait_timeout_sec: Some(0),
                    ..AcquireLockRequest::default()
                },
            )
            .await
            .expect("b queues"),
        AcquireLockResponse::Queued { position: 1, .. }
    ));

    // 2. Cancel `req-a` first (removes `req-a` ref and records cancellation tombstone; `req-b` keeps lock).
    let cancel_a = state
        .lock
        .cancel_lock_wait_for_request_with_options(&actor_a, "res-r62-r3", "req-a", true, true)
        .await
        .expect("cancel req-a");
    assert!(!cancel_a.cancelled);

    // 3. Delayed `confirm(stage="publishing")` from cancelled `req-a` arrives -> MUST be rejected
    //    (`confirmed: false`) and MUST NOT resurrect `req-a` in `lock_request_refs` (`REQ-062 R3`)!
    let delayed_conf = state
        .lock
        .confirm_lock_delivery(
            &actor_a,
            "res-r62-r3",
            nexus_protocol::ConfirmLockDeliveryRequest {
                lease_id,
                request_id: Some("req-a".to_owned()),
                stage: nexus_protocol::ConfirmLockStage::Publishing,
            },
        )
        .await
        .expect("delayed confirm req-a");
    assert!(
        !delayed_conf.confirmed,
        "delayed publishing confirm from cancelled req-a must return confirmed=false"
    );

    // 4. Now cancel the last active request `req-b` -> MUST immediately release the lock and
    //    atomically promote queued `w-r62-b` (proving `req-a` ref was never resurrected)!
    let cancel_b = state
        .lock
        .cancel_lock_wait_for_request_with_options(&actor_a, "res-r62-r3", "req-b", true, true)
        .await
        .expect("cancel req-b");
    assert!(
        cancel_b.cancelled,
        "cancelling last active req-b must immediately release lock and promote waiter"
    );
    let snap = state.lock.list_locks(&admin_actor()).await.expect("list");
    assert!(
        snap.locks
            .iter()
            .any(|l| l.resource_name == "res-r62-r3" && l.owner_worker_id == "w-r62-b"),
        "w-r62-b must be promoted immediately on req-b cancel: {snap:?}"
    );
}
