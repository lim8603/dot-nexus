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
async fn gated_mission_planning_and_awaiting_approval_block_lock_acquire() {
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
                    'worker', 'worker-plan', 10, 0, 1, 0, 'admin', ?2, ?2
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
            },
        )
        .await
        .expect("executing mission may acquire lock");
    assert!(matches!(ok_res, AcquireLockResponse::Acquired { .. }));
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

    // WS /ws/ui MUST receive `lock.updated` containing `docker` owned by `worker-a`.
    let lock_event = tokio::time::timeout(StdDuration::from_secs(2), async {
        while let Some(Ok(WsMessage::Text(txt))) = ws_stream.next().await {
            if let Ok(UiServerFrame::LockUpdated { locks, waiters }) = serde_json::from_str(&txt) {
                return (locks, waiters);
            }
        }
        panic!("ws closed without lock.updated");
    })
    .await
    .expect("receive lock.updated");
    assert_eq!(lock_event.0.len(), 1);
    assert_eq!(lock_event.0[0].owner_worker_id, "worker-a");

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
