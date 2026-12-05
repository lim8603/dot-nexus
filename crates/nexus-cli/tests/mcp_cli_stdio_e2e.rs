//! Real `dot-nexus mcp` child-process stdio E2E regression (`REQ-057 R3`, `TASK-011`).
//!
//! Spawns the actual `dot-nexus` CLI binary (`CARGO_BIN_EXE_dot-nexus`) with real OS pipes,
//! intentionally leaves `stdout` completely unread while saturating the OS pipe buffer so
//! `tokio::io::stdout()` blocks in Tokio's blocking pool, then closes `stdin` (EOF) and verifies:
//! 1. The actual CLI process exits within a bounded deadline (never hanging on `Runtime::drop`), and
//! 2. The hub WebSocket session closes cleanly so the orphaned FIFO lock waiter is purged.

use std::io::Write;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

use nexus_core::domain::model::{ActorContext, HubConfig};
use nexus_core::infra::store::{HubStore, format_utc_ts};
use nexus_core::ports::{Clock, RecordingEventPublisher, SystemClock};
use nexus_core::{AppState, BoundHubServer, build_router};
use nexus_protocol::{AcquireLockRequest, AcquireLockResponse, HumanRole, new_uuid_v7};
use tokio_util::sync::CancellationToken;

fn admin_actor() -> ActorContext {
    ActorContext::Human {
        human_id: "admin".to_owned(),
        display_name: "Admin".to_owned(),
        role: HumanRole::Admin,
    }
}

#[tokio::test]
async fn real_cli_mcp_process_exits_and_purges_waiter_when_os_stdout_pipe_is_stalled() {
    let data_dir = std::env::temp_dir().join(format!("dot-nexus-cli-mcp-r3-{}", new_uuid_v7()));
    let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
    let clock = Arc::new(SystemClock);
    let events = Arc::new(RecordingEventPublisher::new());
    let hub_cfg = HubConfig {
        data_dir: data_dir.clone(),
        ..HubConfig::default()
    };
    let state = Arc::new(AppState::new(
        hub_cfg,
        Arc::clone(&store),
        clock.clone(),
        events,
    ));
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_token = boot
        .initial_worker_token
        .as_ref()
        .expect("initial worker token")
        .expose()
        .to_owned();

    // Seed `cli-r3-holder` and acquire `cli-r3-lock` so the spawned MCP CLI process enters the hub FIFO queue.
    let ts = format_utc_ts(clock.now_utc());
    store
        .write(move |tx| {
            tx.execute(
                "INSERT INTO workers (
                    worker_id, display_name, mode, adapter_kind, model_id,
                    supports_readonly_plan, host_name, os_arch, worktree_path,
                    status, active_generation, context_pct, context_metric_kind,
                    turn_count_in_gen, handoff_requested, last_heartbeat_at, updated_at
                 ) VALUES (
                    'cli-r3-holder', 'CLI R3 Holder', 'daemon', 'claude_code', 'claude',
                    1, 'host', 'windows/x86_64', '', 'offline', 1, 0, 'exact', 0, 0, ?1, ?1
                 )",
                [ts],
            )
            .expect("seed holder");
            Ok(())
        })
        .await
        .expect("seed holder");
    let holder_grant = state
        .auth
        .establish_worker_session(
            "cli-r3-holder",
            "inst-holder",
            boot.initial_worker_token.as_ref(),
            None,
        )
        .await
        .expect("holder ws grant");
    let holder_actor = ActorContext::Worker {
        worker_id: "cli-r3-holder".to_owned(),
        connection_id: holder_grant.connection_id.clone(),
        conn_epoch: holder_grant.conn_epoch,
    };
    let acq = state
        .lock
        .acquire_lock(
            &holder_actor,
            "cli-r3-lock",
            AcquireLockRequest {
                ttl_sec: Some(120),
                wait_timeout_sec: Some(0),
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("holder acquires cli-r3-lock");
    assert!(matches!(acq, AcquireLockResponse::Acquired { .. }));

    let router = build_router(Arc::clone(&state));
    let bound = BoundHubServer::bind("127.0.0.1", 0, router, None)
        .await
        .expect("bind hub");
    let hub_addr = bound.local_addr();
    let hub_shutdown = CancellationToken::new();
    let hub_shutdown_clone = hub_shutdown.clone();
    let hub_task = tokio::spawn(async move { bound.serve_until(hub_shutdown_clone).await });

    let bin = env!("CARGO_BIN_EXE_dot-nexus");
    let mut child = ChildGuard(
        Command::new(bin)
            .args([
                "mcp",
                "--hub",
                &format!("http://{hub_addr}"),
                "--allow-insecure-http",
                "--worker-id",
                "cli-r3-mcp",
                "--token",
                &worker_token,
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn dot-nexus mcp"),
    );

    let mut child_stdin = child.0.stdin.take().expect("child stdin");
    // Hold `_unread_stdout` open and NEVER read a single byte so the OS stdout pipe fills up!
    let _unread_stdout = child.0.stdout.take().expect("child stdout");

    // 1. Send an `acquire_lock` request that blocks in the hub's FIFO queue.
    writeln!(
        child_stdin,
        r#"{{"jsonrpc":"2.0","id":"wait-1","method":"tools/call","params":{{"name":"acquire_lock","arguments":{{"resource":"cli-r3-lock","wait_timeout_sec":60}}}}}}"#
    )
    .expect("write acquire_lock");
    child_stdin.flush().expect("flush acquire_lock");

    let waiter_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut waiter_seen = false;
    while tokio::time::Instant::now() < waiter_deadline {
        let snap = state.lock.list_locks(&admin_actor()).await.expect("list");
        if snap
            .waiters
            .iter()
            .any(|w| w.resource_name == "cli-r3-lock" && w.worker_id == "cli-r3-mcp")
        {
            waiter_seen = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        waiter_seen,
        "spawned dot-nexus mcp process must connect and register its FIFO waiter on hub"
    );

    // 2. Flood `tools/list` (~3.5 KiB per JSON response x 128 ~= 448 KiB > both Windows 4 KiB and
    //    Linux 64 KiB OS pipe buffers) while stdout remains completely unread so `tokio::io::stdout()`
    //    blocks inside Tokio's blocking pool.
    for i in 0..128_u32 {
        let _ = writeln!(
            child_stdin,
            r#"{{"jsonrpc":"2.0","id":{i},"method":"tools/list"}}"#
        );
    }
    let _ = child_stdin.flush();
    tokio::time::sleep(Duration::from_millis(150)).await;

    // 3. Close stdin (EOF) without ever reading stdout.
    drop(child_stdin);

    // 4. Verify the actual OS child process terminates within 5 seconds (`REQ-057 R3`).
    let exit_deadline = Instant::now() + Duration::from_secs(5);
    let mut exited = None;
    while Instant::now() < exit_deadline {
        if let Some(status) = child.0.try_wait().expect("try_wait child") {
            exited = Some(status);
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let status = match exited {
        Some(status) => status,
        None => {
            let _ = child.0.kill();
            let _ = child.0.wait();
            panic!(
                "actual dot-nexus mcp process MUST exit within 5s even when OS stdout pipe is blocked/unread"
            );
        }
    };
    assert!(
        status.success(),
        "dot-nexus mcp should exit cleanly on EOF/stalled stdout, got: {status}"
    );

    // 5. Verify hub WS session closed and purged the orphaned FIFO waiter while preserving holder.
    let cleanup_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut purged = false;
    while tokio::time::Instant::now() < cleanup_deadline {
        let snap = state.lock.list_locks(&admin_actor()).await.expect("list");
        let has_waiter = snap.waiters.iter().any(|w| w.worker_id == "cli-r3-mcp");
        let holder_still_owns = snap
            .locks
            .iter()
            .any(|l| l.resource_name == "cli-r3-lock" && l.owner_worker_id == "cli-r3-holder");
        if !has_waiter && holder_still_owns {
            purged = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        purged,
        "orphaned FIFO waiter from cli-r3-mcp must be purged after CLI process exit"
    );

    hub_shutdown.cancel();
    let _ = hub_task.await;
    let _ = std::fs::remove_dir_all(&data_dir);
}
