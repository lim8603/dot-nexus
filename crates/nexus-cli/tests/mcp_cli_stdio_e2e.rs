//! Real `dot-nexus mcp` child-process stdio E2E regression (`REQ-057 R3`, `TASK-011`).
//!
//! Spawns the actual `dot-nexus` CLI binary (`CARGO_BIN_EXE_dot-nexus`) with real OS pipes,
//! intentionally leaves `stdout` completely unread while saturating the OS pipe buffer so
//! `tokio::io::stdout()` blocks in Tokio's blocking pool, then closes `stdin` (EOF) and verifies:
//! 1. The actual CLI process exits within a bounded deadline (never hanging on `Runtime::drop`), and
//! 2. The hub WebSocket session closes cleanly so the orphaned FIFO lock waiter is purged.

use std::io::{BufRead, BufReader, Read, Write};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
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
use nexus_core::ports::{Clock, OffsetClock, RecordingEventPublisher, SystemClock};
use nexus_core::{AppState, BoundHubServer, build_router};
use nexus_protocol::{AcquireLockRequest, AcquireLockResponse, HumanRole, new_uuid_v7};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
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

#[tokio::test]
async fn real_cli_mcp_expired_lock_never_completes_success_line_after_stalled_stdout_resumes() {
    let data_dir = std::env::temp_dir().join(format!("dot-nexus-cli-mcp-r65-r1-{}", new_uuid_v7()));
    let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
    let clock = Arc::new(OffsetClock::new(0));
    let events = Arc::new(RecordingEventPublisher::new());
    let hub_cfg = HubConfig {
        data_dir: data_dir.clone(),
        ..HubConfig::default()
    };
    let state = Arc::new(AppState::new(
        hub_cfg,
        Arc::clone(&store),
        Arc::clone(&clock) as Arc<dyn Clock>,
        events,
    ));
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let worker_token = boot
        .initial_worker_token
        .as_ref()
        .expect("initial worker token")
        .expose()
        .to_owned();

    // Seed a second worker that will queue behind the CLI process on `cli-r65-r1`.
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
                    'cli-r65-waiter', 'CLI R65 Waiter', 'daemon', 'claude_code', 'claude',
                    1, 'host', 'windows/x86_64', '', 'offline', 1, 0, 'exact', 0, 0, ?1, ?1
                 )",
                [ts],
            )
            .expect("seed waiter");
            Ok(())
        })
        .await
        .expect("seed waiter");
    let waiter_grant = state
        .auth
        .establish_worker_session(
            "cli-r65-waiter",
            "inst-waiter",
            boot.initial_worker_token.as_ref(),
            None,
        )
        .await
        .expect("waiter ws grant");
    let waiter_actor = ActorContext::Worker {
        worker_id: "cli-r65-waiter".to_owned(),
        connection_id: waiter_grant.connection_id.clone(),
        conn_epoch: waiter_grant.conn_epoch,
    };

    let router = build_router(Arc::clone(&state));
    let bound = BoundHubServer::bind("127.0.0.1", 0, router, None)
        .await
        .expect("bind hub");
    let hub_addr = bound.local_addr();
    let hub_shutdown = CancellationToken::new();
    let sweeper_task = state.lock.spawn_expiry_sweeper(hub_shutdown.clone());
    let hub_shutdown_clone = hub_shutdown.clone();
    let hub_task = tokio::spawn(async move { bound.serve_until(hub_shutdown_clone).await });

    // Proxy intercepts `POST /api/v1/locks/cli-r65-r1/confirm` (`stage="publishing"`):
    // pauses briefly so the test can queue `cli-r65-waiter` and fill the real OS stdout pipe,
    // then shifts the hub clock to leave ~550ms remaining TTL right before confirm completes.
    let confirm_arrived = Arc::new(tokio::sync::Notify::new());
    let confirm_release = Arc::new(tokio::sync::Notify::new());
    let shifted = Arc::new(AtomicBool::new(false));
    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");

    let clock_c = Arc::clone(&clock);
    let arr_c = Arc::clone(&confirm_arrived);
    let rel_c = Arc::clone(&confirm_release);
    let shift_c = Arc::clone(&shifted);
    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let clock_i = Arc::clone(&clock_c);
            let arr_i = Arc::clone(&arr_c);
            let rel_i = Arc::clone(&rel_c);
            let shift_i = Arc::clone(&shift_c);
            tokio::spawn(async move {
                let mut head = Vec::with_capacity(2048);
                let mut byte = [0u8; 1];
                while head.len() < 16 * 1024 {
                    match client_stream.read(&mut byte).await {
                        Ok(0) | Err(_) => return,
                        Ok(_) => {
                            head.push(byte[0]);
                            if head.ends_with(b"\r\n\r\n") {
                                break;
                            }
                        }
                    }
                }
                let head_str = String::from_utf8_lossy(&head);
                let first_line = head_str.lines().next().unwrap_or("");
                let content_len: usize = head_str
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        if k.eq_ignore_ascii_case("content-length") {
                            v.trim().parse().ok()
                        } else {
                            None
                        }
                    })
                    .unwrap_or(0);
                let is_ws = head_str
                    .lines()
                    .any(|l| l.to_ascii_lowercase().starts_with("upgrade: websocket"));
                let mut req_body = Vec::new();
                if !is_ws && content_len > 0 {
                    req_body.resize(content_len, 0);
                    if client_stream.read_exact(&mut req_body).await.is_err() {
                        return;
                    }
                }
                let body_str = String::from_utf8_lossy(&req_body);

                if first_line.starts_with("POST /api/v1/locks/cli-r65-r1/confirm")
                    && body_str.contains("\"publishing\"")
                    && !shift_i.swap(true, Ordering::SeqCst)
                {
                    arr_i.notify_waiters();
                    let _ = tokio::time::timeout(Duration::from_secs(5), rel_i.notified()).await;
                    clock_i.shift_ms(9_450);
                }

                let Ok(mut upstream) = tokio::net::TcpStream::connect(hub_addr).await else {
                    return;
                };
                let forwarded_head: Vec<u8> = if is_ws {
                    head.clone()
                } else {
                    let mut out = String::new();
                    for line in head_str.split("\r\n") {
                        if line.is_empty() || line.to_ascii_lowercase().starts_with("connection:") {
                            continue;
                        }
                        out.push_str(line);
                        out.push_str("\r\n");
                    }
                    out.push_str("Connection: close\r\n\r\n");
                    out.into_bytes()
                };
                if upstream.write_all(&forwarded_head).await.is_err() {
                    return;
                }
                if !req_body.is_empty() && upstream.write_all(&req_body).await.is_err() {
                    return;
                }
                let _ = tokio::io::copy_bidirectional(&mut client_stream, &mut upstream).await;
            });
        }
    });

    let bin = env!("CARGO_BIN_EXE_dot-nexus");
    let mut child = ChildGuard(
        Command::new(bin)
            .args([
                "mcp",
                "--hub",
                &format!("http://{proxy_addr}"),
                "--allow-insecure-http",
                "--worker-id",
                "cli-r65-r1-mcp",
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
    let child_stdout = child.0.stdout.take().expect("child stdout");
    let mut stdout_reader = BufReader::new(child_stdout);

    // 1. Verify stdio bridge is live with a single `ping`.
    writeln!(
        child_stdin,
        r#"{{"jsonrpc":"2.0","id":"cli-ping-init","method":"ping"}}"#
    )
    .expect("write ping");
    child_stdin.flush().expect("flush ping");
    let mut init_line = String::new();
    stdout_reader
        .read_line(&mut init_line)
        .expect("read ping response");
    assert!(init_line.contains("cli-ping-init"));

    // 2. Stop reading stdout and issue `acquire_lock` (`ttl_sec: 10`).
    writeln!(
        child_stdin,
        r#"{{"jsonrpc":"2.0","id":"cli-r65-acq","method":"tools/call","params":{{"name":"acquire_lock","arguments":{{"resource":"cli-r65-r1","ttl_sec":10,"wait_timeout_sec":0}}}}}}"#
    )
    .expect("write acquire_lock");
    child_stdin.flush().expect("flush acquire_lock");

    // Wait until CLI acquired the lock on hub and paused at `confirm(publishing)`.
    tokio::time::timeout(Duration::from_secs(10), confirm_arrived.notified())
        .await
        .expect("confirm(publishing) arrived");

    // Record the CLI's acquired `lease_id` and queue `cli-r65-waiter` behind it.
    let initial_snap = state.lock.list_locks(&admin_actor()).await.expect("list");
    let old_lease_id = initial_snap
        .locks
        .iter()
        .find(|l| l.resource_name == "cli-r65-r1" && l.owner_worker_id == "cli-r65-r1-mcp")
        .map(|l| l.lease_id)
        .expect("cli-r65-r1-mcp owns cli-r65-r1");
    let waiter_acq = state
        .lock
        .acquire_lock(
            &waiter_actor,
            "cli-r65-r1",
            AcquireLockRequest {
                ttl_sec: Some(120),
                wait_timeout_sec: Some(0),
                ..AcquireLockRequest::default()
            },
        )
        .await
        .expect("waiter enqueues");
    assert!(matches!(waiter_acq, AcquireLockResponse::Queued { .. }));

    // 3. Saturate the real OS stdout pipe buffer with unread `tools/list` responses (~84 KiB >
    //    Windows 4 KiB and Linux 64 KiB pipe buffers) BEFORE releasing `confirm(publishing)`.
    for i in 0..24_u32 {
        let _ = writeln!(
            child_stdin,
            r#"{{"jsonrpc":"2.0","id":"fill-{i}","method":"tools/list"}}"#
        );
    }
    let _ = child_stdin.flush();
    tokio::time::sleep(Duration::from_millis(80)).await;

    // 4. Release `confirm(publishing)` with ~550ms remaining TTL so the lock response enters the
    //    blocked stdout writer path, then wait until the hub expires/rolls back the lease and
    //    promotes `cli-r65-waiter`.
    confirm_release.notify_waiters();

    let promoted_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut waiter_promoted = false;
    while tokio::time::Instant::now() < promoted_deadline {
        let snap = state.lock.list_locks(&admin_actor()).await.expect("list");
        if snap
            .locks
            .iter()
            .any(|l| l.resource_name == "cli-r65-r1" && l.owner_worker_id == "cli-r65-waiter")
        {
            waiter_promoted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        waiter_promoted,
        "head waiter MUST be promoted once cli-r65-r1 expires or aborts"
    );

    // 5. NOW resume reading the real OS stdout pipe all the way to EOF (simulating a host that
    //    resumes reading right after hub expiry) and verify the stale `old_lease_id` success line
    //    NEVER completed (`REQ-065 R1`)!
    let mut raw_stdout = Vec::new();
    let drain_res = tokio::task::spawn_blocking(move || {
        let mut s = stdout_reader.into_inner();
        let _ = s.read_to_end(&mut raw_stdout);
        raw_stdout
    });
    drop(child_stdin);

    let exit_deadline = Instant::now() + Duration::from_secs(5);
    let mut exited = None;
    while Instant::now() < exit_deadline {
        if let Some(status) = child.0.try_wait().expect("try_wait") {
            exited = Some(status);
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        exited.is_some(),
        "dot-nexus mcp CLI process must exit promptly after stalled stdout abort"
    );

    let drained_bytes = tokio::time::timeout(Duration::from_secs(5), drain_res)
        .await
        .expect("drain stdout timeout")
        .expect("drain stdout join");
    let drained_text = String::from_utf8_lossy(&drained_bytes);
    let lease_marker = format!("\"lease_id\":{old_lease_id}");
    // Inspect every complete `\n`-terminated NDJSON line emitted by the real CLI process.
    let mut parts = drained_text.split('\n').peekable();
    while let Some(part) = parts.next() {
        let is_complete_line = parts.peek().is_some();
        if is_complete_line
            && part.contains("\"cli-r65-acq\"")
            && (part.contains("\"acquired\"") || part.contains(&lease_marker))
        {
            panic!(
                "stale lease #{old_lease_id} MUST NEVER emit a completed acquired line after OS pipe resumes: {part}"
            );
        }
    }

    proxy_task.abort();
    hub_shutdown.cancel();
    let _ = sweeper_task.await;
    let _ = hub_task.await;
    let _ = std::fs::remove_dir_all(&data_dir);
}
