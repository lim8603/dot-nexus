//! End-to-end integration tests for `dot-nexus mcp` (`nexus-mcp`):
//! - MCP `2025-03-26` JSON-RPC 2.0 over stdio boundary (`id` omitted notification vs explicit `id: null`)
//! - `v0.1` base 10-tool catalog, milestone gating (`R10`), and Admin tool prohibition (`BR-007`)
//! - Live hub REST dispatch via WS-issued `dnx_c_` tokens only (`ADR-002`)
//! - Bounded Wait + FIFO atomic promotion + Fencing Token (`lease_id`) (`ADR-004`)
//! - Immediate orphan `lock_waiters` purge on stdio EOF disconnect (`NFR-006`)
//! - Concurrent `ping` + `notifications/cancelled` while `acquire_lock` is waiting
//! - HTTPS/WSS `--tls-ca` + `--tls-pin` verification and non-loopback plaintext rejection (`R11`).

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use nexus_core::domain::model::HubConfig;
use nexus_core::infra::fs::NexusDataDir;
use nexus_core::infra::store::HubStore;
use nexus_core::infra::tls::{TlsConfig, prepare_tls_runtime};
use nexus_core::{AppState, BoundHubServer, build_router};
use nexus_mcp::{McpServer, McpServerConfig, McpSessionState};
use nexus_protocol::mcp::{
    JSONRPC_ERR_INVALID_PARAMS, JSONRPC_ERR_INVALID_REQUEST, JSONRPC_ERR_METHOD_NOT_FOUND,
    JSONRPC_ERR_PARSE,
};
use nexus_protocol::{ErrorCode, MCP_PROTOCOL_VERSION, SecretToken, new_uuid_v7};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

fn make_temp_dir(prefix: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("{prefix}-{}", new_uuid_v7()));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

struct TestHub {
    addr: SocketAddr,
    admin_token: String,
    worker_token: SecretToken,
    shutdown: CancellationToken,
    task: JoinHandle<()>,
    data_dir: PathBuf,
    ca_pem_path: Option<PathBuf>,
    ca_pin_sha256: Option<String>,
}

impl TestHub {
    async fn start(enable_tls: bool) -> Self {
        let data_dir = make_temp_dir("dot-nexus-mcp-e2e-hub");
        let (tls_server_cfg, ca_pem_path, ca_pin_sha256) = if enable_tls {
            let nexus_dir = NexusDataDir::new(&data_dir);
            let bundle = prepare_tls_runtime(
                &nexus_dir,
                &TlsConfig {
                    enabled: true,
                    cert_path: None,
                    key_path: None,
                    extra_sans: Vec::new(),
                    insecure_http_warning: false,
                },
                "127.0.0.1",
            )
            .expect("prepare local TLS CA")
            .expect("TLS bundle present");
            let ca_pem = bundle.ca_pem.clone().expect("auto local CA PEM");
            let ca_path = data_dir.join("exported_ca.pem");
            std::fs::write(&ca_path, ca_pem).expect("write exported ca.pem");
            let pin = bundle.fingerprint_sha256.clone();
            (Some(bundle.server_config), Some(ca_path), Some(pin))
        } else {
            (None, None, None)
        };

        let store = HubStore::in_memory().expect("in-memory store");
        let (state, _pub) = AppState::with_defaults(
            HubConfig {
                data_dir: data_dir.clone(),
                bind_host: "127.0.0.1".to_owned(),
                auth_enabled: true,
                tls_enabled: enable_tls,
                is_up_mode: true,
                save_tokens: false,
                allow_insecure_http: false,
                ..HubConfig::default()
            },
            store,
        );
        let boot = state.auth.bootstrap().await.expect("bootstrap");
        let admin_token = boot
            .initial_admin_token
            .expect("admin token")
            .expose()
            .to_owned();
        let worker_token = boot.initial_worker_token.expect("worker token");
        let state = Arc::new(state);

        let server = BoundHubServer::bind(
            "127.0.0.1",
            0,
            build_router(Arc::clone(&state)),
            tls_server_cfg,
        )
        .await
        .expect("bind hub");
        let addr = server.local_addr();
        let shutdown = CancellationToken::new();
        let task = {
            let s = shutdown.clone();
            tokio::spawn(async move {
                let _ = server.serve_until(s).await;
            })
        };

        Self {
            addr,
            admin_token,
            worker_token,
            shutdown,
            task,
            data_dir,
            ca_pem_path,
            ca_pin_sha256,
        }
    }

    fn base_url(&self) -> String {
        if self.ca_pem_path.is_some() {
            format!("https://{}", self.addr)
        } else {
            format!("http://{}", self.addr)
        }
    }

    async fn shutdown(self) {
        self.shutdown.cancel();
        let _ = self.task.await;
        let _ = std::fs::remove_dir_all(&self.data_dir);
    }
}

struct McpClientHarness {
    writer: DuplexStream,
    reader: BufReader<DuplexStream>,
    shutdown: CancellationToken,
    server_task: JoinHandle<Result<(), nexus_protocol::DomainError>>,
    session_rx: watch::Receiver<McpSessionState>,
}

impl McpClientHarness {
    async fn spawn(cfg: McpServerConfig) -> Self {
        let server = McpServer::try_new(cfg).expect("valid McpServerConfig");
        let (client_to_server_w, client_to_server_r) = tokio::io::duplex(64 * 1024);
        let (server_to_client_w, server_to_client_r) = tokio::io::duplex(64 * 1024);
        let (obs_tx, obs_rx) = oneshot::channel();
        let shutdown = CancellationToken::new();
        let s_shutdown = shutdown.clone();

        let server_task = tokio::spawn(async move {
            server
                .serve_io(
                    client_to_server_r,
                    server_to_client_w,
                    s_shutdown,
                    Some(obs_tx),
                )
                .await
        });

        let session_rx = obs_rx.await.expect("session observer channel");
        Self {
            writer: client_to_server_w,
            reader: BufReader::new(server_to_client_r),
            shutdown,
            server_task,
            session_rx,
        }
    }

    async fn wait_connected(&mut self) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if self.session_rx.borrow().is_connected() {
                    break;
                }
                self.session_rx.changed().await.expect("session watch");
            }
        })
        .await
        .expect("MCP background WS session connected");
    }

    async fn send_raw_line(&mut self, line: &str) {
        self.writer
            .write_all(line.as_bytes())
            .await
            .expect("write raw line");
        self.writer.write_all(b"\n").await.expect("write newline");
        self.writer.flush().await.expect("flush");
    }

    async fn send_json(&mut self, value: &Value) {
        let encoded = serde_json::to_string(value).expect("encode json");
        self.send_raw_line(&encoded).await;
    }

    async fn recv_json(&mut self) -> Value {
        let mut line = String::new();
        let n = tokio::time::timeout(Duration::from_secs(10), self.reader.read_line(&mut line))
            .await
            .expect("timed out reading JSON-RPC response")
            .expect("read response line");
        assert!(n > 0, "unexpected EOF waiting for JSON-RPC response");
        serde_json::from_str(line.trim()).expect("valid JSON-RPC response JSON")
    }

    async fn call_tool(&mut self, id: Value, name: &str, arguments: Value) -> Value {
        self.send_json(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "tools/call",
            "params": {
                "name": name,
                "arguments": arguments
            }
        }))
        .await;
        self.recv_json().await
    }

    async fn close_stdin_and_join(self) {
        drop(self.writer);
        let res = tokio::time::timeout(Duration::from_secs(5), self.server_task)
            .await
            .expect("MCP server should exit promptly on stdin EOF")
            .expect("join MCP server task");
        res.expect("clean MCP server shutdown");
    }
}

#[tokio::test]
async fn mcp_stdio_protocol_boundaries_and_staged_tool_gating() {
    let hub = TestHub::start(false).await;
    let mut cfg = McpServerConfig::with_defaults(hub.base_url(), "mcp-proto");
    cfg.worker_token = Some(hub.worker_token.clone());

    let mut client = McpClientHarness::spawn(cfg).await;
    client.wait_connected().await;

    // 1. `initialize` preserves integer request id and returns MCP 2025-03-26 metadata.
    client
        .send_json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "clientInfo": { "name": "test-host", "version": "1.0" },
                "capabilities": {}
            }
        }))
        .await;
    let init_resp = client.recv_json().await;
    assert_eq!(init_resp["jsonrpc"], "2.0");
    assert_eq!(init_resp["id"], 1);
    assert_eq!(init_resp["result"]["protocolVersion"], MCP_PROTOCOL_VERSION);
    assert_eq!(init_resp["result"]["serverInfo"]["name"], "dot-nexus");

    // 2. Notification with omitted `id` MUST produce zero response lines; following `ping`
    //    must be the very next line received (`REQ-013 R1`).
    client
        .send_json(&json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        }))
        .await;
    client
        .send_json(&json!({
            "jsonrpc": "2.0",
            "id": "ping-after-notif",
            "method": "ping"
        }))
        .await;
    let ping_resp = client.recv_json().await;
    assert_eq!(ping_resp["id"], "ping-after-notif");
    assert_eq!(ping_resp["result"], json!({}));

    // 3. Explicit `"id": null` MUST be rejected with `-32600 Invalid Request` (never treated as
    //    a notification, `REQ-013 R1`).
    client
        .send_raw_line(r#"{"jsonrpc":"2.0","id":null,"method":"initialize"}"#)
        .await;
    let null_id_resp = client.recv_json().await;
    assert_eq!(null_id_resp["id"], Value::Null);
    assert_eq!(null_id_resp["error"]["code"], JSONRPC_ERR_INVALID_REQUEST);

    // 4. Malformed JSON returns `-32700 Parse error` with explicit `id: null`.
    client.send_raw_line("{malformed-json").await;
    let parse_err_resp = client.recv_json().await;
    assert_eq!(parse_err_resp["id"], Value::Null);
    assert_eq!(parse_err_resp["error"]["code"], JSONRPC_ERR_PARSE);

    // 5. `tools/list` exposes strictly the 10 `v0.1` base tools (`R10`).
    client
        .send_json(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/list"
        }))
        .await;
    let list_resp = client.recv_json().await;
    assert_eq!(list_resp["id"], 2);
    let tool_names: Vec<&str> = list_resp["result"]["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .map(|t| t["name"].as_str().expect("name"))
        .collect();
    assert_eq!(tool_names.len(), 10);
    assert!(tool_names.contains(&"post"));
    assert!(tool_names.contains(&"acquire_lock"));
    assert!(!tool_names.contains(&"list_threads"));
    assert!(!tool_names.contains(&"list_skills"));
    assert!(!tool_names.contains(&"kill_switch"));

    // 6. Future-milestone tools and Admin-forbidden tools return `-32601` (`R10`, `BR-007`).
    for (idx, forbidden) in [
        "list_threads",
        "read_thread",
        "upsert_mission_task",
        "conclude_thread",
        "list_skills",
        "kill_switch",
        "force_release_lock",
        "approve_mission",
        "set_leader",
        "manage_humans",
    ]
    .iter()
    .enumerate()
    {
        let resp = client
            .call_tool(json!(100 + idx), forbidden, json!({}))
            .await;
        assert_eq!(
            resp["error"]["code"], JSONRPC_ERR_METHOD_NOT_FOUND,
            "tool {forbidden} must return -32601"
        );
        assert_eq!(resp["error"]["message"], "ERR_FEATURE_NOT_ENABLED");
    }

    // 7. Invalid arguments / path traversal fail fast with `-32602 Invalid params`.
    let bad_post = client
        .call_tool(
            json!(201),
            "post",
            json!({ "room_id": "../admin", "body_md": "hello" }),
        )
        .await;
    assert_eq!(bad_post["error"]["code"], JSONRPC_ERR_INVALID_PARAMS);

    let bad_wait = client
        .call_tool(
            json!(202),
            "acquire_lock",
            json!({ "resource": "docker", "wait_timeout_sec": 999 }),
        )
        .await;
    assert_eq!(bad_wait["error"]["code"], JSONRPC_ERR_INVALID_PARAMS);

    client.close_stdin_and_join().await;
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_all_ten_base_tools_end_to_end_with_hub() {
    let hub = TestHub::start(false).await;

    let mut cfg_a = McpServerConfig::with_defaults(hub.base_url(), "mcp-alpha");
    cfg_a.worker_token = Some(hub.worker_token.clone());
    let mut cfg_b = McpServerConfig::with_defaults(hub.base_url(), "mcp-beta");
    cfg_b.worker_token = Some(hub.worker_token.clone());

    let mut alpha = McpClientHarness::spawn(cfg_a).await;
    let mut beta = McpClientHarness::spawn(cfg_b).await;
    alpha.wait_connected().await;
    beta.wait_connected().await;

    // 1. `list_rooms`
    let rooms_resp = alpha.call_tool(json!(1), "list_rooms", json!({})).await;
    assert_eq!(rooms_resp["result"]["isError"], false);
    assert!(
        rooms_resp["result"]["structuredContent"]["rooms"]
            .as_array()
            .expect("rooms")
            .iter()
            .any(|r| r["room_id"] == "general")
    );

    // 2. `list_workers`
    let workers_resp = alpha.call_tool(json!(2), "list_workers", json!({})).await;
    assert_eq!(workers_resp["result"]["isError"], false);
    let workers = workers_resp["result"]["structuredContent"]["workers"]
        .as_array()
        .expect("workers");
    assert!(workers.iter().any(|w| w["worker_id"] == "mcp-alpha"
        && w["mode"] == "mcp_only"
        && w["status"] == "idle"));
    assert!(
        workers.iter().any(|w| w["worker_id"] == "mcp-beta"
            && w["mode"] == "mcp_only"
            && w["status"] == "idle")
    );

    // 3. `post` + 4. `read_inbox`
    let post_resp = alpha
        .call_tool(
            json!(3),
            "post",
            json!({ "room_id": "general", "body_md": "Hello from MCP alpha!" }),
        )
        .await;
    assert_eq!(post_resp["result"]["isError"], false);
    let seq_id = post_resp["result"]["structuredContent"]["seq_id"]
        .as_i64()
        .expect("seq_id");
    assert!(seq_id >= 1);

    let inbox_resp = beta
        .call_tool(
            json!(4),
            "read_inbox",
            json!({ "room_id": "general", "after_seq": 0, "limit": 20 }),
        )
        .await;
    assert_eq!(inbox_resp["result"]["isError"], false);
    assert_eq!(
        inbox_resp["result"]["structuredContent"]["latest_seq"],
        seq_id
    );
    assert!(
        inbox_resp["result"]["structuredContent"]["messages"]
            .as_array()
            .expect("messages")
            .iter()
            .any(|m| m["body_md"] == "Hello from MCP alpha!" && m["sender_id"] == "mcp-alpha")
    );

    // 5. `transfer_leader` (non-leader rejected 403 -> Admin assigns alpha -> alpha transfers to beta)
    let denied_xfer = alpha
        .call_tool(
            json!(5),
            "transfer_leader",
            json!({
                "room_id": "general",
                "target_type": "worker",
                "target_id": "mcp-beta",
                "reason": "unauthorized attempt"
            }),
        )
        .await;
    assert_eq!(denied_xfer["result"]["isError"], true);
    assert_eq!(
        denied_xfer["result"]["structuredContent"]["error"]["code"],
        "ERR_NOT_LEADER"
    );

    let http = reqwest::Client::builder().no_proxy().build().expect("http");
    let set_leader = http
        .put(format!(
            "{}/api/v1/admin/rooms/general/leader",
            hub.base_url()
        ))
        .header("authorization", format!("Bearer {}", hub.admin_token))
        .json(&json!({ "leader_type": "worker", "leader_id": "mcp-alpha" }))
        .send()
        .await
        .expect("set leader");
    assert!(set_leader.status().is_success());

    let ok_xfer = alpha
        .call_tool(
            json!(6),
            "transfer_leader",
            json!({
                "room_id": "general",
                "target_type": "worker",
                "target_id": "mcp-beta",
                "reason": "handoff to beta"
            }),
        )
        .await;
    assert_eq!(ok_xfer["result"]["isError"], false);
    assert_eq!(
        ok_xfer["result"]["structuredContent"]["room"]["leader_id"],
        "mcp-beta"
    );

    // 6. `acquire_lock`, 7. `list_locks`, 8. `renew_lock`, 9. `cancel_lock_wait`, 10. `release_lock`
    let acq_a = alpha
        .call_tool(
            json!(7),
            "acquire_lock",
            json!({ "resource": "docker", "reason": "image build", "ttl_sec": 120 }),
        )
        .await;
    assert_eq!(acq_a["result"]["isError"], false);
    assert_eq!(acq_a["result"]["structuredContent"]["status"], "acquired");
    let lease_id = acq_a["result"]["structuredContent"]["lock"]["lease_id"]
        .as_u64()
        .expect("lease_id");
    assert!(lease_id >= 1);

    let list_locks = beta.call_tool(json!(8), "list_locks", json!({})).await;
    assert_eq!(list_locks["result"]["isError"], false);
    assert!(
        list_locks["result"]["structuredContent"]["revision"]
            .as_u64()
            .unwrap_or(0)
            >= 1
    );
    assert!(
        list_locks["result"]["structuredContent"]["locks"]
            .as_array()
            .expect("locks")
            .iter()
            .any(|l| l["resource_name"] == "docker" && l["owner_worker_id"] == "mcp-alpha")
    );

    // Stale lease_id rejected with ERR_STALE_LEASE; non-owner rejected with ERR_NOT_LOCK_OWNER.
    let stale_renew = alpha
        .call_tool(
            json!(9),
            "renew_lock",
            json!({ "resource": "docker", "lease_id": lease_id + 99, "ttl_sec": 180 }),
        )
        .await;
    assert_eq!(stale_renew["result"]["isError"], true);
    assert_eq!(
        stale_renew["result"]["structuredContent"]["error"]["code"],
        "ERR_STALE_LEASE"
    );

    let non_owner_release = beta
        .call_tool(
            json!(10),
            "release_lock",
            json!({ "resource": "docker", "lease_id": lease_id }),
        )
        .await;
    assert_eq!(non_owner_release["result"]["isError"], true);
    assert_eq!(
        non_owner_release["result"]["structuredContent"]["error"]["code"],
        "ERR_NOT_LOCK_OWNER"
    );

    let ok_renew = alpha
        .call_tool(
            json!(11),
            "renew_lock",
            json!({ "resource": "docker", "lease_id": lease_id, "ttl_sec": 240 }),
        )
        .await;
    assert_eq!(ok_renew["result"]["isError"], false);
    assert_eq!(
        ok_renew["result"]["structuredContent"]["lock"]["lease_id"],
        lease_id
    );

    // Beta queues non-blocking (`wait_timeout_sec = 0`), then cancels wait voluntarily.
    let q_b = beta
        .call_tool(
            json!(12),
            "acquire_lock",
            json!({ "resource": "docker", "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(q_b["result"]["isError"], false);
    assert_eq!(q_b["result"]["structuredContent"]["status"], "queued");
    assert_eq!(q_b["result"]["structuredContent"]["position"], 1);

    let cancel_b = beta
        .call_tool(
            json!(13),
            "cancel_lock_wait",
            json!({ "resource": "docker" }),
        )
        .await;
    assert_eq!(cancel_b["result"]["isError"], false);
    assert_eq!(cancel_b["result"]["structuredContent"]["cancelled"], true);

    let rel_a = alpha
        .call_tool(
            json!(14),
            "release_lock",
            json!({ "resource": "docker", "lease_id": lease_id }),
        )
        .await;
    assert_eq!(rel_a["result"]["isError"], false);
    assert_eq!(rel_a["result"]["structuredContent"]["released"], true);

    alpha.close_stdin_and_join().await;
    beta.close_stdin_and_join().await;
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_bounded_wait_fifo_promotion_and_parallel_ping_with_cancellation() {
    let hub = TestHub::start(false).await;

    let mut cfg_a = McpServerConfig::with_defaults(hub.base_url(), "mcp-holder");
    cfg_a.worker_token = Some(hub.worker_token.clone());
    let mut cfg_b = McpServerConfig::with_defaults(hub.base_url(), "mcp-waiter");
    cfg_b.worker_token = Some(hub.worker_token.clone());

    let mut holder = McpClientHarness::spawn(cfg_a).await;
    let mut waiter = McpClientHarness::spawn(cfg_b).await;
    holder.wait_connected().await;
    waiter.wait_connected().await;

    // 1. Holder acquires `gpu-slot`.
    let acq_h = holder
        .call_tool(
            json!(1),
            "acquire_lock",
            json!({ "resource": "gpu-slot", "ttl_sec": 120 }),
        )
        .await;
    let lease_1 = acq_h["result"]["structuredContent"]["lock"]["lease_id"]
        .as_u64()
        .expect("lease_1");

    // 2. Waiter starts a 10s Bounded Wait `acquire_lock` on `gpu-slot`.
    waiter
        .send_json(&json!({
            "jsonrpc": "2.0",
            "id": "wait-acq-1",
            "method": "tools/call",
            "params": {
                "name": "acquire_lock",
                "arguments": { "resource": "gpu-slot", "wait_timeout_sec": 10 }
            }
        }))
        .await;

    // While `wait-acq-1` is blocked inside Bounded Wait, sending `ping` on the same stdio stream
    // MUST return immediately without waiting 10 seconds!
    waiter
        .send_json(&json!({
            "jsonrpc": "2.0",
            "id": "ping-during-wait",
            "method": "ping"
        }))
        .await;
    let ping_resp = waiter.recv_json().await;
    assert_eq!(ping_resp["id"], "ping-during-wait");
    assert_eq!(ping_resp["result"], json!({}));

    // Wait deterministically until the hub has registered `mcp-waiter` in `lock_waiters` before
    // `mcp-holder` releases the lock.
    let queue_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut queued_visible = false;
    while tokio::time::Instant::now() < queue_deadline {
        let locks = holder.call_tool(json!(99), "list_locks", json!({})).await;
        if locks["result"]["structuredContent"]["waiters"]
            .as_array()
            .is_some_and(|w| w.iter().any(|entry| entry["worker_id"] == "mcp-waiter"))
        {
            queued_visible = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        queued_visible,
        "mcp-waiter must be queued before holder releases"
    );

    // 3. Holder releases `gpu-slot` -> hub atomically promotes `mcp-waiter` with fresh `lease_2`.
    let rel_h = holder
        .call_tool(
            json!(2),
            "release_lock",
            json!({ "resource": "gpu-slot", "lease_id": lease_1 }),
        )
        .await;
    assert_eq!(rel_h["result"]["isError"], false);
    assert_eq!(
        rel_h["result"]["structuredContent"]["promoted_worker_id"],
        "mcp-waiter"
    );
    let promoted_lease = rel_h["result"]["structuredContent"]["promoted_lease_id"]
        .as_u64()
        .expect("promoted_lease_id");
    assert!(promoted_lease > lease_1);

    // 4. Waiter's Bounded Wait immediately returns `acquired` with matching `promoted_lease`.
    let acq_w = waiter.recv_json().await;
    assert_eq!(acq_w["id"], "wait-acq-1");
    assert_eq!(acq_w["result"]["isError"], false);
    assert_eq!(acq_w["result"]["structuredContent"]["status"], "acquired");
    assert_eq!(
        acq_w["result"]["structuredContent"]["lock"]["lease_id"],
        promoted_lease
    );

    // 5. Holder cannot release using stale `lease_1`.
    let stale_rel = holder
        .call_tool(
            json!(3),
            "release_lock",
            json!({ "resource": "gpu-slot", "lease_id": lease_1 }),
        )
        .await;
    assert_eq!(stale_rel["result"]["isError"], true);

    // 6. Now `mcp-holder` starts a 30s Bounded Wait and cancels it via `notifications/cancelled`
    //    -> cancelled request emits NO response and subsequent `ping` succeeds immediately.
    holder
        .send_json(&json!({
            "jsonrpc": "2.0",
            "id": "cancel-me-1",
            "method": "tools/call",
            "params": {
                "name": "acquire_lock",
                "arguments": { "resource": "gpu-slot", "wait_timeout_sec": 30 }
            }
        }))
        .await;
    let cancel_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < cancel_deadline {
        let locks = waiter.call_tool(json!(101), "list_locks", json!({})).await;
        if locks["result"]["structuredContent"]["waiters"]
            .as_array()
            .is_some_and(|w| w.iter().any(|entry| entry["worker_id"] == "mcp-holder"))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    holder
        .send_json(&json!({
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": { "requestId": "cancel-me-1", "reason": "client cancelled" }
        }))
        .await;
    holder
        .send_json(&json!({
            "jsonrpc": "2.0",
            "id": "ping-after-cancel",
            "method": "ping"
        }))
        .await;
    let post_cancel_ping = holder.recv_json().await;
    assert_eq!(post_cancel_ping["id"], "ping-after-cancel");
    assert_eq!(post_cancel_ping["result"], json!({}));

    holder.close_stdin_and_join().await;
    waiter.close_stdin_and_join().await;
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_stdio_eof_closes_ws_and_purges_orphan_lock_waiter() {
    let hub = TestHub::start(false).await;

    let mut cfg_a = McpServerConfig::with_defaults(hub.base_url(), "mcp-owner");
    cfg_a.worker_token = Some(hub.worker_token.clone());
    let mut cfg_b = McpServerConfig::with_defaults(hub.base_url(), "mcp-orphan");
    cfg_b.worker_token = Some(hub.worker_token.clone());

    let mut owner = McpClientHarness::spawn(cfg_a).await;
    let mut orphan = McpClientHarness::spawn(cfg_b).await;
    owner.wait_connected().await;
    orphan.wait_connected().await;

    let acq_o = owner
        .call_tool(
            json!(1),
            "acquire_lock",
            json!({ "resource": "deploy-db", "ttl_sec": 120 }),
        )
        .await;
    assert_eq!(acq_o["result"]["structuredContent"]["status"], "acquired");

    // `mcp-orphan` starts a long 60s Bounded Wait on `deploy-db`.
    orphan
        .send_json(&json!({
            "jsonrpc": "2.0",
            "id": "orphan-wait",
            "method": "tools/call",
            "params": {
                "name": "acquire_lock",
                "arguments": { "resource": "deploy-db", "wait_timeout_sec": 60 }
            }
        }))
        .await;

    // Wait until hub shows `mcp-orphan` queued in `waiters`.
    let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut saw_waiter = false;
    while tokio::time::Instant::now() < wait_deadline {
        let locks = owner.call_tool(json!(2), "list_locks", json!({})).await;
        if locks["result"]["structuredContent"]["waiters"]
            .as_array()
            .is_some_and(|w| w.iter().any(|entry| entry["worker_id"] == "mcp-orphan"))
        {
            saw_waiter = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    assert!(
        saw_waiter,
        "mcp-orphan must appear in hub FIFO lock_waiters"
    );

    // Simulate MCP host closing stdin (EOF): `mcp-orphan` MUST immediately cancel the in-flight
    // 60s Bounded Wait, close its background WS /ws/worker session, and cause the hub to purge
    // the orphaned FIFO waiter automatically (`ADR-004`, `NFR-006`).
    orphan.close_stdin_and_join().await;

    let purge_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut purged = false;
    while tokio::time::Instant::now() < purge_deadline {
        let locks = owner.call_tool(json!(3), "list_locks", json!({})).await;
        let still_present = locks["result"]["structuredContent"]["waiters"]
            .as_array()
            .is_some_and(|w| w.iter().any(|entry| entry["worker_id"] == "mcp-orphan"));
        if !still_present {
            purged = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    assert!(
        purged,
        "hub MUST automatically purge orphaned FIFO waiter once MCP stdio EOF closes WS"
    );

    owner.close_stdin_and_join().await;
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_tls_ca_and_pin_work_over_https_wss_and_non_loopback_plaintext_is_rejected() {
    // 1. Plaintext HTTP/WS to non-loopback host MUST be rejected unless `--allow-insecure-http`.
    let plain_lan = McpServerConfig::with_defaults("http://192.168.1.99:7700", "mcp-lan");
    let err = McpServer::try_new(plain_lan)
        .expect_err("plaintext non-loopback MCP hub URL must be rejected");
    assert_eq!(err.code, ErrorCode::ErrValidation);

    // 2. HTTPS/WSS hub with auto-generated local CA: both `--tls-ca` AND `--tls-pin` verified
    //    identically on WS /ws/worker AND HTTP REST calls (`R11`).
    let hub = TestHub::start(true).await;
    let mut cfg = McpServerConfig::with_defaults(hub.base_url(), "mcp-tls");
    cfg.worker_token = Some(hub.worker_token.clone());
    cfg.tls_ca = hub.ca_pem_path.clone();
    cfg.tls_pin = hub.ca_pin_sha256.clone();

    let mut client = McpClientHarness::spawn(cfg).await;
    client.wait_connected().await;

    let rooms = client.call_tool(json!(1), "list_rooms", json!({})).await;
    assert_eq!(rooms["result"]["isError"], false);
    assert!(
        rooms["result"]["structuredContent"]["rooms"]
            .as_array()
            .expect("rooms")
            .iter()
            .any(|r| r["room_id"] == "general")
    );

    client.close_stdin_and_join().await;

    // 3. Mismatched `--tls-pin` MUST refuse connection (never establish `dnx_c_`).
    let mut bad_pin_cfg = McpServerConfig::with_defaults(hub.base_url(), "mcp-bad-pin");
    bad_pin_cfg.worker_token = Some(hub.worker_token.clone());
    bad_pin_cfg.tls_ca = hub.ca_pem_path.clone();
    bad_pin_cfg.tls_pin = Some("0".repeat(64));
    bad_pin_cfg.session_ready_timeout = Duration::from_millis(600);

    let mut bad_client = McpClientHarness::spawn(bad_pin_cfg).await;
    let bad_res = bad_client
        .call_tool(json!(1), "list_rooms", json!({}))
        .await;
    assert_eq!(
        bad_res["result"]["isError"], true,
        "mismatched --tls-pin must fail hub connection"
    );
    bad_client.shutdown.cancel();
    bad_client.close_stdin_and_join().await;

    hub.shutdown().await;
}
