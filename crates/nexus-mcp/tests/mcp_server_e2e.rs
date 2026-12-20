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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use nexus_core::domain::model::HubConfig;
use nexus_core::infra::fs::NexusDataDir;
use nexus_core::infra::store::{HubStore, map_sqlite_error};
use nexus_core::infra::tls::{TlsConfig, prepare_tls_runtime};
use nexus_core::ports::{BroadcastEventPublisher, Clock, OffsetClock, SystemClock};
use nexus_core::{AppState, BoundHubServer, build_router};
use nexus_mcp::{JSONRPC_ERR_SERVER_OVERLOADED, McpServer, McpServerConfig, McpSessionState};
use nexus_protocol::mcp::{
    JSONRPC_ERR_INVALID_PARAMS, JSONRPC_ERR_INVALID_REQUEST, JSONRPC_ERR_METHOD_NOT_FOUND,
    JSONRPC_ERR_PARSE,
};
use nexus_protocol::ws::{UiServerFrame, WorkerRegisteredPayload, WorkerServerFrame};
use nexus_protocol::{
    ErrorCode, KillSwitchStateDto, MCP_PROTOCOL_VERSION, SecretToken, new_uuid_v7,
};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, DuplexStream};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_util::sync::CancellationToken;

fn make_temp_dir(prefix: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("{prefix}-{}", new_uuid_v7()));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

struct TestHub {
    addr: SocketAddr,
    state: Arc<AppState>,
    store: Arc<HubStore>,
    admin_token: String,
    worker_token: SecretToken,
    shutdown: CancellationToken,
    task: JoinHandle<()>,
    sweeper_task: JoinHandle<()>,
    data_dir: PathBuf,
    ca_pem_path: Option<PathBuf>,
    ca_pin_sha256: Option<String>,
}

impl TestHub {
    async fn start(enable_tls: bool) -> Self {
        Self::start_with_publishing_grace(enable_tls, 5).await
    }

    async fn start_with_publishing_grace(enable_tls: bool, lock_publishing_grace_sec: u64) -> Self {
        Self::start_with_clock_and_grace(
            enable_tls,
            lock_publishing_grace_sec,
            Arc::new(SystemClock),
        )
        .await
    }

    async fn start_with_clock_and_grace(
        enable_tls: bool,
        lock_publishing_grace_sec: u64,
        clock: Arc<dyn Clock>,
    ) -> Self {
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

        let store = Arc::new(HubStore::in_memory().expect("in-memory store"));
        let events = Arc::new(BroadcastEventPublisher::new(256));
        let state = AppState::new(
            HubConfig {
                data_dir: data_dir.clone(),
                bind_host: "127.0.0.1".to_owned(),
                auth_enabled: true,
                tls_enabled: enable_tls,
                is_up_mode: true,
                save_tokens: false,
                allow_insecure_http: false,
                lock_publishing_grace_sec,
                ..HubConfig::default()
            },
            Arc::clone(&store),
            clock,
            events,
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
        let sweeper_task = state.lock.spawn_expiry_sweeper(shutdown.clone());
        let task = {
            let s = shutdown.clone();
            tokio::spawn(async move {
                let _ = server.serve_until(s).await;
            })
        };

        Self {
            addr,
            state,
            store,
            admin_token,
            worker_token,
            shutdown,
            task,
            sweeper_task,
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
        let _ = self.sweeper_task.await;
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
    cfg.active_gate = nexus_protocol::mcp::McpMilestoneGate::V0_1Base;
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
async fn mission_checklist_is_shared_by_rest_and_mcp() {
    let hub = TestHub::start(false).await;
    hub.store
        .write(|tx| {
            tx.execute_batch(
                "INSERT INTO threads (thread_id, room_id, kind, status, max_turns,
                                      created_by, created_at, updated_at)
                 SELECT id, 'general', 'mission', 'planning', 3, human_id,
                        '2026-12-19T00:00:00Z', '2026-12-19T00:00:00Z'
                 FROM humans CROSS JOIN (SELECT 'mission-a' AS id UNION ALL SELECT 'mission-b')
                 WHERE role = 'admin';
                 INSERT INTO mission_tasks (task_id, thread_id, seq, task_revision, title,
                                            status, created_at, updated_at)
                 VALUES ('report', 'mission-a', 2, 1, 'Write report', 'todo', 'now', 'now'),
                        ('verify', 'mission-a', 1, 3, 'Verify inputs', 'blocked', 'now', 'now'),
                        ('other', 'mission-b', 1, 1, 'Other mission', 'todo', 'now', 'now');",
            )
            .map_err(map_sqlite_error)
        })
        .await
        .unwrap();

    let rest: nexus_protocol::ThreadDetailResponse = reqwest::Client::new()
        .get(format!("{}/api/v1/threads/mission-a", hub.base_url()))
        .bearer_auth(&hub.admin_token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rest.tasks.len(), 2);
    assert_eq!(rest.tasks[0].task_id, "verify");
    assert_eq!(rest.tasks[0].task_revision, 3);
    assert_eq!(
        rest.tasks[0].status,
        nexus_protocol::MissionTaskStatus::Blocked
    );
    assert_eq!(rest.tasks[1].task_id, "report");

    let mut cfg = McpServerConfig::with_defaults(hub.base_url(), "mission-reader");
    cfg.worker_token = Some(hub.worker_token.clone());
    let mut worker = McpClientHarness::spawn(cfg).await;
    worker.wait_connected().await;
    let listed = worker
        .call_tool(
            json!(1),
            "list_threads",
            json!({ "room_id": "general", "status": "planning" }),
        )
        .await;
    let threads = listed["result"]["structuredContent"]["threads"]
        .as_array()
        .unwrap();
    assert_eq!(threads.len(), 2);
    assert!(
        threads
            .iter()
            .any(|t| t["thread_id"] == "mission-a" && t["kind"] == "mission")
    );
    let read = worker
        .call_tool(json!(2), "read_thread", json!({ "thread_id": "mission-a" }))
        .await;
    assert_eq!(
        read["result"]["structuredContent"]["tasks"],
        serde_json::to_value(&rest.tasks).unwrap()
    );
    worker.close_stdin_and_join().await;
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_mission_task_completion_uses_the_same_run_evidence_as_rest() {
    let hub = TestHub::start(false).await;
    let mut cfg = McpServerConfig::with_defaults(hub.base_url(), "mission-chair");
    cfg.worker_token = Some(hub.worker_token.clone());
    let mut moderator = McpClientHarness::spawn(cfg).await;
    moderator.wait_connected().await;
    let mut cfg = McpServerConfig::with_defaults(hub.base_url(), "mission-peer");
    cfg.worker_token = Some(hub.worker_token.clone());
    let mut peer = McpClientHarness::spawn(cfg).await;
    peer.wait_connected().await;

    hub.store.write(|tx| {
        tx.execute_batch(
            "INSERT INTO threads (thread_id, room_id, kind, status, moderator_type, moderator_id,
                                  max_turns, used_turns, plan_version, approved_plan_version,
                                  approved_by_human_id, approved_at, deadline_at, created_by,
                                  created_at, updated_at)
             SELECT 'mission-proof', 'general', 'mission', 'executing', 'worker', 'mission-peer',
                    20, 1, 1, 1, human_id, '2026-12-19T00:00:00.000Z', strftime('%Y-%m-%dT%H:%M:%fZ','now','+1 hour'),
                    human_id, 'now', 'now' FROM humans WHERE role='admin';
             INSERT INTO thread_participants (thread_id, worker_id, role, joined_at)
             VALUES ('mission-proof','mission-chair','participant','now'),
                    ('mission-proof','mission-peer','moderator','now');
             INSERT INTO mission_tasks (task_id, thread_id, seq, task_revision, title, status, created_at, updated_at)
             VALUES ('check-proof','mission-proof',1,2,'Review output','blocked','now','now');
             INSERT INTO messages (message_id, room_id, thread_id, sender_type, sender_id, body_md, created_at)
             VALUES ('proof-output','general','mission-proof','worker','mission-chair','Verified output.','2026-12-19T00:00:01.000Z');
             INSERT INTO worker_runs (run_id, worker_id, generation, adapter_kind, model_id, room_id,
                     thread_id, result_message_id, trigger_kind, mission_phase, mission_task_id, mission_task_revision,
                     mission_task_outcome, origin_actor_type, status, created_at)
             SELECT run, 'mission-chair', 1, 'codex', 'proof-model', 'general', 'mission-proof',
                    CASE WHEN run='valid-proof' THEN 'proof-output' END,
                    'mission', 'executing', 'check-proof', revision, outcome, 'orchestrator', 'succeeded', 'now'
             FROM (SELECT 'blocked-proof' AS run, 2 AS revision, 'blocked' AS outcome
                   UNION ALL SELECT 'unfinished-proof', 2, 'in_progress'
                   UNION ALL SELECT 'invalid-proof', 2, 'invalid'
                   UNION ALL SELECT 'empty-proof', 2, NULL
                   UNION ALL SELECT 'stale-proof', 1, 'done'
                   UNION ALL SELECT 'valid-proof', 2, 'done');",
        ).map_err(map_sqlite_error)
    }).await.unwrap();

    let delegation: nexus_protocol::MissionThreadResponse = reqwest::Client::new()
        .put(format!(
            "{}/api/v1/threads/mission-proof/moderator",
            hub.base_url()
        ))
        .bearer_auth(&hub.admin_token)
        .json(&json!({"moderator_id": "mission-chair", "resume": false}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        delegation.thread.summary.moderator_id.as_deref(),
        Some("mission-chair")
    );
    assert_eq!(delegation.thread.summary.approved_plan_version, Some(1));
    assert!(delegation.thread.summary.approved_at.is_some());

    let done_args = |run_id: &str| {
        json!({
            "thread_id": "mission-proof", "task_id": "check-proof", "title": "Review output",
            "status": "done", "completed_run_id": run_id
        })
    };
    let forbidden = peer
        .call_tool(json!(1), "upsert_mission_task", done_args("valid-proof"))
        .await;
    assert_eq!(
        forbidden["result"]["structuredContent"]["error"]["code"],
        "ERR_NOT_LEADER"
    );
    for (slot, run_id) in [
        "blocked-proof",
        "unfinished-proof",
        "invalid-proof",
        "empty-proof",
    ]
    .into_iter()
    .enumerate()
    {
        let result = moderator
            .call_tool(json!(10 + slot), "upsert_mission_task", done_args(run_id))
            .await;
        assert_eq!(
            result["result"]["structuredContent"]["error"]["code"],
            "ERR_RUN_OUTCOME_NOT_DONE"
        );
    }
    let stale = moderator
        .call_tool(json!(15), "upsert_mission_task", done_args("stale-proof"))
        .await;
    assert_eq!(
        stale["result"]["structuredContent"]["error"]["code"],
        "ERR_STALE_TASK_REVISION"
    );
    let success = moderator
        .call_tool(json!(16), "upsert_mission_task", done_args("valid-proof"))
        .await;
    assert_eq!(success["result"]["isError"], false, "{success}");
    assert_eq!(
        success["result"]["structuredContent"]["task"]["completed_run_id"],
        "valid-proof"
    );
    assert_eq!(
        success["result"]["structuredContent"]["task"]["result_message_id"],
        "proof-output"
    );
    let duplicate = moderator
        .call_tool(json!(17), "upsert_mission_task", done_args("valid-proof"))
        .await;
    assert_eq!(
        duplicate["result"]["structuredContent"],
        success["result"]["structuredContent"]
    );
    let credit = hub.store.read(|conn| {
        conn.query_row(
            "SELECT completed_by_worker_id, completed_model_id FROM mission_tasks WHERE task_id='check-proof'",
            [], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        ).map_err(map_sqlite_error)
    }).await.unwrap();
    assert_eq!(
        credit,
        ("mission-chair".to_owned(), "proof-model".to_owned())
    );

    peer.close_stdin_and_join().await;
    moderator.close_stdin_and_join().await;
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_conclude_thread_is_mission_chair_only_and_idempotent() {
    let hub = TestHub::start(false).await;
    let mut chair_cfg = McpServerConfig::with_defaults(hub.base_url(), "conclude-chair");
    chair_cfg.worker_token = Some(hub.worker_token.clone());
    let mut chair = McpClientHarness::spawn(chair_cfg).await;
    chair.wait_connected().await;
    let mut peer_cfg = McpServerConfig::with_defaults(hub.base_url(), "conclude-peer");
    peer_cfg.worker_token = Some(hub.worker_token.clone());
    let mut peer = McpClientHarness::spawn(peer_cfg).await;
    peer.wait_connected().await;

    hub.store
        .write(|tx| {
            tx.execute_batch(
                "INSERT INTO threads (thread_id, room_id, kind, status, moderator_type, moderator_id,
                                      max_turns, used_turns, deadline_at, created_by, created_at, updated_at)
                 SELECT 'mission-conclude', 'general', 'mission', 'summarizing', 'worker', 'conclude-chair',
                        5, 3, strftime('%Y-%m-%dT%H:%M:%fZ','now','+1 hour'), human_id, 'now',
                        strftime('%Y-%m-%dT%H:%M:%fZ','now') FROM humans WHERE role='admin';
                 INSERT INTO thread_participants (thread_id, worker_id, role, joined_at)
                 VALUES ('mission-conclude','conclude-chair','moderator','now'),
                        ('mission-conclude','conclude-peer','participant','now');
                 INSERT INTO mission_tasks (task_id, thread_id, seq, title, status, created_at, updated_at)
                 VALUES ('review','mission-conclude',1,'Review output','cancelled','now','now');",
            )
            .map_err(map_sqlite_error)
        })
        .await
        .unwrap();

    let arguments = |conclusion: &str| {
        json!({
            "thread_id": "mission-conclude", "summary_md": "Reviewed everything",
            "consensus_md": "No disagreement", "conclusion_md": conclusion
        })
    };
    let missing_conclusion = chair
        .call_tool(
            json!(1),
            "conclude_thread",
            json!({ "thread_id": "mission-conclude", "summary_md": "Only a summary" }),
        )
        .await;
    assert_eq!(
        missing_conclusion["error"]["code"],
        JSONRPC_ERR_INVALID_PARAMS
    );

    let forbidden = peer
        .call_tool(json!(2), "conclude_thread", arguments("Peer decision"))
        .await;
    assert_eq!(forbidden["result"]["isError"], true);
    assert_eq!(
        forbidden["result"]["structuredContent"]["error"]["code"],
        "ERR_NOT_LEADER"
    );

    let success = chair
        .call_tool(json!(3), "conclude_thread", arguments("Ship the process"))
        .await;
    assert_eq!(success["result"]["isError"], false, "{success}");
    let result = &success["result"]["structuredContent"];
    assert_eq!(result["thread"]["status"], "completed");
    assert_eq!(result["thread"]["conclusion_fallback"], false);
    let pin = result["conclusion_message_id"].as_str().unwrap().to_owned();
    assert_eq!(result["thread"]["conclusion_message_id"], pin);

    let repeated = chair
        .call_tool(json!(4), "conclude_thread", arguments("A different answer"))
        .await;
    assert_eq!(repeated["result"]["isError"], false, "{repeated}");
    assert_eq!(
        repeated["result"]["structuredContent"]["conclusion_message_id"],
        pin
    );

    let stored = hub
        .store
        .read(|conn| {
            conn.query_row(
                "SELECT COUNT(*), MIN(sender_id), MIN(body_md) FROM messages
                 WHERE thread_id='mission-conclude' AND kind='conclusion'",
                [],
                |row| {
                    Ok((
                        row.get::<_, u32>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                },
            )
            .map_err(map_sqlite_error)
        })
        .await
        .unwrap();
    assert_eq!(stored.0, 1);
    assert_eq!(stored.1, "conclude-chair");
    assert!(stored.2.contains("Ship the process"));

    peer.close_stdin_and_join().await;
    chair.close_stdin_and_join().await;
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_late_conclusion_answers_the_same_whether_the_timer_ran_first() {
    let hub = TestHub::start(false).await;
    let mut chair_cfg = McpServerConfig::with_defaults(hub.base_url(), "conclude-chair");
    chair_cfg.worker_token = Some(hub.worker_token.clone());
    let mut chair = McpClientHarness::spawn(chair_cfg).await;
    chair.wait_connected().await;

    // The request reaches the expired mission first when the timers are paused.
    hub.state.orchestrator.pause_timers_for_test(true);
    tokio::time::sleep(Duration::from_millis(400)).await;
    hub.store
        .write(|tx| {
            tx.execute_batch(
                "INSERT INTO threads (thread_id, room_id, kind, status, moderator_type, moderator_id,
                                      max_turns, used_turns, deadline_at, created_by, created_at, updated_at)
                 SELECT id, 'general', 'mission', 'summarizing', 'worker', 'conclude-chair',
                        5, 3, '2000-01-01T00:00:00.000Z', human_id, 'now',
                        strftime('%Y-%m-%dT%H:%M:%fZ','now')
                 FROM humans CROSS JOIN (SELECT 'late-request-first' AS id UNION ALL SELECT 'late-timer-first')
                 WHERE role='admin';",
            )
            .map_err(map_sqlite_error)
        })
        .await
        .unwrap();
    let arguments = |thread: &str| {
        json!({
            "thread_id": thread, "summary_md": "Reviewed everything",
            "conclusion_md": "Too late to count"
        })
    };
    let request_first = chair
        .call_tool(json!(1), "conclude_thread", arguments("late-request-first"))
        .await;

    // Now let the timer end the other mission before its request arrives.
    hub.state.orchestrator.pause_timers_for_test(false);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status: String = hub
                .store
                .read(|conn| {
                    conn.query_row(
                        "SELECT status FROM threads WHERE thread_id='late-timer-first'",
                        [],
                        |row| row.get(0),
                    )
                    .map_err(map_sqlite_error)
                })
                .await
                .unwrap();
            if status == "timed_out" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the timer must time the mission out");
    let timer_first = chair
        .call_tool(json!(2), "conclude_thread", arguments("late-timer-first"))
        .await;

    for response in [&request_first, &timer_first] {
        assert_eq!(response["result"]["isError"], false, "{response}");
        let result = &response["result"]["structuredContent"];
        assert_eq!(result["thread"]["status"], "timed_out");
        assert!(result["conclusion_message_id"].is_null());
        assert!(result["thread"]["conclusion_message_id"].is_null());
    }
    let stored: u32 = hub
        .store
        .read(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM messages WHERE kind='conclusion'",
                [],
                |row| row.get(0),
            )
            .map_err(map_sqlite_error)
        })
        .await
        .unwrap();
    assert_eq!(stored, 0);

    chair.close_stdin_and_join().await;
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_parallel_ask_tools_hide_peer_replies_until_all_workers_answer() {
    let hub = TestHub::start(false).await;
    let mut request = format!("ws://{}/ws/ui", hub.addr)
        .into_client_request()
        .unwrap();
    request.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", hub.admin_token).parse().unwrap(),
    );
    let (mut ui, _) = tokio_tungstenite::connect_async(request).await.unwrap();
    let mut first = McpServerConfig::with_defaults(hub.base_url(), "ask-first");
    first.worker_token = Some(hub.worker_token.clone());
    let mut second = McpServerConfig::with_defaults(hub.base_url(), "ask-second");
    second.worker_token = Some(hub.worker_token.clone());
    let mut first = McpClientHarness::spawn(first).await;
    let mut second = McpClientHarness::spawn(second).await;
    first.wait_connected().await;
    second.wait_connected().await;

    first
        .send_json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
        .await;
    let tools = first.recv_json().await;
    let tools = tools["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 14);
    assert!(tools.iter().any(|tool| tool["name"] == "read_thread"));
    assert!(
        tools
            .iter()
            .any(|tool| tool["name"] == "upsert_mission_task")
    );
    assert!(tools.iter().any(|tool| tool["name"] == "conclude_thread"));
    assert!(!tools.iter().any(|tool| tool["name"] == "list_skills"));

    let client = reqwest::Client::new();
    let created: nexus_protocol::CreateThreadResponse = client
        .post(format!("{}/api/v1/rooms/general/threads", hub.base_url()))
        .bearer_auth(&hub.admin_token)
        .json(&json!({ "kind": "parallel_ask", "prompt_md": "Question for both workers" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = created.thread.summary.thread_id;

    let listed = second
        .call_tool(
            json!(2),
            "list_threads",
            json!({ "room_id": "general", "status": "open" }),
        )
        .await;
    assert_eq!(
        listed["result"]["structuredContent"]["threads"][0]["thread_id"],
        id
    );
    let answer = first
        .call_tool(
            json!(3),
            "post",
            json!({ "room_id": "general", "thread_id": id, "body_md": "First private reply" }),
        )
        .await;
    assert_eq!(answer["result"]["isError"], false);
    let thread = second
        .call_tool(json!(4), "read_thread", json!({ "thread_id": id }))
        .await;
    let detail = &thread["result"]["structuredContent"];
    assert_eq!(
        detail["root_message"]["body_md"],
        "Question for both workers"
    );
    assert_eq!(detail["messages"], json!([]));
    let inbox = second
        .call_tool(
            json!(5),
            "read_inbox",
            json!({ "room_id": "general", "thread_id": id }),
        )
        .await;
    assert_eq!(inbox["result"]["structuredContent"]["messages"], json!([]));

    let answer = second
        .call_tool(
            json!(6),
            "post",
            json!({ "room_id": "general", "thread_id": id, "body_md": "Second private reply" }),
        )
        .await;
    assert_eq!(answer["result"]["isError"], false);
    let thread = second
        .call_tool(json!(7), "read_thread", json!({ "thread_id": id }))
        .await;
    let detail = &thread["result"]["structuredContent"];
    assert_eq!(detail["thread"]["status"], "completed");
    assert_eq!(detail["messages"][0]["body_md"], "First private reply");
    assert_eq!(detail["messages"][1]["body_md"], "Second private reply");
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut last_run_published = false;
        while let Some(frame) = ui.next().await {
            if let WsMessage::Text(text) = frame.unwrap() {
                match serde_json::from_str::<UiServerFrame>(&text).unwrap() {
                    UiServerFrame::WorkerRunUpdated(run)
                        if run.thread_id.as_deref() == Some(id.as_str())
                            && run.worker_id == "ask-second"
                            && run.status == nexus_protocol::WorkerRunStatus::Succeeded =>
                    {
                        last_run_published = true;
                    }
                    UiServerFrame::ThreadUpdated(thread) if thread.thread_id == id => {
                        assert!(last_run_published);
                        assert_eq!(thread.status, nexus_protocol::ThreadStatus::Completed);
                        return;
                    }
                    _ => {}
                }
            }
        }
        panic!("UI socket closed before publishing MCP thread completion");
    })
    .await
    .expect("missing thread completion event for the last MCP answer");

    ui.close(None).await.unwrap();
    first.close_stdin_and_join().await;
    second.close_stdin_and_join().await;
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

// ---------------------------------------------------------------------------
// REQ-056 R1~R6 Targeted Regression Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn mcp_2025_03_26_batch_requests_notifications_and_element_errors() {
    let hub = TestHub::start(false).await;
    let mut cfg = McpServerConfig::with_defaults(hub.base_url(), "mcp-batch");
    cfg.worker_token = Some(hub.worker_token.clone());

    let mut client = McpClientHarness::spawn(cfg).await;
    client.wait_connected().await;

    // 1. Standalone initialize succeeds.
    client
        .send_json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {}
        }))
        .await;
    let init_resp = client.recv_json().await;
    assert_eq!(init_resp["id"], 1);
    assert_eq!(init_resp["result"]["protocolVersion"], MCP_PROTOCOL_VERSION);

    // 2. Empty batch `[]` -> single `-32600 Invalid Request`.
    client.send_raw_line("[]").await;
    let empty_err = client.recv_json().await;
    assert_eq!(empty_err["id"], Value::Null);
    assert_eq!(empty_err["error"]["code"], JSONRPC_ERR_INVALID_REQUEST);

    // 3. Notification-only batch -> MUST emit zero response lines; following `ping` comes next.
    client
        .send_json(&json!([
            { "jsonrpc": "2.0", "method": "notifications/initialized" },
            { "jsonrpc": "2.0", "method": "notifications/cancelled", "params": { "requestId": 999 } }
        ]))
        .await;
    client
        .send_json(&json!({
            "jsonrpc": "2.0",
            "id": "after-notif-batch",
            "method": "ping"
        }))
        .await;
    let after_notif = client.recv_json().await;
    assert_eq!(after_notif["id"], "after-notif-batch");
    assert_eq!(after_notif["result"], json!({}));

    // 4. Mixed batch: valid `ping`, omitted-id notification, valid `tools/call` (`list_rooms`),
    //    disallowed batched `initialize`, and invalid element (`id: null`).
    client
        .send_json(&json!([
            { "jsonrpc": "2.0", "id": "b-ping", "method": "ping" },
            { "jsonrpc": "2.0", "method": "notifications/initialized" },
            {
                "jsonrpc": "2.0",
                "id": "b-rooms",
                "method": "tools/call",
                "params": { "name": "list_rooms", "arguments": {} }
            },
            { "jsonrpc": "2.0", "id": "b-init", "method": "initialize", "params": {} },
            { "jsonrpc": "2.0", "id": null, "method": "ping" }
        ]))
        .await;
    let batch_resp = client.recv_json().await;
    let arr = batch_resp
        .as_array()
        .expect("mixed batch must return a JSON array");
    // Notification omitted -> exactly 4 responses.
    assert_eq!(arr.len(), 4);
    assert_eq!(arr[0]["id"], "b-ping");
    assert_eq!(arr[0]["result"], json!({}));
    assert_eq!(arr[1]["id"], "b-rooms");
    assert_eq!(arr[1]["result"]["isError"], false);
    assert!(
        arr[1]["result"]["structuredContent"]["rooms"]
            .as_array()
            .expect("rooms")
            .iter()
            .any(|r| r["room_id"] == "general")
    );
    assert_eq!(arr[2]["id"], "b-init");
    assert_eq!(arr[2]["error"]["code"], JSONRPC_ERR_INVALID_REQUEST);
    assert_eq!(arr[3]["id"], Value::Null);
    assert_eq!(arr[3]["error"]["code"], JSONRPC_ERR_INVALID_REQUEST);

    client.close_stdin_and_join().await;
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_cancel_acquire_lock_removes_hub_fifo_waiter_while_connected() {
    let hub = TestHub::start(false).await;
    let mut cfg_h = McpServerConfig::with_defaults(hub.base_url(), "mcp-r2-holder");
    cfg_h.worker_token = Some(hub.worker_token.clone());
    let mut cfg_w = McpServerConfig::with_defaults(hub.base_url(), "mcp-r2-waiter");
    cfg_w.worker_token = Some(hub.worker_token.clone());

    let mut holder = McpClientHarness::spawn(cfg_h).await;
    let mut waiter = McpClientHarness::spawn(cfg_w).await;
    holder.wait_connected().await;
    waiter.wait_connected().await;

    // Holder acquires `r2-lock`.
    let acq = holder
        .call_tool(
            json!(1),
            "acquire_lock",
            json!({ "resource": "r2-lock", "ttl_sec": 120 }),
        )
        .await;
    let lease_1 = acq["result"]["structuredContent"]["lock"]["lease_id"]
        .as_u64()
        .expect("lease_1");

    // Waiter enters a 30s Bounded Wait on `r2-lock`.
    waiter
        .send_json(&json!({
            "jsonrpc": "2.0",
            "id": "r2-cancel-acq",
            "method": "tools/call",
            "params": {
                "name": "acquire_lock",
                "arguments": { "resource": "r2-lock", "wait_timeout_sec": 30 }
            }
        }))
        .await;

    let q_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut saw_waiter = false;
    while tokio::time::Instant::now() < q_deadline {
        let locks = holder.call_tool(json!(2), "list_locks", json!({})).await;
        if locks["result"]["structuredContent"]["waiters"]
            .as_array()
            .is_some_and(|w| w.iter().any(|e| e["worker_id"] == "mcp-r2-waiter"))
        {
            saw_waiter = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(saw_waiter, "waiter must be registered in hub lock_waiters");

    // Cancel `r2-cancel-acq` while KEEPING waiter's stdio + WS session CONNECTED (`REQ-056 R2`).
    waiter
        .send_json(&json!({
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": { "requestId": "r2-cancel-acq", "reason": "user aborted" }
        }))
        .await;

    // Wait until hub removes `mcp-r2-waiter` from `lock_waiters` while WS stays alive!
    let rm_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut removed = false;
    while tokio::time::Instant::now() < rm_deadline {
        let locks = holder.call_tool(json!(3), "list_locks", json!({})).await;
        let still_queued = locks["result"]["structuredContent"]["waiters"]
            .as_array()
            .is_some_and(|w| w.iter().any(|e| e["worker_id"] == "mcp-r2-waiter"));
        if !still_queued {
            removed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        removed,
        "notifications/cancelled MUST delete hub FIFO waiter row while WS connection stays alive"
    );

    // Holder releases `r2-lock` -> MUST NOT promote cancelled `mcp-r2-waiter`!
    let rel = holder
        .call_tool(
            json!(4),
            "release_lock",
            json!({ "resource": "r2-lock", "lease_id": lease_1 }),
        )
        .await;
    assert_eq!(rel["result"]["isError"], false);
    assert_eq!(
        rel["result"]["structuredContent"]["promoted_worker_id"],
        Value::Null,
        "cancelled waiter must NEVER be promoted to lock owner"
    );

    let final_locks = holder.call_tool(json!(5), "list_locks", json!({})).await;
    assert!(
        final_locks["result"]["structuredContent"]["locks"]
            .as_array()
            .expect("locks")
            .is_empty(),
        "no zombie lock may remain after cancelled waiter"
    );

    // Normal Bounded Wait expiry (NOT cancelled) MUST still return `queued` and preserve position.
    let acq2 = holder
        .call_tool(
            json!(6),
            "acquire_lock",
            json!({ "resource": "r2-lock", "ttl_sec": 120 }),
        )
        .await;
    assert_eq!(acq2["result"]["structuredContent"]["status"], "acquired");

    let normal_exp = waiter
        .call_tool(
            json!(7),
            "acquire_lock",
            json!({ "resource": "r2-lock", "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(normal_exp["result"]["isError"], false);
    assert_eq!(
        normal_exp["result"]["structuredContent"]["status"],
        "queued"
    );
    assert_eq!(normal_exp["result"]["structuredContent"]["position"], 1);

    holder.close_stdin_and_join().await;
    waiter.close_stdin_and_join().await;
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_saturated_tool_slots_keep_ping_cancel_and_eof_responsive() {
    let hub = TestHub::start(false).await;
    let mut cfg_h = McpServerConfig::with_defaults(hub.base_url(), "mcp-r3-holder");
    cfg_h.worker_token = Some(hub.worker_token.clone());
    let mut cfg_w = McpServerConfig::with_defaults(hub.base_url(), "mcp-r3-worker");
    cfg_w.worker_token = Some(hub.worker_token.clone());
    cfg_w.max_concurrent_tool_calls = 2;

    let mut holder = McpClientHarness::spawn(cfg_h).await;
    let mut worker = McpClientHarness::spawn(cfg_w).await;
    holder.wait_connected().await;
    worker.wait_connected().await;

    for (idx, res) in ["sat-res-1", "sat-res-2"].iter().enumerate() {
        let r = holder
            .call_tool(
                json!(idx + 1),
                "acquire_lock",
                json!({ "resource": res, "ttl_sec": 120 }),
            )
            .await;
        assert_eq!(r["result"]["structuredContent"]["status"], "acquired");
    }

    // Saturate both tool slots (`max_concurrent_tool_calls = 2`) with Bounded Wait calls.
    worker
        .send_json(&json!({
            "jsonrpc": "2.0",
            "id": "sat-1",
            "method": "tools/call",
            "params": { "name": "acquire_lock", "arguments": { "resource": "sat-res-1", "wait_timeout_sec": 30 } }
        }))
        .await;
    worker
        .send_json(&json!({
            "jsonrpc": "2.0",
            "id": "sat-2",
            "method": "tools/call",
            "params": { "name": "acquire_lock", "arguments": { "resource": "sat-res-2", "wait_timeout_sec": 30 } }
        }))
        .await;

    // Wait until both are active on the hub so both permits are held.
    let d = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < d {
        let locks = holder.call_tool(json!(10), "list_locks", json!({})).await;
        let count = locks["result"]["structuredContent"]["waiters"]
            .as_array()
            .map_or(0, |arr| {
                arr.iter()
                    .filter(|w| w["worker_id"] == "mcp-r3-worker")
                    .count()
            });
        if count == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // 3rd tool call while saturated MUST return immediate overload error (`-32000`) without
    // blocking the stdin loop (`REQ-056 R3`).
    let over = worker
        .call_tool(json!("sat-3-over"), "list_rooms", json!({}))
        .await;
    assert_eq!(over["id"], "sat-3-over");
    assert_eq!(over["error"]["code"], JSONRPC_ERR_SERVER_OVERLOADED);

    // `ping` while saturated MUST still respond immediately!
    worker
        .send_json(&json!({
            "jsonrpc": "2.0",
            "id": "ping-under-saturation",
            "method": "ping"
        }))
        .await;
    let ping_ok = worker.recv_json().await;
    assert_eq!(ping_ok["id"], "ping-under-saturation");
    assert_eq!(ping_ok["result"], json!({}));

    // Cancel `sat-1` via `notifications/cancelled` -> frees a slot -> next `list_rooms` succeeds!
    worker
        .send_json(&json!({
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": { "requestId": "sat-1" }
        }))
        .await;

    let free_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut succeeded = false;
    while tokio::time::Instant::now() < free_deadline {
        let try_call = worker
            .call_tool(json!("after-cancel"), "list_rooms", json!({}))
            .await;
        if try_call
            .get("result")
            .is_some_and(|r| r["isError"] == false)
        {
            succeeded = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert!(
        succeeded,
        "cancelling one saturated tool call must release its permit promptly"
    );

    worker.close_stdin_and_join().await;
    holder.close_stdin_and_join().await;
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_blocked_stdout_does_not_hang_shutdown_or_orphan_waiter_purge() {
    let hub = TestHub::start(false).await;
    let mut cfg_h = McpServerConfig::with_defaults(hub.base_url(), "mcp-r4-holder");
    cfg_h.worker_token = Some(hub.worker_token.clone());
    let mut holder = McpClientHarness::spawn(cfg_h).await;
    holder.wait_connected().await;

    let acq = holder
        .call_tool(
            json!(1),
            "acquire_lock",
            json!({ "resource": "r4-stalled", "ttl_sec": 120 }),
        )
        .await;
    assert_eq!(acq["result"]["structuredContent"]["status"], "acquired");

    // Create a tiny 64-byte stdout pipe and intentionally NEVER read from `_unread_stdout`!
    let mut cfg_s = McpServerConfig::with_defaults(hub.base_url(), "mcp-r4-stalled");
    cfg_s.worker_token = Some(hub.worker_token.clone());
    let server = McpServer::try_new(cfg_s).expect("valid cfg");
    let (mut stdin_w, stdin_r) = tokio::io::duplex(16 * 1024);
    let (stdout_w, _unread_stdout) = tokio::io::duplex(64);
    let (obs_tx, obs_rx) = oneshot::channel();
    let shutdown = CancellationToken::new();
    let s_shutdown = shutdown.clone();
    let server_task = tokio::spawn(async move {
        server
            .serve_io(stdin_r, stdout_w, s_shutdown, Some(obs_tx))
            .await
    });
    let mut session_rx = obs_rx.await.expect("obs");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if session_rx.borrow().is_connected() {
                break;
            }
            session_rx.changed().await.expect("watch");
        }
    })
    .await
    .expect("connected");

    // Enqueue a Bounded Wait on the hub AND flood stdout with large `tools/list` responses so the
    // 64-byte unread stdout pipe blocks `write_all` completely.
    let wait_req = serde_json::to_string(&json!({
        "jsonrpc": "2.0",
        "id": "r4-wait",
        "method": "tools/call",
        "params": { "name": "acquire_lock", "arguments": { "resource": "r4-stalled", "wait_timeout_sec": 60 } }
    }))
    .expect("json");
    stdin_w.write_all(wait_req.as_bytes()).await.expect("w");
    stdin_w.write_all(b"\n").await.expect("nl");
    stdin_w.flush().await.expect("fl");

    let wait_seen_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut seen = false;
    while tokio::time::Instant::now() < wait_seen_deadline {
        let locks = holder.call_tool(json!(2), "list_locks", json!({})).await;
        if locks["result"]["structuredContent"]["waiters"]
            .as_array()
            .is_some_and(|w| w.iter().any(|e| e["worker_id"] == "mcp-r4-stalled"))
        {
            seen = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(seen, "mcp-r4-stalled must be registered in hub waiters");

    for i in 0..8 {
        let req = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": i,
            "method": "tools/list"
        }))
        .expect("json");
        stdin_w.write_all(req.as_bytes()).await.expect("w");
        stdin_w.write_all(b"\n").await.expect("nl");
    }
    stdin_w.flush().await.expect("fl");

    // Close stdin (EOF) while stdout remains completely blocked/unread -> server MUST exit within
    // bounded time AND close WS so hub purges the orphaned FIFO waiter (`REQ-056 R4`)!
    drop(stdin_w);
    let exit_res = tokio::time::timeout(Duration::from_secs(3), server_task)
        .await
        .expect("blocked stdout MUST NOT hang MCP server shutdown")
        .expect("join");
    exit_res.expect("clean shutdown");

    let purge_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut purged = false;
    while tokio::time::Instant::now() < purge_deadline {
        let locks = holder.call_tool(json!(3), "list_locks", json!({})).await;
        let still = locks["result"]["structuredContent"]["waiters"]
            .as_array()
            .is_some_and(|w| w.iter().any(|e| e["worker_id"] == "mcp-r4-stalled"));
        if !still {
            purged = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        purged,
        "hub must purge orphaned waiter promptly even when MCP stdout was blocked"
    );

    holder.close_stdin_and_join().await;
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_rest_client_disables_redirects_and_never_contacts_redirect_target() {
    // 1. Target server that MUST receive 0 hits (simulates external/plaintext redirect target).
    let target_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind target");
    let target_addr = target_listener.local_addr().expect("addr");
    let target_hits = Arc::new(AtomicUsize::new(0));
    let target_hits_bg = Arc::clone(&target_hits);
    let target_task = tokio::spawn(async move {
        while let Ok((mut sock, _)) = target_listener.accept().await {
            target_hits_bg.fetch_add(1, Ordering::SeqCst);
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}")
                .await;
        }
    });

    // 2. Mock hub server: accepts `WS /ws/worker` registration with a valid `dnx_c_`, and returns
    //    `302 Found` pointing to `target_addr` on any REST call (`REQ-056 R5`).
    let mock_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock hub");
    let mock_addr = mock_listener.local_addr().expect("mock addr");
    let redirect_location = format!("http://{target_addr}/leaked");
    let mock_task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = mock_listener.accept().await {
            let loc = redirect_location.clone();
            tokio::spawn(async move {
                let mut peek_buf = [0u8; 512];
                let Ok(n) = stream.peek(&mut peek_buf).await else {
                    return;
                };
                let head = String::from_utf8_lossy(&peek_buf[..n]);
                if head.starts_with("GET /ws/worker") {
                    if let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await {
                        if let Some(Ok(_reg)) = ws.next().await {
                            let frame = WorkerServerFrame::Registered(WorkerRegisteredPayload {
                                connection_id: "conn-redirect-test".to_owned(),
                                conn_epoch: 1,
                                conn_token: SecretToken::new("dnx_c_redirect_secret_123"),
                                active_generation: 1,
                                active_session_handle: None,
                                assigned_skills: Vec::new(),
                                pending_handoff: None,
                                rebound_runs: Vec::new(),
                                acknowledged_runs: Vec::new(),
                                acknowledged_run_ids: Vec::new(),
                                cancelled_run_ids: Vec::new(),
                                unknown_run_ids: Vec::new(),
                                kill_switch: KillSwitchStateDto::default(),
                            });
                            let txt = serde_json::to_string(&frame).expect("json");
                            let _ = ws
                                .send(tokio_tungstenite::tungstenite::Message::Text(txt.into()))
                                .await;
                            while let Some(Ok(_)) = ws.next().await {}
                        }
                    }
                } else {
                    let mut req_buf = [0u8; 2048];
                    let _ = stream.read(&mut req_buf).await;
                    let resp = format!(
                        "HTTP/1.1 302 Found\r\nLocation: {loc}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                }
            });
        }
    });

    let cfg = McpServerConfig::with_defaults(format!("http://{mock_addr}"), "mcp-redir");
    let mut client = McpClientHarness::spawn(cfg).await;
    client.wait_connected().await;

    let res = client.call_tool(json!(1), "list_rooms", json!({})).await;
    assert_eq!(res["result"]["isError"], true);
    assert!(
        res["result"]["structuredContent"]["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("redirect"),
        "expected redirect rejection error, got: {res}"
    );
    assert_eq!(
        target_hits.load(Ordering::SeqCst),
        0,
        "REST client MUST NOT follow HTTP redirects or send dnx_c_ to redirect targets"
    );

    client.close_stdin_and_join().await;
    mock_task.abort();
    target_task.abort();
}

#[tokio::test]
async fn mcp_lock_slug_and_reason_validation_returns_32602_offline_and_online() {
    let hub = TestHub::start(false).await;

    // 1. Offline client (unreachable loopback port, never connects).
    let mut offline_cfg = McpServerConfig::with_defaults("http://127.0.0.1:1", "mcp-r6-off");
    offline_cfg.session_ready_timeout = Duration::from_millis(200);
    let mut offline = McpClientHarness::spawn(offline_cfg).await;

    // 2. Online client (connected to live hub).
    let mut online_cfg = McpServerConfig::with_defaults(hub.base_url(), "mcp-r6-on");
    online_cfg.worker_token = Some(hub.worker_token.clone());
    let mut online = McpClientHarness::spawn(online_cfg).await;
    online.wait_connected().await;

    let long_slug = "a".repeat(65);
    let long_reason = "x".repeat(513);
    let invalid_cases = [
        ("acquire_lock", json!({ "resource": "UpperCase" })),
        ("acquire_lock", json!({ "resource": "-leading-dash" })),
        ("acquire_lock", json!({ "resource": "bad!slug" })),
        ("acquire_lock", json!({ "resource": long_slug })),
        (
            "acquire_lock",
            json!({ "resource": "valid-lock", "reason": long_reason }),
        ),
        (
            "acquire_lock",
            json!({ "resource": "valid-lock", "reason": "bad\0reason" }),
        ),
        (
            "renew_lock",
            json!({ "resource": "BadSlug", "lease_id": 1 }),
        ),
        (
            "release_lock",
            json!({ "resource": "BadSlug", "lease_id": 1 }),
        ),
        ("cancel_lock_wait", json!({ "resource": "BadSlug" })),
    ];

    for (idx, (tool, args)) in invalid_cases.iter().enumerate() {
        let off_resp = offline.call_tool(json!(idx + 1), tool, args.clone()).await;
        assert_eq!(
            off_resp["error"]["code"], JSONRPC_ERR_INVALID_PARAMS,
            "offline {tool}({args}) must return -32602"
        );
        let on_resp = online.call_tool(json!(idx + 100), tool, args.clone()).await;
        assert_eq!(
            on_resp["error"]["code"], JSONRPC_ERR_INVALID_PARAMS,
            "online {tool}({args}) must return -32602"
        );
    }

    offline.close_stdin_and_join().await;
    online.close_stdin_and_join().await;
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_cancel_preserves_prior_queued_turn_and_existing_ownership_while_rolling_back_undelivered_batch_lock()
 {
    let hub = TestHub::start(false).await;

    let mut cfg_h = McpServerConfig::with_defaults(hub.base_url(), "mcp-r1-holder");
    cfg_h.worker_token = Some(hub.worker_token.clone());
    let mut holder = McpClientHarness::spawn(cfg_h).await;
    holder.wait_connected().await;

    let mut cfg_w = McpServerConfig::with_defaults(hub.base_url(), "mcp-r1-worker");
    cfg_w.worker_token = Some(hub.worker_token.clone());
    let mut worker = McpClientHarness::spawn(cfg_w).await;
    worker.wait_connected().await;

    // Holder locks `r1-shared` and `r1-gate`.
    let acq_shared = holder
        .call_tool(
            json!(1),
            "acquire_lock",
            json!({ "resource": "r1-shared", "ttl_sec": 120 }),
        )
        .await;
    let holder_shared_lease = acq_shared["result"]["structuredContent"]["lock"]["lease_id"]
        .as_u64()
        .expect("holder shared lease");

    let acq_gate = holder
        .call_tool(
            json!(2),
            "acquire_lock",
            json!({ "resource": "r1-gate", "ttl_sec": 120 }),
        )
        .await;
    assert_eq!(
        acq_gate["result"]["structuredContent"]["status"],
        "acquired"
    );

    // 1. Worker gets a delivered `queued (position=1)` turn on `r1-shared` via Call 1.
    let q1 = worker
        .call_tool(
            json!("q-1"),
            "acquire_lock",
            json!({ "resource": "r1-shared", "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(q1["result"]["structuredContent"]["status"], "queued");
    assert_eq!(q1["result"]["structuredContent"]["position"], 1);
    let initial_q1_seq = {
        let locks_before = holder.call_tool(json!(201), "list_locks", json!({})).await;
        locks_before["result"]["structuredContent"]["waiters"]
            .as_array()
            .and_then(|ws| {
                ws.iter().find(|w| {
                    w["resource_name"] == "r1-shared" && w["worker_id"] == "mcp-r1-worker"
                })
            })
            .and_then(|w| w["seq"].as_i64())
            .expect("initial q-1 waiter seq")
    };

    // 2. Worker starts a second bounded-wait re-wait Call 2 on `r1-shared` and cancels Call 2:
    //    Call 1's FIFO waiter entry MUST remain intact!
    worker
        .send_json(&json!({
            "jsonrpc": "2.0",
            "id": "q-2",
            "method": "tools/call",
            "params": {
                "name": "acquire_lock",
                "arguments": { "resource": "r1-shared", "wait_timeout_sec": 30 }
            }
        }))
        .await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    worker
        .send_json(&json!({
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": { "requestId": "q-2", "reason": "abort re-wait only" }
        }))
        .await;
    worker
        .send_json(&json!({ "jsonrpc": "2.0", "id": "p-1", "method": "ping" }))
        .await;
    let ping1 = worker.recv_json().await;
    assert_eq!(ping1["id"], "p-1");
    tokio::time::sleep(Duration::from_millis(120)).await;

    let locks_after_q2 = holder.call_tool(json!(3), "list_locks", json!({})).await;
    assert!(
        locks_after_q2["result"]["structuredContent"]["waiters"]
            .as_array()
            .is_some_and(|ws| ws.iter().any(|w| {
                w["resource_name"] == "r1-shared"
                    && w["worker_id"] == "mcp-r1-worker"
                    && w["seq"].as_i64() == Some(initial_q1_seq)
            })),
        "cancelling second re-wait q-2 MUST preserve Call 1's FIFO waiter row and seq: {locks_after_q2}"
    );

    // 3. Holder releases `r1-shared` -> `mcp-r1-worker` is promoted via Call 1's preserved waiter.
    let rel_h = holder
        .call_tool(
            json!(4),
            "release_lock",
            json!({ "resource": "r1-shared", "lease_id": holder_shared_lease }),
        )
        .await;
    assert_eq!(
        rel_h["result"]["structuredContent"]["promoted_worker_id"],
        "mcp-r1-worker"
    );
    let promoted_lease = {
        let locks = holder.call_tool(json!(5), "list_locks", json!({})).await;
        locks["result"]["structuredContent"]["locks"]
            .as_array()
            .and_then(|arr| {
                arr.iter().find(|l| {
                    l["resource_name"] == "r1-shared" && l["owner_worker_id"] == "mcp-r1-worker"
                })
            })
            .and_then(|l| l["lease_id"].as_u64())
            .expect("promoted lease")
    };

    // 4. Worker sends a batch containing:
    //    - `b-reacq`: idempotent re-acquire of already-owned `r1-shared` (succeeds immediately)
    //    - `b-fresh`: brand-new acquire of unheld `r1-fresh` (succeeds immediately, NOT yet emitted)
    //    - `b-slow`: bounded wait on held `r1-gate` (keeps the batch pending before stdout emit)
    worker
        .send_json(&json!([
            {
                "jsonrpc": "2.0",
                "id": "b-reacq",
                "method": "tools/call",
                "params": {
                    "name": "acquire_lock",
                    "arguments": { "resource": "r1-shared", "ttl_sec": 180, "wait_timeout_sec": 0 }
                }
            },
            {
                "jsonrpc": "2.0",
                "id": "b-fresh",
                "method": "tools/call",
                "params": {
                    "name": "acquire_lock",
                    "arguments": { "resource": "r1-fresh", "ttl_sec": 120, "wait_timeout_sec": 0 }
                }
            },
            {
                "jsonrpc": "2.0",
                "id": "b-slow",
                "method": "tools/call",
                "params": {
                    "name": "acquire_lock",
                    "arguments": { "resource": "r1-gate", "wait_timeout_sec": 30 }
                }
            },
            {
                "jsonrpc": "2.0",
                "id": "b-ping",
                "method": "ping"
            }
        ]))
        .await;

    // Wait until `r1-fresh` is visibly acquired on the hub while the batch response is still
    // held back waiting on `b-slow` (`REQ-057 R2`).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut fresh_seen = false;
    while tokio::time::Instant::now() < deadline {
        let locks = holder.call_tool(json!(6), "list_locks", json!({})).await;
        if locks["result"]["structuredContent"]["locks"]
            .as_array()
            .is_some_and(|arr| {
                arr.iter().any(|l| {
                    l["resource_name"] == "r1-fresh" && l["owner_worker_id"] == "mcp-r1-worker"
                })
            })
        {
            fresh_seen = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        fresh_seen,
        "r1-fresh should be acquired on hub prior to batch emission"
    );

    // Cancel ALL THREE tool calls in the pending batch BEFORE the batch writes to stdout:
    // - `b-reacq` MUST preserve existing `r1-shared` ownership (`promoted_lease`)!
    // - `b-fresh` MUST roll back its newly acquired undelivered `r1-fresh` lock!
    // - `b-slow` MUST cancel its waiter on `r1-gate` so the batch completes with only `b-ping`!
    worker
        .send_json(&json!([
            {
                "jsonrpc": "2.0",
                "method": "notifications/cancelled",
                "params": { "requestId": "b-reacq" }
            },
            {
                "jsonrpc": "2.0",
                "method": "notifications/cancelled",
                "params": { "requestId": "b-fresh" }
            },
            {
                "jsonrpc": "2.0",
                "method": "notifications/cancelled",
                "params": { "requestId": "b-slow" }
            }
        ]))
        .await;

    let batch_reply = worker.recv_json().await;
    let arr = batch_reply
        .as_array()
        .expect("batch response must be JSON array");
    assert_eq!(
        arr.len(),
        1,
        "cancelled batch tool calls must be suppressed, leaving only b-ping: {batch_reply}"
    );
    assert_eq!(arr[0]["id"], "b-ping");

    let final_locks = holder.call_tool(json!(7), "list_locks", json!({})).await;
    let active = final_locks["result"]["structuredContent"]["locks"]
        .as_array()
        .expect("locks array");
    assert!(
        active.iter().any(|l| {
            l["resource_name"] == "r1-shared"
                && l["owner_worker_id"] == "mcp-r1-worker"
                && l["lease_id"].as_u64() == Some(promoted_lease)
        }),
        "pre-existing r1-shared ownership MUST be preserved after cancelling b-reacq: {final_locks}"
    );
    assert!(
        !active.iter().any(|l| l["resource_name"] == "r1-fresh"),
        "undelivered new lock r1-fresh MUST be rolled back when cancelled before batch emit: {final_locks}"
    );
    assert!(
        final_locks["result"]["structuredContent"]["waiters"]
            .as_array()
            .is_some_and(|ws| !ws.iter().any(|w| w["worker_id"] == "mcp-r1-worker")),
        "cancelled b-slow waiter must also be removed: {final_locks}"
    );

    worker.close_stdin_and_join().await;
    holder.close_stdin_and_join().await;
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_stalled_stdout_rolls_back_undelivered_acquire_lock_and_terminates_session() {
    let hub = TestHub::start(false).await;

    let mut cfg_obs = McpServerConfig::with_defaults(hub.base_url(), "mcp-r2-observer");
    cfg_obs.worker_token = Some(hub.worker_token.clone());
    let mut observer = McpClientHarness::spawn(cfg_obs).await;
    observer.wait_connected().await;

    for (case_idx, (worker_id, resource, payload)) in [
        (
            "mcp-r2-single",
            "r2-stalled-single",
            json!({
                "jsonrpc": "2.0",
                "id": "s-1",
                "method": "tools/call",
                "params": {
                    "name": "acquire_lock",
                    "arguments": { "resource": "r2-stalled-single", "wait_timeout_sec": 0 }
                }
            }),
        ),
        (
            "mcp-r2-batch",
            "r2-stalled-batch",
            json!([
                {
                    "jsonrpc": "2.0",
                    "id": "b-1",
                    "method": "tools/call",
                    "params": {
                        "name": "acquire_lock",
                        "arguments": { "resource": "r2-stalled-batch", "wait_timeout_sec": 0 }
                    }
                },
                {
                    "jsonrpc": "2.0",
                    "id": "b-2",
                    "method": "ping"
                }
            ]),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        // Tiny 32-byte stdout pipe, intentionally NEVER read: `write_ndjson_line` blocks and fails
        // confirmation -> MCP MUST roll back the undelivered lock AND terminate the session rather
        // than silently dropping the response (`REQ-057 R2`).
        let mut cfg = McpServerConfig::with_defaults(hub.base_url(), worker_id);
        cfg.worker_token = Some(hub.worker_token.clone());
        let server = McpServer::try_new(cfg).expect("valid cfg");
        let (mut stdin_w, stdin_r) = tokio::io::duplex(16 * 1024);
        let (stdout_w, _unread_stdout) = tokio::io::duplex(32);
        let (obs_tx, obs_rx) = oneshot::channel();
        let shutdown = CancellationToken::new();
        let s_shutdown = shutdown.clone();
        let server_task = tokio::spawn(async move {
            server
                .serve_io(stdin_r, stdout_w, s_shutdown, Some(obs_tx))
                .await
        });
        let mut session_rx = obs_rx.await.expect("obs");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if session_rx.borrow().is_connected() {
                    break;
                }
                session_rx.changed().await.expect("watch");
            }
        })
        .await
        .expect("connected");

        let line = serde_json::to_string(&payload).expect("json");
        stdin_w.write_all(line.as_bytes()).await.expect("w");
        stdin_w.write_all(b"\n").await.expect("nl");
        stdin_w.flush().await.expect("fl");

        // Keep `stdin_w` OPEN on purpose: the server MUST self-terminate on stdout delivery
        // failure rather than dropping the response and staying alive!
        let exit_res = tokio::time::timeout(Duration::from_secs(4), server_task)
            .await
            .expect("server MUST self-terminate when stdout delivery fails instead of silently dropping responses")
            .expect("join server");
        assert!(exit_res.is_ok(), "clean shutdown expected: {exit_res:?}");
        drop(stdin_w);

        let locks = observer
            .call_tool(json!(10 + case_idx), "list_locks", json!({}))
            .await;
        assert!(
            locks["result"]["structuredContent"]["locks"]
                .as_array()
                .is_some_and(|arr| !arr.iter().any(|l| l["resource_name"] == resource)),
            "undelivered lock '{resource}' MUST be rolled back on hub when stdout delivery fails: {locks}"
        );
    }

    observer.close_stdin_and_join().await;
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_lock_reason_schema_and_utf8_byte_trim_boundaries_match_runtime() {
    let hub = TestHub::start(false).await;
    let mut cfg = McpServerConfig::with_defaults(hub.base_url(), "mcp-r4-schema");
    cfg.worker_token = Some(hub.worker_token.clone());
    let mut client = McpClientHarness::spawn(cfg).await;
    client.wait_connected().await;

    // 1. Inspect public JSON Schema for `acquire_lock.properties.reason` (`REQ-057 R4`).
    client
        .send_json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }))
        .await;
    let tools_resp = client.recv_json().await;
    let acquire_schema = tools_resp["result"]["tools"]
        .as_array()
        .and_then(|arr| arr.iter().find(|t| t["name"] == "acquire_lock"))
        .expect("acquire_lock tool definition");
    let reason_schema = &acquire_schema["inputSchema"]["properties"]["reason"];
    assert!(
        reason_schema.get("maxLength").is_none(),
        "reason schema must not advertise Unicode-char maxLength that conflicts with trimmed UTF-8 byte checks: {reason_schema}"
    );
    assert_eq!(reason_schema["pattern"], "^[^\\u0000]*$");
    let desc = reason_schema["description"].as_str().unwrap_or("");
    assert!(
        desc.contains("512 UTF-8 bytes") && desc.contains("trims"),
        "reason schema description should document trimmed UTF-8 byte enforcement: {desc}"
    );

    // 2. Non-ASCII Hangul boundary: 170 chars = 510 UTF-8 bytes (allowed), 171 chars = 513 bytes (-32602).
    let hangul_510 = "가".repeat(170);
    assert_eq!(hangul_510.len(), 510);
    let ok_hangul = client
        .call_tool(
            json!(2),
            "acquire_lock",
            json!({ "resource": "r4-utf8", "reason": hangul_510 }),
        )
        .await;
    assert_eq!(
        ok_hangul["result"]["structuredContent"]["status"],
        "acquired"
    );

    let hangul_513 = "가".repeat(171);
    assert_eq!(hangul_513.len(), 513);
    let err_hangul = client
        .call_tool(
            json!(3),
            "acquire_lock",
            json!({ "resource": "r4-utf8", "reason": hangul_513 }),
        )
        .await;
    assert_eq!(err_hangul["error"]["code"], JSONRPC_ERR_INVALID_PARAMS);

    // 3. Whitespace-padded ASCII boundary: 5 spaces + 512 'a' + 5 spaces = 522 chars, 512 bytes trimmed (allowed).
    let padded_512 = format!("     {}     ", "a".repeat(512));
    assert_eq!(padded_512.chars().count(), 522);
    assert_eq!(padded_512.trim().len(), 512);
    let ok_padded = client
        .call_tool(
            json!(4),
            "acquire_lock",
            json!({ "resource": "r4-padded", "reason": padded_512 }),
        )
        .await;
    assert_eq!(
        ok_padded["result"]["structuredContent"]["status"],
        "acquired"
    );

    let padded_513 = format!("  {}  ", "a".repeat(513));
    let err_padded = client
        .call_tool(
            json!(5),
            "acquire_lock",
            json!({ "resource": "r4-padded", "reason": padded_513 }),
        )
        .await;
    assert_eq!(err_padded["error"]["code"], JSONRPC_ERR_INVALID_PARAMS);

    client.close_stdin_and_join().await;
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_r1_overlapping_reacquire_delivered_first_survives_origin_cancellation() {
    let hub = TestHub::start(false).await;

    let mut cfg_h = McpServerConfig::with_defaults(hub.base_url(), "mcp-r1o-holder");
    cfg_h.worker_token = Some(hub.worker_token.clone());
    let mut holder = McpClientHarness::spawn(cfg_h).await;
    holder.wait_connected().await;

    let mut cfg_w = McpServerConfig::with_defaults(hub.base_url(), "mcp-r1o-worker");
    cfg_w.worker_token = Some(hub.worker_token.clone());
    let mut worker = McpClientHarness::spawn(cfg_w).await;
    worker.wait_connected().await;

    // Holder locks `r1o-gate` to hold Batch A's emission open while `r1o-overlap` is acquired.
    let acq_gate = holder
        .call_tool(
            json!(1),
            "acquire_lock",
            json!({ "resource": "r1o-gate", "ttl_sec": 120 }),
        )
        .await;
    assert_eq!(
        acq_gate["result"]["structuredContent"]["status"],
        "acquired"
    );

    // 1. Call A (inside a pending batch) originates `r1o-overlap`, while `a-gate` keeps A undelivered.
    worker
        .send_json(&json!([
            {
                "jsonrpc": "2.0",
                "id": "a-origin",
                "method": "tools/call",
                "params": {
                    "name": "acquire_lock",
                    "arguments": { "resource": "r1o-overlap", "ttl_sec": 120, "wait_timeout_sec": 0 }
                }
            },
            {
                "jsonrpc": "2.0",
                "id": "a-gate",
                "method": "tools/call",
                "params": {
                    "name": "acquire_lock",
                    "arguments": { "resource": "r1o-gate", "wait_timeout_sec": 30 }
                }
            }
        ]))
        .await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut origin_lease = None;
    while tokio::time::Instant::now() < deadline {
        let locks = holder.call_tool(json!(2), "list_locks", json!({})).await;
        if let Some(lid) = locks["result"]["structuredContent"]["locks"]
            .as_array()
            .and_then(|arr| {
                arr.iter().find(|l| {
                    l["resource_name"] == "r1o-overlap" && l["owner_worker_id"] == "mcp-r1o-worker"
                })
            })
            .and_then(|l| l["lease_id"].as_u64())
        {
            origin_lease = Some(lid);
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let origin_lease = origin_lease.expect("Batch A must have originated r1o-overlap on hub");

    // 2. Concurrent single Call B re-acquires `r1o-overlap` and delivers the SAME `origin_lease`
    //    to the host BEFORE Batch A emits!
    let b_resp = worker
        .call_tool(
            json!("b-reacq"),
            "acquire_lock",
            json!({ "resource": "r1o-overlap", "ttl_sec": 180, "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(b_resp["result"]["structuredContent"]["status"], "acquired");
    assert_eq!(
        b_resp["result"]["structuredContent"]["lock"]["lease_id"].as_u64(),
        Some(origin_lease),
        "Call B must receive the same lease_id originated by Batch A"
    );

    // 3. Now cancel original Call A (`a-origin` and `a-gate`): Call B's already-delivered
    //    `origin_lease` MUST stay active on the hub (`REQ-058 R1`)!
    worker
        .send_json(&json!([
            {
                "jsonrpc": "2.0",
                "method": "notifications/cancelled",
                "params": { "requestId": "a-origin" }
            },
            {
                "jsonrpc": "2.0",
                "method": "notifications/cancelled",
                "params": { "requestId": "a-gate" }
            }
        ]))
        .await;
    worker
        .send_json(&json!({ "jsonrpc": "2.0", "id": "p-after", "method": "ping" }))
        .await;
    let ping_reply = worker.recv_json().await;
    assert_eq!(ping_reply["id"], "p-after");
    tokio::time::sleep(Duration::from_millis(120)).await;

    let locks_after = holder.call_tool(json!(3), "list_locks", json!({})).await;
    assert!(
        locks_after["result"]["structuredContent"]["locks"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|l| {
                l["resource_name"] == "r1o-overlap"
                    && l["owner_worker_id"] == "mcp-r1o-worker"
                    && l["lease_id"].as_u64() == Some(origin_lease)
            })),
        "cancelling origin Call A MUST NOT release lease_id already delivered via Call B: {locks_after}"
    );

    worker.close_stdin_and_join().await;
    holder.close_stdin_and_join().await;
    hub.shutdown().await;
}

/// Async writer that can pause mid-stream (`Poll::Pending`) and resume on command so tests can
/// deterministically trigger cancellation or ACK timeout BEFORE releasing stdout (`REQ-058 R2`).
struct PauseableWriter {
    state: Arc<std::sync::Mutex<PauseableWriterState>>,
}

struct PauseableWriterState {
    paused: bool,
    buf: Vec<u8>,
    waker: Option<std::task::Waker>,
}

impl PauseableWriter {
    fn new(paused: bool) -> (Self, Arc<std::sync::Mutex<PauseableWriterState>>) {
        let state = Arc::new(std::sync::Mutex::new(PauseableWriterState {
            paused,
            buf: Vec::new(),
            waker: None,
        }));
        (
            Self {
                state: Arc::clone(&state),
            },
            state,
        )
    }

    fn resume(state: &Arc<std::sync::Mutex<PauseableWriterState>>) {
        let waker = {
            let mut st = state.lock().expect("lock");
            st.paused = false;
            st.waker.take()
        };
        if let Some(w) = waker {
            w.wake();
        }
    }

    fn pause(state: &Arc<std::sync::Mutex<PauseableWriterState>>) {
        let mut st = state.lock().expect("lock");
        st.paused = true;
    }

    fn output_text(state: &Arc<std::sync::Mutex<PauseableWriterState>>) -> String {
        let st = state.lock().expect("lock");
        String::from_utf8_lossy(&st.buf).into_owned()
    }
}

impl tokio::io::AsyncWrite for PauseableWriter {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let mut st = self.state.lock().expect("lock");
        if st.paused {
            st.waker = Some(cx.waker().clone());
            return std::task::Poll::Pending;
        }
        st.buf.extend_from_slice(buf);
        std::task::Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let mut st = self.state.lock().expect("lock");
        if st.paused {
            st.waker = Some(cx.waker().clone());
            return std::task::Poll::Pending;
        }
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn mcp_r2_paused_stdout_cancellation_and_timeout_never_emit_rolled_back_leases() {
    let hub = TestHub::start(false).await;

    let mut cfg_obs = McpServerConfig::with_defaults(hub.base_url(), "mcp-r2p-observer");
    cfg_obs.worker_token = Some(hub.worker_token.clone());
    let mut observer = McpClientHarness::spawn(cfg_obs).await;
    observer.wait_connected().await;

    // --- Part A: Queued single & batch acquire_lock cancelled while writer is paused on an
    //     earlier control frame -> after resuming stdout, rolled-back leases MUST NOT be emitted!
    {
        let mut cfg = McpServerConfig::with_defaults(hub.base_url(), "mcp-r2p-cancel");
        cfg.worker_token = Some(hub.worker_token.clone());
        let server = McpServer::try_new(cfg).expect("cfg");
        let (mut stdin_w, stdin_r) = tokio::io::duplex(16 * 1024);
        let (writer, writer_state) = PauseableWriter::new(true);
        let (obs_tx, obs_rx) = oneshot::channel();
        let shutdown = CancellationToken::new();
        let s_shutdown = shutdown.clone();
        let server_task = tokio::spawn(async move {
            server
                .serve_io(stdin_r, writer, s_shutdown, Some(obs_tx))
                .await
        });
        let mut session_rx = obs_rx.await.expect("obs");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if session_rx.borrow().is_connected() {
                    break;
                }
                session_rx.changed().await.expect("watch");
            }
        })
        .await
        .expect("connected");

        // Block `writer_task` on a leading `ping` frame so subsequent responses sit in `out_tx` as `Queued`.
        for line in [
            json!({ "jsonrpc": "2.0", "id": "lead-ping", "method": "ping" }),
            json!({
                "jsonrpc": "2.0",
                "id": "cancel-single",
                "method": "tools/call",
                "params": {
                    "name": "acquire_lock",
                    "arguments": { "resource": "r2p-cancel-single", "wait_timeout_sec": 0 }
                }
            }),
            json!([
                {
                    "jsonrpc": "2.0",
                    "id": "cancel-batch",
                    "method": "tools/call",
                    "params": {
                        "name": "acquire_lock",
                        "arguments": { "resource": "r2p-cancel-batch", "wait_timeout_sec": 0 }
                    }
                },
                {
                    "jsonrpc": "2.0",
                    "id": "keep-batch-ping",
                    "method": "ping"
                }
            ]),
        ] {
            let s = serde_json::to_string(&line).expect("json");
            stdin_w.write_all(s.as_bytes()).await.expect("w");
            stdin_w.write_all(b"\n").await.expect("nl");
        }
        stdin_w.flush().await.expect("fl");

        // Wait until both locks are acquired on the hub (meaning their responses are queued in `out_tx`).
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut both_acquired = false;
        while tokio::time::Instant::now() < deadline {
            let locks = observer.call_tool(json!(1), "list_locks", json!({})).await;
            let arr = locks["result"]["structuredContent"]["locks"]
                .as_array()
                .expect("locks");
            if arr
                .iter()
                .any(|l| l["resource_name"] == "r2p-cancel-single")
                && arr.iter().any(|l| l["resource_name"] == "r2p-cancel-batch")
            {
                both_acquired = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert!(
            both_acquired,
            "both locks should be queued for stdout write"
        );

        // Cancel BOTH while stdout is still paused BEFORE ACK timeout fires!
        let cancels = serde_json::to_string(&json!([
            {
                "jsonrpc": "2.0",
                "method": "notifications/cancelled",
                "params": { "requestId": "cancel-single" }
            },
            {
                "jsonrpc": "2.0",
                "method": "notifications/cancelled",
                "params": { "requestId": "cancel-batch" }
            }
        ]))
        .expect("json");
        stdin_w.write_all(cancels.as_bytes()).await.expect("w");
        stdin_w.write_all(b"\n").await.expect("nl");
        stdin_w.flush().await.expect("fl");

        // Wait until both locks are rolled back on the hub while stdout is STILL paused.
        let rb_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut both_rolled_back = false;
        while tokio::time::Instant::now() < rb_deadline {
            let locks = observer.call_tool(json!(2), "list_locks", json!({})).await;
            let arr = locks["result"]["structuredContent"]["locks"]
                .as_array()
                .expect("locks");
            if !arr.iter().any(|l| {
                l["resource_name"] == "r2p-cancel-single"
                    || l["resource_name"] == "r2p-cancel-batch"
            }) {
                both_rolled_back = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert!(
            both_rolled_back,
            "both cancelled queued acquires must roll back on hub before stdout resumes"
        );

        // Now RESUME stdout and close stdin cleanly: neither rolled-back lease response may appear!
        PauseableWriter::resume(&writer_state);
        tokio::time::sleep(Duration::from_millis(120)).await;
        drop(stdin_w);
        let res = tokio::time::timeout(Duration::from_secs(5), server_task)
            .await
            .expect("clean exit")
            .expect("join");
        assert!(res.is_ok());

        let emitted = PauseableWriter::output_text(&writer_state);
        assert!(
            !emitted.contains("r2p-cancel-single") && !emitted.contains("cancel-single"),
            "rolled-back single acquire_lock MUST NOT be emitted after stdout resumes: {emitted}"
        );
        assert!(
            !emitted.contains("r2p-cancel-batch") && !emitted.contains("cancel-batch"),
            "rolled-back batch acquire_lock MUST NOT be emitted after stdout resumes: {emitted}"
        );
        assert!(
            emitted.contains("keep-batch-ping"),
            "non-cancelled batch element should still be emitted cleanly: {emitted}"
        );
    }

    // --- Part B: ACK timeout expires while stdout is paused -> single & batch MUST roll back,
    //     terminate session, and emit ZERO rolled-back leases or trailing responses even after
    //     stdout resumes (`REQ-058 R2`)!
    for (idx, (wid, resource, payload)) in [
        (
            "mcp-r2p-to-single",
            "r2p-timeout-single",
            json!({
                "jsonrpc": "2.0",
                "id": "to-single",
                "method": "tools/call",
                "params": {
                    "name": "acquire_lock",
                    "arguments": { "resource": "r2p-timeout-single", "wait_timeout_sec": 0 }
                }
            }),
        ),
        (
            "mcp-r2p-to-batch",
            "r2p-timeout-batch",
            json!([
                {
                    "jsonrpc": "2.0",
                    "id": "to-batch",
                    "method": "tools/call",
                    "params": {
                        "name": "acquire_lock",
                        "arguments": { "resource": "r2p-timeout-batch", "wait_timeout_sec": 0 }
                    }
                },
                {
                    "jsonrpc": "2.0",
                    "id": "to-batch-ping",
                    "method": "ping"
                }
            ]),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let mut cfg = McpServerConfig::with_defaults(hub.base_url(), wid);
        cfg.worker_token = Some(hub.worker_token.clone());
        let server = McpServer::try_new(cfg).expect("cfg");
        let (mut stdin_w, stdin_r) = tokio::io::duplex(16 * 1024);
        let (writer, writer_state) = PauseableWriter::new(true);
        let (obs_tx, obs_rx) = oneshot::channel();
        let shutdown = CancellationToken::new();
        let s_shutdown = shutdown.clone();
        let server_task = tokio::spawn(async move {
            server
                .serve_io(stdin_r, writer, s_shutdown, Some(obs_tx))
                .await
        });
        let mut session_rx = obs_rx.await.expect("obs");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if session_rx.borrow().is_connected() {
                    break;
                }
                session_rx.changed().await.expect("watch");
            }
        })
        .await
        .expect("connected");

        // Block writer on a leading ping, then enqueue the lock call and a trailing ping.
        for line in [
            json!({ "jsonrpc": "2.0", "id": "lead-block", "method": "ping" }),
            payload,
            json!({ "jsonrpc": "2.0", "id": "trailing-after-fail", "method": "ping" }),
        ] {
            let s = serde_json::to_string(&line).expect("json");
            stdin_w.write_all(s.as_bytes()).await.expect("w");
            stdin_w.write_all(b"\n").await.expect("nl");
        }
        stdin_w.flush().await.expect("fl");

        // Server MUST self-terminate upon ACK timeout while stdin stays open.
        let res = tokio::time::timeout(Duration::from_secs(5), server_task)
            .await
            .expect("server must terminate on ACK timeout")
            .expect("join");
        assert!(res.is_ok());

        // Resume stdout AFTER termination: neither the rolled-back lock nor trailing ping may appear.
        PauseableWriter::resume(&writer_state);
        drop(stdin_w);

        let emitted = PauseableWriter::output_text(&writer_state);
        assert!(
            !emitted.contains(resource),
            "timed-out/rolled-back lease '{resource}' MUST NEVER be emitted after resume: {emitted}"
        );
        assert!(
            !emitted.contains("trailing-after-fail"),
            "trailing queued response MUST NOT be drained after stdout failure: {emitted}"
        );

        let locks = observer
            .call_tool(json!(20 + idx), "list_locks", json!({}))
            .await;
        assert!(
            locks["result"]["structuredContent"]["locks"]
                .as_array()
                .is_some_and(|arr| !arr.iter().any(|l| l["resource_name"] == resource)),
            "timed-out undelivered lock '{resource}' must be rolled back on hub: {locks}"
        );
        PauseableWriter::pause(&writer_state);
    }

    observer.close_stdin_and_join().await;
    hub.shutdown().await;
}

/// Fault-injecting HTTP/WS reverse proxy in front of `TestHub` for `REQ-058 R3`:
/// - `r3-retry`: fails first 2 `DELETE /wait` calls with HTTP 503, then succeeds on 3rd attempt.
/// - `r3-lost-resp`: forwards `POST /acquire` to hub so the lock commits in SQLite, then drops the
///   client TCP connection before returning the HTTP response (lost response).
/// - `r3-perm-fail`: always returns HTTP 503 for `DELETE /wait` so MCP must terminate the session
///   and rely on hub WS disconnect cleanup (`delivery_confirmed = 0`) to release and promote!
#[tokio::test]
async fn mcp_r3_lost_acquire_response_and_rollback_faults_recover_on_hub() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let hub = TestHub::start(false).await;
    let hub_addr = hub.addr;

    let retry_delete_hits = Arc::new(AtomicUsize::new(0));
    let lost_resp_hits = Arc::new(AtomicUsize::new(0));
    let perm_fail_delete_hits = Arc::new(AtomicUsize::new(0));

    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");
    let retry_hits_c = Arc::clone(&retry_delete_hits);
    let lost_hits_c = Arc::clone(&lost_resp_hits);
    let perm_hits_c = Arc::clone(&perm_fail_delete_hits);

    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let retry_hits_i = Arc::clone(&retry_hits_c);
            let lost_hits_i = Arc::clone(&lost_hits_c);
            let perm_hits_i = Arc::clone(&perm_hits_c);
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

                if first_line.starts_with("DELETE /api/v1/locks/r3-retry/wait") {
                    let hit = retry_hits_i.fetch_add(1, Ordering::SeqCst);
                    if hit < 2 {
                        let _ = client_stream
                            .write_all(
                                b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            )
                            .await;
                        return;
                    }
                }

                if first_line.starts_with("DELETE /api/v1/locks/r3-perm-fail/wait") {
                    perm_hits_i.fetch_add(1, Ordering::SeqCst);
                    let _ = client_stream
                        .write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    return;
                }

                let Ok(mut upstream) = tokio::net::TcpStream::connect(hub_addr).await else {
                    return;
                };
                let is_ws = head_str
                    .lines()
                    .any(|l| l.to_ascii_lowercase().starts_with("upgrade: websocket"));
                let forwarded_head: Vec<u8> = if is_ws {
                    head.clone()
                } else {
                    let mut out = String::new();
                    for line in head_str.split("\r\n") {
                        if line.is_empty() {
                            continue;
                        }
                        if line.to_ascii_lowercase().starts_with("connection:") {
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

                if first_line.starts_with("POST /api/v1/locks/r3-lost-resp/acquire")
                    && lost_hits_i.fetch_add(1, Ordering::SeqCst) == 0
                {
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
                    if content_len > 0 {
                        let mut body = vec![0u8; content_len];
                        if client_stream.read_exact(&mut body).await.is_err() {
                            return;
                        }
                        if upstream.write_all(&body).await.is_err() {
                            return;
                        }
                    }
                    let mut resp_sink = [0u8; 2048];
                    let _ = upstream.read(&mut resp_sink).await;
                    return;
                }

                let _ = tokio::io::copy_bidirectional(&mut client_stream, &mut upstream).await;
            });
        }
    });

    let proxy_url = format!("http://{proxy_addr}");

    let mut cfg_h = McpServerConfig::with_defaults(hub.base_url(), "mcp-r3-holder");
    cfg_h.worker_token = Some(hub.worker_token.clone());
    let mut holder = McpClientHarness::spawn(cfg_h).await;
    holder.wait_connected().await;

    let mut cfg_waiter = McpServerConfig::with_defaults(hub.base_url(), "mcp-r3-waiter");
    cfg_waiter.worker_token = Some(hub.worker_token.clone());
    let mut waiter = McpClientHarness::spawn(cfg_waiter).await;
    waiter.wait_connected().await;

    for (id, res) in [(1, "r3-retry"), (2, "r3-gate")] {
        let r = holder
            .call_tool(
                json!(id),
                "acquire_lock",
                json!({ "resource": res, "ttl_sec": 120 }),
            )
            .await;
        assert_eq!(r["result"]["structuredContent"]["status"], "acquired");
    }

    // 1. Transient rollback 503s (2 failures, 3rd succeeds) + lost `POST /acquire` response!
    let mut cfg_w1 = McpServerConfig::with_defaults(proxy_url.clone(), "mcp-r3-worker1");
    cfg_w1.worker_token = Some(hub.worker_token.clone());
    let mut w1 = McpClientHarness::spawn(cfg_w1).await;
    w1.wait_connected().await;

    w1.send_json(&json!({
        "jsonrpc": "2.0",
        "id": "r3-c1",
        "method": "tools/call",
        "params": {
            "name": "acquire_lock",
            "arguments": { "resource": "r3-retry", "wait_timeout_sec": 30 }
        }
    }))
    .await;
    let d1 = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < d1 {
        let locks = holder.call_tool(json!(10), "list_locks", json!({})).await;
        if locks["result"]["structuredContent"]["waiters"]
            .as_array()
            .is_some_and(|ws| ws.iter().any(|w| w["worker_id"] == "mcp-r3-worker1"))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    w1.send_json(&json!({
        "jsonrpc": "2.0",
        "method": "notifications/cancelled",
        "params": { "requestId": "r3-c1" }
    }))
    .await;
    let d2 = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut retry_cleared = false;
    while tokio::time::Instant::now() < d2 {
        let locks = holder.call_tool(json!(11), "list_locks", json!({})).await;
        if locks["result"]["structuredContent"]["waiters"]
            .as_array()
            .is_some_and(|ws| !ws.iter().any(|w| w["worker_id"] == "mcp-r3-worker1"))
        {
            retry_cleared = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        retry_cleared && retry_delete_hits.load(Ordering::SeqCst) >= 3,
        "rollback must retry past 2 transient 503s and clear waiter on hub (hits={})",
        retry_delete_hits.load(Ordering::SeqCst)
    );
    w1.send_json(&json!({ "jsonrpc": "2.0", "id": "p-ok", "method": "ping" }))
        .await;
    assert_eq!(w1.recv_json().await["id"], "p-ok");

    // 1b. Lost `POST /acquire` response after hub SQLite commit -> MCP MUST still roll back `r3-lost-resp`!
    let lost_resp = w1
        .call_tool(
            json!("r3-lost"),
            "acquire_lock",
            json!({ "resource": "r3-lost-resp", "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(lost_resp["result"]["isError"], true);
    assert_eq!(lost_resp_hits.load(Ordering::SeqCst), 1);
    let locks_after_lost = holder.call_tool(json!(12), "list_locks", json!({})).await;
    assert!(
        locks_after_lost["result"]["structuredContent"]["locks"]
            .as_array()
            .is_some_and(|arr| !arr.iter().any(|l| l["resource_name"] == "r3-lost-resp")),
        "lock committed before lost HTTP response MUST be rolled back via request_id: {locks_after_lost}"
    );
    w1.close_stdin_and_join().await;

    // 2. Permanent rollback failure (all DELETEs return 503) -> MCP detects unconfirmed rollback,
    //    terminates session, and hub WS disconnect releases the `delivery_confirmed = 0` lock AND
    //    promotes queued `mcp-r3-waiter` (`REQ-058 R3`)!
    let mut cfg_w2 = McpServerConfig::with_defaults(proxy_url, "mcp-r3-worker2");
    cfg_w2.worker_token = Some(hub.worker_token.clone());
    let server2 = McpServer::try_new(cfg_w2).expect("cfg");
    let (mut stdin2_w, stdin2_r) = tokio::io::duplex(16 * 1024);
    let (stdout2_w, mut stdout2_r) = tokio::io::duplex(16 * 1024);
    let (obs2_tx, obs2_rx) = oneshot::channel();
    let shutdown2 = CancellationToken::new();
    let s2_shutdown = shutdown2.clone();
    let server2_task = tokio::spawn(async move {
        server2
            .serve_io(stdin2_r, stdout2_w, s2_shutdown, Some(obs2_tx))
            .await
    });
    let _drain2 = tokio::spawn(async move {
        let mut buf = [0u8; 1024];
        while let Ok(n) = stdout2_r.read(&mut buf).await {
            if n == 0 {
                break;
            }
        }
    });
    let mut session2_rx = obs2_rx.await.expect("obs2");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if session2_rx.borrow().is_connected() {
                break;
            }
            session2_rx.changed().await.expect("watch");
        }
    })
    .await
    .expect("w2 connected");

    let batch2 = serde_json::to_string(&json!([
        {
            "jsonrpc": "2.0",
            "id": "pf-1",
            "method": "tools/call",
            "params": {
                "name": "acquire_lock",
                "arguments": { "resource": "r3-perm-fail", "wait_timeout_sec": 0 }
            }
        },
        {
            "jsonrpc": "2.0",
            "id": "pf-gate",
            "method": "tools/call",
            "params": {
                "name": "acquire_lock",
                "arguments": { "resource": "r3-gate", "wait_timeout_sec": 30 }
            }
        }
    ]))
    .expect("json");
    stdin2_w.write_all(batch2.as_bytes()).await.expect("w");
    stdin2_w.write_all(b"\n").await.expect("nl");
    stdin2_w.flush().await.expect("fl");

    let d3 = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut pf_acquired = false;
    while tokio::time::Instant::now() < d3 {
        let locks = holder.call_tool(json!(20), "list_locks", json!({})).await;
        if locks["result"]["structuredContent"]["locks"]
            .as_array()
            .is_some_and(|arr| {
                arr.iter().any(|l| {
                    l["resource_name"] == "r3-perm-fail" && l["owner_worker_id"] == "mcp-r3-worker2"
                })
            })
        {
            pf_acquired = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(pf_acquired, "w2 must acquire unconfirmed r3-perm-fail");

    let waiter_q = waiter
        .call_tool(
            json!(21),
            "acquire_lock",
            json!({ "resource": "r3-perm-fail", "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(waiter_q["result"]["structuredContent"]["status"], "queued");

    let cancel2 = serde_json::to_string(&json!([
        {
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": { "requestId": "pf-1" }
        },
        {
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": { "requestId": "pf-gate" }
        }
    ]))
    .expect("json");
    stdin2_w.write_all(cancel2.as_bytes()).await.expect("w");
    stdin2_w.write_all(b"\n").await.expect("nl");
    stdin2_w.flush().await.expect("fl");

    let exit2 = tokio::time::timeout(Duration::from_secs(8), server2_task)
        .await
        .expect("server2 must self-terminate when rollback fails permanently")
        .expect("join2");
    assert!(exit2.is_ok());
    drop(stdin2_w);
    assert!(
        perm_fail_delete_hits.load(Ordering::SeqCst) >= 3,
        "rollback must have attempted retries before escalating to WS teardown"
    );

    let d4 = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut promoted = false;
    while tokio::time::Instant::now() < d4 {
        let locks = holder.call_tool(json!(22), "list_locks", json!({})).await;
        if locks["result"]["structuredContent"]["locks"]
            .as_array()
            .is_some_and(|arr| {
                arr.iter().any(|l| {
                    l["resource_name"] == "r3-perm-fail" && l["owner_worker_id"] == "mcp-r3-waiter"
                })
            })
        {
            promoted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        promoted,
        "hub WS disconnect MUST release unconfirmed r3-perm-fail and promote queued mcp-r3-waiter"
    );

    waiter.close_stdin_and_join().await;
    holder.close_stdin_and_join().await;
    proxy_task.abort();
    hub.shutdown().await;
}

/// Async writer that immediately accepts `poll_write` (exposing full NDJSON lines including `\n`
/// to the host) while faulting or stalling `poll_flush` (`REQ-059 R2`).
struct FlushFaultWriter {
    buf: Arc<std::sync::Mutex<Vec<u8>>>,
    stall_flush: bool,
}

impl tokio::io::AsyncWrite for FlushFaultWriter {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        self.buf.lock().expect("lock").extend_from_slice(buf);
        std::task::Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        if self.stall_flush {
            std::task::Poll::Pending
        } else {
            std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "injected flush failure after newline became visible",
            )))
        }
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn mcp_r2_flush_failure_or_timeout_after_newline_preserves_visible_lease() {
    let hub = TestHub::start(false).await;

    let mut cfg_obs = McpServerConfig::with_defaults(hub.base_url(), "mcp-r2f-observer");
    cfg_obs.worker_token = Some(hub.worker_token.clone());
    let mut observer = McpClientHarness::spawn(cfg_obs).await;
    observer.wait_connected().await;

    for (idx, (worker_id, resource, stall_flush)) in [
        ("mcp-r2f-err", "r2f-flush-error", false),
        ("mcp-r2f-stall", "r2f-flush-stall", true),
    ]
    .into_iter()
    .enumerate()
    {
        let mut cfg = McpServerConfig::with_defaults(hub.base_url(), worker_id);
        cfg.worker_token = Some(hub.worker_token.clone());
        let server = McpServer::try_new(cfg).expect("cfg");
        let (mut stdin_w, stdin_r) = tokio::io::duplex(16 * 1024);
        let written_buf = Arc::new(std::sync::Mutex::new(Vec::new()));
        let writer = FlushFaultWriter {
            buf: Arc::clone(&written_buf),
            stall_flush,
        };
        let (obs_tx, obs_rx) = oneshot::channel();
        let shutdown = CancellationToken::new();
        let s_shutdown = shutdown.clone();
        let server_task = tokio::spawn(async move {
            server
                .serve_io(stdin_r, writer, s_shutdown, Some(obs_tx))
                .await
        });
        let mut session_rx = obs_rx.await.expect("obs");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if session_rx.borrow().is_connected() {
                    break;
                }
                session_rx.changed().await.expect("watch");
            }
        })
        .await
        .expect("connected");

        let req = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": "fl-1",
            "method": "tools/call",
            "params": {
                "name": "acquire_lock",
                "arguments": { "resource": resource, "ttl_sec": 120, "wait_timeout_sec": 0 }
            }
        }))
        .expect("json");
        stdin_w.write_all(req.as_bytes()).await.expect("w");
        stdin_w.write_all(b"\n").await.expect("nl");
        stdin_w.flush().await.expect("fl");

        // Server terminates on flush error/timeout while WS closes cleanly.
        let res = tokio::time::timeout(Duration::from_secs(5), server_task)
            .await
            .expect("server exits after flush fault")
            .expect("join");
        assert!(res.is_ok());
        drop(stdin_w);

        // Complete NDJSON line (including `\n`) WAS exposed to host!
        let emitted = String::from_utf8(written_buf.lock().expect("lock").clone()).expect("utf8");
        assert!(
            emitted.ends_with('\n'),
            "complete NDJSON line with newline must be visible: {emitted}"
        );
        let parsed: Value = serde_json::from_str(emitted.trim()).expect("valid json line");
        assert_eq!(parsed["result"]["structuredContent"]["status"], "acquired");
        let visible_lease_id = parsed["result"]["structuredContent"]["lock"]["lease_id"]
            .as_u64()
            .expect("visible lease_id");

        // Because the success line became visible AND hub pre-publish confirm already committed
        // `delivery_confirmed = 1`, neither MCP rollback NOR WS disconnect may release it (`REQ-059 R2`)!
        let locks = observer
            .call_tool(json!(10 + idx), "list_locks", json!({}))
            .await;
        assert!(
            locks["result"]["structuredContent"]["locks"]
                .as_array()
                .is_some_and(|arr| arr.iter().any(|l| {
                    l["resource_name"] == resource
                        && l["owner_worker_id"] == worker_id
                        && l["lease_id"].as_u64() == Some(visible_lease_id)
                })),
            "visible lease #{visible_lease_id} on '{resource}' MUST be preserved after flush fault and WS close: {locks}"
        );
    }

    observer.close_stdin_and_join().await;
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_r1_and_r3_lost_origin_with_overlapping_reacquire_and_confirm_faults_behave_safely() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let hub = TestHub::start(false).await;
    let hub_addr = hub.addr;

    let origin_hits = Arc::new(AtomicUsize::new(0));
    let confirm_503_hits = Arc::new(AtomicUsize::new(0));
    let confirm_false_hits = Arc::new(AtomicUsize::new(0));
    let release_origin_notify = Arc::new(tokio::sync::Notify::new());
    let origin_committed_notify = Arc::new(tokio::sync::Notify::new());

    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");

    let origin_hits_c = Arc::clone(&origin_hits);
    let confirm_503_c = Arc::clone(&confirm_503_hits);
    let confirm_false_c = Arc::clone(&confirm_false_hits);
    let release_origin_c = Arc::clone(&release_origin_notify);
    let origin_committed_c = Arc::clone(&origin_committed_notify);

    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let origin_hits_i = Arc::clone(&origin_hits_c);
            let confirm_503_i = Arc::clone(&confirm_503_c);
            let confirm_false_i = Arc::clone(&confirm_false_c);
            let release_origin_i = Arc::clone(&release_origin_c);
            let origin_committed_i = Arc::clone(&origin_committed_c);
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

                // R3 Case A: Permanent HTTP 503 on `POST /confirm` for `r3-confirm-503`.
                if first_line.starts_with("POST /api/v1/locks/r3-confirm-503/confirm") {
                    if content_len > 0 {
                        let mut drain = vec![0u8; content_len];
                        let _ = client_stream.read_exact(&mut drain).await;
                    }
                    confirm_503_i.fetch_add(1, Ordering::SeqCst);
                    let _ = client_stream
                        .write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    let _ = client_stream.shutdown().await;
                    return;
                }

                // R3 Case B: HTTP 200 `{ "confirmed": false }` on `POST /confirm` for `r3-confirm-false`.
                if first_line.starts_with("POST /api/v1/locks/r3-confirm-false/confirm") {
                    if content_len > 0 {
                        let mut drain = vec![0u8; content_len];
                        let _ = client_stream.read_exact(&mut drain).await;
                    }
                    confirm_false_i.fetch_add(1, Ordering::SeqCst);
                    let body = br#"{"confirmed":false}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = client_stream.write_all(resp.as_bytes()).await;
                    let _ = client_stream.write_all(body).await;
                    let _ = client_stream.shutdown().await;
                    return;
                }

                let Ok(mut upstream) = tokio::net::TcpStream::connect(hub_addr).await else {
                    return;
                };
                let is_ws = head_str
                    .lines()
                    .any(|l| l.to_ascii_lowercase().starts_with("upgrade: websocket"));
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

                // R1: First `POST /acquire` on `r1-lost-overlap` commits on hub, signals test,
                // waits until overlapping Call B has re-acquired into a pending batch, then drops
                // the HTTP response socket (lost origin response!).
                if first_line.starts_with("POST /api/v1/locks/r1-lost-overlap/acquire")
                    && origin_hits_i.fetch_add(1, Ordering::SeqCst) == 0
                {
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
                    if content_len > 0 {
                        let mut body = vec![0u8; content_len];
                        if client_stream.read_exact(&mut body).await.is_err() {
                            return;
                        }
                        if upstream.write_all(&body).await.is_err() {
                            return;
                        }
                    }
                    let mut resp_sink = [0u8; 2048];
                    let _ = upstream.read(&mut resp_sink).await;
                    origin_committed_i.notify_waiters();
                    release_origin_i.notified().await;
                    // Drop client_stream -> origin HTTP response lost while Call B holds ref!
                    return;
                }

                let _ = tokio::io::copy_bidirectional(&mut client_stream, &mut upstream).await;
            });
        }
    });

    let proxy_url = format!("http://{proxy_addr}");

    let mut cfg_h = McpServerConfig::with_defaults(hub.base_url(), "mcp-r13-holder");
    cfg_h.worker_token = Some(hub.worker_token.clone());
    let mut holder = McpClientHarness::spawn(cfg_h).await;
    holder.wait_connected().await;

    let mut cfg_w = McpServerConfig::with_defaults(hub.base_url(), "mcp-r13-waiter");
    cfg_w.worker_token = Some(hub.worker_token.clone());
    let mut waiter = McpClientHarness::spawn(cfg_w).await;
    waiter.wait_connected().await;

    let gate_acq = holder
        .call_tool(
            json!(1),
            "acquire_lock",
            json!({ "resource": "r13-gate", "ttl_sec": 120 }),
        )
        .await;
    assert_eq!(
        gate_acq["result"]["structuredContent"]["status"],
        "acquired"
    );

    // --- 1. REQ-059 R1: Origin Call A loses HTTP response WHILE Call B is holding the re-acquired
    //     unconfirmed lease inside a pending batch -> Call A's rollback MUST NOT release Call B's lock!
    {
        let mut cfg_a = McpServerConfig::with_defaults(proxy_url.clone(), "mcp-r13-overlap");
        cfg_a.worker_token = Some(hub.worker_token.clone());
        let mut worker = McpClientHarness::spawn(cfg_a).await;
        worker.wait_connected().await;

        let committed_wait = origin_committed_notify.notified();
        tokio::pin!(committed_wait);
        committed_wait.as_mut().enable();

        // Launch Call A (response will be held by proxy after hub commit).
        worker
            .send_json(&json!({
                "jsonrpc": "2.0",
                "id": "call-a",
                "method": "tools/call",
                "params": {
                    "name": "acquire_lock",
                    "arguments": { "resource": "r1-lost-overlap", "ttl_sec": 120, "wait_timeout_sec": 0 }
                }
            }))
            .await;
        tokio::time::timeout(Duration::from_secs(5), committed_wait)
            .await
            .expect("Call A committed on hub");

        // Launch Batch B: re-acquires `r1-lost-overlap` (unconfirmed, held back by `b-gate`!).
        worker
            .send_json(&json!([
                {
                    "jsonrpc": "2.0",
                    "id": "call-b",
                    "method": "tools/call",
                    "params": {
                        "name": "acquire_lock",
                        "arguments": { "resource": "r1-lost-overlap", "ttl_sec": 180, "wait_timeout_sec": 0 }
                    }
                },
                {
                    "jsonrpc": "2.0",
                    "id": "b-gate",
                    "method": "tools/call",
                    "params": {
                        "name": "acquire_lock",
                        "arguments": { "resource": "r13-gate", "wait_timeout_sec": 30 }
                    }
                }
            ]))
            .await;

        // Wait until `b-gate` is queued on hub (proving Batch B reached hub and re-acquired `r1-lost-overlap`).
        let d_b = tokio::time::Instant::now() + Duration::from_secs(5);
        while tokio::time::Instant::now() < d_b {
            let locks = holder.call_tool(json!(2), "list_locks", json!({})).await;
            if locks["result"]["structuredContent"]["waiters"]
                .as_array()
                .is_some_and(|ws| ws.iter().any(|w| w["worker_id"] == "mcp-r13-overlap"))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // Now drop Call A's HTTP response! Call A receives transport error and runs `request_id` rollback.
        release_origin_notify.notify_waiters();
        let a_reply = worker.recv_json().await;
        assert_eq!(a_reply["id"], "call-a");
        assert_eq!(a_reply["result"]["isError"], true);

        // Cancel `b-gate` so Batch B proceeds to pre-publish confirm + stdout emit of `call-b`:
        // `call-b` MUST receive a VALID lease that is still active on the hub (`REQ-059 R1`)!
        worker
            .send_json(&json!({
                "jsonrpc": "2.0",
                "method": "notifications/cancelled",
                "params": { "requestId": "b-gate" }
            }))
            .await;
        let b_reply = worker.recv_json().await;
        let b_arr = b_reply.as_array().expect("batch B reply array");
        assert_eq!(b_arr.len(), 1);
        assert_eq!(b_arr[0]["id"], "call-b");
        assert_eq!(
            b_arr[0]["result"]["structuredContent"]["status"],
            "acquired"
        );
        let b_lease_id = b_arr[0]["result"]["structuredContent"]["lock"]["lease_id"]
            .as_u64()
            .expect("b lease_id");

        // Prove the lease is genuinely valid on the hub by renewing it!
        let renew_ok = worker
            .call_tool(
                json!("b-renew"),
                "renew_lock",
                json!({ "resource": "r1-lost-overlap", "lease_id": b_lease_id, "ttl_sec": 240 }),
            )
            .await;
        assert_eq!(renew_ok["result"]["isError"], false);

        worker.close_stdin_and_join().await;
    }

    // --- 2. REQ-059 R3 Case A: Permanent HTTP 503 on `POST /confirm` -> ZERO bytes of success
    //     emitted on stdout, session terminates, and WS disconnect purges unconfirmed lock + promotes waiter!
    {
        let mut cfg_c = McpServerConfig::with_defaults(proxy_url.clone(), "mcp-r13-c503");
        cfg_c.worker_token = Some(hub.worker_token.clone());
        let server_c = McpServer::try_new(cfg_c).expect("cfg");
        let (mut stdin_w, stdin_r) = tokio::io::duplex(16 * 1024);
        let (stdout_w, mut stdout_r) = tokio::io::duplex(16 * 1024);
        let (obs_tx, obs_rx) = oneshot::channel();
        let shutdown = CancellationToken::new();
        let s_shutdown = shutdown.clone();
        let server_task = tokio::spawn(async move {
            server_c
                .serve_io(stdin_r, stdout_w, s_shutdown, Some(obs_tx))
                .await
        });
        let collected_stdout = tokio::spawn(async move {
            let mut buf = Vec::new();
            let _ = stdout_r.read_to_end(&mut buf).await;
            String::from_utf8_lossy(&buf).into_owned()
        });
        let mut session_rx = obs_rx.await.expect("obs");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if session_rx.borrow().is_connected() {
                    break;
                }
                session_rx.changed().await.expect("watch");
            }
        })
        .await
        .expect("c503 connected");

        let req = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": "c503-1",
            "method": "tools/call",
            "params": {
                "name": "acquire_lock",
                "arguments": { "resource": "r3-confirm-503", "wait_timeout_sec": 0 }
            }
        }))
        .expect("json");
        stdin_w.write_all(req.as_bytes()).await.expect("w");
        stdin_w.write_all(b"\n").await.expect("nl");
        stdin_w.flush().await.expect("fl");

        let exit_res = tokio::time::timeout(Duration::from_secs(8), server_task)
            .await
            .expect("server must terminate when pre-publish confirm fails permanently")
            .expect("join");
        assert!(exit_res.is_ok());
        drop(stdin_w);

        let emitted = collected_stdout.await.expect("stdout join");
        assert!(
            !emitted.contains("r3-confirm-503") && !emitted.contains("acquired"),
            "stdout MUST NOT publish an unconfirmed lease when confirm returns 503: {emitted}"
        );
        assert!(
            confirm_503_hits.load(Ordering::SeqCst) >= 3,
            "confirm must retry transient 503s before aborting"
        );
        let locks_c503 = holder.call_tool(json!(30), "list_locks", json!({})).await;
        assert!(
            locks_c503["result"]["structuredContent"]["locks"]
                .as_array()
                .is_some_and(|arr| !arr.iter().any(|l| l["resource_name"] == "r3-confirm-503")),
            "unconfirmed lock must be cleaned up on hub when confirm fails: {locks_c503}"
        );
    }

    // --- 3. REQ-059 R3 Case B: HTTP 200 `{ "confirmed": false }` on `POST /confirm` -> NEVER
    //     treated as confirmed! Single & batch return `ERR_STALE_LEASE` (`isError: true`) instead of
    //     publishing a fake success, and hub lock is rolled back.
    {
        let mut cfg_f = McpServerConfig::with_defaults(proxy_url, "mcp-r13-cfalse");
        cfg_f.worker_token = Some(hub.worker_token.clone());
        let mut worker_f = McpClientHarness::spawn(cfg_f).await;
        worker_f.wait_connected().await;

        let single_resp = worker_f
            .call_tool(
                json!("cf-single"),
                "acquire_lock",
                json!({ "resource": "r3-confirm-false", "wait_timeout_sec": 0 }),
            )
            .await;
        assert_eq!(single_resp["result"]["isError"], true);
        assert_eq!(
            single_resp["result"]["structuredContent"]["error"]["code"],
            "ERR_STALE_LEASE"
        );

        worker_f
            .send_json(&json!([
                {
                    "jsonrpc": "2.0",
                    "id": "cf-batch",
                    "method": "tools/call",
                    "params": {
                        "name": "acquire_lock",
                        "arguments": { "resource": "r3-confirm-false", "wait_timeout_sec": 0 }
                    }
                },
                {
                    "jsonrpc": "2.0",
                    "id": "cf-ping",
                    "method": "ping"
                }
            ]))
            .await;
        let batch_resp = worker_f.recv_json().await;
        let arr = batch_resp.as_array().expect("batch array");
        assert_eq!(arr.len(), 2);
        let cf_item = arr
            .iter()
            .find(|v| v["id"] == "cf-batch")
            .expect("cf-batch");
        assert_eq!(cf_item["result"]["isError"], true);
        assert_eq!(
            cf_item["result"]["structuredContent"]["error"]["code"],
            "ERR_STALE_LEASE"
        );
        assert!(confirm_false_hits.load(Ordering::SeqCst) >= 2);

        let locks_cf = holder.call_tool(json!(31), "list_locks", json!({})).await;
        assert!(
            locks_cf["result"]["structuredContent"]["locks"]
                .as_array()
                .is_some_and(|arr| !arr.iter().any(|l| l["resource_name"] == "r3-confirm-false")),
            "unconfirmed lock rejected by confirm=false must be rolled back on hub: {locks_cf}"
        );

        worker_f.close_stdin_and_join().await;
    }

    waiter.close_stdin_and_join().await;
    holder.close_stdin_and_join().await;
    proxy_task.abort();
    hub.shutdown().await;
}

/// Async writer that fails with `BrokenPipe` BEFORE a complete NDJSON line (`\n`) is ever
/// written, proving pre-newline visibility boundaries (`REQ-060 R2`).
struct PreNewlineFaultWriter {
    buf: Arc<std::sync::Mutex<Vec<u8>>>,
    max_bytes: usize,
}

impl tokio::io::AsyncWrite for PreNewlineFaultWriter {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let mut guard = self.buf.lock().expect("lock");
        if guard.len() >= self.max_bytes {
            return std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "injected pre-newline stdout failure",
            )));
        }
        let remaining = self.max_bytes - guard.len();
        let take = buf.len().min(remaining);
        guard.extend_from_slice(&buf[..take]);
        std::task::Poll::Ready(Ok(take))
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn mcp_req060_r1_confirm_lost_response_and_batch_partial_confirm_release_unpublished_locks() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let hub = TestHub::start(false).await;
    let hub_addr = hub.addr;

    let lost_confirm_hits = Arc::new(AtomicUsize::new(0));
    let batch_b_503_hits = Arc::new(AtomicUsize::new(0));
    let lost_confirm_committed = Arc::new(tokio::sync::Notify::new());
    let lost_confirm_release_drop = Arc::new(tokio::sync::Notify::new());
    let batch_a_confirmed = Arc::new(tokio::sync::Notify::new());
    let batch_b_allow_503 = Arc::new(tokio::sync::Notify::new());

    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");

    let lost_hits_c = Arc::clone(&lost_confirm_hits);
    let b503_hits_c = Arc::clone(&batch_b_503_hits);
    let lost_committed_c = Arc::clone(&lost_confirm_committed);
    let lost_drop_c = Arc::clone(&lost_confirm_release_drop);
    let ba_conf_c = Arc::clone(&batch_a_confirmed);
    let bb_allow_c = Arc::clone(&batch_b_allow_503);

    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let lost_hits_i = Arc::clone(&lost_hits_c);
            let b503_hits_i = Arc::clone(&b503_hits_c);
            let lost_committed_i = Arc::clone(&lost_committed_c);
            let lost_drop_i = Arc::clone(&lost_drop_c);
            let ba_conf_i = Arc::clone(&ba_conf_c);
            let bb_allow_i = Arc::clone(&bb_allow_c);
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

                // Batch item B confirm: hold first 503 until test queues waiter behind A, then
                // permanently return HTTP 503 on all attempts.
                if first_line.starts_with("POST /api/v1/locks/r60-batch-b/confirm") {
                    if content_len > 0 {
                        let mut drain = vec![0u8; content_len];
                        let _ = client_stream.read_exact(&mut drain).await;
                    }
                    let hit = b503_hits_i.fetch_add(1, Ordering::SeqCst);
                    if hit == 0 {
                        bb_allow_i.notified().await;
                    }
                    let _ = client_stream
                        .write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    let _ = client_stream.shutdown().await;
                    return;
                }

                let Ok(mut upstream) = tokio::net::TcpStream::connect(hub_addr).await else {
                    return;
                };
                let is_ws = head_str
                    .lines()
                    .any(|l| l.to_ascii_lowercase().starts_with("upgrade: websocket"));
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

                // Single-call Case: forward `POST /confirm` to real hub so SQLite commits
                // `delivery_confirmed = 1, confirmed_by_request_id = rid`, drain hub's HTTP 200,
                // then drop the client socket without forwarding the response (all 3 attempts!).
                if first_line.starts_with("POST /api/v1/locks/r60-lost-confirm/confirm") {
                    if content_len > 0 {
                        let mut body = vec![0u8; content_len];
                        if client_stream.read_exact(&mut body).await.is_err() {
                            return;
                        }
                        if upstream.write_all(&body).await.is_err() {
                            return;
                        }
                    }
                    let mut hub_resp = Vec::new();
                    let _ = upstream.read_to_end(&mut hub_resp).await;
                    let hit = lost_hits_i.fetch_add(1, Ordering::SeqCst);
                    if hit == 0 {
                        lost_committed_i.notify_one();
                        lost_drop_i.notified().await;
                    }
                    let _ = client_stream.shutdown().await;
                    return;
                }

                // Batch item A confirm: forward to hub normally, notify test once hub committed.
                if first_line.starts_with("POST /api/v1/locks/r60-batch-a/confirm") {
                    if content_len > 0 {
                        let mut body = vec![0u8; content_len];
                        if client_stream.read_exact(&mut body).await.is_err() {
                            return;
                        }
                        if upstream.write_all(&body).await.is_err() {
                            return;
                        }
                    }
                    let mut hub_resp = Vec::new();
                    if upstream.read_to_end(&mut hub_resp).await.is_ok() {
                        let _ = client_stream.write_all(&hub_resp).await;
                        let _ = client_stream.shutdown().await;
                        ba_conf_i.notify_one();
                    }
                    return;
                }

                let _ = tokio::io::copy_bidirectional(&mut client_stream, &mut upstream).await;
            });
        }
    });

    let proxy_url = format!("http://{proxy_addr}");

    let mut cfg_obs = McpServerConfig::with_defaults(hub.base_url(), "mcp-r60-r1-obs");
    cfg_obs.worker_token = Some(hub.worker_token.clone());
    let mut observer = McpClientHarness::spawn(cfg_obs).await;
    observer.wait_connected().await;

    let mut cfg_waiter = McpServerConfig::with_defaults(hub.base_url(), "mcp-r60-r1-waiter");
    cfg_waiter.worker_token = Some(hub.worker_token.clone());
    let mut waiter = McpClientHarness::spawn(cfg_waiter).await;
    waiter.wait_connected().await;

    // --- Case 1: Single call `/confirm` commits on hub, then response is lost on all 3 attempts.
    {
        let mut cfg_w1 = McpServerConfig::with_defaults(&proxy_url, "mcp-r60-r1-single");
        cfg_w1.worker_token = Some(hub.worker_token.clone());
        let server1 = McpServer::try_new(cfg_w1).expect("cfg");
        let (mut stdin_w, stdin_r) = tokio::io::duplex(16 * 1024);
        let (stdout_w, mut stdout_r) = tokio::io::duplex(16 * 1024);
        let (obs_tx, obs_rx) = oneshot::channel();
        let shutdown = CancellationToken::new();
        let s_shutdown = shutdown.clone();
        let server_task = tokio::spawn(async move {
            server1
                .serve_io(stdin_r, stdout_w, s_shutdown, Some(obs_tx))
                .await
        });
        let captured = tokio::spawn(async move {
            let mut out = Vec::new();
            let _ = stdout_r.read_to_end(&mut out).await;
            out
        });
        let mut session_rx = obs_rx.await.expect("obs");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if session_rx.borrow().is_connected() {
                    break;
                }
                session_rx.changed().await.expect("watch");
            }
        })
        .await
        .expect("w1 connected");

        let req = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": "r60-lost-1",
            "method": "tools/call",
            "params": {
                "name": "acquire_lock",
                "arguments": { "resource": "r60-lost-confirm", "ttl_sec": 300, "wait_timeout_sec": 0 }
            }
        }))
        .expect("json");
        stdin_w.write_all(req.as_bytes()).await.expect("w");
        stdin_w.write_all(b"\n").await.expect("nl");
        stdin_w.flush().await.expect("fl");

        tokio::time::timeout(Duration::from_secs(5), lost_confirm_committed.notified())
            .await
            .expect("hub committed confirm before drop");

        // Queue waiter behind the now-confirmed-on-hub-but-unpublished lock.
        let q = waiter
            .call_tool(
                json!("w-q1"),
                "acquire_lock",
                json!({ "resource": "r60-lost-confirm", "wait_timeout_sec": 0 }),
            )
            .await;
        assert_eq!(q["result"]["structuredContent"]["status"], "queued");

        lost_confirm_release_drop.notify_one();

        let exit = tokio::time::timeout(Duration::from_secs(8), server_task)
            .await
            .expect("w1 must terminate on lost confirm response")
            .expect("join1");
        assert!(exit.is_ok());
        drop(stdin_w);

        let bytes = captured.await.expect("cap1");
        assert!(
            bytes.is_empty(),
            "0 bytes of success may be emitted on lost confirm response: {:?}",
            String::from_utf8_lossy(&bytes)
        );
        assert!(lost_confirm_hits.load(Ordering::SeqCst) >= 3);

        // Waiter MUST be atomically promoted by `rollback_confirmed = true`!
        let locks = observer
            .call_tool(json!(101), "list_locks", json!({}))
            .await;
        assert!(
            locks["result"]["structuredContent"]["locks"]
                .as_array()
                .is_some_and(|arr| arr.iter().any(|l| {
                    l["resource_name"] == "r60-lost-confirm"
                        && l["owner_worker_id"] == "mcp-r60-r1-waiter"
                })),
            "unpublished confirmed lock after lost confirm response MUST be released and promote waiter: {locks}"
        );
    }

    // --- Case 2: Batch `[A, B]` where A confirms `200 confirmed:true` on hub while B fails 503.
    {
        let mut cfg_w2 = McpServerConfig::with_defaults(&proxy_url, "mcp-r60-r1-batch");
        cfg_w2.worker_token = Some(hub.worker_token.clone());
        let server2 = McpServer::try_new(cfg_w2).expect("cfg");
        let (mut stdin_w, stdin_r) = tokio::io::duplex(16 * 1024);
        let (stdout_w, mut stdout_r) = tokio::io::duplex(16 * 1024);
        let (obs_tx, obs_rx) = oneshot::channel();
        let shutdown = CancellationToken::new();
        let s_shutdown = shutdown.clone();
        let server_task = tokio::spawn(async move {
            server2
                .serve_io(stdin_r, stdout_w, s_shutdown, Some(obs_tx))
                .await
        });
        let captured = tokio::spawn(async move {
            let mut out = Vec::new();
            let _ = stdout_r.read_to_end(&mut out).await;
            out
        });
        let mut session_rx = obs_rx.await.expect("obs");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if session_rx.borrow().is_connected() {
                    break;
                }
                session_rx.changed().await.expect("watch");
            }
        })
        .await
        .expect("w2 connected");

        let batch = serde_json::to_string(&json!([
            {
                "jsonrpc": "2.0",
                "id": "r60-ba",
                "method": "tools/call",
                "params": {
                    "name": "acquire_lock",
                    "arguments": { "resource": "r60-batch-a", "ttl_sec": 300, "wait_timeout_sec": 0 }
                }
            },
            {
                "jsonrpc": "2.0",
                "id": "r60-bb",
                "method": "tools/call",
                "params": {
                    "name": "acquire_lock",
                    "arguments": { "resource": "r60-batch-b", "ttl_sec": 300, "wait_timeout_sec": 0 }
                }
            }
        ]))
        .expect("json");
        stdin_w.write_all(batch.as_bytes()).await.expect("w");
        stdin_w.write_all(b"\n").await.expect("nl");
        stdin_w.flush().await.expect("fl");

        tokio::time::timeout(Duration::from_secs(5), batch_a_confirmed.notified())
            .await
            .expect("batch A confirmed on hub");

        let q_a = waiter
            .call_tool(
                json!("w-qa"),
                "acquire_lock",
                json!({ "resource": "r60-batch-a", "wait_timeout_sec": 0 }),
            )
            .await;
        assert_eq!(q_a["result"]["structuredContent"]["status"], "queued");

        batch_b_allow_503.notify_one();

        let exit = tokio::time::timeout(Duration::from_secs(8), server_task)
            .await
            .expect("w2 must terminate on partial batch confirm transport error")
            .expect("join2");
        assert!(exit.is_ok());
        drop(stdin_w);

        let bytes = captured.await.expect("cap2");
        assert!(
            bytes.is_empty(),
            "0 bytes may be emitted when batch confirm partially fails: {:?}",
            String::from_utf8_lossy(&bytes)
        );
        assert!(batch_b_503_hits.load(Ordering::SeqCst) >= 3);

        // Both `r60-batch-a` (promoted to waiter!) and `r60-batch-b` (removed) MUST be cleaned up!
        let locks = observer
            .call_tool(json!(102), "list_locks", json!({}))
            .await;
        let arr = locks["result"]["structuredContent"]["locks"]
            .as_array()
            .expect("locks arr");
        assert!(
            arr.iter().any(|l| {
                l["resource_name"] == "r60-batch-a" && l["owner_worker_id"] == "mcp-r60-r1-waiter"
            }),
            "already-confirmed batch item A MUST be rolled back and promote waiter: {locks}"
        );
        assert!(
            !arr.iter().any(|l| l["resource_name"] == "r60-batch-b"),
            "unconfirmed batch item B MUST be cleaned up: {locks}"
        );
    }

    waiter.close_stdin_and_join().await;
    observer.close_stdin_and_join().await;
    proxy_task.abort();
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_req060_r2_reconnected_session_pre_newline_failure_preserves_prior_confirmed_lease() {
    let hub = TestHub::start(false).await;

    let mut cfg_obs = McpServerConfig::with_defaults(hub.base_url(), "mcp-r60-r2-obs");
    cfg_obs.worker_token = Some(hub.worker_token.clone());
    let mut observer = McpClientHarness::spawn(cfg_obs).await;
    observer.wait_connected().await;

    let mut cfg_waiter = McpServerConfig::with_defaults(hub.base_url(), "mcp-r60-r2-waiter");
    cfg_waiter.worker_token = Some(hub.worker_token.clone());
    let mut waiter = McpClientHarness::spawn(cfg_waiter).await;
    waiter.wait_connected().await;

    // 1. Session 1 of `mcp-r60-r2-worker` acquires and receives `r60-reconnect-lock` normally,
    //    then cleanly disconnects (confirmed lease remains alive on hub per ADR-004).
    let original_lease_id = {
        let mut cfg1 = McpServerConfig::with_defaults(hub.base_url(), "mcp-r60-r2-worker");
        cfg1.worker_token = Some(hub.worker_token.clone());
        let mut s1 = McpClientHarness::spawn(cfg1).await;
        s1.wait_connected().await;
        let acq = s1
            .call_tool(
                json!("s1-acq"),
                "acquire_lock",
                json!({ "resource": "r60-reconnect-lock", "ttl_sec": 300, "wait_timeout_sec": 0 }),
            )
            .await;
        assert_eq!(acq["result"]["structuredContent"]["status"], "acquired");
        let lid = acq["result"]["structuredContent"]["lock"]["lease_id"]
            .as_u64()
            .expect("lease_id");
        s1.close_stdin_and_join().await;
        lid
    };

    // Queue another worker behind the confirmed lease to verify no spurious promotion occurs.
    let q = waiter
        .call_tool(
            json!("w-q"),
            "acquire_lock",
            json!({ "resource": "r60-reconnect-lock", "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(q["result"]["structuredContent"]["status"], "queued");

    // 2. Fresh reconnected Session 2 of the SAME worker (empty local LockDeliveryLedger!)
    //    re-acquires `r60-reconnect-lock`, confirms on hub, then fails stdout BEFORE `\n`!
    let mut cfg2 = McpServerConfig::with_defaults(hub.base_url(), "mcp-r60-r2-worker");
    cfg2.worker_token = Some(hub.worker_token.clone());
    let server2 = McpServer::try_new(cfg2).expect("cfg2");
    let (mut stdin_w, stdin_r) = tokio::io::duplex(16 * 1024);
    let written_buf = Arc::new(std::sync::Mutex::new(Vec::new()));
    let writer = PreNewlineFaultWriter {
        buf: Arc::clone(&written_buf),
        max_bytes: 12,
    };
    let (obs_tx, obs_rx) = oneshot::channel();
    let shutdown = CancellationToken::new();
    let s_shutdown = shutdown.clone();
    let server2_task = tokio::spawn(async move {
        server2
            .serve_io(stdin_r, writer, s_shutdown, Some(obs_tx))
            .await
    });
    let mut session_rx = obs_rx.await.expect("obs2");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if session_rx.borrow().is_connected() {
                break;
            }
            session_rx.changed().await.expect("watch");
        }
    })
    .await
    .expect("s2 connected");

    let req = serde_json::to_string(&json!({
        "jsonrpc": "2.0",
        "id": "s2-reacq",
        "method": "tools/call",
        "params": {
            "name": "acquire_lock",
            "arguments": { "resource": "r60-reconnect-lock", "ttl_sec": 300, "wait_timeout_sec": 0 }
        }
    }))
    .expect("json");
    stdin_w.write_all(req.as_bytes()).await.expect("w");
    stdin_w.write_all(b"\n").await.expect("nl");
    stdin_w.flush().await.expect("fl");

    let exit = tokio::time::timeout(Duration::from_secs(5), server2_task)
        .await
        .expect("s2 exits after pre-newline stdout fault")
        .expect("join2");
    assert!(exit.is_ok());
    drop(stdin_w);

    let emitted = written_buf.lock().expect("lock").clone();
    assert!(
        !emitted.contains(&b'\n'),
        "failure must have happened strictly before newline: {:?}",
        String::from_utf8_lossy(&emitted)
    );

    // 3. Original confirmed lease from Session 1 MUST STILL BE INTACT (NOT released, waiter NOT promoted)!
    let locks = observer
        .call_tool(json!(201), "list_locks", json!({}))
        .await;
    assert!(
        locks["result"]["structuredContent"]["locks"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|l| {
                l["resource_name"] == "r60-reconnect-lock"
                    && l["owner_worker_id"] == "mcp-r60-r2-worker"
                    && l["lease_id"].as_u64() == Some(original_lease_id)
            })),
        "prior confirmed lease #{original_lease_id} MUST be preserved after reconnected pre-newline failure: {locks}"
    );

    waiter.close_stdin_and_join().await;
    observer.close_stdin_and_join().await;
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_req060_r3_slow_confirm_does_not_stall_or_terminate_healthy_stdout_for_other_calls() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let hub = TestHub::start(false).await;
    let hub_addr = hub.addr;

    let slow_confirm_hits = Arc::new(AtomicUsize::new(0));
    let slow_confirm_entered = Arc::new(tokio::sync::Notify::new());

    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");

    let hits_c = Arc::clone(&slow_confirm_hits);
    let entered_c = Arc::clone(&slow_confirm_entered);

    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let hits_i = Arc::clone(&hits_c);
            let entered_i = Arc::clone(&entered_c);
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

                // First `/confirm` on `r60-slow-confirm` stalls for 700ms (> 500ms STDOUT_DELIVER_TIMEOUT)
                // then returns transient 503; second attempt forwards cleanly to the hub.
                if first_line.starts_with("POST /api/v1/locks/r60-slow-confirm/confirm")
                    && hits_i.fetch_add(1, Ordering::SeqCst) == 0
                {
                    if content_len > 0 {
                        let mut drain = vec![0u8; content_len];
                        let _ = client_stream.read_exact(&mut drain).await;
                    }
                    entered_i.notify_one();
                    tokio::time::sleep(Duration::from_millis(700)).await;
                    let _ = client_stream
                        .write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    let _ = client_stream.shutdown().await;
                    return;
                }

                let Ok(mut upstream) = tokio::net::TcpStream::connect(hub_addr).await else {
                    return;
                };
                let is_ws = head_str
                    .lines()
                    .any(|l| l.to_ascii_lowercase().starts_with("upgrade: websocket"));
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
                let _ = tokio::io::copy_bidirectional(&mut client_stream, &mut upstream).await;
            });
        }
    });

    let proxy_url = format!("http://{proxy_addr}");
    let mut cfg = McpServerConfig::with_defaults(proxy_url, "mcp-r60-r3-worker");
    cfg.worker_token = Some(hub.worker_token.clone());
    let mut client = McpClientHarness::spawn(cfg).await;
    client.wait_connected().await;

    // Send Call A (`acquire_lock` whose `/confirm` will block for 700ms + retry).
    client
        .send_json(&json!({
            "jsonrpc": "2.0",
            "id": "r60-slow-a",
            "method": "tools/call",
            "params": {
                "name": "acquire_lock",
                "arguments": { "resource": "r60-slow-confirm", "wait_timeout_sec": 0 }
            }
        }))
        .await;

    tokio::time::timeout(Duration::from_secs(5), slow_confirm_entered.notified())
        .await
        .expect("call A entered slow /confirm");

    // While A's `/confirm` is blocked for 700ms, send independent tool call B (`list_locks`).
    // Because `/confirm` now runs outside `writer_task`, B MUST complete immediately (< 450ms)
    // without tripping the 500ms `STDOUT_DELIVER_TIMEOUT` or terminating the session (`REQ-060 R3`)!
    let t0 = tokio::time::Instant::now();
    client
        .send_json(&json!({
            "jsonrpc": "2.0",
            "id": "r60-fast-b",
            "method": "tools/call",
            "params": { "name": "list_locks", "arguments": {} }
        }))
        .await;

    let resp_b = tokio::time::timeout(Duration::from_millis(450), client.recv_json())
        .await
        .expect("independent list_locks MUST bypass slow /confirm of call A on stdout");
    assert_eq!(resp_b["id"], "r60-fast-b");
    assert_eq!(resp_b["result"]["isError"], false);
    assert!(
        t0.elapsed() < Duration::from_millis(450),
        "call B should not be head-of-line blocked by call A's 700ms confirm"
    );

    // Next, A's retry succeeds and delivers cleanly on the same healthy session.
    let resp_a = tokio::time::timeout(Duration::from_secs(5), client.recv_json())
        .await
        .expect("call A must complete after transient 503 retry");
    assert_eq!(resp_a["id"], "r60-slow-a");
    assert_eq!(resp_a["result"]["isError"], false);
    assert_eq!(resp_a["result"]["structuredContent"]["status"], "acquired");
    assert!(slow_confirm_hits.load(Ordering::SeqCst) >= 2);

    // Session stays completely healthy afterwards.
    client
        .send_json(&json!({ "jsonrpc": "2.0", "id": "r60-ping-after", "method": "ping" }))
        .await;
    let pong = client.recv_json().await;
    assert_eq!(pong["id"], "r60-ping-after");

    client.close_stdin_and_join().await;
    proxy_task.abort();
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_req061_r1_delayed_origin_rollback_cannot_release_concurrent_reacquire_delivered_to_host()
 {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let hub = TestHub::start(false).await;
    let hub_addr = hub.addr;

    let acq_hits = Arc::new(AtomicUsize::new(0));
    let confirm_hits = Arc::new(AtomicUsize::new(0));
    let delete_hits = Arc::new(AtomicUsize::new(0));
    let a_confirm_committed = Arc::new(tokio::sync::Notify::new());
    let b_acquire_committed = Arc::new(tokio::sync::Notify::new());
    let release_b_acquire = Arc::new(tokio::sync::Notify::new());
    let a_delete_intercepted = Arc::new(tokio::sync::Notify::new());
    let release_a_delete = Arc::new(tokio::sync::Notify::new());
    let b_published_done = Arc::new(tokio::sync::Notify::new());

    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");

    let acq_c = Arc::clone(&acq_hits);
    let conf_c = Arc::clone(&confirm_hits);
    let del_c = Arc::clone(&delete_hits);
    let a_conf_c = Arc::clone(&a_confirm_committed);
    let b_acq_c = Arc::clone(&b_acquire_committed);
    let rel_b_c = Arc::clone(&release_b_acquire);
    let a_del_int_c = Arc::clone(&a_delete_intercepted);
    let rel_a_del_c = Arc::clone(&release_a_delete);
    let b_pub_c = Arc::clone(&b_published_done);

    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let acq_i = Arc::clone(&acq_c);
            let conf_i = Arc::clone(&conf_c);
            let del_i = Arc::clone(&del_c);
            let a_conf_i = Arc::clone(&a_conf_c);
            let b_acq_i = Arc::clone(&b_acq_c);
            let rel_b_i = Arc::clone(&rel_b_c);
            let a_del_int_i = Arc::clone(&a_del_int_c);
            let rel_a_del_i = Arc::clone(&rel_a_del_c);
            let b_pub_i = Arc::clone(&b_pub_c);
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

                // Intercept A's `DELETE /wait?rollback_confirmed=true` BEFORE forwarding to hub,
                // hold until B has finished publishing to stdout AND finalized `Published`, then
                // deliver A's delayed DELETE to the real hub (`REQ-061 R1` exact repro).
                if first_line.starts_with("DELETE /api/v1/locks/r61-r1-race/wait")
                    && first_line.contains("rollback_confirmed=true")
                    && del_i.fetch_add(1, Ordering::SeqCst) == 0
                {
                    a_del_int_i.notify_one();
                    rel_a_del_i.notified().await;
                }

                let Ok(mut upstream) = tokio::net::TcpStream::connect(hub_addr).await else {
                    return;
                };
                let is_ws = head_str
                    .lines()
                    .any(|l| l.to_ascii_lowercase().starts_with("upgrade: websocket"));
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

                let mut req_body = Vec::new();
                if !is_ws && content_len > 0 {
                    req_body.resize(content_len, 0);
                    if client_stream.read_exact(&mut req_body).await.is_err() {
                        return;
                    }
                    if upstream.write_all(&req_body).await.is_err() {
                        return;
                    }
                }

                // 1. A's first `/confirm` (stage=publishing): commit on real hub, signal test,
                //    then hold HTTP response until test cancels A!
                if first_line.starts_with("POST /api/v1/locks/r61-r1-race/confirm") {
                    let body_str = String::from_utf8_lossy(&req_body);
                    let mut hub_resp = Vec::new();
                    let _ = upstream.read_to_end(&mut hub_resp).await;
                    if body_str.contains("\"publishing\"")
                        && conf_i.fetch_add(1, Ordering::SeqCst) == 0
                    {
                        a_conf_i.notify_one();
                        // Hold A's confirm response indefinitely until client cancels it.
                        let _ = tokio::time::sleep(Duration::from_secs(10)).await;
                        return;
                    }
                    let _ = client_stream.write_all(&hub_resp).await;
                    let _ = client_stream.shutdown().await;
                    if body_str.contains("\"published\"") {
                        b_pub_i.notify_one();
                    }
                    return;
                }

                // 2. B's `/acquire` (2nd acquire on `r61-r1-race`): commit on real hub so B's ref
                //    is in SQLite, signal test, then hold HTTP response until A's DELETE is caught!
                if first_line.starts_with("POST /api/v1/locks/r61-r1-race/acquire")
                    && acq_i.fetch_add(1, Ordering::SeqCst) == 1
                {
                    let mut hub_resp = Vec::new();
                    if upstream.read_to_end(&mut hub_resp).await.is_err() {
                        return;
                    }
                    b_acq_i.notify_one();
                    rel_b_i.notified().await;
                    let _ = client_stream.write_all(&hub_resp).await;
                    let _ = client_stream.shutdown().await;
                    return;
                }

                let _ = tokio::io::copy_bidirectional(&mut client_stream, &mut upstream).await;
            });
        }
    });

    let proxy_url = format!("http://{proxy_addr}");

    let mut cfg_waiter = McpServerConfig::with_defaults(hub.base_url(), "mcp-r61-r1-waiter");
    cfg_waiter.worker_token = Some(hub.worker_token.clone());
    let mut waiter = McpClientHarness::spawn(cfg_waiter).await;
    waiter.wait_connected().await;

    let mut cfg = McpServerConfig::with_defaults(proxy_url, "mcp-r61-r1-worker");
    cfg.worker_token = Some(hub.worker_token.clone());
    let mut client = McpClientHarness::spawn(cfg).await;
    client.wait_connected().await;

    // 1. Send Call A -> commits `/confirm(publishing)` on hub, response held by proxy.
    client
        .send_json(&json!({
            "jsonrpc": "2.0",
            "id": "r61-call-a",
            "method": "tools/call",
            "params": {
                "name": "acquire_lock",
                "arguments": { "resource": "r61-r1-race", "ttl_sec": 300, "wait_timeout_sec": 0 }
            }
        }))
        .await;
    tokio::time::timeout(Duration::from_secs(5), a_confirm_committed.notified())
        .await
        .expect("A committed publishing confirm on hub");

    // Queue another worker behind the lock to prove no spurious promotion occurs.
    let q = waiter
        .call_tool(
            json!("w-q"),
            "acquire_lock",
            json!({ "resource": "r61-r1-race", "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(q["result"]["structuredContent"]["status"], "queued");

    // 2. Send Call B -> commits `/acquire` on hub (same lease_id!), HTTP response held by proxy
    //    so MCP's local LockDeliveryLedger does NOT yet know about B!
    client
        .send_json(&json!({
            "jsonrpc": "2.0",
            "id": "r61-call-b",
            "method": "tools/call",
            "params": {
                "name": "acquire_lock",
                "arguments": { "resource": "r61-r1-race", "ttl_sec": 300, "wait_timeout_sec": 0 }
            }
        }))
        .await;
    tokio::time::timeout(Duration::from_secs(5), b_acquire_committed.notified())
        .await
        .expect("B committed reacquire on hub");

    // 3. Cancel A -> MCP sends `DELETE /wait?rollback_confirmed=true` (caught & held by proxy!).
    client
        .send_json(&json!({
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": { "requestId": "r61-call-a" }
        }))
        .await;
    tokio::time::timeout(Duration::from_secs(5), a_delete_intercepted.notified())
        .await
        .expect("A's rollback DELETE intercepted by proxy");

    // 4. Release B's acquire response -> B confirms `publishing`, emits stdout success line, and
    //    finalizes `published`!
    release_b_acquire.notify_one();
    let resp_b = tokio::time::timeout(Duration::from_secs(5), client.recv_json())
        .await
        .expect("B receives stdout success");
    assert_eq!(resp_b["id"], "r61-call-b");
    assert_eq!(resp_b["result"]["isError"], false);
    assert_eq!(resp_b["result"]["structuredContent"]["status"], "acquired");
    let b_lease_id = resp_b["result"]["structuredContent"]["lock"]["lease_id"]
        .as_u64()
        .expect("b lease_id");
    tokio::time::timeout(Duration::from_secs(5), b_published_done.notified())
        .await
        .expect("B finalized Published on hub");

    // 5. Now deliver A's delayed `DELETE /wait?rollback_confirmed=true` to the real hub!
    release_a_delete.notify_one();
    tokio::time::sleep(Duration::from_millis(150)).await;

    // 6. B's lease MUST still be renewable by B, and `waiter` MUST remain queued (`REQ-061 R1`)!
    let renew_b = client
        .call_tool(
            json!("r61-renew-b"),
            "renew_lock",
            json!({ "resource": "r61-r1-race", "lease_id": b_lease_id, "ttl_sec": 300 }),
        )
        .await;
    assert_eq!(
        renew_b["result"]["isError"], false,
        "delayed rollback from A must NOT break B's delivered lease: {renew_b}"
    );
    let locks = waiter
        .call_tool(json!("w-list"), "list_locks", json!({}))
        .await;
    assert!(
        locks["result"]["structuredContent"]["locks"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|l| {
                l["resource_name"] == "r61-r1-race"
                    && l["owner_worker_id"] == "mcp-r61-r1-worker"
                    && l["lease_id"].as_u64() == Some(b_lease_id)
            })),
        "B's lease must remain active owner: {locks}"
    );
    assert!(
        locks["result"]["structuredContent"]["waiters"]
            .as_array()
            .is_some_and(|ws| ws.iter().any(|w| w["worker_id"] == "mcp-r61-r1-waiter")),
        "waiter must remain queued: {locks}"
    );

    client.close_stdin_and_join().await;
    waiter.close_stdin_and_join().await;
    proxy_task.abort();
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_req061_r2_publishing_lock_without_rollback_or_after_abort_reclaims_after_grace_while_published_survives()
 {
    use std::sync::atomic::{AtomicUsize, Ordering};

    // Use 1s publishing grace so real hub 1s expiry sweeper reclaims abandoned `Publishing` locks
    // within ~2s while `Published` control locks (300s TTL) stay intact (`REQ-061 R2`).
    let hub = TestHub::start_with_publishing_grace(false, 1).await;
    let hub_addr = hub.addr;

    let fail_confirm_committed = Arc::new(tokio::sync::Notify::new());
    let fail_delete_blocked = Arc::new(AtomicUsize::new(0));
    let abort_confirm_committed = Arc::new(tokio::sync::Notify::new());

    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");

    let fc_c = Arc::clone(&fail_confirm_committed);
    let fd_c = Arc::clone(&fail_delete_blocked);
    let ac_c = Arc::clone(&abort_confirm_committed);

    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let fc_i = Arc::clone(&fc_c);
            let fd_i = Arc::clone(&fd_c);
            let ac_i = Arc::clone(&ac_c);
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

                // Case 1: Block ALL rollback `DELETE /wait` calls on `r61-r2-no-rollback` with 503.
                if first_line.starts_with("DELETE /api/v1/locks/r61-r2-no-rollback/wait") {
                    if content_len > 0 {
                        let mut drain = vec![0u8; content_len];
                        let _ = client_stream.read_exact(&mut drain).await;
                    }
                    fd_i.fetch_add(1, Ordering::SeqCst);
                    let _ = client_stream
                        .write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    let _ = client_stream.shutdown().await;
                    return;
                }

                let Ok(mut upstream) = tokio::net::TcpStream::connect(hub_addr).await else {
                    return;
                };
                let is_ws = head_str
                    .lines()
                    .any(|l| l.to_ascii_lowercase().starts_with("upgrade: websocket"));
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

                // Case 1: Forward `POST /confirm` on `r61-r2-no-rollback` to real hub so
                // `Publishing` commits, then drop client socket without response (all attempts).
                if first_line.starts_with("POST /api/v1/locks/r61-r2-no-rollback/confirm") {
                    if content_len > 0 {
                        let mut body = vec![0u8; content_len];
                        if client_stream.read_exact(&mut body).await.is_err() {
                            return;
                        }
                        if upstream.write_all(&body).await.is_err() {
                            return;
                        }
                    }
                    let mut hub_resp = Vec::new();
                    let _ = upstream.read_to_end(&mut hub_resp).await;
                    fc_i.notify_one();
                    let _ = client_stream.shutdown().await;
                    return;
                }

                // Case 2: Forward `POST /confirm` on `r61-r2-aborted` to real hub so `Publishing`
                // commits, notify test so it can abort the MCP server task BEFORE any stdout byte!
                if first_line.starts_with("POST /api/v1/locks/r61-r2-aborted/confirm") {
                    if content_len > 0 {
                        let mut body = vec![0u8; content_len];
                        if client_stream.read_exact(&mut body).await.is_err() {
                            return;
                        }
                        if upstream.write_all(&body).await.is_err() {
                            return;
                        }
                    }
                    let mut hub_resp = Vec::new();
                    let _ = upstream.read_to_end(&mut hub_resp).await;
                    ac_i.notify_one();
                    // Hold response so server task is aborted before writing stdout.
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    return;
                }

                let _ = tokio::io::copy_bidirectional(&mut client_stream, &mut upstream).await;
            });
        }
    });

    let proxy_url = format!("http://{proxy_addr}");

    let mut cfg_waiter = McpServerConfig::with_defaults(hub.base_url(), "mcp-r61-r2-waiter");
    cfg_waiter.worker_token = Some(hub.worker_token.clone());
    let mut waiter = McpClientHarness::spawn(cfg_waiter).await;
    waiter.wait_connected().await;

    // --- Control group: Normally published lock (`Published (2)`) MUST survive past grace + disconnect!
    let ctrl_lease_id = {
        let mut cfg_ctrl = McpServerConfig::with_defaults(hub.base_url(), "mcp-r61-r2-ctrl");
        cfg_ctrl.worker_token = Some(hub.worker_token.clone());
        let mut ctrl = McpClientHarness::spawn(cfg_ctrl).await;
        ctrl.wait_connected().await;
        let acq = ctrl
            .call_tool(
                json!("ctrl-1"),
                "acquire_lock",
                json!({ "resource": "r61-r2-ctrl", "ttl_sec": 300, "wait_timeout_sec": 0 }),
            )
            .await;
        assert_eq!(acq["result"]["structuredContent"]["status"], "acquired");
        let lid = acq["result"]["structuredContent"]["lock"]["lease_id"]
            .as_u64()
            .expect("ctrl lease");
        ctrl.close_stdin_and_join().await;
        lid
    };
    let q_ctrl = waiter
        .call_tool(
            json!("wq-ctrl"),
            "acquire_lock",
            json!({ "resource": "r61-r2-ctrl", "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(q_ctrl["result"]["structuredContent"]["status"], "queued");

    // --- Case 1: `/confirm(publishing)` commits on hub, response drops, AND all `DELETE /wait`
    //     rollbacks fail 503 -> session exits with 0 stdout bytes, hub sweeper reclaims after 1s
    //     grace and promotes `mcp-r61-r2-waiter`!
    {
        let mut cfg1 = McpServerConfig::with_defaults(&proxy_url, "mcp-r61-r2-norb");
        cfg1.worker_token = Some(hub.worker_token.clone());
        let server1 = McpServer::try_new(cfg1).expect("cfg1");
        let (mut stdin_w, stdin_r) = tokio::io::duplex(16 * 1024);
        let (stdout_w, mut stdout_r) = tokio::io::duplex(16 * 1024);
        let (obs_tx, obs_rx) = oneshot::channel();
        let shutdown = CancellationToken::new();
        let s_shutdown = shutdown.clone();
        let server_task = tokio::spawn(async move {
            server1
                .serve_io(stdin_r, stdout_w, s_shutdown, Some(obs_tx))
                .await
        });
        let captured = tokio::spawn(async move {
            let mut out = Vec::new();
            let _ = stdout_r.read_to_end(&mut out).await;
            out
        });
        let mut session_rx = obs_rx.await.expect("obs1");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if session_rx.borrow().is_connected() {
                    break;
                }
                session_rx.changed().await.expect("watch");
            }
        })
        .await
        .expect("w1 connected");

        let req = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": "norb-1",
            "method": "tools/call",
            "params": {
                "name": "acquire_lock",
                "arguments": { "resource": "r61-r2-no-rollback", "ttl_sec": 300, "wait_timeout_sec": 0 }
            }
        }))
        .expect("json");
        stdin_w.write_all(req.as_bytes()).await.expect("w");
        stdin_w.write_all(b"\n").await.expect("nl");
        stdin_w.flush().await.expect("fl");

        tokio::time::timeout(Duration::from_secs(5), fail_confirm_committed.notified())
            .await
            .expect("case1 publishing committed");
        let q1 = waiter
            .call_tool(
                json!("wq-1"),
                "acquire_lock",
                json!({ "resource": "r61-r2-no-rollback", "wait_timeout_sec": 0 }),
            )
            .await;
        assert_eq!(q1["result"]["structuredContent"]["status"], "queued");

        let exit1 = tokio::time::timeout(Duration::from_secs(8), server_task)
            .await
            .expect("case1 exits")
            .expect("join1");
        assert!(exit1.is_ok());
        drop(stdin_w);
        assert!(captured.await.expect("cap1").is_empty());
        assert!(fail_delete_blocked.load(Ordering::SeqCst) >= 3);
    }

    // --- Case 2: `/confirm(publishing)` commits on hub, then MCP server task is abruptly aborted
    //     BEFORE writing a single stdout byte (zero explicit DELETEs!) -> hub sweeper reclaims
    //     after 1s grace and promotes `mcp-r61-r2-waiter`!
    {
        let mut cfg2 = McpServerConfig::with_defaults(&proxy_url, "mcp-r61-r2-abort");
        cfg2.worker_token = Some(hub.worker_token.clone());
        let server2 = McpServer::try_new(cfg2).expect("cfg2");
        let (mut stdin_w, stdin_r) = tokio::io::duplex(16 * 1024);
        let (stdout_w, mut stdout_r) = tokio::io::duplex(16 * 1024);
        let (obs_tx, obs_rx) = oneshot::channel();
        let shutdown = CancellationToken::new();
        let s_shutdown = shutdown.clone();
        let server_task = tokio::spawn(async move {
            server2
                .serve_io(stdin_r, stdout_w, s_shutdown, Some(obs_tx))
                .await
        });
        let captured = tokio::spawn(async move {
            let mut out = Vec::new();
            let _ = stdout_r.read_to_end(&mut out).await;
            out
        });
        let mut session_rx = obs_rx.await.expect("obs2");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if session_rx.borrow().is_connected() {
                    break;
                }
                session_rx.changed().await.expect("watch");
            }
        })
        .await
        .expect("w2 connected");

        let req = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": "abort-1",
            "method": "tools/call",
            "params": {
                "name": "acquire_lock",
                "arguments": { "resource": "r61-r2-aborted", "ttl_sec": 300, "wait_timeout_sec": 0 }
            }
        }))
        .expect("json");
        stdin_w.write_all(req.as_bytes()).await.expect("w");
        stdin_w.write_all(b"\n").await.expect("nl");
        stdin_w.flush().await.expect("fl");

        tokio::time::timeout(Duration::from_secs(5), abort_confirm_committed.notified())
            .await
            .expect("case2 publishing committed");
        let q2 = waiter
            .call_tool(
                json!("wq-2"),
                "acquire_lock",
                json!({ "resource": "r61-r2-aborted", "wait_timeout_sec": 0 }),
            )
            .await;
        assert_eq!(q2["result"]["structuredContent"]["status"], "queued");

        // Hard-abort server task (equivalent to SIGKILL before stdout emission; no DELETE sent!).
        server_task.abort();
        let _ = server_task.await;
        drop(stdin_w);
        assert!(captured.await.expect("cap2").is_empty());
    }

    // Wait up to 5s for hub 1s sweeper to reclaim BOTH abandoned `Publishing` locks and promote
    // `mcp-r61-r2-waiter`, while verifying the `Published` control lock remains untouched!
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut both_promoted = false;
    while tokio::time::Instant::now() < deadline {
        let locks = waiter
            .call_tool(json!("wq-poll"), "list_locks", json!({}))
            .await;
        let arr = locks["result"]["structuredContent"]["locks"]
            .as_array()
            .expect("locks arr");
        let p1 = arr.iter().any(|l| {
            l["resource_name"] == "r61-r2-no-rollback"
                && l["owner_worker_id"] == "mcp-r61-r2-waiter"
        });
        let p2 = arr.iter().any(|l| {
            l["resource_name"] == "r61-r2-aborted" && l["owner_worker_id"] == "mcp-r61-r2-waiter"
        });
        if p1 && p2 {
            both_promoted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        both_promoted,
        "both abandoned Publishing locks (failed DELETE + hard abort) MUST reclaim and promote waiter after grace"
    );

    // Control group check: `r61-r2-ctrl` (`Published (2)`) MUST still be owned by `mcp-r61-r2-ctrl`!
    let final_locks = waiter
        .call_tool(json!("wq-final"), "list_locks", json!({}))
        .await;
    assert!(
        final_locks["result"]["structuredContent"]["locks"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|l| {
                l["resource_name"] == "r61-r2-ctrl"
                    && l["owner_worker_id"] == "mcp-r61-r2-ctrl"
                    && l["lease_id"].as_u64() == Some(ctrl_lease_id)
            })),
        "Published control lock #{ctrl_lease_id} MUST survive past publishing grace and disconnect: {final_locks}"
    );

    waiter.close_stdin_and_join().await;
    proxy_task.abort();
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_req062_r1_published_confirm_failures_preserve_live_session_lease_and_recover_on_retry()
{
    use std::sync::atomic::{AtomicUsize, Ordering};

    // Use 1s disconnect grace so any bogus reclamation of a live session would trigger within ~2s.
    let hub = TestHub::start_with_publishing_grace(false, 1).await;
    let hub_addr = hub.addr;

    let transient_pub_hits = Arc::new(AtomicUsize::new(0));
    let transient_pub_recovered = Arc::new(tokio::sync::Notify::new());
    let perm_pub_hits = Arc::new(AtomicUsize::new(0));

    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");

    let tr_hits_c = Arc::clone(&transient_pub_hits);
    let tr_rec_c = Arc::clone(&transient_pub_recovered);
    let pm_hits_c = Arc::clone(&perm_pub_hits);

    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let tr_hits_i = Arc::clone(&tr_hits_c);
            let tr_rec_i = Arc::clone(&tr_rec_c);
            let pm_hits_i = Arc::clone(&pm_hits_c);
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

                // Case A: First 3 `stage="published"` calls on `r62-r1-retry` return 503;
                // 4th attempt forwards to hub (proving background publish retry recovers!).
                if first_line.starts_with("POST /api/v1/locks/r62-r1-retry/confirm")
                    && body_str.contains("\"published\"")
                    && tr_hits_i.fetch_add(1, Ordering::SeqCst) < 3
                {
                    let _ = client_stream
                        .write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    let _ = client_stream.shutdown().await;
                    return;
                }

                // Case B: ALL `stage="published"` calls on `r62-r1-perm503` return 503 permanently.
                if first_line.starts_with("POST /api/v1/locks/r62-r1-perm503/confirm")
                    && body_str.contains("\"published\"")
                {
                    pm_hits_i.fetch_add(1, Ordering::SeqCst);
                    let _ = client_stream
                        .write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    let _ = client_stream.shutdown().await;
                    return;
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

                if first_line.starts_with("POST /api/v1/locks/r62-r1-retry/confirm")
                    && body_str.contains("\"published\"")
                {
                    let mut hub_resp = Vec::new();
                    if upstream.read_to_end(&mut hub_resp).await.is_ok() {
                        let _ = client_stream.write_all(&hub_resp).await;
                        let _ = client_stream.shutdown().await;
                        tr_rec_i.notify_one();
                    }
                    return;
                }

                let _ = tokio::io::copy_bidirectional(&mut client_stream, &mut upstream).await;
            });
        }
    });

    let proxy_url = format!("http://{proxy_addr}");
    let mut cfg_waiter = McpServerConfig::with_defaults(hub.base_url(), "mcp-r62-r1-waiter");
    cfg_waiter.worker_token = Some(hub.worker_token.clone());
    let mut waiter = McpClientHarness::spawn(cfg_waiter).await;
    waiter.wait_connected().await;

    // --- Case A: 3 consecutive 503s on `stage="published"`, 4th succeeds via background retry ->
    //     lease becomes permanently `Published (2)` and survives even AFTER closing session!
    let retry_lease = {
        let mut cfg = McpServerConfig::with_defaults(&proxy_url, "mcp-r62-r1-worker-a");
        cfg.worker_token = Some(hub.worker_token.clone());
        let mut client = McpClientHarness::spawn(cfg).await;
        client.wait_connected().await;

        let acq = client
            .call_tool(
                json!("r1-a"),
                "acquire_lock",
                json!({ "resource": "r62-r1-retry", "ttl_sec": 300, "wait_timeout_sec": 0 }),
            )
            .await;
        assert_eq!(acq["result"]["structuredContent"]["status"], "acquired");
        let lid = acq["result"]["structuredContent"]["lock"]["lease_id"]
            .as_u64()
            .expect("lease_id");

        let q = waiter
            .call_tool(
                json!("wq-a"),
                "acquire_lock",
                json!({ "resource": "r62-r1-retry", "wait_timeout_sec": 0 }),
            )
            .await;
        assert_eq!(q["result"]["structuredContent"]["status"], "queued");

        tokio::time::timeout(Duration::from_secs(5), transient_pub_recovered.notified())
            .await
            .expect("background retry must recover on 4th published confirm attempt");
        assert!(transient_pub_hits.load(Ordering::SeqCst) >= 4);

        client.close_stdin_and_join().await;
        lid
    };

    // Wait well past 1s disconnect grace -> `r62-r1-retry` MUST stay owned by worker-a!
    tokio::time::sleep(Duration::from_millis(2_200)).await;
    let locks_a = waiter
        .call_tool(json!("list-a"), "list_locks", json!({}))
        .await;
    assert!(
        locks_a["result"]["structuredContent"]["locks"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|l| {
                l["resource_name"] == "r62-r1-retry"
                    && l["owner_worker_id"] == "mcp-r62-r1-worker-a"
                    && l["lease_id"].as_u64() == Some(retry_lease)
            })),
        "lease recovered on 4th published retry MUST survive disconnect past grace: {locks_a}"
    );

    // --- Case B: Permanent 503 on `stage="published"` while session stays LIVE ->
    //     live WS session MUST keep the delivered lease alive past 1s grace (never promote waiter)!
    let mut cfg_b = McpServerConfig::with_defaults(&proxy_url, "mcp-r62-r1-worker-b");
    cfg_b.worker_token = Some(hub.worker_token.clone());
    let mut client_b = McpClientHarness::spawn(cfg_b).await;
    client_b.wait_connected().await;

    let acq_b = client_b
        .call_tool(
            json!("r1-b"),
            "acquire_lock",
            json!({ "resource": "r62-r1-perm503", "ttl_sec": 300, "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(acq_b["result"]["structuredContent"]["status"], "acquired");
    let lid_b = acq_b["result"]["structuredContent"]["lock"]["lease_id"]
        .as_u64()
        .expect("lease_id b");

    let q_b = waiter
        .call_tool(
            json!("wq-b"),
            "acquire_lock",
            json!({ "resource": "r62-r1-perm503", "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(q_b["result"]["structuredContent"]["status"], "queued");

    // Wait > 2x disconnect grace while `client_b` stays connected.
    tokio::time::sleep(Duration::from_millis(2_300)).await;
    assert!(perm_pub_hits.load(Ordering::SeqCst) >= 4);

    let locks_b = waiter
        .call_tool(json!("list-b"), "list_locks", json!({}))
        .await;
    assert!(
        locks_b["result"]["structuredContent"]["locks"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|l| {
                l["resource_name"] == "r62-r1-perm503"
                    && l["owner_worker_id"] == "mcp-r62-r1-worker-b"
                    && l["lease_id"].as_u64() == Some(lid_b)
            })),
        "live session's delivered lease MUST NOT be reclaimed on published confirm 503: {locks_b}"
    );
    let renew_b = client_b
        .call_tool(
            json!("renew-b"),
            "renew_lock",
            json!({ "resource": "r62-r1-perm503", "lease_id": lid_b, "ttl_sec": 300 }),
        )
        .await;
    assert_eq!(renew_b["result"]["isError"], false);

    client_b.close_stdin_and_join().await;
    waiter.close_stdin_and_join().await;
    proxy_task.abort();
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_req062_r2_batch_reconfirms_surviving_lease_after_sibling_cancel_and_rejects_reclaimed_lease()
 {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let hub = TestHub::start(false).await;
    let hub_addr = hub.addr;

    let a_confirmed_first = Arc::new(tokio::sync::Notify::new());
    let b_confirm_entered = Arc::new(tokio::sync::Notify::new());
    let b_delete_entered = Arc::new(tokio::sync::Notify::new());
    let release_b_delete = Arc::new(tokio::sync::Notify::new());
    let a_confirm_hits = Arc::new(AtomicUsize::new(0));

    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");

    let a_conf_c = Arc::clone(&a_confirmed_first);
    let b_conf_c = Arc::clone(&b_confirm_entered);
    let b_del_c = Arc::clone(&b_delete_entered);
    let rel_b_del_c = Arc::clone(&release_b_delete);
    let a_hits_c = Arc::clone(&a_confirm_hits);

    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let a_conf_i = Arc::clone(&a_conf_c);
            let b_conf_i = Arc::clone(&b_conf_c);
            let b_del_i = Arc::clone(&b_del_c);
            let rel_b_del_i = Arc::clone(&rel_b_del_c);
            let a_hits_i = Arc::clone(&a_hits_c);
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

                // Hold B's `/confirm` until client cancels B.
                if first_line.starts_with("POST /api/v1/locks/r62-r2-b/confirm") {
                    b_conf_i.notify_one();
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    return;
                }

                // Hold B's `DELETE /wait` until test force-releases A (promoting waiter on A!),
                // then allow B's `DELETE /wait` to complete cleanly.
                if first_line.starts_with("DELETE /api/v1/locks/r62-r2-b/wait") {
                    b_del_i.notify_one();
                    rel_b_del_i.notified().await;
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

                if first_line.starts_with("POST /api/v1/locks/r62-r2-a/confirm") {
                    let mut hub_resp = Vec::new();
                    if upstream.read_to_end(&mut hub_resp).await.is_ok() {
                        let _ = client_stream.write_all(&hub_resp).await;
                        let _ = client_stream.shutdown().await;
                        if a_hits_i.fetch_add(1, Ordering::SeqCst) == 0 {
                            a_conf_i.notify_one();
                        }
                    }
                    return;
                }

                let _ = tokio::io::copy_bidirectional(&mut client_stream, &mut upstream).await;
            });
        }
    });

    let proxy_url = format!("http://{proxy_addr}");

    let mut cfg_waiter = McpServerConfig::with_defaults(hub.base_url(), "mcp-r62-r2-waiter");
    cfg_waiter.worker_token = Some(hub.worker_token.clone());
    let mut waiter = McpClientHarness::spawn(cfg_waiter).await;
    waiter.wait_connected().await;

    let mut cfg = McpServerConfig::with_defaults(proxy_url, "mcp-r62-r2-worker");
    cfg.worker_token = Some(hub.worker_token.clone());
    let mut client = McpClientHarness::spawn(cfg).await;
    client.wait_connected().await;

    // 1. Send batch `[A(r62-r2-a), B(r62-r2-b)]`. A confirms immediately; B blocks on `/confirm`.
    client
        .send_json(&json!([
            {
                "jsonrpc": "2.0",
                "id": "b-item-a",
                "method": "tools/call",
                "params": {
                    "name": "acquire_lock",
                    "arguments": { "resource": "r62-r2-a", "ttl_sec": 300, "wait_timeout_sec": 0 }
                }
            },
            {
                "jsonrpc": "2.0",
                "id": "b-item-b",
                "method": "tools/call",
                "params": {
                    "name": "acquire_lock",
                    "arguments": { "resource": "r62-r2-b", "ttl_sec": 300, "wait_timeout_sec": 0 }
                }
            }
        ]))
        .await;

    tokio::time::timeout(Duration::from_secs(5), a_confirmed_first.notified())
        .await
        .expect("A finished initial publishing confirm");
    tokio::time::timeout(Duration::from_secs(5), b_confirm_entered.notified())
        .await
        .expect("B entered blocked confirm");

    // Queue `waiter` behind A.
    let q_a = waiter
        .call_tool(
            json!("wq-a"),
            "acquire_lock",
            json!({ "resource": "r62-r2-a", "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(q_a["result"]["structuredContent"]["status"], "queued");

    // 2. Cancel B individually -> B sends `DELETE /wait` (held by proxy!).
    client
        .send_json(&json!({
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": { "requestId": "b-item-b" }
        }))
        .await;
    tokio::time::timeout(Duration::from_secs(5), b_delete_entered.notified())
        .await
        .expect("B rollback DELETE intercepted");

    // 3. While B's cleanup is running, reclaim A on hub (Admin force-release promotes `waiter`!).
    let http_client = reqwest::Client::new();
    let force_resp = http_client
        .post(format!(
            "{}/api/v1/admin/locks/r62-r2-a/force-release",
            hub.base_url()
        ))
        .bearer_auth(&hub.admin_token)
        .send()
        .await
        .expect("force release A");
    assert!(force_resp.status().is_success());

    // 4. Release B's `DELETE /wait` -> batch resumes, MUST re-confirm surviving item A before
    //    stdout publication, get `confirmed: false`, and emit `ERR_STALE_LEASE` instead of stale
    //    `acquired` (`REQ-062 R2`)!
    release_b_delete.notify_one();

    let batch_resp = tokio::time::timeout(Duration::from_secs(5), client.recv_json())
        .await
        .expect("batch response arrives");
    let arr = batch_resp.as_array().expect("batch array");
    assert_eq!(
        arr.len(),
        1,
        "only non-cancelled item A remains: {batch_resp}"
    );
    assert_eq!(arr[0]["id"], "b-item-a");
    assert_eq!(
        arr[0]["result"]["isError"], true,
        "reclaimed batch item A MUST NOT be emitted as acquired success: {batch_resp}"
    );
    assert_eq!(
        arr[0]["result"]["structuredContent"]["error"]["code"],
        "ERR_STALE_LEASE"
    );
    assert!(
        a_confirm_hits.load(Ordering::SeqCst) >= 2,
        "batch must have re-confirmed A on hub after B cleanup"
    );

    client.close_stdin_and_join().await;
    waiter.close_stdin_and_join().await;
    proxy_task.abort();
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_req063_r1_immediate_eof_waits_for_fourth_published_confirm_retry_and_preserves_lease()
{
    use std::sync::atomic::{AtomicUsize, Ordering};

    let hub = TestHub::start_with_publishing_grace(false, 1).await;
    let hub_addr = hub.addr;

    let pub_hits = Arc::new(AtomicUsize::new(0));
    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");

    let pub_hits_c = Arc::clone(&pub_hits);
    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let pub_hits_i = Arc::clone(&pub_hits_c);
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

                // First 3 `stage="published"` requests fail 503; 4th forwards cleanly to hub.
                if first_line.starts_with("POST /api/v1/locks/r63-r1-eof/confirm")
                    && body_str.contains("\"published\"")
                    && pub_hits_i.fetch_add(1, Ordering::SeqCst) < 3
                {
                    let _ = client_stream
                        .write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    let _ = client_stream.shutdown().await;
                    return;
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

    let proxy_url = format!("http://{proxy_addr}");
    let mut cfg_waiter = McpServerConfig::with_defaults(hub.base_url(), "mcp-r63-r1-waiter");
    cfg_waiter.worker_token = Some(hub.worker_token.clone());
    let mut waiter = McpClientHarness::spawn(cfg_waiter).await;
    waiter.wait_connected().await;

    let mut cfg = McpServerConfig::with_defaults(proxy_url, "mcp-r63-r1-worker");
    cfg.worker_token = Some(hub.worker_token.clone());
    let mut client = McpClientHarness::spawn(cfg).await;
    client.wait_connected().await;

    // Receive stdout success line, then IMMEDIATELY close stdin (clean EOF) BEFORE the 4th
    // `published` confirm retry even fires (`REQ-063 R1` exact repro)!
    let acq = client
        .call_tool(
            json!("eof-1"),
            "acquire_lock",
            json!({ "resource": "r63-r1-eof", "ttl_sec": 300, "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(acq["result"]["structuredContent"]["status"], "acquired");
    let lease_id = acq["result"]["structuredContent"]["lock"]["lease_id"]
        .as_u64()
        .expect("lease_id");

    // Immediately close stdin without waiting for `published` confirmation.
    client.close_stdin_and_join().await;
    assert!(
        pub_hits.load(Ordering::SeqCst) >= 4,
        "clean EOF shutdown MUST drain background published confirm retry (4th attempt) before closing WS (hits={})",
        pub_hits.load(Ordering::SeqCst)
    );

    // Queue waiter and wait past 1s disconnect grace -> lease MUST remain owned by worker!
    let q = waiter
        .call_tool(
            json!("wq-eof"),
            "acquire_lock",
            json!({ "resource": "r63-r1-eof", "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(q["result"]["structuredContent"]["status"], "queued");

    tokio::time::sleep(Duration::from_millis(2_200)).await;
    let locks = waiter
        .call_tool(json!("list-eof"), "list_locks", json!({}))
        .await;
    assert!(
        locks["result"]["structuredContent"]["locks"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|l| {
                l["resource_name"] == "r63-r1-eof"
                    && l["owner_worker_id"] == "mcp-r63-r1-worker"
                    && l["lease_id"].as_u64() == Some(lease_id)
            })),
        "lease finalized during EOF drain MUST survive disconnect past grace: {locks}"
    );

    waiter.close_stdin_and_join().await;
    proxy_task.abort();
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_req063_r2_batch_reconfirm_exhaustion_fails_closed_and_ttl_expiry_never_emits_stale_success()
 {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let hub = TestHub::start(false).await;
    let hub_addr = hub.addr;

    let a_conf_hits = Arc::new(AtomicUsize::new(0));
    let b_conf_hits = Arc::new(AtomicUsize::new(0));
    let ttl10_acquired = Arc::new(tokio::sync::Notify::new());

    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");

    let a_hits_c = Arc::clone(&a_conf_hits);
    let b_hits_c = Arc::clone(&b_conf_hits);
    let ttl10_c = Arc::clone(&ttl10_acquired);

    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let a_hits_i = Arc::clone(&a_hits_c);
            let b_hits_i = Arc::clone(&b_hits_c);
            let ttl10_i = Arc::clone(&ttl10_c);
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

                // Case A (reconfirm cap fail-closed): Make every `publishing` confirm on
                // `r63-r2-cap-b` and subsequent reconfirms on `r63-r2-cap-a` take 350ms (> 250ms
                // freshness window) so the pair ping-pongs past `MAX_BATCH_RECONFIRM_ROUNDS = 3`!
                if first_line.starts_with("POST /api/v1/locks/r63-r2-cap-a/confirm")
                    && body_str.contains("\"publishing\"")
                {
                    let hit = a_hits_i.fetch_add(1, Ordering::SeqCst);
                    if hit >= 1 {
                        tokio::time::sleep(Duration::from_millis(350)).await;
                    }
                }
                if first_line.starts_with("POST /api/v1/locks/r63-r2-cap-b/confirm")
                    && body_str.contains("\"publishing\"")
                {
                    b_hits_i.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(350)).await;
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

                // Case B (10s TTL expiry before batch emission): notify when `r63-r2-ttl10`
                // acquired, and delay sibling `r63-r2-long`'s acquire response by 9.7s so
                // `r63-r2-ttl10` has <= 300ms remaining TTL (below 500ms publish margin)!
                if first_line.starts_with("POST /api/v1/locks/r63-r2-ttl10/acquire") {
                    let mut hub_resp = Vec::new();
                    if upstream.read_to_end(&mut hub_resp).await.is_ok() {
                        ttl10_i.notify_one();
                        let _ = client_stream.write_all(&hub_resp).await;
                        let _ = client_stream.shutdown().await;
                    }
                    return;
                }
                if first_line.starts_with("POST /api/v1/locks/r63-r2-long/acquire") {
                    let mut hub_resp = Vec::new();
                    if upstream.read_to_end(&mut hub_resp).await.is_ok() {
                        tokio::time::sleep(Duration::from_millis(9_700)).await;
                        let _ = client_stream.write_all(&hub_resp).await;
                        let _ = client_stream.shutdown().await;
                    }
                    return;
                }

                let _ = tokio::io::copy_bidirectional(&mut client_stream, &mut upstream).await;
            });
        }
    });

    let proxy_url = format!("http://{proxy_addr}");
    let mut cfg_waiter = McpServerConfig::with_defaults(hub.base_url(), "mcp-r63-r2-waiter");
    cfg_waiter.worker_token = Some(hub.worker_token.clone());
    let mut waiter = McpClientHarness::spawn(cfg_waiter).await;
    waiter.wait_connected().await;

    let mut cfg = McpServerConfig::with_defaults(proxy_url, "mcp-r63-r2-worker");
    cfg.worker_token = Some(hub.worker_token.clone());
    let mut client = McpClientHarness::spawn(cfg).await;
    client.wait_connected().await;

    // --- Case A: Reconfirm cap exhaustion MUST fail closed (stale item -> `ERR_STALE_LEASE` and
    //     rolled back on hub; only the fresh item may emit `acquired`)!
    client
        .send_json(&json!([
            {
                "jsonrpc": "2.0",
                "id": "cap-a",
                "method": "tools/call",
                "params": {
                    "name": "acquire_lock",
                    "arguments": { "resource": "r63-r2-cap-a", "ttl_sec": 300, "wait_timeout_sec": 0 }
                }
            },
            {
                "jsonrpc": "2.0",
                "id": "cap-b",
                "method": "tools/call",
                "params": {
                    "name": "acquire_lock",
                    "arguments": { "resource": "r63-r2-cap-b", "ttl_sec": 300, "wait_timeout_sec": 0 }
                }
            }
        ]))
        .await;
    let cap_resp = tokio::time::timeout(Duration::from_secs(6), client.recv_json())
        .await
        .expect("cap batch response");
    let cap_arr = cap_resp.as_array().expect("cap array");
    assert_eq!(cap_arr.len(), 2);
    let stale_items: Vec<&Value> = cap_arr
        .iter()
        .filter(|v| {
            v["result"]["isError"] == true
                && v["result"]["structuredContent"]["error"]["code"] == "ERR_STALE_LEASE"
        })
        .collect();
    assert!(
        !stale_items.is_empty(),
        "reconfirm cap exhaustion MUST fail closed with ERR_STALE_LEASE on stale item(s): {cap_resp}"
    );
    // Any item downgraded to `ERR_STALE_LEASE` must NOT remain held on the hub.
    let locks_cap = waiter
        .call_tool(json!("list-cap"), "list_locks", json!({}))
        .await;
    for stale in &stale_items {
        let res_name = if stale["id"] == "cap-a" {
            "r63-r2-cap-a"
        } else {
            "r63-r2-cap-b"
        };
        assert!(
            locks_cap["result"]["structuredContent"]["locks"]
                .as_array()
                .is_some_and(|arr| !arr.iter().any(|l| l["resource_name"] == res_name)),
            "stale downgraded resource '{res_name}' must be rolled back on hub: {locks_cap}"
        );
    }

    // --- Case B: Real 10s TTL lock A paired with slow sibling B (9.7s) -> A fails closed with
    //     `ERR_STALE_LEASE` and queued `waiter` is promoted on A; B succeeds!
    client
        .send_json(&json!([
            {
                "jsonrpc": "2.0",
                "id": "ttl10-a",
                "method": "tools/call",
                "params": {
                    "name": "acquire_lock",
                    "arguments": { "resource": "r63-r2-ttl10", "ttl_sec": 10, "wait_timeout_sec": 0 }
                }
            },
            {
                "jsonrpc": "2.0",
                "id": "ttl10-b",
                "method": "tools/call",
                "params": {
                    "name": "acquire_lock",
                    "arguments": { "resource": "r63-r2-long", "ttl_sec": 300, "wait_timeout_sec": 30 }
                }
            }
        ]))
        .await;
    tokio::time::timeout(Duration::from_secs(5), ttl10_acquired.notified())
        .await
        .expect("ttl10 acquired on hub");
    let q_ttl = waiter
        .call_tool(
            json!("wq-ttl10"),
            "acquire_lock",
            json!({ "resource": "r63-r2-ttl10", "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(q_ttl["result"]["structuredContent"]["status"], "queued");

    let ttl_resp = tokio::time::timeout(Duration::from_secs(15), client.recv_json())
        .await
        .expect("ttl10 batch response");
    let ttl_arr = ttl_resp.as_array().expect("ttl10 array");
    let item_a = ttl_arr
        .iter()
        .find(|v| v["id"] == "ttl10-a")
        .expect("ttl10-a");
    let item_b = ttl_arr
        .iter()
        .find(|v| v["id"] == "ttl10-b")
        .expect("ttl10-b");
    assert_eq!(
        item_a["result"]["isError"], true,
        "near-expired 10s TTL lock A MUST fail closed with ERR_STALE_LEASE: {ttl_resp}"
    );
    assert_eq!(
        item_a["result"]["structuredContent"]["error"]["code"],
        "ERR_STALE_LEASE"
    );
    assert_eq!(item_b["result"]["isError"], false);
    assert_eq!(item_b["result"]["structuredContent"]["status"], "acquired");

    let locks_ttl = waiter
        .call_tool(json!("list-ttl"), "list_locks", json!({}))
        .await;
    assert!(
        locks_ttl["result"]["structuredContent"]["locks"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|l| {
                l["resource_name"] == "r63-r2-ttl10" && l["owner_worker_id"] == "mcp-r63-r2-waiter"
            })),
        "queued waiter must own r63-r2-ttl10 cleanly with zero overlap: {locks_ttl}"
    );

    client.close_stdin_and_join().await;
    waiter.close_stdin_and_join().await;
    proxy_task.abort();
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_req063_r3_publish_retry_deduplicates_per_lease_and_stops_immediately_on_release_or_renew()
 {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let hub = TestHub::start(false).await;
    let hub_addr = hub.addr;

    let rel_pub_hits = Arc::new(AtomicUsize::new(0));
    let ren_pub_hits = Arc::new(AtomicUsize::new(0));

    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");

    let rel_c = Arc::clone(&rel_pub_hits);
    let ren_c = Arc::clone(&ren_pub_hits);

    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let rel_i = Arc::clone(&rel_c);
            let ren_i = Arc::clone(&ren_c);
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

                // Permanently return 503 for `stage="published"` on both test resources.
                if first_line.starts_with("POST /api/v1/locks/r63-r3-rel/confirm")
                    && body_str.contains("\"published\"")
                {
                    rel_i.fetch_add(1, Ordering::SeqCst);
                    let _ = client_stream
                        .write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    let _ = client_stream.shutdown().await;
                    return;
                }
                if first_line.starts_with("POST /api/v1/locks/r63-r3-ren/confirm")
                    && body_str.contains("\"published\"")
                {
                    ren_i.fetch_add(1, Ordering::SeqCst);
                    let _ = client_stream
                        .write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    let _ = client_stream.shutdown().await;
                    return;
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

    let proxy_url = format!("http://{proxy_addr}");
    let mut cfg = McpServerConfig::with_defaults(proxy_url, "mcp-r63-r3-worker");
    cfg.worker_token = Some(hub.worker_token.clone());
    let mut client = McpClientHarness::spawn(cfg).await;
    client.wait_connected().await;

    // 1. Re-acquire the SAME lease 3 times while `stage="published"` permanently 503s.
    let mut lease_rel = 0_u64;
    for i in 1..=3 {
        let acq = client
            .call_tool(
                json!(format!("rel-{i}")),
                "acquire_lock",
                json!({ "resource": "r63-r3-rel", "ttl_sec": 300, "wait_timeout_sec": 0 }),
            )
            .await;
        assert_eq!(acq["result"]["structuredContent"]["status"], "acquired");
        lease_rel = acq["result"]["structuredContent"]["lock"]["lease_id"]
            .as_u64()
            .expect("lease_id");
    }
    // Allow initial fast retries (3x3 = 9) to settle, then observe 1.1s background rate:
    // with deduplication, at most 1 background task runs (<= 3 extra hits in 1.1s, NOT 3x!).
    tokio::time::sleep(Duration::from_millis(600)).await;
    let before_window = rel_pub_hits.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    let delta_dedup = rel_pub_hits.load(Ordering::SeqCst) - before_window;
    assert!(
        (1..=2).contains(&delta_dedup),
        "deduplicated retry for same lease_id should emit at most 1-2 requests in 1.1s, got {delta_dedup}"
    );

    // 2. Explicitly release `r63-r3-rel` -> background retry MUST stop immediately (0 hits after)!
    let rel_resp = client
        .call_tool(
            json!("do-rel"),
            "release_lock",
            json!({ "resource": "r63-r3-rel", "lease_id": lease_rel }),
        )
        .await;
    assert_eq!(rel_resp["result"]["isError"], false);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let after_release = rel_pub_hits.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(1_300)).await;
    assert_eq!(
        rel_pub_hits.load(Ordering::SeqCst),
        after_release,
        "released lease must emit ZERO further published confirm retries"
    );

    // 3. Acquire `r63-r3-ren` then explicitly renew it -> `renew_lock` promotes to `Published (2)`
    //    and cancels background retry immediately (0 hits after)!
    let acq_ren = client
        .call_tool(
            json!("ren-acq"),
            "acquire_lock",
            json!({ "resource": "r63-r3-ren", "ttl_sec": 300, "wait_timeout_sec": 0 }),
        )
        .await;
    let lease_ren = acq_ren["result"]["structuredContent"]["lock"]["lease_id"]
        .as_u64()
        .expect("lease_ren");
    tokio::time::sleep(Duration::from_millis(450)).await;
    let ren_resp = client
        .call_tool(
            json!("do-ren"),
            "renew_lock",
            json!({ "resource": "r63-r3-ren", "lease_id": lease_ren, "ttl_sec": 300 }),
        )
        .await;
    assert_eq!(ren_resp["result"]["isError"], false);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let after_renew = ren_pub_hits.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(1_300)).await;
    assert_eq!(
        ren_pub_hits.load(Ordering::SeqCst),
        after_renew,
        "renewed lease must emit ZERO further published confirm retries"
    );

    client.close_stdin_and_join().await;
    proxy_task.abort();
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_req064_r1_publish_finalizer_pool_saturation_queues_65th_lock_and_drains_on_eof() {
    use std::collections::HashSet;
    use std::sync::Mutex as StdMutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    let hub = TestHub::start_with_publishing_grace(false, 1).await;
    let hub_addr = hub.addr;

    let fail_published = Arc::new(AtomicBool::new(true));
    let confirmed_resources: Arc<StdMutex<HashSet<String>>> =
        Arc::new(StdMutex::new(HashSet::new()));
    let confirmed_notify = Arc::new(tokio::sync::Notify::new());

    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");

    let fail_c = Arc::clone(&fail_published);
    let conf_c = Arc::clone(&confirmed_resources);
    let conf_n_c = Arc::clone(&confirmed_notify);
    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let fail_i = Arc::clone(&fail_c);
            let conf_i = Arc::clone(&conf_c);
            let conf_n_i = Arc::clone(&conf_n_c);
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

                let published_resource = first_line
                    .strip_prefix("POST /api/v1/locks/")
                    .and_then(|rest| rest.split_once("/confirm"))
                    .map(|(res, _)| res.to_owned())
                    .filter(|_| body_str.contains("\"published\""));

                if published_resource.is_some() && fail_i.load(Ordering::SeqCst) {
                    let _ = client_stream
                        .write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    let _ = client_stream.shutdown().await;
                    return;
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
                if let Some(res) = published_resource {
                    conf_i.lock().expect("confirmed set").insert(res);
                    conf_n_i.notify_waiters();
                }
            });
        }
    });

    let proxy_url = format!("http://{proxy_addr}");
    let mut cfg_waiter = McpServerConfig::with_defaults(hub.base_url(), "mcp-r64-r1-waiter");
    cfg_waiter.worker_token = Some(hub.worker_token.clone());
    let mut waiter = McpClientHarness::spawn(cfg_waiter).await;
    waiter.wait_connected().await;

    let mut cfg = McpServerConfig::with_defaults(proxy_url, "mcp-r64-r1-worker");
    cfg.worker_token = Some(hub.worker_token.clone());
    let mut client = McpClientHarness::spawn(cfg).await;
    client.wait_connected().await;

    // Acquire 65 distinct resources sequentially while every `stage="published"` returns 503
    // (exceeding the 64-worker concurrency cap).
    let mut lease_65 = 0_u64;
    for i in 0..65_usize {
        let res = format!("r64-r1-{i:02}");
        let acq = client
            .call_tool(
                json!(format!("acq-{i}")),
                "acquire_lock",
                json!({ "resource": res, "ttl_sec": 300, "wait_timeout_sec": 0 }),
            )
            .await;
        assert_eq!(
            acq["result"]["structuredContent"]["status"], "acquired",
            "resource {i} should acquire cleanly: {acq}"
        );
        if i == 64 {
            lease_65 = acq["result"]["structuredContent"]["lock"]["lease_id"]
                .as_u64()
                .expect("lease_65");
        }
    }

    // Let the first 64 occupy all concurrency slots in retry while the 65th waits in the queue.
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert_eq!(
        confirmed_resources.lock().expect("set").len(),
        0,
        "no published confirm should have succeeded while 503 is active"
    );

    // Recover the confirm API, wait until the first 64 finish, then immediately close stdin.
    fail_published.store(false, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let notified = confirmed_notify.notified();
            if confirmed_resources.lock().expect("set").len() >= 64 {
                break;
            }
            notified.await;
        }
    })
    .await
    .expect("first 64 published confirmations should succeed after recovery");

    client.close_stdin_and_join().await;

    // Wait briefly for the proxy's background `copy_bidirectional` task to finish recording
    // `r64-r1-64` after the upstream 200 OK already returned to the MCP client before shutdown.
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let notified = confirmed_notify.notified();
            if confirmed_resources
                .lock()
                .expect("set")
                .contains("r64-r1-64")
            {
                break;
            }
            notified.await;
        }
    })
    .await;

    assert!(
        confirmed_resources
            .lock()
            .expect("set")
            .contains("r64-r1-64"),
        "65th queued lock MUST be finalized before WS teardown during shutdown drain"
    );

    // Queue waiter on the 65th lock and wait past the 1s disconnect grace -> MUST stay owned!
    let q = waiter
        .call_tool(
            json!("wq-65"),
            "acquire_lock",
            json!({ "resource": "r64-r1-64", "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(q["result"]["structuredContent"]["status"], "queued");

    tokio::time::sleep(Duration::from_millis(2_200)).await;
    let locks = waiter
        .call_tool(json!("list-65"), "list_locks", json!({}))
        .await;
    assert!(
        locks["result"]["structuredContent"]["locks"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|l| {
                l["resource_name"] == "r64-r1-64"
                    && l["owner_worker_id"] == "mcp-r64-r1-worker"
                    && l["lease_id"].as_u64() == Some(lease_65)
            })),
        "65th lock beyond concurrency cap MUST keep original lease_id after disconnect: {locks}"
    );

    waiter.close_stdin_and_join().await;
    proxy_task.abort();
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_req064_r2_clock_skew_uses_hub_remaining_ttl_monotonic_deadline() {
    use std::sync::atomic::{AtomicBool, Ordering};

    // --- Case A: Hub clock is 15s BEHIND MCP wall clock (MCP appears 15s ahead).
    //     A valid 10s TTL lock has `expires_at` 5s in the past by MCP's wall clock, yet both
    //     single and batch acquisitions MUST succeed using hub `remaining_ttl_ms`!
    let clock_behind = Arc::new(OffsetClock::new(-15_000));
    let hub_a = TestHub::start_with_clock_and_grace(false, 5, clock_behind).await;

    let mut cfg_a = McpServerConfig::with_defaults(hub_a.base_url(), "mcp-r64-r2-behind");
    cfg_a.worker_token = Some(hub_a.worker_token.clone());
    let mut client_a = McpClientHarness::spawn(cfg_a).await;
    client_a.wait_connected().await;

    let single = client_a
        .call_tool(
            json!("skew-single"),
            "acquire_lock",
            json!({ "resource": "r64-r2-single", "ttl_sec": 10, "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(
        single["result"]["isError"], false,
        "15s behind hub clock MUST NOT fail valid 10s lease as ERR_STALE_LEASE: {single}"
    );
    assert_eq!(single["result"]["structuredContent"]["status"], "acquired");

    client_a
        .send_json(&json!([
            {
                "jsonrpc": "2.0",
                "id": "skew-b1",
                "method": "tools/call",
                "params": {
                    "name": "acquire_lock",
                    "arguments": { "resource": "r64-r2-b1", "ttl_sec": 10, "wait_timeout_sec": 0 }
                }
            },
            {
                "jsonrpc": "2.0",
                "id": "skew-b2",
                "method": "tools/call",
                "params": {
                    "name": "acquire_lock",
                    "arguments": { "resource": "r64-r2-b2", "ttl_sec": 10, "wait_timeout_sec": 0 }
                }
            }
        ]))
        .await;
    let batch = client_a.recv_json().await;
    let arr = batch.as_array().expect("batch array");
    assert_eq!(arr.len(), 2);
    for item in arr {
        assert_eq!(
            item["result"]["isError"], false,
            "batch lease under 15s hub lag MUST NOT fail as ERR_STALE_LEASE: {batch}"
        );
        assert_eq!(item["result"]["structuredContent"]["status"], "acquired");
    }

    client_a.close_stdin_and_join().await;
    hub_a.shutdown().await;

    // --- Case B: Hub clock is 15s AHEAD of MCP wall clock (MCP wall clock lags 15s behind).
    //     Fast-forward hub clock by 9.7s right before `confirm(publishing)` so only 300ms remain
    //     on hub while MCP wall clock still sees +15.3s remaining -> MCP MUST fail closed with
    //     `ERR_STALE_LEASE` and roll back!
    let clock_ahead = Arc::new(OffsetClock::new(15_000));
    let hub_b =
        TestHub::start_with_clock_and_grace(false, 5, Arc::clone(&clock_ahead) as Arc<dyn Clock>)
            .await;
    let hub_b_addr = hub_b.addr;
    let shifted = Arc::new(AtomicBool::new(false));

    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");
    let clock_c = Arc::clone(&clock_ahead);
    let shifted_c = Arc::clone(&shifted);
    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let clock_i = Arc::clone(&clock_c);
            let shifted_i = Arc::clone(&shifted_c);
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

                if first_line.starts_with("POST /api/v1/locks/r64-r2-ahead/confirm")
                    && body_str.contains("\"publishing\"")
                    && !shifted_i.swap(true, Ordering::SeqCst)
                {
                    clock_i.shift_ms(9_700);
                }

                let Ok(mut upstream) = tokio::net::TcpStream::connect(hub_b_addr).await else {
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

    let mut cfg_b =
        McpServerConfig::with_defaults(format!("http://{proxy_addr}"), "mcp-r64-r2-ahead");
    cfg_b.worker_token = Some(hub_b.worker_token.clone());
    let mut client_b = McpClientHarness::spawn(cfg_b).await;
    client_b.wait_connected().await;

    let res = client_b
        .call_tool(
            json!("ahead-1"),
            "acquire_lock",
            json!({ "resource": "r64-r2-ahead", "ttl_sec": 10, "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(
        res["result"]["isError"], true,
        "lagging MCP wall clock MUST still reject hub-near-expired lease via remaining_ttl_ms: {res}"
    );
    assert_eq!(
        res["result"]["structuredContent"]["error"]["code"],
        "ERR_STALE_LEASE"
    );

    let locks_b = client_b
        .call_tool(json!("ahead-list"), "list_locks", json!({}))
        .await;
    assert!(
        locks_b["result"]["structuredContent"]["locks"]
            .as_array()
            .is_some_and(|arr| !arr.iter().any(|l| l["resource_name"] == "r64-r2-ahead")),
        "rejected near-expired lease MUST be rolled back on hub: {locks_b}"
    );

    client_b.close_stdin_and_join().await;
    proxy_task.abort();
    hub_b.shutdown().await;
}

#[tokio::test]
async fn mcp_req064_r3_queue_delay_and_partial_write_never_complete_expired_lock_line() {
    use std::pin::Pin;
    use std::sync::Mutex as StdMutex;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll};

    // Custom stdout AsyncWrite that can (a) hold a blocker line for a fixed duration to delay a
    // queued lock frame, or (b) accept only a partial prefix of a lock response and then stall
    // past the lock's TTL deadline before ever accepting the terminating `\n`.
    struct ControlledStdoutWriter {
        inner: DuplexStream,
        captured: Arc<StdMutex<Vec<u8>>>,
        delay_marker: Option<&'static str>,
        delay_duration: Duration,
        delay_sleep: Option<Pin<Box<tokio::time::Sleep>>>,
        delay_armed: bool,
        partial_marker: Option<&'static str>,
        partial_bytes: usize,
        partial_stalled: bool,
        partial_notified: Option<Arc<tokio::sync::Notify>>,
        partial_sleep: Option<Pin<Box<tokio::time::Sleep>>>,
        partial_hold_duration: Duration,
    }

    impl tokio::io::AsyncWrite for ControlledStdoutWriter {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            let text = String::from_utf8_lossy(buf);
            if let Some(marker) = self.delay_marker {
                if self.delay_sleep.is_some() {
                    if self
                        .delay_sleep
                        .as_mut()
                        .expect("sleep")
                        .as_mut()
                        .poll(cx)
                        .is_pending()
                    {
                        return Poll::Pending;
                    }
                    self.delay_sleep = None;
                } else if !self.delay_armed && text.contains(marker) {
                    self.delay_armed = true;
                    let mut sleep = Box::pin(tokio::time::sleep(self.delay_duration));
                    if sleep.as_mut().poll(cx).is_pending() {
                        self.delay_sleep = Some(sleep);
                        return Poll::Pending;
                    }
                }
            }

            if let Some(marker) = self.partial_marker {
                if self.partial_stalled {
                    if let Some(sleep) = self.partial_sleep.as_mut() {
                        if sleep.as_mut().poll(cx).is_pending() {
                            return Poll::Pending;
                        }
                    }
                } else if text.contains(marker) {
                    let take = buf.len().min(self.partial_bytes);
                    self.captured
                        .lock()
                        .expect("captured")
                        .extend_from_slice(&buf[..take]);
                    self.partial_stalled = true;
                    if let Some(n) = &self.partial_notified {
                        n.notify_waiters();
                    }
                    self.partial_sleep =
                        Some(Box::pin(tokio::time::sleep(self.partial_hold_duration)));
                    return Poll::Ready(Ok(take));
                }
            }

            match Pin::new(&mut self.inner).poll_write(cx, buf) {
                Poll::Ready(Ok(n)) => {
                    self.captured
                        .lock()
                        .expect("captured")
                        .extend_from_slice(&buf[..n]);
                    Poll::Ready(Ok(n))
                }
                other => other,
            }
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    // --- Case A: Lock has ~560ms remaining TTL after confirm, then waits ~350ms behind a slow
    //     stdout ping frame -> `claim_for_writing` sees remaining (~210ms) <= 500ms and rejects
    //     with 0 bytes (`ExpiredBeforeWrite`), returning `ERR_STALE_LEASE` and keeping session alive!
    {
        let clock = Arc::new(OffsetClock::new(0));
        let hub =
            TestHub::start_with_clock_and_grace(false, 5, Arc::clone(&clock) as Arc<dyn Clock>)
                .await;
        let hub_addr = hub.addr;
        let shifted = Arc::new(AtomicBool::new(false));
        let confirm_gate = Arc::new(tokio::sync::Notify::new());

        let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind proxy");
        let proxy_addr = proxy_listener.local_addr().expect("proxy addr");
        let clock_c = Arc::clone(&clock);
        let shifted_c = Arc::clone(&shifted);
        let gate_c = Arc::clone(&confirm_gate);
        let proxy_task = tokio::spawn(async move {
            loop {
                let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                    break;
                };
                let clock_i = Arc::clone(&clock_c);
                let shifted_i = Arc::clone(&shifted_c);
                let gate_i = Arc::clone(&gate_c);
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

                    if first_line.starts_with("POST /api/v1/locks/r64-r3-queue/confirm")
                        && body_str.contains("\"publishing\"")
                        && !shifted_i.swap(true, Ordering::SeqCst)
                    {
                        // Leave ~560ms TTL on hub (> 500ms pre-check, but insufficient after 350ms queue delay).
                        clock_i.shift_ms(9_440);
                        gate_i.notify_waiters();
                    }

                    let Ok(mut upstream) = tokio::net::TcpStream::connect(hub_addr).await else {
                        return;
                    };
                    let forwarded_head: Vec<u8> = if is_ws {
                        head.clone()
                    } else {
                        let mut out = String::new();
                        for line in head_str.split("\r\n") {
                            if line.is_empty()
                                || line.to_ascii_lowercase().starts_with("connection:")
                            {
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

        let mut cfg =
            McpServerConfig::with_defaults(format!("http://{proxy_addr}"), "mcp-r64-r3-queue");
        cfg.worker_token = Some(hub.worker_token.clone());
        let server = McpServer::try_new(cfg).expect("server");
        let (mut c2s_w, c2s_r) = tokio::io::duplex(64 * 1024);
        let (s2c_w, s2c_r) = tokio::io::duplex(64 * 1024);
        let captured = Arc::new(StdMutex::new(Vec::new()));
        let controlled_w = ControlledStdoutWriter {
            inner: s2c_w,
            captured: Arc::clone(&captured),
            delay_marker: Some("\"r3-blocker\""),
            delay_duration: Duration::from_millis(350),
            delay_sleep: None,
            delay_armed: false,
            partial_marker: None,
            partial_bytes: 0,
            partial_stalled: false,
            partial_notified: None,
            partial_sleep: None,
            partial_hold_duration: Duration::ZERO,
        };
        let (obs_tx, obs_rx) = oneshot::channel();
        let shutdown = CancellationToken::new();
        let s_shutdown = shutdown.clone();
        let server_task = tokio::spawn(async move {
            server
                .serve_io(c2s_r, controlled_w, s_shutdown, Some(obs_tx))
                .await
        });
        let mut session_rx = obs_rx.await.expect("obs");
        tokio::time::timeout(Duration::from_secs(5), async {
            while !session_rx.borrow().is_connected() {
                session_rx.changed().await.expect("watch");
            }
        })
        .await
        .expect("connected");

        // Send blocker ping first (holds writer_task for 350ms), immediately followed by acquire_lock.
        let ping_line = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": "r3-blocker",
            "method": "ping"
        }))
        .expect("ping");
        let acq_line = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": "r3-queue-acq",
            "method": "tools/call",
            "params": {
                "name": "acquire_lock",
                "arguments": { "resource": "r64-r3-queue", "ttl_sec": 10, "wait_timeout_sec": 0 }
            }
        }))
        .expect("acq");
        c2s_w
            .write_all(format!("{ping_line}\n{acq_line}\n").as_bytes())
            .await
            .expect("write");
        c2s_w.flush().await.expect("flush");

        let mut reader = BufReader::new(s2c_r);
        let mut l1 = String::new();
        let mut l2 = String::new();
        tokio::time::timeout(Duration::from_secs(5), reader.read_line(&mut l1))
            .await
            .expect("l1 timeout")
            .expect("l1 read");
        tokio::time::timeout(Duration::from_secs(5), reader.read_line(&mut l2))
            .await
            .expect("l2 timeout")
            .expect("l2 read");
        let v1: Value = serde_json::from_str(l1.trim()).expect("v1");
        let v2: Value = serde_json::from_str(l2.trim()).expect("v2");
        let acq_resp = if v1["id"] == "r3-queue-acq" { v1 } else { v2 };
        assert_eq!(
            acq_resp["result"]["isError"], true,
            "lock delayed in queue until remaining TTL <= 500ms MUST fail closed with ERR_STALE_LEASE: {acq_resp}"
        );
        assert_eq!(
            acq_resp["result"]["structuredContent"]["error"]["code"],
            "ERR_STALE_LEASE"
        );

        drop(c2s_w);
        tokio::time::timeout(Duration::from_secs(5), server_task)
            .await
            .expect("server exit")
            .expect("join")
            .expect("clean shutdown");
        proxy_task.abort();
        hub.shutdown().await;
    }

    // --- Case B: Lock passes pre-check with ~580ms TTL, writer emits 16 partial bytes then stalls
    //     past TTL expiry (700ms) -> writer MUST abort BEFORE `\n`, session terminates, and the
    //     queued head waiter takes ownership without the stale `lease_id` success line ever completing!
    {
        let clock = Arc::new(OffsetClock::new(0));
        let hub =
            TestHub::start_with_clock_and_grace(false, 5, Arc::clone(&clock) as Arc<dyn Clock>)
                .await;
        let hub_addr = hub.addr;
        let acquired_notify = Arc::new(tokio::sync::Notify::new());
        let waiter_queued_gate = Arc::new(tokio::sync::Notify::new());
        let shifted = Arc::new(AtomicBool::new(false));

        let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind proxy");
        let proxy_addr = proxy_listener.local_addr().expect("proxy addr");
        let clock_c = Arc::clone(&clock);
        let acq_n_c = Arc::clone(&acquired_notify);
        let wq_g_c = Arc::clone(&waiter_queued_gate);
        let shifted_c = Arc::clone(&shifted);
        let proxy_task = tokio::spawn(async move {
            loop {
                let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                    break;
                };
                let clock_i = Arc::clone(&clock_c);
                let acq_n_i = Arc::clone(&acq_n_c);
                let wq_g_i = Arc::clone(&wq_g_c);
                let shifted_i = Arc::clone(&shifted_c);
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

                    if first_line.starts_with("POST /api/v1/locks/r64-r3-partial/confirm")
                        && body_str.contains("\"publishing\"")
                        && !shifted_i.swap(true, Ordering::SeqCst)
                    {
                        // Wait until waiter is queued on the resource, then leave ~580ms TTL.
                        acq_n_i.notify_waiters();
                        wq_g_i.notified().await;
                        clock_i.shift_ms(9_420);
                    }

                    let Ok(mut upstream) = tokio::net::TcpStream::connect(hub_addr).await else {
                        return;
                    };
                    let forwarded_head: Vec<u8> = if is_ws {
                        head.clone()
                    } else {
                        let mut out = String::new();
                        for line in head_str.split("\r\n") {
                            if line.is_empty()
                                || line.to_ascii_lowercase().starts_with("connection:")
                            {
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

        let mut cfg_waiter = McpServerConfig::with_defaults(hub.base_url(), "mcp-r64-r3-waiter");
        cfg_waiter.worker_token = Some(hub.worker_token.clone());
        let mut waiter = McpClientHarness::spawn(cfg_waiter).await;
        waiter.wait_connected().await;

        let mut cfg =
            McpServerConfig::with_defaults(format!("http://{proxy_addr}"), "mcp-r64-r3-partial");
        cfg.worker_token = Some(hub.worker_token.clone());
        let server = McpServer::try_new(cfg).expect("server");
        let (mut c2s_w, c2s_r) = tokio::io::duplex(64 * 1024);
        let (s2c_w, _s2c_r) = tokio::io::duplex(64 * 1024);
        let captured = Arc::new(StdMutex::new(Vec::new()));
        let partial_started = Arc::new(tokio::sync::Notify::new());
        let controlled_w = ControlledStdoutWriter {
            inner: s2c_w,
            captured: Arc::clone(&captured),
            delay_marker: None,
            delay_duration: Duration::ZERO,
            delay_sleep: None,
            delay_armed: false,
            partial_marker: Some("r64-r3-partial"),
            partial_bytes: 16,
            partial_stalled: false,
            partial_notified: Some(Arc::clone(&partial_started)),
            partial_sleep: None,
            partial_hold_duration: Duration::from_millis(800),
        };
        let (obs_tx, obs_rx) = oneshot::channel();
        let shutdown = CancellationToken::new();
        let s_shutdown = shutdown.clone();
        let server_task = tokio::spawn(async move {
            server
                .serve_io(c2s_r, controlled_w, s_shutdown, Some(obs_tx))
                .await
        });
        let mut session_rx = obs_rx.await.expect("obs");
        tokio::time::timeout(Duration::from_secs(5), async {
            while !session_rx.borrow().is_connected() {
                session_rx.changed().await.expect("watch");
            }
        })
        .await
        .expect("connected");

        let acq_line = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": "r3-partial-acq",
            "method": "tools/call",
            "params": {
                "name": "acquire_lock",
                "arguments": { "resource": "r64-r3-partial", "ttl_sec": 10, "wait_timeout_sec": 0 }
            }
        }))
        .expect("acq");
        c2s_w
            .write_all(format!("{acq_line}\n").as_bytes())
            .await
            .expect("write");
        c2s_w.flush().await.expect("flush");

        // Wait until worker acquired lock and reached confirm, queue waiter, then release confirm.
        tokio::time::timeout(Duration::from_secs(5), acquired_notify.notified())
            .await
            .expect("worker acquired");
        let q = waiter
            .call_tool(
                json!("wq-partial"),
                "acquire_lock",
                json!({ "resource": "r64-r3-partial", "wait_timeout_sec": 0 }),
            )
            .await;
        assert_eq!(q["result"]["structuredContent"]["status"], "queued");
        waiter_queued_gate.notify_waiters();

        // Confirm partial write started, then wait for MCP server to self-terminate on deadline!
        tokio::time::timeout(Duration::from_secs(5), partial_started.notified())
            .await
            .expect("partial write started");
        let _ = tokio::time::timeout(Duration::from_secs(5), server_task)
            .await
            .expect("server must terminate when partial lock write expires before newline")
            .expect("join");

        let raw_stdout = String::from_utf8_lossy(&captured.lock().expect("captured")).into_owned();
        assert!(
            !raw_stdout.contains('\n'),
            "expired partial lock write MUST NEVER emit terminating newline: {raw_stdout:?}"
        );
        assert!(
            !raw_stdout.is_empty(),
            "test must exercise partial write before abort"
        );

        // Waiter MUST become owner cleanly (via rollback or expiry sweep) with zero overlap!
        let mut waiter_owns = false;
        for _ in 0..25 {
            let locks = waiter
                .call_tool(json!("list-partial"), "list_locks", json!({}))
                .await;
            if locks["result"]["structuredContent"]["locks"]
                .as_array()
                .is_some_and(|arr| {
                    arr.iter().any(|l| {
                        l["resource_name"] == "r64-r3-partial"
                            && l["owner_worker_id"] == "mcp-r64-r3-waiter"
                    })
                })
            {
                waiter_owns = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            waiter_owns,
            "head waiter must be promoted once stalled partial write aborts"
        );

        drop(c2s_w);
        waiter.close_stdin_and_join().await;
        proxy_task.abort();
        hub.shutdown().await;
    }
}

#[tokio::test]
async fn mcp_req064_r4_release_or_renew_during_initial_published_confirm_blocks_all_followup_retries()
 {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let hub = TestHub::start(false).await;
    let hub_addr = hub.addr;

    let rel_hits = Arc::new(AtomicUsize::new(0));
    let ren_hits = Arc::new(AtomicUsize::new(0));
    let rel_first_arrived = Arc::new(tokio::sync::Notify::new());
    let rel_first_release = Arc::new(tokio::sync::Notify::new());
    let ren_first_arrived = Arc::new(tokio::sync::Notify::new());
    let ren_first_release = Arc::new(tokio::sync::Notify::new());

    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");

    let rel_hits_c = Arc::clone(&rel_hits);
    let ren_hits_c = Arc::clone(&ren_hits);
    let rel_arr_c = Arc::clone(&rel_first_arrived);
    let rel_rel_c = Arc::clone(&rel_first_release);
    let ren_arr_c = Arc::clone(&ren_first_arrived);
    let ren_rel_c = Arc::clone(&ren_first_release);
    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let rel_hits_i = Arc::clone(&rel_hits_c);
            let ren_hits_i = Arc::clone(&ren_hits_c);
            let rel_arr_i = Arc::clone(&rel_arr_c);
            let rel_rel_i = Arc::clone(&rel_rel_c);
            let ren_arr_i = Arc::clone(&ren_arr_c);
            let ren_rel_i = Arc::clone(&ren_rel_c);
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

                if first_line.starts_with("POST /api/v1/locks/r64-r4-rel/confirm")
                    && body_str.contains("\"published\"")
                {
                    let n = rel_hits_i.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        rel_arr_i.notify_waiters();
                        let _ = tokio::time::timeout(Duration::from_secs(5), rel_rel_i.notified())
                            .await;
                    }
                    let _ = client_stream
                        .write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    let _ = client_stream.shutdown().await;
                    return;
                }
                if first_line.starts_with("POST /api/v1/locks/r64-r4-ren/confirm")
                    && body_str.contains("\"published\"")
                {
                    let n = ren_hits_i.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        ren_arr_i.notify_waiters();
                        let _ = tokio::time::timeout(Duration::from_secs(5), ren_rel_i.notified())
                            .await;
                    }
                    let _ = client_stream
                        .write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    let _ = client_stream.shutdown().await;
                    return;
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

    let mut cfg =
        McpServerConfig::with_defaults(format!("http://{proxy_addr}"), "mcp-r64-r4-worker");
    cfg.worker_token = Some(hub.worker_token.clone());
    let mut client = McpClientHarness::spawn(cfg).await;
    client.wait_connected().await;

    // 1. Acquire `r64-r4-rel`, hold its VERY FIRST `stage="published"` request at proxy, call
    //    `release_lock`, then fail the held request with 503 -> ZERO subsequent retries!
    let acq_rel = client
        .call_tool(
            json!("r4-acq-rel"),
            "acquire_lock",
            json!({ "resource": "r64-r4-rel", "ttl_sec": 300, "wait_timeout_sec": 0 }),
        )
        .await;
    let lease_rel = acq_rel["result"]["structuredContent"]["lock"]["lease_id"]
        .as_u64()
        .expect("lease_rel");
    tokio::time::timeout(Duration::from_secs(5), rel_first_arrived.notified())
        .await
        .expect("first published confirm for rel arrived");
    assert_eq!(rel_hits.load(Ordering::SeqCst), 1);

    let rel_resp = client
        .call_tool(
            json!("r4-do-rel"),
            "release_lock",
            json!({ "resource": "r64-r4-rel", "lease_id": lease_rel }),
        )
        .await;
    assert_eq!(rel_resp["result"]["isError"], false);
    rel_first_release.notify_waiters();

    // 2. Acquire `r64-r4-ren`, hold its VERY FIRST `stage="published"` request at proxy, call
    //    `renew_lock`, then fail the held request with 503 -> ZERO subsequent retries!
    let acq_ren = client
        .call_tool(
            json!("r4-acq-ren"),
            "acquire_lock",
            json!({ "resource": "r64-r4-ren", "ttl_sec": 300, "wait_timeout_sec": 0 }),
        )
        .await;
    let lease_ren = acq_ren["result"]["structuredContent"]["lock"]["lease_id"]
        .as_u64()
        .expect("lease_ren");
    tokio::time::timeout(Duration::from_secs(5), ren_first_arrived.notified())
        .await
        .expect("first published confirm for ren arrived");
    assert_eq!(ren_hits.load(Ordering::SeqCst), 1);

    let ren_resp = client
        .call_tool(
            json!("r4-do-ren"),
            "renew_lock",
            json!({ "resource": "r64-r4-ren", "lease_id": lease_ren, "ttl_sec": 300 }),
        )
        .await;
    assert_eq!(ren_resp["result"]["isError"], false);
    ren_first_release.notify_waiters();

    // Observe past initial + background retry windows -> total hits MUST stay strictly at 1 each!
    tokio::time::sleep(Duration::from_millis(1_300)).await;
    assert_eq!(
        rel_hits.load(Ordering::SeqCst),
        1,
        "released lock MUST emit ZERO follow-up published confirm retries after initial in-flight cancel"
    );
    assert_eq!(
        ren_hits.load(Ordering::SeqCst),
        1,
        "renewed lock MUST emit ZERO follow-up published confirm retries after initial in-flight cancel"
    );

    client.close_stdin_and_join().await;
    proxy_task.abort();
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_req065_r2_64_failing_locks_do_not_starve_65th_healthy_lock_finalization() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let hub = TestHub::start_with_publishing_grace(false, 1).await;
    let hub_addr = hub.addr;

    let healthy_65_confirmed = Arc::new(AtomicBool::new(false));
    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");

    let healthy_c = Arc::clone(&healthy_65_confirmed);
    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let healthy_i = Arc::clone(&healthy_c);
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

                let published_resource = first_line
                    .strip_prefix("POST /api/v1/locks/")
                    .and_then(|rest| rest.split_once("/confirm"))
                    .map(|(res, _)| res.to_owned())
                    .filter(|_| body_str.contains("\"published\""));

                // Permanently return 503 for the first 64 resources (`r65-r2-00`..`r65-r2-63`),
                // while forwarding ONLY the 65th resource (`r65-r2-64`) cleanly to the hub!
                if let Some(ref res) = published_resource {
                    if res != "r65-r2-64" {
                        let _ = client_stream
                            .write_all(
                                b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            )
                            .await;
                        let _ = client_stream.shutdown().await;
                        return;
                    }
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
                if published_resource.as_deref() == Some("r65-r2-64") {
                    healthy_i.store(true, Ordering::SeqCst);
                }
            });
        }
    });

    let proxy_url = format!("http://{proxy_addr}");
    let mut cfg_waiter = McpServerConfig::with_defaults(hub.base_url(), "mcp-r65-r2-waiter");
    cfg_waiter.worker_token = Some(hub.worker_token.clone());
    let mut waiter = McpClientHarness::spawn(cfg_waiter).await;
    waiter.wait_connected().await;

    let mut cfg = McpServerConfig::with_defaults(proxy_url, "mcp-r65-r2-worker");
    cfg.worker_token = Some(hub.worker_token.clone());
    let mut client = McpClientHarness::spawn(cfg).await;
    client.wait_connected().await;

    // Acquire 64 permanently-failing resources, then acquire the 65th healthy resource and
    // immediately close stdin (`REQ-065 R2` exact repro).
    let mut lease_65 = 0_u64;
    for i in 0..65_usize {
        let res = format!("r65-r2-{i:02}");
        let acq = client
            .call_tool(
                json!(format!("r65-r2-{i}")),
                "acquire_lock",
                json!({ "resource": res, "ttl_sec": 300, "wait_timeout_sec": 0 }),
            )
            .await;
        assert_eq!(acq["result"]["structuredContent"]["status"], "acquired");
        if i == 64 {
            lease_65 = acq["result"]["structuredContent"]["lock"]["lease_id"]
                .as_u64()
                .expect("lease_65");
        }
    }

    // Immediately close stdin while all 64 earlier locks are STILL permanently failing 503.
    client.close_stdin_and_join().await;
    assert!(
        healthy_65_confirmed.load(Ordering::SeqCst),
        "65th healthy lock MUST complete stage=published without being starved by 64 failing locks"
    );

    // Queue waiter on the 65th lock and wait past 1s disconnect grace -> MUST stay owned!
    let q = waiter
        .call_tool(
            json!("wq-r65-65"),
            "acquire_lock",
            json!({ "resource": "r65-r2-64", "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(q["result"]["structuredContent"]["status"], "queued");

    tokio::time::sleep(Duration::from_millis(2_200)).await;
    let locks = waiter
        .call_tool(json!("list-r65-65"), "list_locks", json!({}))
        .await;
    assert!(
        locks["result"]["structuredContent"]["locks"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|l| {
                l["resource_name"] == "r65-r2-64"
                    && l["owner_worker_id"] == "mcp-r65-r2-worker"
                    && l["lease_id"].as_u64() == Some(lease_65)
            })),
        "65th healthy lock MUST keep its original lease_id after disconnect past grace: {locks}"
    );

    waiter.close_stdin_and_join().await;
    proxy_task.abort();
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_req065_r3_finalizer_enforces_monotonic_deadline_across_reconnect_and_inflight_http() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    // --- Case A: First `stage="published"` hits 503 and WS reconnect is delayed past the lease's
    //     monotonic deadline (~600ms). Once WS recovers after expiry, ZERO follow-up published
    //     confirm requests may be sent (`REQ-065 R3`).
    {
        let clock = Arc::new(OffsetClock::new(0));
        let hub =
            TestHub::start_with_clock_and_grace(false, 5, Arc::clone(&clock) as Arc<dyn Clock>)
                .await;
        let hub_addr = hub.addr;

        let pub_hits = Arc::new(AtomicUsize::new(0));
        let shifted = Arc::new(AtomicBool::new(false));
        let drop_ws = Arc::new(tokio::sync::Notify::new());
        let block_ws_reconnect = Arc::new(AtomicBool::new(false));
        let allow_ws_reconnect = Arc::new(tokio::sync::Notify::new());

        let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind proxy");
        let proxy_addr = proxy_listener.local_addr().expect("proxy addr");

        let clock_c = Arc::clone(&clock);
        let hits_c = Arc::clone(&pub_hits);
        let shifted_c = Arc::clone(&shifted);
        let drop_ws_c = Arc::clone(&drop_ws);
        let block_ws_c = Arc::clone(&block_ws_reconnect);
        let allow_ws_c = Arc::clone(&allow_ws_reconnect);
        let proxy_task = tokio::spawn(async move {
            loop {
                let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                    break;
                };
                let clock_i = Arc::clone(&clock_c);
                let hits_i = Arc::clone(&hits_c);
                let shifted_i = Arc::clone(&shifted_c);
                let drop_ws_i = Arc::clone(&drop_ws_c);
                let block_ws_i = Arc::clone(&block_ws_c);
                let allow_ws_i = Arc::clone(&allow_ws_c);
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

                    if is_ws && block_ws_i.load(Ordering::SeqCst) {
                        let _ = tokio::time::timeout(Duration::from_secs(5), allow_ws_i.notified())
                            .await;
                    }

                    if first_line.starts_with("POST /api/v1/locks/r65-r3-reconn/confirm")
                        && body_str.contains("\"publishing\"")
                        && !shifted_i.swap(true, Ordering::SeqCst)
                    {
                        // Leave ~600ms monotonic lease deadline (> 500ms pre-check).
                        clock_i.shift_ms(9_400);
                    }
                    if first_line.starts_with("POST /api/v1/locks/r65-r3-reconn/confirm")
                        && body_str.contains("\"published\"")
                    {
                        let n = hits_i.fetch_add(1, Ordering::SeqCst);
                        if n == 0 {
                            block_ws_i.store(true, Ordering::SeqCst);
                            drop_ws_i.notify_waiters();
                        }
                        let _ = client_stream
                            .write_all(
                                b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            )
                            .await;
                        let _ = client_stream.shutdown().await;
                        return;
                    }

                    let Ok(mut upstream) = tokio::net::TcpStream::connect(hub_addr).await else {
                        return;
                    };
                    let forwarded_head: Vec<u8> = if is_ws {
                        head.clone()
                    } else {
                        let mut out = String::new();
                        for line in head_str.split("\r\n") {
                            if line.is_empty()
                                || line.to_ascii_lowercase().starts_with("connection:")
                            {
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
                    if is_ws {
                        tokio::select! {
                            _ = tokio::io::copy_bidirectional(&mut client_stream, &mut upstream) => {}
                            () = drop_ws_i.notified() => {
                                let _ = client_stream.shutdown().await;
                                let _ = upstream.shutdown().await;
                            }
                        }
                    } else {
                        let _ =
                            tokio::io::copy_bidirectional(&mut client_stream, &mut upstream).await;
                    }
                });
            }
        });

        let mut cfg =
            McpServerConfig::with_defaults(format!("http://{proxy_addr}"), "mcp-r65-r3-reconn");
        cfg.worker_token = Some(hub.worker_token.clone());
        let mut client = McpClientHarness::spawn(cfg).await;
        client.wait_connected().await;

        let acq = client
            .call_tool(
                json!("r3-reconn-acq"),
                "acquire_lock",
                json!({ "resource": "r65-r3-reconn", "ttl_sec": 10, "wait_timeout_sec": 0 }),
            )
            .await;
        assert_eq!(acq["result"]["structuredContent"]["status"], "acquired");

        // Wait past the ~600ms monotonic lease deadline while WS reconnect is paused, then restore WS.
        tokio::time::sleep(Duration::from_millis(750)).await;
        block_ws_reconnect.store(false, Ordering::SeqCst);
        allow_ws_reconnect.notify_waiters();
        tokio::time::sleep(Duration::from_millis(500)).await;

        assert_eq!(
            pub_hits.load(Ordering::SeqCst),
            1,
            "expired finalizer MUST NOT send a second stage=published request after late WS reconnect"
        );

        client.close_stdin_and_join().await;
        proxy_task.abort();
        hub.shutdown().await;
    }

    // --- Case B: First `stage="published"` HTTP response stalls indefinitely past the ~600ms
    //     monotonic deadline -> request MUST abort on deadline (well before the 1.2s HTTP timeout
    //     and 3s shutdown drain cap) so the slot is immediately released (`REQ-065 R3`).
    {
        let clock = Arc::new(OffsetClock::new(0));
        let hub =
            TestHub::start_with_clock_and_grace(false, 5, Arc::clone(&clock) as Arc<dyn Clock>)
                .await;
        let hub_addr = hub.addr;
        let shifted = Arc::new(AtomicBool::new(false));
        let stall_started = Arc::new(tokio::sync::Notify::new());

        let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind proxy");
        let proxy_addr = proxy_listener.local_addr().expect("proxy addr");
        let clock_c = Arc::clone(&clock);
        let shifted_c = Arc::clone(&shifted);
        let stall_c = Arc::clone(&stall_started);
        let proxy_task = tokio::spawn(async move {
            loop {
                let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                    break;
                };
                let clock_i = Arc::clone(&clock_c);
                let shifted_i = Arc::clone(&shifted_c);
                let stall_i = Arc::clone(&stall_c);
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

                    if first_line.starts_with("POST /api/v1/locks/r65-r3-hang/confirm")
                        && body_str.contains("\"publishing\"")
                        && !shifted_i.swap(true, Ordering::SeqCst)
                    {
                        clock_i.shift_ms(9_400);
                    }
                    if first_line.starts_with("POST /api/v1/locks/r65-r3-hang/confirm")
                        && body_str.contains("\"published\"")
                    {
                        stall_i.notify_waiters();
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        return;
                    }

                    let Ok(mut upstream) = tokio::net::TcpStream::connect(hub_addr).await else {
                        return;
                    };
                    let forwarded_head: Vec<u8> = if is_ws {
                        head.clone()
                    } else {
                        let mut out = String::new();
                        for line in head_str.split("\r\n") {
                            if line.is_empty()
                                || line.to_ascii_lowercase().starts_with("connection:")
                            {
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

        let mut cfg =
            McpServerConfig::with_defaults(format!("http://{proxy_addr}"), "mcp-r65-r3-hang");
        cfg.worker_token = Some(hub.worker_token.clone());
        let mut client = McpClientHarness::spawn(cfg).await;
        client.wait_connected().await;

        let acq = client
            .call_tool(
                json!("r3-hang-acq"),
                "acquire_lock",
                json!({ "resource": "r65-r3-hang", "ttl_sec": 10, "wait_timeout_sec": 0 }),
            )
            .await;
        assert_eq!(acq["result"]["structuredContent"]["status"], "acquired");
        tokio::time::timeout(Duration::from_secs(5), stall_started.notified())
            .await
            .expect("stalled published HTTP arrived");

        let t0 = tokio::time::Instant::now();
        client.close_stdin_and_join().await;
        let elapsed = t0.elapsed();
        assert!(
            elapsed < Duration::from_millis(1_050),
            "in-flight published HTTP MUST cancel on monotonic lease_deadline (~600ms) rather than holding slot until 1.2s/3s timeout (elapsed={elapsed:?})"
        );

        proxy_task.abort();
        hub.shutdown().await;
    }
}

#[tokio::test]
async fn mcp_req066_r2_fresh_queue_flood_does_not_starve_healthy_retry_during_shutdown_drain() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    struct ActiveSlotGuard(Arc<AtomicUsize>);
    impl Drop for ActiveSlotGuard {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    let hub = TestHub::start_with_publishing_grace(false, 1).await;
    let hub_addr = hub.addr;

    let target_pub_hits = Arc::new(AtomicUsize::new(0));
    let target_confirmed = Arc::new(AtomicBool::new(false));
    let target_first_arrived = Arc::new(tokio::sync::Notify::new());
    let release_target_first_503 = Arc::new(tokio::sync::Notify::new());
    let fresh_active_in_flight = Arc::new(AtomicUsize::new(0));
    let fresh_wave1_count = Arc::new(AtomicUsize::new(0));
    let fresh_slots_filled = Arc::new(tokio::sync::Notify::new());
    let replacement_slot_filled = Arc::new(tokio::sync::Notify::new());
    let release_fresh_barrier = Arc::new(tokio::sync::Notify::new());
    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");

    let target_hits_c = Arc::clone(&target_pub_hits);
    let target_conf_c = Arc::clone(&target_confirmed);
    let target_first_arr_c = Arc::clone(&target_first_arrived);
    let release_target_c = Arc::clone(&release_target_first_503);
    let fresh_active_c = Arc::clone(&fresh_active_in_flight);
    let fresh_wave1_c = Arc::clone(&fresh_wave1_count);
    let fresh_slots_c = Arc::clone(&fresh_slots_filled);
    let replacement_slot_c = Arc::clone(&replacement_slot_filled);
    let release_fresh_c = Arc::clone(&release_fresh_barrier);
    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let target_hits_i = Arc::clone(&target_hits_c);
            let target_conf_i = Arc::clone(&target_conf_c);
            let target_first_arr_i = Arc::clone(&target_first_arr_c);
            let release_target_i = Arc::clone(&release_target_c);
            let fresh_active_i = Arc::clone(&fresh_active_c);
            let fresh_wave1_i = Arc::clone(&fresh_wave1_c);
            let fresh_slots_i = Arc::clone(&fresh_slots_c);
            let replacement_slot_i = Arc::clone(&replacement_slot_c);
            let release_fresh_i = Arc::clone(&release_fresh_c);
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

                let is_target_pub = first_line
                    .starts_with("POST /api/v1/locks/r66-r2-target/confirm")
                    && body_str.contains("\"published\"");
                let is_fresh_pub = first_line.starts_with("POST /api/v1/locks/r66-r2-fresh-")
                    && first_line.contains("/confirm")
                    && body_str.contains("\"published\"");

                // Hold `r66-r2-target`'s 1st `stage="published"` in proxy until all 63 remaining
                // slots are SIMULTANEOUSLY active with `fresh_pub` items (`REQ-068 R2`), then
                // return 503 so `r66-r2-target` enters `retry_queue` while ~197 fresh items wait.
                if is_target_pub && target_hits_i.fetch_add(1, Ordering::SeqCst) == 0 {
                    target_first_arr_i.notify_one();
                    let mut eof_probe = [0u8; 1];
                    tokio::select! {
                        biased;
                        _ = client_stream.read(&mut eof_probe) => return,
                        _ = tokio::time::timeout(
                            Duration::from_secs(10),
                            release_target_i.notified(),
                        ) => {}
                    }
                    let _ = client_stream
                        .write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    let _ = client_stream.shutdown().await;
                    return;
                }
                // Hold the first 63 concurrent fresh publishes on a barrier until `target` has
                // entered `retry_queue` under true 64/64 saturation; drop the active-slot guard
                // immediately if MCP closes/times out its HTTP connection (`REQ-069 R2`).
                let _active_guard = if is_fresh_pub {
                    fresh_active_i.fetch_add(1, Ordering::SeqCst);
                    let guard = ActiveSlotGuard(Arc::clone(&fresh_active_i));
                    let mut eof_probe = [0u8; 1];
                    let fresh_index = fresh_wave1_i.fetch_add(1, Ordering::SeqCst);
                    if fresh_index < 63 {
                        if fresh_index == 62 {
                            fresh_slots_i.notify_one();
                        }
                        tokio::select! {
                            biased;
                            _ = client_stream.read(&mut eof_probe) => return,
                            _ = tokio::time::timeout(
                                Duration::from_secs(10),
                                release_fresh_i.notified(),
                            ) => {}
                        }
                    } else {
                        if fresh_index == 63 {
                            replacement_slot_i.notify_one();
                        }
                        tokio::select! {
                            biased;
                            _ = client_stream.read(&mut eof_probe) => return,
                            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                        }
                    }
                    Some(guard)
                } else {
                    None
                };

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
                if is_target_pub {
                    let mut resp_buf = Vec::new();
                    if upstream.read_to_end(&mut resp_buf).await.is_ok() {
                        if resp_buf.starts_with(b"HTTP/1.1 200")
                            || resp_buf.starts_with(b"HTTP/1.0 200")
                        {
                            target_conf_i.store(true, Ordering::SeqCst);
                        }
                        let _ = client_stream.write_all(&resp_buf).await;
                        let _ = client_stream.shutdown().await;
                    }
                } else {
                    let _ = tokio::io::copy_bidirectional(&mut client_stream, &mut upstream).await;
                }
            });
        }
    });

    let proxy_url = format!("http://{proxy_addr}");
    let mut cfg_waiter = McpServerConfig::with_defaults(hub.base_url(), "mcp-r66-r2-waiter");
    cfg_waiter.worker_token = Some(hub.worker_token.clone());
    let mut waiter = McpClientHarness::spawn(cfg_waiter).await;
    waiter.wait_connected().await;

    let mut cfg = McpServerConfig::with_defaults(proxy_url, "mcp-r66-r2-worker");
    cfg.worker_token = Some(hub.worker_token.clone());
    let mut client = McpClientHarness::spawn(cfg).await;
    client.wait_connected().await;

    // TCP and SQLite setup use wall time; the publish timeout belongs to the behavior under test.
    // A blocking task prevents Tokio from advancing the paused clock while the sockets are idle.
    let (release_clock, hold_clock) = std::sync::mpsc::channel();
    let (clock_guard_ready, clock_guard_started) = tokio::sync::oneshot::channel();
    let clock_guard = tokio::task::spawn_blocking(move || {
        let _ = clock_guard_ready.send(());
        hold_clock.recv_timeout(Duration::from_secs(15))
    });
    clock_guard_started.await.expect("start clock guard");
    tokio::time::pause();

    // 1. Acquire `r66-r2-target` and hold its 1st `published` attempt in proxy (1/64 slots used).
    let acq_t = client
        .call_tool(
            json!("r66-t"),
            "acquire_lock",
            json!({ "resource": "r66-r2-target", "ttl_sec": 300, "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(acq_t["result"]["structuredContent"]["status"], "acquired");
    let target_lease = acq_t["result"]["structuredContent"]["lock"]["lease_id"]
        .as_u64()
        .expect("target_lease");
    tokio::time::timeout(Duration::from_secs(5), target_first_arrived.notified())
        .await
        .expect("target 1st published attempt arrived");

    // 2. Flood 260 slow fresh locks via batches while `r66-r2-target`'s 1st attempt is still held,
    //    saturating all 63 remaining slots simultaneously (`fresh_active_in_flight == 63`) with
    //    ~197 items waiting in `fresh_queue` BEFORE `target` fails (`REQ-068 R2`).
    for batch_idx in 0..5_usize {
        let mut reqs = Vec::with_capacity(52);
        for k in 0..52_usize {
            let idx = batch_idx * 52 + k;
            reqs.push(json!({
                "jsonrpc": "2.0",
                "id": format!("f-{idx}"),
                "method": "tools/call",
                "params": {
                    "name": "acquire_lock",
                    "arguments": {
                        "resource": format!("r66-r2-fresh-{idx:03}"),
                        "ttl_sec": 300,
                        "wait_timeout_sec": 0
                    }
                }
            }));
        }
        client.send_json(&Value::Array(reqs)).await;
        let resp = client.recv_json().await;
        assert_eq!(resp.as_array().expect("batch").len(), 52);
    }

    tokio::time::timeout(Duration::from_secs(5), fresh_slots_filled.notified())
        .await
        .expect("fresh publishes fill the remaining 63 slots");
    assert_eq!(
        fresh_active_in_flight.load(Ordering::SeqCst),
        63,
        "all 63 remaining publish slots MUST be simultaneously active before target fails"
    );
    assert_eq!(
        target_pub_hits.load(Ordering::SeqCst),
        1,
        "target MUST still be on its held 1st attempt (not timed out at 1.2s) when saturation is reached"
    );
    assert!(
        !target_confirmed.load(Ordering::SeqCst),
        "target MUST NOT be confirmed yet before releasing its 1st 503 under true saturation"
    );

    // 3. Release `r66-r2-target`'s 1st 503 while 63 fresh workers remain pinned at the barrier;
    //    wait 150ms so target's 100ms backoff completes and enters `retry_queue` while ~196 fresh
    //    items are STILL queued, then release the barrier and close stdin!
    release_target_first_503.notify_one();
    tokio::time::timeout(Duration::from_secs(5), replacement_slot_filled.notified())
        .await
        .expect("fresh publish replaces the failed target");
    tokio::time::resume();
    release_clock.send(()).expect("release clock guard");
    clock_guard
        .await
        .expect("join clock guard")
        .expect("fixture setup under the wall-clock deadline");
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        fresh_active_in_flight.load(Ordering::SeqCst),
        64,
        "all publish slots must remain occupied while the target enters retry_queue"
    );
    release_fresh_barrier.notify_waiters();

    // 4. Close stdin while >190 slow fresh items remain queued -> weighted fair scheduling MUST
    //    dispatch `r66-r2-target`'s retry within the 3s drain window!
    client.close_stdin_and_join().await;
    assert!(
        target_confirmed.load(Ordering::SeqCst),
        "healthy retry in retry_queue MUST NOT be starved by 260 slow fresh_queue items (hits={})",
        target_pub_hits.load(Ordering::SeqCst)
    );

    // 5. Queue waiter on `r66-r2-target` and wait past 1s disconnect grace -> MUST stay owned!
    let q = waiter
        .call_tool(
            json!("wq-r66-t"),
            "acquire_lock",
            json!({ "resource": "r66-r2-target", "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(q["result"]["structuredContent"]["status"], "queued");

    tokio::time::sleep(Duration::from_millis(2_200)).await;
    let locks = waiter
        .call_tool(json!("list-r66-t"), "list_locks", json!({}))
        .await;
    assert!(
        locks["result"]["structuredContent"]["locks"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|l| {
                l["resource_name"] == "r66-r2-target"
                    && l["owner_worker_id"] == "mcp-r66-r2-worker"
                    && l["lease_id"].as_u64() == Some(target_lease)
            })),
        "retried target lock must preserve original lease_id past disconnect grace: {locks}"
    );

    waiter.close_stdin_and_join().await;
    proxy_task.abort();
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_req066_r3_overlapping_reacquire_replaces_expired_inflight_entry_and_preserves_lease() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let clock = Arc::new(OffsetClock::new(0));
    let hub =
        TestHub::start_with_clock_and_grace(false, 1, Arc::clone(&clock) as Arc<dyn Clock>).await;
    let hub_addr = hub.addr;

    let pub_hits = Arc::new(AtomicUsize::new(0));
    let first_pub_arrived = Arc::new(tokio::sync::Notify::new());
    let release_first_pub = Arc::new(tokio::sync::Notify::new());
    let second_pub_confirmed = Arc::new(AtomicBool::new(false));
    let shifted_first = Arc::new(AtomicBool::new(false));

    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");

    let clock_c = Arc::clone(&clock);
    let hits_c = Arc::clone(&pub_hits);
    let first_arr_c = Arc::clone(&first_pub_arrived);
    let rel_first_c = Arc::clone(&release_first_pub);
    let second_conf_c = Arc::clone(&second_pub_confirmed);
    let shifted_c = Arc::clone(&shifted_first);
    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let clock_i = Arc::clone(&clock_c);
            let hits_i = Arc::clone(&hits_c);
            let first_arr_i = Arc::clone(&first_arr_c);
            let rel_first_i = Arc::clone(&rel_first_c);
            let second_conf_i = Arc::clone(&second_conf_c);
            let shifted_i = Arc::clone(&shifted_c);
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

                let is_same_publishing = first_line
                    .starts_with("POST /api/v1/locks/r66-r3-same/confirm")
                    && body_str.contains("\"publishing\"");
                let is_same_published = first_line
                    .starts_with("POST /api/v1/locks/r66-r3-same/confirm")
                    && body_str.contains("\"published\"");

                // 1st `confirm(publishing)` leaves only ~600ms TTL on the 1st submission.
                if is_same_publishing && !shifted_i.swap(true, Ordering::SeqCst) {
                    clock_i.shift_ms(9_400);
                }

                // 1st `stage="published"` stalls in proxy (never reaches hub!) so the 1st entry
                // stays `InFlight` until its ~600ms deadline elapses and `prune_expired_locked`
                // cancels it (`REQ-066 R3` exact repro).
                let mut is_second_published = false;
                if is_same_published {
                    let n = hits_i.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        first_arr_i.notify_waiters();
                        let _ =
                            tokio::time::timeout(Duration::from_secs(5), rel_first_i.notified())
                                .await;
                        let _ = client_stream
                            .write_all(
                                b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            )
                            .await;
                        let _ = client_stream.shutdown().await;
                        return;
                    }
                    is_second_published = true;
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
                if is_second_published {
                    second_conf_i.store(true, Ordering::SeqCst);
                }
            });
        }
    });

    let proxy_url = format!("http://{proxy_addr}");
    let mut cfg_waiter = McpServerConfig::with_defaults(hub.base_url(), "mcp-r66-r3-waiter");
    cfg_waiter.worker_token = Some(hub.worker_token.clone());
    let mut waiter = McpClientHarness::spawn(cfg_waiter).await;
    waiter.wait_connected().await;

    let mut cfg = McpServerConfig::with_defaults(proxy_url, "mcp-r66-r3-worker");
    cfg.worker_token = Some(hub.worker_token.clone());
    let mut client = McpClientHarness::spawn(cfg).await;
    client.wait_connected().await;

    // 1. First acquisition gets ~600ms monotonic deadline; its `stage="published"` stalls in proxy.
    let acq1 = client
        .call_tool(
            json!("r66-r3-1"),
            "acquire_lock",
            json!({ "resource": "r66-r3-same", "ttl_sec": 10, "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(acq1["result"]["structuredContent"]["status"], "acquired");
    let lease_id = acq1["result"]["structuredContent"]["lock"]["lease_id"]
        .as_u64()
        .expect("lease_id");
    tokio::time::timeout(Duration::from_secs(5), first_pub_arrived.notified())
        .await
        .expect("first published arrived");

    // 2. While 1st `InFlight` worker is still stalled, re-acquire the SAME lease with `ttl_sec: 300`
    //    on hub BEFORE hub expiry (so `lease_id` stays identical and hub TTL extends to 300s),
    //    then wait just past the 1st entry's 600ms local deadline so `prune_expired_locked` cancels
    //    the 1st entry, and submit an unrelated trigger lock + re-acquire again right after!
    let acq2 = client
        .call_tool(
            json!("r66-r3-2"),
            "acquire_lock",
            json!({ "resource": "r66-r3-same", "ttl_sec": 300, "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(acq2["result"]["structuredContent"]["status"], "acquired");
    assert_eq!(
        acq2["result"]["structuredContent"]["lock"]["lease_id"].as_u64(),
        Some(lease_id)
    );

    // Wait past the original 600ms deadline so the 1st attempt wakes/cancels while extended lease
    // (300s) MUST still run its 2nd `stage="published"` and finalize `Published (2)`!
    tokio::time::sleep(Duration::from_millis(750)).await;
    release_first_pub.notify_waiters();

    // Also acquire a 3rd time to verify post-cancel replacement works cleanly too.
    let acq3 = client
        .call_tool(
            json!("r66-r3-3"),
            "acquire_lock",
            json!({ "resource": "r66-r3-same", "ttl_sec": 300, "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(acq3["result"]["structuredContent"]["status"], "acquired");
    assert_eq!(
        acq3["result"]["structuredContent"]["lock"]["lease_id"].as_u64(),
        Some(lease_id)
    );

    client.close_stdin_and_join().await;
    assert!(
        second_pub_confirmed.load(Ordering::SeqCst),
        "re-acquired extended lease MUST run a fresh published confirmation instead of being lost when 1st entry cancels"
    );

    // Queue waiter and wait past 1s disconnect grace -> same `lease_id` MUST survive!
    let q = waiter
        .call_tool(
            json!("wq-r66-r3"),
            "acquire_lock",
            json!({ "resource": "r66-r3-same", "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(q["result"]["structuredContent"]["status"], "queued");

    tokio::time::sleep(Duration::from_millis(2_200)).await;
    let locks = waiter
        .call_tool(json!("list-r66-r3"), "list_locks", json!({}))
        .await;
    assert!(
        locks["result"]["structuredContent"]["locks"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|l| {
                l["resource_name"] == "r66-r3-same"
                    && l["owner_worker_id"] == "mcp-r66-r3-worker"
                    && l["lease_id"].as_u64() == Some(lease_id)
            })),
        "extended same-lease re-acquisition must survive disconnect past grace: {locks}"
    );

    waiter.close_stdin_and_join().await;
    proxy_task.abort();
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_req067_r2_non_lock_stalled_newline_preserves_published_lock_drain() {
    use std::pin::Pin;
    use std::sync::atomic::AtomicBool;
    use std::task::{Context, Poll};
    use tokio::io::AsyncWrite;

    /// Custom stdout writer that forwards Lock A cleanly, accepts the full JSON body of the
    /// subsequent plain non-lock response (`r67-r2-nonlock`), and permanently stalls ONLY on its
    /// terminating `b"\n"` so `write_ndjson_line_staged` returns `NewlineWriteStalled` for a
    /// non-lock frame (`REQ-067 R2`).
    struct StallNonLockNewlineWriter {
        inner: DuplexStream,
        saw_nonlock_body: bool,
        stalled_notify: Arc<tokio::sync::Notify>,
    }

    impl AsyncWrite for StallNonLockNewlineWriter {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            if self.saw_nonlock_body && buf == b"\n" {
                self.stalled_notify.notify_waiters();
                return Poll::Pending;
            }
            if std::str::from_utf8(buf).is_ok_and(|s| s.contains("\"r67-r2-nonlock\"")) {
                self.saw_nonlock_body = true;
            }
            Pin::new(&mut self.inner).poll_write(cx, buf)
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    let hub = TestHub::start_with_publishing_grace(false, 1).await;
    let hub_addr = hub.addr;

    let allow_lock_a_publish = Arc::new(AtomicBool::new(false));
    let lock_a_confirmed = Arc::new(AtomicBool::new(false));
    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");

    let allow_c = Arc::clone(&allow_lock_a_publish);
    let conf_c = Arc::clone(&lock_a_confirmed);
    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let allow_i = Arc::clone(&allow_c);
            let conf_i = Arc::clone(&conf_c);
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

                let is_lock_a_pub = first_line
                    .starts_with("POST /api/v1/locks/r67-r2-lock-a/confirm")
                    && body_str.contains("\"published\"");

                if is_lock_a_pub && !allow_i.load(Ordering::SeqCst) {
                    let _ = client_stream
                        .write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    let _ = client_stream.shutdown().await;
                    return;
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
                if is_lock_a_pub {
                    let mut resp_buf = Vec::new();
                    if upstream.read_to_end(&mut resp_buf).await.is_ok() {
                        if resp_buf.starts_with(b"HTTP/1.1 200")
                            || resp_buf.starts_with(b"HTTP/1.0 200")
                        {
                            conf_i.store(true, Ordering::SeqCst);
                        }
                        let _ = client_stream.write_all(&resp_buf).await;
                        let _ = client_stream.shutdown().await;
                    }
                } else {
                    let _ = tokio::io::copy_bidirectional(&mut client_stream, &mut upstream).await;
                }
            });
        }
    });

    let mut cfg_waiter = McpServerConfig::with_defaults(hub.base_url(), "mcp-r67-r2-waiter");
    cfg_waiter.worker_token = Some(hub.worker_token.clone());
    let mut waiter = McpClientHarness::spawn(cfg_waiter).await;
    waiter.wait_connected().await;

    let mut cfg =
        McpServerConfig::with_defaults(format!("http://{proxy_addr}"), "mcp-r67-r2-worker");
    cfg.worker_token = Some(hub.worker_token.clone());
    let server = McpServer::try_new(cfg).expect("valid cfg");

    let (mut client_w, server_r) = tokio::io::duplex(64 * 1024);
    let (server_w_raw, client_r_raw) = tokio::io::duplex(64 * 1024);
    let nonlock_newline_stalled = Arc::new(tokio::sync::Notify::new());
    let server_w = StallNonLockNewlineWriter {
        inner: server_w_raw,
        saw_nonlock_body: false,
        stalled_notify: Arc::clone(&nonlock_newline_stalled),
    };
    let mut client_r = BufReader::new(client_r_raw);
    let (obs_tx, obs_rx) = oneshot::channel();
    let shutdown = CancellationToken::new();
    let s_shutdown = shutdown.clone();
    let server_task = tokio::spawn(async move {
        server
            .serve_io(server_r, server_w, s_shutdown, Some(obs_tx))
            .await
    });

    let mut session_rx = obs_rx.await.expect("session observer");
    tokio::time::timeout(Duration::from_secs(5), async {
        while !session_rx.borrow().is_connected() {
            session_rx.changed().await.expect("session watch");
        }
    })
    .await
    .expect("worker connected");

    // 1. Acquire Lock A (`r67-r2-lock-a`) cleanly; its `stage="published"` stays 503 for now.
    let acq_req = json!({
        "jsonrpc": "2.0",
        "id": "r67-r2-acq",
        "method": "tools/call",
        "params": {
            "name": "acquire_lock",
            "arguments": { "resource": "r67-r2-lock-a", "ttl_sec": 300, "wait_timeout_sec": 0 }
        }
    });
    client_w
        .write_all(format!("{acq_req}\n").as_bytes())
        .await
        .expect("write acq");
    client_w.flush().await.expect("flush acq");

    let mut line = String::new();
    let n = tokio::time::timeout(Duration::from_secs(5), client_r.read_line(&mut line))
        .await
        .expect("read acq timeout")
        .expect("read acq");
    assert!(n > 0);
    let acq_resp: Value = serde_json::from_str(line.trim()).expect("acq json");
    assert_eq!(
        acq_resp["result"]["structuredContent"]["status"],
        "acquired"
    );
    let lock_a_lease = acq_resp["result"]["structuredContent"]["lock"]["lease_id"]
        .as_u64()
        .expect("lock_a_lease");

    // 2. Call plain non-lock `list_rooms` whose JSON body writes cleanly and ONLY `\n` stalls.
    let nonlock_req = json!({
        "jsonrpc": "2.0",
        "id": "r67-r2-nonlock",
        "method": "tools/call",
        "params": { "name": "list_rooms", "arguments": {} }
    });
    client_w
        .write_all(format!("{nonlock_req}\n").as_bytes())
        .await
        .expect("write nonlock");
    client_w.flush().await.expect("flush nonlock");

    tokio::time::timeout(Duration::from_secs(5), nonlock_newline_stalled.notified())
        .await
        .expect("non-lock newline stall must trigger");

    // 3. Wait 750ms (past the 500ms `STDOUT_DELIVER_TIMEOUT` that trips `NewlineWriteStalled` for
    //    the non-lock response!) BEFORE allowing Lock A's `stage="published"` to succeed.
    //    Because `r67-r2-nonlock` carries no lock deadline, `serve_io` MUST NOT set emergency
    //    `stalled_newline_abort` and MUST preserve the 3s drain window for Lock A (`REQ-067 R2`)!
    tokio::time::sleep(Duration::from_millis(750)).await;
    allow_lock_a_publish.store(true, Ordering::SeqCst);

    let srv_res = tokio::time::timeout(Duration::from_secs(5), server_task)
        .await
        .expect("server should finish after draining Lock A")
        .expect("join server");
    srv_res.expect("clean server exit");

    assert!(
        lock_a_confirmed.load(Ordering::SeqCst),
        "non-lock NewlineWriteStalled MUST preserve the 3s finalization drain for previously published Lock A"
    );

    // 4. Queue waiter on `r67-r2-lock-a` and wait past 1s disconnect grace -> original lease MUST survive!
    let q = waiter
        .call_tool(
            json!("wq-r67-r2"),
            "acquire_lock",
            json!({ "resource": "r67-r2-lock-a", "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(q["result"]["structuredContent"]["status"], "queued");

    tokio::time::sleep(Duration::from_millis(2_200)).await;
    let locks = waiter
        .call_tool(json!("list-r67-r2"), "list_locks", json!({}))
        .await;
    assert!(
        locks["result"]["structuredContent"]["locks"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|l| {
                l["resource_name"] == "r67-r2-lock-a"
                    && l["owner_worker_id"] == "mcp-r67-r2-worker"
                    && l["lease_id"].as_u64() == Some(lock_a_lease)
            })),
        "previously published Lock A must survive disconnect grace after non-lock newline stall: {locks}"
    );

    waiter.close_stdin_and_join().await;
    proxy_task.abort();
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_req068_r1_eof_after_newline_written_still_publishes_and_drains() {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::AtomicBool;
    use std::task::{Context, Poll};
    use tokio::io::AsyncWrite;

    /// Models `SyncStdoutWriter`'s separated OS-write vs async-completion notification (`REQ-068 R1`):
    /// writes `b"\n"` immediately to the host pipe so the host reads the complete acquired line
    /// and immediately sends stdin EOF, while holding the `Poll::Ready(Ok(1))` completion return
    /// until `ack_rx` fires AFTER EOF has triggered `internal_shutdown`.
    struct DelayedNewlineCompletionWriter {
        inner: DuplexStream,
        saw_target_body: bool,
        newline_written_to_pipe: bool,
        ack_rx: Option<oneshot::Receiver<()>>,
    }

    impl AsyncWrite for DelayedNewlineCompletionWriter {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            if self.saw_target_body && buf == b"\n" {
                if !self.newline_written_to_pipe {
                    match Pin::new(&mut self.inner).poll_write(cx, buf) {
                        Poll::Ready(Ok(1)) => {
                            self.newline_written_to_pipe = true;
                        }
                        other => return other,
                    }
                }
                if let Some(rx) = self.ack_rx.as_mut() {
                    match Pin::new(rx).poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(_) => {
                            self.ack_rx = None;
                            return Poll::Ready(Ok(1));
                        }
                    }
                }
                return Poll::Ready(Ok(1));
            }
            if std::str::from_utf8(buf).is_ok_and(|s| s.contains("\"r68-r1-lock\"")) {
                self.saw_target_body = true;
            }
            Pin::new(&mut self.inner).poll_write(cx, buf)
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    let hub = TestHub::start_with_publishing_grace(false, 1).await;
    let hub_addr = hub.addr;

    let pub_hits = Arc::new(AtomicUsize::new(0));
    let lock_confirmed = Arc::new(AtomicBool::new(false));
    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");

    let hits_c = Arc::clone(&pub_hits);
    let conf_c = Arc::clone(&lock_confirmed);
    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let hits_i = Arc::clone(&hits_c);
            let conf_i = Arc::clone(&conf_c);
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

                let is_target_pub = first_line
                    .starts_with("POST /api/v1/locks/r68-r1-lock/confirm")
                    && body_str.contains("\"published\"");

                // Fail 1st `stage="published"` with 503 so recovery also proves the 3s shutdown
                // drain runs normally instead of emergency abort bypassing it (`REQ-068 R1`).
                if is_target_pub && hits_i.fetch_add(1, Ordering::SeqCst) == 0 {
                    let _ = client_stream
                        .write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    let _ = client_stream.shutdown().await;
                    return;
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
                if is_target_pub {
                    let mut resp_buf = Vec::new();
                    if upstream.read_to_end(&mut resp_buf).await.is_ok() {
                        if resp_buf.starts_with(b"HTTP/1.1 200")
                            || resp_buf.starts_with(b"HTTP/1.0 200")
                        {
                            conf_i.store(true, Ordering::SeqCst);
                        }
                        let _ = client_stream.write_all(&resp_buf).await;
                        let _ = client_stream.shutdown().await;
                    }
                } else {
                    let _ = tokio::io::copy_bidirectional(&mut client_stream, &mut upstream).await;
                }
            });
        }
    });

    let mut cfg_waiter = McpServerConfig::with_defaults(hub.base_url(), "mcp-r68-r1-waiter");
    cfg_waiter.worker_token = Some(hub.worker_token.clone());
    let mut waiter = McpClientHarness::spawn(cfg_waiter).await;
    waiter.wait_connected().await;

    let mut cfg =
        McpServerConfig::with_defaults(format!("http://{proxy_addr}"), "mcp-r68-r1-worker");
    cfg.worker_token = Some(hub.worker_token.clone());
    let server = McpServer::try_new(cfg).expect("valid cfg");

    let (mut client_w, server_r) = tokio::io::duplex(64 * 1024);
    let (server_w_raw, client_r_raw) = tokio::io::duplex(64 * 1024);
    let (ack_tx, ack_rx) = oneshot::channel();
    let server_w = DelayedNewlineCompletionWriter {
        inner: server_w_raw,
        saw_target_body: false,
        newline_written_to_pipe: false,
        ack_rx: Some(ack_rx),
    };
    let mut client_r = BufReader::new(client_r_raw);
    let (obs_tx, obs_rx) = oneshot::channel();
    let shutdown = CancellationToken::new();
    let s_shutdown = shutdown.clone();
    let server_task = tokio::spawn(async move {
        server
            .serve_io(server_r, server_w, s_shutdown, Some(obs_tx))
            .await
    });

    let mut session_rx = obs_rx.await.expect("session observer");
    tokio::time::timeout(Duration::from_secs(5), async {
        while !session_rx.borrow().is_connected() {
            session_rx.changed().await.expect("session watch");
        }
    })
    .await
    .expect("worker connected");

    // 1. Issue `acquire_lock` for `r68-r1-lock` (TTL 300s >> 1s grace).
    let acq_req = json!({
        "jsonrpc": "2.0",
        "id": "r68-r1-acq",
        "method": "tools/call",
        "params": {
            "name": "acquire_lock",
            "arguments": { "resource": "r68-r1-lock", "ttl_sec": 300, "wait_timeout_sec": 0 }
        }
    });
    client_w
        .write_all(format!("{acq_req}\n").as_bytes())
        .await
        .expect("write acq");
    client_w.flush().await.expect("flush acq");

    // 2. Host reads the complete `\n`-terminated acquired line BEFORE the writer's async
    //    completion ack fires, and IMMEDIATELY closes stdin (EOF)!
    let mut line = String::new();
    let n = tokio::time::timeout(Duration::from_secs(5), client_r.read_line(&mut line))
        .await
        .expect("read acq timeout")
        .expect("read acq");
    assert!(n > 0);
    let acq_resp: Value = serde_json::from_str(line.trim()).expect("acq json");
    assert_eq!(
        acq_resp["result"]["structuredContent"]["status"],
        "acquired"
    );
    let lease_id = acq_resp["result"]["structuredContent"]["lock"]["lease_id"]
        .as_u64()
        .expect("lease_id");

    // Immediately close stdin while `writer_task` has not yet observed the newline ack!
    drop(client_w);
    // Let `serve_io` receive EOF and trigger `internal_shutdown` before delivering the delayed ack.
    tokio::time::sleep(Duration::from_millis(80)).await;
    let _ = ack_tx.send(());

    // 3. Server MUST observe `Written`, register `stage="published"`, drain retry past 1st 503,
    //    and finalize `Published(2)` cleanly!
    let srv_res = tokio::time::timeout(Duration::from_secs(5), server_task)
        .await
        .expect("server should finish cleanly after draining published confirmation")
        .expect("join server");
    srv_res.expect("clean server exit");

    assert!(
        lock_confirmed.load(Ordering::SeqCst),
        "already-written newline whose completion ack arrives right after EOF MUST finalize Published(2) (hits={})",
        pub_hits.load(Ordering::SeqCst)
    );

    // 4. Queue waiter and wait past 1s disconnect grace -> original `lease_id` MUST survive!
    let q = waiter
        .call_tool(
            json!("wq-r68-r1"),
            "acquire_lock",
            json!({ "resource": "r68-r1-lock", "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(q["result"]["structuredContent"]["status"], "queued");

    tokio::time::sleep(Duration::from_millis(2_200)).await;
    let locks = waiter
        .call_tool(json!("list-r68-r1"), "list_locks", json!({}))
        .await;
    assert!(
        locks["result"]["structuredContent"]["locks"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|l| {
                l["resource_name"] == "r68-r1-lock"
                    && l["owner_worker_id"] == "mcp-r68-r1-worker"
                    && l["lease_id"].as_u64() == Some(lease_id)
            })),
        "lock visible to host before immediate EOF must survive past disconnect grace: {locks}"
    );

    waiter.close_stdin_and_join().await;
    proxy_task.abort();
    hub.shutdown().await;
}

#[tokio::test]
async fn mcp_req069_r1_hub_restart_stale_conn_token_401_retries_with_new_ws_token() {
    use std::sync::atomic::AtomicBool;
    use tokio::sync::RwLock;

    // Real file-backed SQLite hub restart test (`REQ-069 R1`):
    // 1. Acquire `r69-r1-restart` on Hub #1 and receive the complete stdout success line.
    // 2. Hold the 1st `stage="published"` HTTP request (carrying Hub #1's `dnx_c_` token) in the
    //    proxy briefly (< 1.2s MCP HTTP timeout) while Hub #1 shuts down and Hub #2 boots from
    //    the SAME SQLite DB (`recover_on_boot` sets 5s publishing boot grace on `Publishing(1)`).
    // 3. Wait for MCP's background WS to reconnect to Hub #2 and obtain a fresh `dnx_c_` token.
    // 4. Release the held stale-token request into Hub #2 -> Hub #2 returns REAL `401
    //    ERR_UNAUTHORIZED` -> `PublishFinalizerPool` MUST NOT drop the entry on stale-token 401;
    //    it retries with the new WS `dnx_c_` token, receives `200 OK` (`Published(2)`), and the
    //    original `lease_id` survives past the 5s boot publishing grace!
    let data_dir = make_temp_dir("dot-nexus-mcp-r69-r1-restart");
    let layout = NexusDataDir::new(&data_dir);
    let clock = Arc::new(OffsetClock::new(0));

    let hub_cfg = HubConfig {
        data_dir: data_dir.clone(),
        bind_host: "127.0.0.1".to_owned(),
        auth_enabled: true,
        tls_enabled: false,
        is_up_mode: false,
        save_tokens: false,
        allow_insecure_http: true,
        lock_publishing_grace_sec: 5,
        ..HubConfig::default()
    };

    // Start Hub #1.
    let store1 = Arc::new(HubStore::open_file(layout.db_path()).expect("open db #1"));
    let _ = store1
        .recover_on_boot(clock.now_utc())
        .await
        .expect("recover #1");
    let state1 = Arc::new(AppState::new(
        hub_cfg.clone(),
        Arc::clone(&store1),
        Arc::clone(&clock) as Arc<dyn Clock>,
        Arc::new(BroadcastEventPublisher::new(256)),
    ));
    let boot1 = state1.auth.bootstrap().await.expect("bootstrap #1");
    let worker_token = boot1
        .initial_worker_token
        .expect("initial worker token")
        .clone();
    let server1 = BoundHubServer::bind("127.0.0.1", 0, build_router(Arc::clone(&state1)), None)
        .await
        .expect("bind hub #1");
    let hub1_addr = server1.local_addr();
    let hub1_shutdown = CancellationToken::new();
    let sweeper1 = state1.lock.spawn_expiry_sweeper(hub1_shutdown.clone());
    let hub1_task = {
        let s = hub1_shutdown.clone();
        tokio::spawn(async move {
            let _ = server1.serve_until(s).await;
        })
    };

    // Switchable proxy pointing initially to Hub #1, then swapped to Hub #2 on restart.
    let upstream_addr = Arc::new(RwLock::new(hub1_addr));
    let hub1_ws_cancel = CancellationToken::new();
    let first_pub_arrived = Arc::new(tokio::sync::Notify::new());
    let release_first_pub = Arc::new(tokio::sync::Notify::new());
    let pub_hits = Arc::new(AtomicUsize::new(0));
    let saw_real_401 = Arc::new(AtomicBool::new(false));
    let saw_real_200 = Arc::new(AtomicBool::new(false));

    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");

    let up_c = Arc::clone(&upstream_addr);
    let ws1_c = hub1_ws_cancel.clone();
    let arr_c = Arc::clone(&first_pub_arrived);
    let rel_c = Arc::clone(&release_first_pub);
    let hits_c = Arc::clone(&pub_hits);
    let r401_c = Arc::clone(&saw_real_401);
    let r200_c = Arc::clone(&saw_real_200);
    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let up_i = Arc::clone(&up_c);
            let ws1_i = ws1_c.clone();
            let arr_i = Arc::clone(&arr_c);
            let rel_i = Arc::clone(&rel_c);
            let hits_i = Arc::clone(&hits_c);
            let r401_i = Arc::clone(&r401_c);
            let r200_i = Arc::clone(&r200_c);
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

                let is_target_pub = first_line
                    .starts_with("POST /api/v1/locks/r69-r1-restart/confirm")
                    && body_str.contains("\"published\"");

                if is_target_pub && hits_i.fetch_add(1, Ordering::SeqCst) == 0 {
                    // Hold 1st stale-token `stage="published"` until Hub #2 is live and WS has
                    // re-registered with a new token (well under 1.2s HTTP timeout!).
                    arr_i.notify_waiters();
                    let _ = tokio::time::timeout(Duration::from_secs(5), rel_i.notified()).await;
                }

                let target_addr = *up_i.read().await;
                let Ok(mut upstream) = tokio::net::TcpStream::connect(target_addr).await else {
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

                if is_target_pub {
                    let mut resp_buf = Vec::new();
                    if upstream.read_to_end(&mut resp_buf).await.is_ok() {
                        if resp_buf.starts_with(b"HTTP/1.1 401")
                            || resp_buf.starts_with(b"HTTP/1.0 401")
                        {
                            r401_i.store(true, Ordering::SeqCst);
                        } else if resp_buf.starts_with(b"HTTP/1.1 200")
                            || resp_buf.starts_with(b"HTTP/1.0 200")
                        {
                            r200_i.store(true, Ordering::SeqCst);
                        }
                        let _ = client_stream.write_all(&resp_buf).await;
                        let _ = client_stream.shutdown().await;
                    }
                } else if is_ws && !ws1_i.is_cancelled() {
                    tokio::select! {
                        () = ws1_i.cancelled() => {}
                        _ = tokio::io::copy_bidirectional(&mut client_stream, &mut upstream) => {}
                    }
                } else {
                    let _ = tokio::io::copy_bidirectional(&mut client_stream, &mut upstream).await;
                }
            });
        }
    });

    let mut cfg = McpServerConfig::with_defaults(format!("http://{proxy_addr}"), "mcp-r69-r1-w");
    cfg.worker_token = Some(worker_token.clone());
    let mut client = McpClientHarness::spawn(cfg).await;
    client.wait_connected().await;
    let initial_token = match client.session_rx.borrow().clone() {
        McpSessionState::Connected(active) => active.conn_token.expose().to_owned(),
        other => panic!("expected connected session, got {other:?}"),
    };

    // 1. Acquire `r69-r1-restart` on Hub #1; its 1st `stage="published"` (with `initial_token`)
    //    pauses inside the proxy right before hitting the hub.
    let acq = client
        .call_tool(
            json!("r69-acq"),
            "acquire_lock",
            json!({ "resource": "r69-r1-restart", "ttl_sec": 300, "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(acq["result"]["structuredContent"]["status"], "acquired");
    let lease_id = acq["result"]["structuredContent"]["lock"]["lease_id"]
        .as_u64()
        .expect("lease_id");
    tokio::time::timeout(Duration::from_secs(5), first_pub_arrived.notified())
        .await
        .expect("1st stale-token published request arrived");

    // 2. Shut down Hub #1 cleanly (dropping active Hub #1 WS handlers so `.nexus.lock` releases)
    //    and restart Hub #2 on the SAME SQLite DB file!
    hub1_ws_cancel.cancel();
    hub1_shutdown.cancel();
    let _ = sweeper1.await;
    let _ = hub1_task.await;
    drop(state1);
    drop(store1);

    let open_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let store2 = loop {
        match HubStore::open_file(layout.db_path()) {
            Ok(s) => break Arc::new(s),
            Err(_) if tokio::time::Instant::now() < open_deadline => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(err) => panic!("open db #2: {err:?}"),
        }
    };
    let _ = store2
        .recover_on_boot(clock.now_utc())
        .await
        .expect("recover #2");
    let state2 = Arc::new(AppState::new(
        hub_cfg,
        Arc::clone(&store2),
        Arc::clone(&clock) as Arc<dyn Clock>,
        Arc::new(BroadcastEventPublisher::new(256)),
    ));
    let _ = state2.auth.bootstrap().await.expect("bootstrap #2");
    let server2 = BoundHubServer::bind("127.0.0.1", 0, build_router(Arc::clone(&state2)), None)
        .await
        .expect("bind hub #2");
    let hub2_addr = server2.local_addr();
    let hub2_shutdown = CancellationToken::new();
    let sweeper2 = state2.lock.spawn_expiry_sweeper(hub2_shutdown.clone());
    let hub2_task = {
        let s = hub2_shutdown.clone();
        tokio::spawn(async move {
            let _ = server2.serve_until(s).await;
        })
    };
    *upstream_addr.write().await = hub2_addr;

    // 3. Wait for MCP's background WS to reconnect to Hub #2 with a NEW `dnx_c_` token
    //    (happens within ~250ms, well below the 1.2s HTTP timeout on the held 1st attempt).
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let McpSessionState::Connected(active) = client.session_rx.borrow().clone() {
                if active.conn_token.expose() != initial_token {
                    break;
                }
            }
            client.session_rx.changed().await.expect("session watch");
        }
    })
    .await
    .expect("MCP WS reconnected to Hub #2 with fresh dnx_c_ token");

    // 4. Release the held stale-token 1st `stage="published"` into Hub #2 -> Hub #2 returns REAL
    //    401 `ERR_UNAUTHORIZED` -> MCP MUST retry with the fresh token and receive 200 OK!
    release_first_pub.notify_waiters();
    let ok_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !saw_real_200.load(Ordering::SeqCst) && tokio::time::Instant::now() < ok_deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        saw_real_401.load(Ordering::SeqCst),
        "test must exercise real HTTP 401 from restarted Hub #2 on stale pre-restart dnx_c_ token"
    );
    assert!(
        saw_real_200.load(Ordering::SeqCst),
        "PublishFinalizerPool MUST retry with fresh WS dnx_c_ token after stale-token 401 and reach 200 OK (hits={})",
        pub_hits.load(Ordering::SeqCst)
    );

    // 5. Advance Hub #2 clock past the 5s boot publishing grace (6s) and verify the lock survives
    //    with its original `lease_id` because `Published(2)` cleared `publish_grace_until`!
    clock.shift_ms(6_000);
    tokio::time::sleep(Duration::from_millis(150)).await;
    let locks = client
        .call_tool(json!("r69-list"), "list_locks", json!({}))
        .await;
    assert!(
        locks["result"]["structuredContent"]["locks"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|l| {
                l["resource_name"] == "r69-r1-restart"
                    && l["owner_worker_id"] == "mcp-r69-r1-w"
                    && l["lease_id"].as_u64() == Some(lease_id)
            })),
        "published lock recovered after hub restart MUST survive past 5s boot grace: {locks}"
    );

    client.close_stdin_and_join().await;
    proxy_task.abort();
    hub2_shutdown.cancel();
    let _ = sweeper2.await;
    let _ = hub2_task.await;
    drop(state2);
    drop(store2);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn mcp_req070_r1_hub_restart_401_before_ws_disconnect_triggers_reconnect_and_recovers() {
    use std::sync::atomic::AtomicBool;
    use tokio::sync::RwLock;

    // Exact REST-before-WS-disconnect hub-restart lag regression (`REQ-070 R1`):
    // 1. Acquire `r70-r1-halfopen` on Hub #1 and receive the complete stdout success line.
    // 2. Shut down Hub #1 and start Hub #2 on the SAME SQLite DB (`recover_on_boot` sets 5s
    //    boot grace on `Publishing(1)`), while the proxy closes ONLY the Hub #1 upstream side and
    //    deliberately holds MCP's client-side old WS TCP socket OPEN (half-open lag!).
    // 3. Verify `session_rx` STILL reports `Connected(initial_token)` BEFORE delivering the 1st
    //    `stage="published"` request to Hub #2 -> Hub #2 returns REAL `401 ERR_UNAUTHORIZED`.
    // 4. Verify MCP's `notify_token_unauthorized` + `wait_for_fresh_conn_token_after` forces the
    //    half-open WS to drop & re-register on Hub #2 with a fresh `dnx_c_` token, retries
    //    `stage="published"` to `200 OK` (`Published(2)`), and preserves the original `lease_id`
    //    past the 5s boot publishing grace!
    let data_dir = make_temp_dir("dot-nexus-mcp-r70-r1-halfopen");
    let layout = NexusDataDir::new(&data_dir);
    let clock = Arc::new(OffsetClock::new(0));

    let hub_cfg = HubConfig {
        data_dir: data_dir.clone(),
        bind_host: "127.0.0.1".to_owned(),
        auth_enabled: true,
        tls_enabled: false,
        is_up_mode: false,
        save_tokens: false,
        allow_insecure_http: true,
        lock_publishing_grace_sec: 5,
        ..HubConfig::default()
    };

    // Start Hub #1.
    let store1 = Arc::new(HubStore::open_file(layout.db_path()).expect("open db #1"));
    let _ = store1
        .recover_on_boot(clock.now_utc())
        .await
        .expect("recover #1");
    let state1 = Arc::new(AppState::new(
        hub_cfg.clone(),
        Arc::clone(&store1),
        Arc::clone(&clock) as Arc<dyn Clock>,
        Arc::new(BroadcastEventPublisher::new(256)),
    ));
    let boot1 = state1.auth.bootstrap().await.expect("bootstrap #1");
    let worker_token = boot1
        .initial_worker_token
        .expect("initial worker token")
        .clone();
    let server1 = BoundHubServer::bind("127.0.0.1", 0, build_router(Arc::clone(&state1)), None)
        .await
        .expect("bind hub #1");
    let hub1_addr = server1.local_addr();
    let hub1_shutdown = CancellationToken::new();
    let sweeper1 = state1.lock.spawn_expiry_sweeper(hub1_shutdown.clone());
    let hub1_task = {
        let s = hub1_shutdown.clone();
        tokio::spawn(async move {
            let _ = server1.serve_until(s).await;
        })
    };

    // Proxy: when `drop_hub1_upstream_keep_client_open` fires, drop ONLY Hub #1's upstream TCP
    // stream (so Hub #1 releases `.nexus.lock` cleanly), while keeping MCP's client-side old WS
    // socket open (half-open) until MCP itself closes it on 401 revalidation!
    let upstream_addr = Arc::new(RwLock::new(hub1_addr));
    let drop_hub1_upstream = CancellationToken::new();
    let first_pub_arrived = Arc::new(tokio::sync::Notify::new());
    let release_first_pub = Arc::new(tokio::sync::Notify::new());
    let pub_hits = Arc::new(AtomicUsize::new(0));
    let saw_real_401 = Arc::new(AtomicBool::new(false));
    let saw_real_200 = Arc::new(AtomicBool::new(false));

    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");

    let up_c = Arc::clone(&upstream_addr);
    let drop1_c = drop_hub1_upstream.clone();
    let arr_c = Arc::clone(&first_pub_arrived);
    let rel_c = Arc::clone(&release_first_pub);
    let hits_c = Arc::clone(&pub_hits);
    let r401_c = Arc::clone(&saw_real_401);
    let r200_c = Arc::clone(&saw_real_200);
    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let up_i = Arc::clone(&up_c);
            let drop1_i = drop1_c.clone();
            let arr_i = Arc::clone(&arr_c);
            let rel_i = Arc::clone(&rel_c);
            let hits_i = Arc::clone(&hits_c);
            let r401_i = Arc::clone(&r401_c);
            let r200_i = Arc::clone(&r200_c);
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

                let is_target_pub = first_line
                    .starts_with("POST /api/v1/locks/r70-r1-halfopen/confirm")
                    && body_str.contains("\"published\"");

                if is_target_pub && hits_i.fetch_add(1, Ordering::SeqCst) == 0 {
                    arr_i.notify_waiters();
                    let _ = tokio::time::timeout(Duration::from_secs(5), rel_i.notified()).await;
                }

                let target_addr = *up_i.read().await;
                let Ok(mut upstream) = tokio::net::TcpStream::connect(target_addr).await else {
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

                if is_target_pub {
                    let mut resp_buf = Vec::new();
                    if upstream.read_to_end(&mut resp_buf).await.is_ok() {
                        if resp_buf.starts_with(b"HTTP/1.1 401")
                            || resp_buf.starts_with(b"HTTP/1.0 401")
                        {
                            r401_i.store(true, Ordering::SeqCst);
                        } else if resp_buf.starts_with(b"HTTP/1.1 200")
                            || resp_buf.starts_with(b"HTTP/1.0 200")
                        {
                            r200_i.store(true, Ordering::SeqCst);
                        }
                        let _ = client_stream.write_all(&resp_buf).await;
                        let _ = client_stream.shutdown().await;
                    }
                } else if is_ws && !drop1_i.is_cancelled() {
                    // Proxy Hub #1 WS until `drop1_i` fires, then drop ONLY `upstream` while
                    // keeping `client_stream` open (simulating half-open WS disconnect lag!) until
                    // MCP itself closes the socket (or 3s safety cap).
                    tokio::select! {
                        () = drop1_i.cancelled() => {
                            drop(upstream);
                            let mut drain = [0u8; 64];
                            let _ = tokio::time::timeout(Duration::from_secs(3), async {
                                loop {
                                    match client_stream.read(&mut drain).await {
                                        Ok(0) | Err(_) => break,
                                        Ok(_) => {}
                                    }
                                }
                            })
                            .await;
                        }
                        _ = tokio::io::copy_bidirectional(&mut client_stream, &mut upstream) => {}
                    }
                } else {
                    let _ = tokio::io::copy_bidirectional(&mut client_stream, &mut upstream).await;
                }
            });
        }
    });

    let mut cfg = McpServerConfig::with_defaults(format!("http://{proxy_addr}"), "mcp-r70-r1-w");
    cfg.worker_token = Some(worker_token.clone());
    let mut client = McpClientHarness::spawn(cfg).await;
    client.wait_connected().await;
    let initial_token = match client.session_rx.borrow().clone() {
        McpSessionState::Connected(active) => active.conn_token.expose().to_owned(),
        other => panic!("expected connected session, got {other:?}"),
    };

    // 1. Acquire `r70-r1-halfopen` on Hub #1; its 1st `stage="published"` pauses in proxy.
    let acq = client
        .call_tool(
            json!("r70-acq"),
            "acquire_lock",
            json!({ "resource": "r70-r1-halfopen", "ttl_sec": 300, "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(acq["result"]["structuredContent"]["status"], "acquired");
    let lease_id = acq["result"]["structuredContent"]["lock"]["lease_id"]
        .as_u64()
        .expect("lease_id");
    tokio::time::timeout(Duration::from_secs(5), first_pub_arrived.notified())
        .await
        .expect("1st published request arrived");

    // 2. Drop Hub #1's upstream WS side (keeping MCP's client WS socket OPEN / half-open!) and
    //    restart Hub #2 on the SAME SQLite DB file.
    drop_hub1_upstream.cancel();
    hub1_shutdown.cancel();
    let _ = sweeper1.await;
    let _ = hub1_task.await;
    drop(state1);
    drop(store1);

    let open_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let store2 = loop {
        match HubStore::open_file(layout.db_path()) {
            Ok(s) => break Arc::new(s),
            Err(_) if tokio::time::Instant::now() < open_deadline => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(err) => panic!("open db #2: {err:?}"),
        }
    };
    let _ = store2
        .recover_on_boot(clock.now_utc())
        .await
        .expect("recover #2");
    let state2 = Arc::new(AppState::new(
        hub_cfg,
        Arc::clone(&store2),
        Arc::clone(&clock) as Arc<dyn Clock>,
        Arc::new(BroadcastEventPublisher::new(256)),
    ));
    let _ = state2.auth.bootstrap().await.expect("bootstrap #2");
    let server2 = BoundHubServer::bind("127.0.0.1", 0, build_router(Arc::clone(&state2)), None)
        .await
        .expect("bind hub #2");
    let hub2_addr = server2.local_addr();
    let hub2_shutdown = CancellationToken::new();
    let sweeper2 = state2.lock.spawn_expiry_sweeper(hub2_shutdown.clone());
    let hub2_task = {
        let s = hub2_shutdown.clone();
        tokio::spawn(async move {
            let _ = server2.serve_until(s).await;
        })
    };
    *upstream_addr.write().await = hub2_addr;

    // 3. Assert MCP STILL believes the old WS (`initial_token`) is Connected (half-open lag!)
    //    BEFORE releasing the stale-token 1st `stage="published"` into Hub #2 (`REQ-070 R1`).
    match client.session_rx.borrow().clone() {
        McpSessionState::Connected(active) => {
            assert_eq!(
                active.conn_token.expose(),
                initial_token,
                "old WS MUST still appear Connected(initial_token) before first 401 arrives"
            );
        }
        other => panic!("expected half-open old WS to still appear Connected, got {other:?}"),
    }

    // 4. Release stale-token request into Hub #2 -> real 401 arrives BEFORE WS noticed disconnect!
    //    MCP MUST force-reconnect WS on 401, obtain a fresh `dnx_c_` token, and reach 200 OK!
    release_first_pub.notify_waiters();
    let ok_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !saw_real_200.load(Ordering::SeqCst) && tokio::time::Instant::now() < ok_deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        saw_real_401.load(Ordering::SeqCst),
        "test must deliver real HTTP 401 from restarted Hub #2 while old WS is still half-open"
    );
    assert!(
        saw_real_200.load(Ordering::SeqCst),
        "401 received while old WS is half-open MUST trigger WS reconnect and finalize 200 OK (hits={})",
        pub_hits.load(Ordering::SeqCst)
    );
    match client.session_rx.borrow().clone() {
        McpSessionState::Connected(active) => {
            assert_ne!(
                active.conn_token.expose(),
                initial_token,
                "WS session must have rotated to a fresh Hub #2 dnx_c_ token"
            );
        }
        other => panic!("expected reconnected Hub #2 session, got {other:?}"),
    }

    // 5. Advance Hub #2 clock past the 5s boot publishing grace (6s) and verify the lock survives
    //    with its original `lease_id`!
    clock.shift_ms(6_000);
    tokio::time::sleep(Duration::from_millis(150)).await;
    let locks = client
        .call_tool(json!("r70-list"), "list_locks", json!({}))
        .await;
    assert!(
        locks["result"]["structuredContent"]["locks"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|l| {
                l["resource_name"] == "r70-r1-halfopen"
                    && l["owner_worker_id"] == "mcp-r70-r1-w"
                    && l["lease_id"].as_u64() == Some(lease_id)
            })),
        "published lock recovered from half-open WS lag MUST survive past 5s boot grace: {locks}"
    );

    client.close_stdin_and_join().await;
    proxy_task.abort();
    hub2_shutdown.cancel();
    let _ = sweeper2.await;
    let _ = hub2_task.await;
    drop(state2);
    drop(store2);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn mcp_req071_r2_persistent_rest_401_bounds_ws_reconnects_and_preserves_other_tools() {
    // Persistent REST 401 regression (`REQ-071 R2`):
    // Proxy forwards ALL real WS registrations (so every reconnect succeeds and issues a brand-new
    // `dnx_c_` token) and all normal tools cleanly, while ALWAYS returning HTTP 401
    // `ERR_UNAUTHORIZED` for `r71-r2-bad401`'s `stage="published"` even on newly rotated tokens!
    // Verifies:
    // 1. `PublishFinalizerPool` caps auth-recovery rotations to `MAX_UNAUTHORIZED_RECOVERIES_PER_ENTRY`
    //    (2), so total `r71-r2-bad401` published attempts stop at `3` (`T1`, `T2`, `T3`) and total
    //    WS upgrades stop at `3` (initial + 2 recoveries — NOT looping until 300s TTL!).
    // 2. The shared WS session stabilizes on `T3` without further disconnects and serves subsequent
    //    normal tools (`list_rooms`) and healthy locks (`r71-r2-healthy`) cleanly on that same
    //    connection without triggering any extra WS reconnect!
    let hub = TestHub::start(false).await;
    let hub_addr = hub.addr;

    let ws_upgrades = Arc::new(AtomicUsize::new(0));
    let bad_pub_hits = Arc::new(AtomicUsize::new(0));
    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");

    let ws_c = Arc::clone(&ws_upgrades);
    let bad_c = Arc::clone(&bad_pub_hits);
    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client_stream, _)) = proxy_listener.accept().await else {
                break;
            };
            let ws_i = Arc::clone(&ws_c);
            let bad_i = Arc::clone(&bad_c);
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
                if is_ws {
                    ws_i.fetch_add(1, Ordering::SeqCst);
                }
                let mut req_body = Vec::new();
                if !is_ws && content_len > 0 {
                    req_body.resize(content_len, 0);
                    if client_stream.read_exact(&mut req_body).await.is_err() {
                        return;
                    }
                }
                let body_str = String::from_utf8_lossy(&req_body);

                let is_bad_pub = first_line.starts_with("POST /api/v1/locks/r71-r2-bad401/confirm")
                    && body_str.contains("\"published\"");
                if is_bad_pub {
                    bad_i.fetch_add(1, Ordering::SeqCst);
                    let resp_body =
                        r#"{"error":{"code":"ERR_UNAUTHORIZED","message":"persistent 401"}}"#;
                    let resp = format!(
                        "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                        resp_body.len()
                    );
                    let _ = client_stream.write_all(resp.as_bytes()).await;
                    let _ = client_stream.shutdown().await;
                    return;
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

    let mut cfg = McpServerConfig::with_defaults(format!("http://{proxy_addr}"), "mcp-r71-r2-w");
    cfg.worker_token = Some(hub.worker_token.clone());
    let mut client = McpClientHarness::spawn(cfg).await;
    client.wait_connected().await;

    // 1. Acquire `r71-r2-bad401` (long 300s TTL) whose `stage="published"` ALWAYS returns 401.
    let acq_bad = client
        .call_tool(
            json!("r71-bad"),
            "acquire_lock",
            json!({ "resource": "r71-r2-bad401", "ttl_sec": 300, "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(acq_bad["result"]["structuredContent"]["status"], "acquired");

    // 2. Wait until the bounded 2 recovery rotations complete (3 total `published` attempts: T1,
    //    T2, T3), then wait an extra 700ms and assert NO further attempts or WS reconnects occur!
    let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while bad_pub_hits.load(Ordering::SeqCst) < 3 && tokio::time::Instant::now() < wait_deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    tokio::time::sleep(Duration::from_millis(700)).await;

    let hits_after_settle = bad_pub_hits.load(Ordering::SeqCst);
    let ws_after_settle = ws_upgrades.load(Ordering::SeqCst);
    assert_eq!(
        hits_after_settle, 3,
        "persistent REST 401 MUST stop after initial attempt + 2 bounded recoveries (got {hits_after_settle})"
    );
    assert_eq!(
        ws_after_settle, 3,
        "persistent REST 401 MUST cap shared WS reconnects at 2 recoveries (3 total upgrades, got {ws_after_settle})"
    );

    // 3. Verify the shared WS session stayed connected on its final token and serves other tools
    //    and healthy locks cleanly with ZERO additional WS reconnects!
    let settled_token = match client.session_rx.borrow().clone() {
        McpSessionState::Connected(active) => active.conn_token.expose().to_owned(),
        other => panic!("shared WS session must remain Connected after cap, got {other:?}"),
    };

    let rooms = client
        .call_tool(json!("r71-rooms"), "list_rooms", json!({}))
        .await;
    assert_eq!(rooms["result"]["isError"], false);

    let acq_ok = client
        .call_tool(
            json!("r71-healthy"),
            "acquire_lock",
            json!({ "resource": "r71-r2-healthy", "ttl_sec": 300, "wait_timeout_sec": 0 }),
        )
        .await;
    assert_eq!(acq_ok["result"]["structuredContent"]["status"], "acquired");

    assert_eq!(
        ws_upgrades.load(Ordering::SeqCst),
        ws_after_settle,
        "normal tools and healthy locks must reuse the preserved shared WS session with 0 extra reconnects"
    );
    match client.session_rx.borrow().clone() {
        McpSessionState::Connected(active) => {
            assert_eq!(active.conn_token.expose(), settled_token);
        }
        other => panic!("expected preserved Connected session, got {other:?}"),
    }

    client.close_stdin_and_join().await;
    proxy_task.abort();
    hub.shutdown().await;
}
