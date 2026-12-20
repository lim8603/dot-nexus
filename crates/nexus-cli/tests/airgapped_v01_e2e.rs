//! Air-gapped `v0.1` end-to-end verification and `NFR-001`..=`NFR-006` release-gate suite
//! (`TASK-015`, `US-001`..=`US-007`, `REQ-003 R7/R9`).
//!
//! Spawns the actual single-binary `dot-nexus` CLI executable (`up`, `hub`, `agent`, `mcp`,
//! `admin`, `status`) to verify:
//! - `NFR-001` / `BR-005`: `dot-nexus up` boots in `< 10s` with zero external URLs in embedded UI assets.
//! - `NFR-002`: Complete offline `v0.1` workflow across `hub` + `agent (generic-command)` + `mcp` +
//!   HTTP/WS (rooms, messages, Range/XSS file checks, FIFO locks, mentions, `Parallel Ask` blind
//!   threads, `worker_runs`, two-phase context handoff, Kill Switch/Resume, `BR-007` RBAC).
//! - `NFR-003`: Hub sustains `>= 20` concurrent `WS /ws/worker` connections (`24` workers).
//! - `NFR-005`: Non-loopback auto-TLS (`rcgen`) + host-local `admin tls export-ca` -> CA-trusted
//!   HTTPS login (`Secure; HttpOnly; SameSite=Strict`) + CA-trusted `WSS /ws/ui` `snapshot.init`,
//!   untrusted TLS rejection, and Tier 2 owner-only OS permissions on `.nexus/`, `nexus.db`,
//!   `auth.json`, and `tls/key.pem`.
//! - `NFR-006`: Forced hub process `kill` + restart preserves committed WAL rooms/messages/files
//!   while clearing expired locks and orphaned FIFO waiters.

use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use nexus_core::infra::fs::verify_owner_only_path;
use nexus_protocol::ws::{WorkerClientFrame, WorkerRegisterPayload};
use nexus_protocol::{
    AdapterKind, CreateRoomRequest, CreateThreadRequest, CreateThreadResponse, HealthResponse,
    LockListResponse, PostMessageRequest, RoomListResponse, ThreadKind, WorkerListResponse,
    WorkerRunListResponse, new_uuid_v7,
};
use reqwest::header::{COOKIE, RANGE, SET_COOKIE};
use rustls_pki_types::CertificateDer;
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::{Connector, connect_async, connect_async_tls_with_config};

const BIN_PATH: &str = env!("CARGO_BIN_EXE_dot-nexus");

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(prefix: &str) -> Self {
        let path = std::env::temp_dir().join(format!("{prefix}-{}", new_uuid_v7()));
        std::fs::create_dir_all(&path).expect("create temp test dir");
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct SpawnedHub {
    _guard: ChildGuard,
    base_url: String,
    admin_token: Option<String>,
    worker_token: Option<String>,
    tls_pin: Option<String>,
    stdout_lines: Vec<String>,
}

fn ensure_rustls_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

/// Spawns a hub, reads the startup credentials, and verifies the advertised listener is reachable.
fn spawn_hub_cli(args: &[&str], expect_initial_tokens: bool) -> SpawnedHub {
    let mut cmd = Command::new(BIN_PATH);
    cmd.args(args)
        .env("NO_COLOR", "1")
        .env("RUST_LOG", "info")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut guard = ChildGuard(cmd.spawn().expect("spawn dot-nexus hub/up"));
    let stdout = guard.0.stdout.take().expect("take stdout");
    let stderr = guard.0.stderr.take().expect("take stderr");

    std::thread::spawn(move || {
        let mut reader = BufReader::new(stderr);
        let mut line = String::new();
        while reader.read_line(&mut line).unwrap_or(0) > 0 {
            line.clear();
        }
    });

    let (tx, rx) = std::sync::mpsc::channel::<String>();
    std::thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        while let Ok(n) = reader.read_line(&mut line) {
            if n == 0 {
                break;
            }
            let _ = tx.send(line.trim_end_matches(&['\r', '\n'][..]).to_owned());
            line.clear();
        }
    });

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut base_url: Option<String> = None;
    let mut admin_token: Option<String> = None;
    let mut worker_token: Option<String> = None;
    let mut tls_pin: Option<String> = None;
    let mut expect_next: Option<&'static str> = None;
    let mut captured_lines = Vec::new();

    while Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(Instant::now());
        match rx.recv_timeout(remaining.min(Duration::from_millis(200))) {
            Ok(line) => {
                captured_lines.push(line.clone());
                if let Some(kind) = expect_next.take() {
                    match kind {
                        "admin" => admin_token = Some(line.trim().to_owned()),
                        "worker" => worker_token = Some(line.trim().to_owned()),
                        _ => {}
                    }
                } else if let Some(idx) = line.find(" listening on ") {
                    let raw = line[idx + " listening on ".len()..].trim();
                    // Replace wildcard bind address with loopback client target.
                    let client_url = raw.replace("://0.0.0.0:", "://127.0.0.1:");
                    base_url = Some(client_url);
                } else if let Some(pin) = line.strip_prefix("TLS SHA-256 (--tls-pin): ") {
                    tls_pin = Some(pin.trim().to_owned());
                } else if line.starts_with("Initial Admin token (") {
                    expect_next = Some("admin");
                } else if line.starts_with("Cluster Worker registration token (") {
                    expect_next = Some("worker");
                }

                let ready = base_url.is_some()
                    && (!expect_initial_tokens
                        || (admin_token.is_some() && worker_token.is_some()));
                if ready {
                    break;
                }
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                if base_url.is_some() && !expect_initial_tokens {
                    break;
                }
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }

    // Drain any further stdout lines in the background so the hub never blocks on stdout writes.
    std::thread::spawn(move || while rx.recv().is_ok() {});

    let base_url = base_url.expect("dot-nexus must advertise a listening URL within 10s");
    let (_, address) = base_url.split_once("://").expect("hub URL scheme");
    let address: SocketAddr = address.parse().expect("hub banner socket address");
    loop {
        if let Some(status) = guard.0.try_wait().expect("poll hub process status") {
            panic!("dot-nexus exited with {status} before accepting connections on {address}");
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "hub listener on {address} was unreachable within 10s"
        );
        match TcpStream::connect_timeout(&address, remaining.min(Duration::from_millis(200))) {
            Ok(_) => break,
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::TimedOut
                ) =>
            {
                let remaining = deadline.saturating_duration_since(Instant::now());
                assert!(
                    !remaining.is_zero(),
                    "hub listener on {address} was unreachable: {err}"
                );
                std::thread::sleep(remaining.min(Duration::from_millis(25)));
            }
            Err(err) => panic!("failed to connect to hub listener on {address}: {err}"),
        }
    }

    SpawnedHub {
        _guard: guard,
        base_url,
        admin_token,
        worker_token,
        tls_pin,
        stdout_lines: captured_lines,
    }
}

#[cfg_attr(not(windows), allow(dead_code))]
const MOCK_GENERIC_AGENT_PS1: &str = r#"$ErrorActionPreference = 'Stop'
$inputText = [Console]::In.ReadToEnd()
if ($inputText -match 'HANDOFF_READY') {
    $sid = [Guid]::NewGuid().ToString('N')
    Write-Output ("{""final_text"":""HANDOFF_READY"",""session_handle"":""generic-sess-$sid""}")
    exit 0
}
if ($inputText -match 'Context Handoff Phase 1') {
    Write-Output '## Goal'
    Write-Output 'Verify v0.1 air-gapped handoff.'
    Write-Output ''
    Write-Output '## Confirmed Decisions'
    Write-Output 'Use deterministic local generic adapter.'
    Write-Output ''
    Write-Output '## Changed Files & State'
    Write-Output 'None'
    Write-Output ''
    Write-Output '## Open Tasks'
    Write-Output 'Complete v0.1 release gate.'
    Write-Output ''
    Write-Output '## Next Action'
    Write-Output 'Continue verification.'
    exit 0
}
if ($inputText -match 'BLIND_HOLD_ALPHA' -and ((Get-Location).Path -like '*wt-alpha')) {
    $gatePath = Join-Path (Get-Location).Path 'blind_release.gate'
    $timeoutMs = 20000
    if ($env:NEXUS_TEST_BLIND_GATE_TIMEOUT_MS -match '^\d+$') {
        $timeoutMs = [int]$env:NEXUS_TEST_BLIND_GATE_TIMEOUT_MS
    }
    $deadline = (Get-Date).AddMilliseconds($timeoutMs)
    while (-not (Test-Path -LiteralPath $gatePath) -and (Get-Date) -lt $deadline) {
        Start-Sleep -Milliseconds 50
    }
    if (-not (Test-Path -LiteralPath $gatePath)) {
        [Console]::Error.WriteLine('blind_release.gate timeout')
        exit 1
    }
}
Write-Output 'Air-gapped generic worker response OK.'
exit 0
"#;

const MOCK_GENERIC_AGENT_SH: &str = r###"#!/bin/sh
set -eu
input=$(cat)
case "$input" in
  *"HANDOFF_READY"*)
    printf '{"final_text":"HANDOFF_READY","session_handle":"generic-sess-%s-%s"}\n' "$$" "$(date +%s)"
    exit 0
    ;;
  *"Context Handoff Phase 1"*)
    cat <<'EOF'
## Goal
Verify v0.1 air-gapped handoff.

## Confirmed Decisions
Use deterministic local generic adapter.

## Changed Files & State
None

## Open Tasks
Complete v0.1 release gate.

## Next Action
Continue verification.
EOF
    exit 0
    ;;
esac
case "$input" in
  *"BLIND_HOLD_ALPHA"*)
    case "$(pwd)" in
      *wt-alpha)
        timeout_ms="${NEXUS_TEST_BLIND_GATE_TIMEOUT_MS:-20000}"
        max_iters=$(( (timeout_ms + 49) / 50 ))
        if [ "$max_iters" -lt 1 ]; then
          max_iters=1
        fi
        waited=0
        while [ ! -f "$(pwd)/blind_release.gate" ] && [ "$waited" -lt "$max_iters" ]; do
          sleep 0.05
          waited=$((waited + 1))
        done
        if [ ! -f "$(pwd)/blind_release.gate" ]; then
          printf 'blind_release.gate timeout\n' >&2
          exit 1
        fi
        ;;
    esac
    ;;
esac
printf 'Air-gapped generic worker response OK.\n'
exit 0
"###;

fn write_cross_platform_generic_agent_script(dir: &Path, name: &str) -> PathBuf {
    #[cfg(windows)]
    {
        let ps1_path = dir.join(format!("{name}.ps1"));
        let cmd_path = dir.join(format!("{name}.cmd"));
        let ps_bin = std::env::var_os("PATH")
            .and_then(|p| {
                std::env::split_paths(&p)
                    .any(|dir| dir.join("pwsh.exe").is_file())
                    .then_some("pwsh.exe")
            })
            .unwrap_or("powershell.exe");
        std::fs::write(&ps1_path, MOCK_GENERIC_AGENT_PS1).expect("write mock generic ps1");
        let cmd_body = format!(
            "@echo off\r\n{ps_bin} -NoProfile -NonInteractive -InputFormat None -ExecutionPolicy Bypass -File \"{}\"\r\nexit /b %ERRORLEVEL%\r\n",
            ps1_path.display()
        );
        std::fs::write(&cmd_path, cmd_body).expect("write mock generic cmd");
        cmd_path
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let sh_path = dir.join(format!("{name}.sh"));
        std::fs::write(&sh_path, MOCK_GENERIC_AGENT_SH).expect("write mock generic sh");
        std::fs::set_permissions(&sh_path, std::fs::Permissions::from_mode(0o755))
            .expect("chmod +x mock generic sh");
        sh_path
    }
}

async fn wait_until<F, Fut>(timeout: Duration, mut pred: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + timeout;
    loop {
        if pred().await {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "condition did not become true within {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(75)).await;
    }
}

#[tokio::test]
async fn non_loopback_up_hides_model_routes_and_managed_clients_reject_private_ca() {
    ensure_rustls_provider();
    let temp = TempDirGuard::new("dot-nexus-managed-tls");
    let data_dir = temp.path().join(".nexus");
    let hub = spawn_hub_cli(
        &[
            "up",
            "--host",
            "0.0.0.0",
            "--port",
            "0",
            "--no-mdns",
            "--save-tokens",
            "--data-dir",
            &data_dir.to_string_lossy(),
        ],
        true,
    );
    let pem = std::fs::read(data_dir.join("tls/ca.pem")).expect("local CA");
    let trusted = reqwest::Client::builder()
        .no_proxy()
        .add_root_certificate(reqwest::Certificate::from_pem(&pem).expect("CA certificate"))
        .build()
        .expect("trusted client");
    let response = trusted
        .get(format!("{}/api/v1/admin/llm", hub.base_url))
        .bearer_auth(hub.admin_token.as_deref().expect("admin"))
        .send()
        .await
        .expect("HTTPS response");
    assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND);
    let err = nexus_agent::OpenAiCompatibleAdapter::managed_models(&hub.base_url, None)
        .await
        .expect_err("the hub CA is not trusted by the host");
    assert!(err.message.contains("TLS certificate"));
}

#[tokio::test]
async fn manages_a_local_model_through_the_authenticated_up_api() {
    use axum::http::{HeaderMap, StatusCode};
    use axum::response::IntoResponse;
    use axum::routing::{get, post};
    use axum::{Json, Router};

    let sentinel = format!("test-key-{}", new_uuid_v7());
    let expected_auth = format!("Bearer {sentinel}");
    let completions = post(move |headers: HeaderMap, Json(payload): Json<Value>| {
        let expected_auth = expected_auth.clone();
        async move {
            if headers
                .get("authorization")
                .is_none_or(|header| header != expected_auth.as_str())
            {
                return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
            }
            if payload["model"] == "stream-error" {
                let event = json!({"error": {"message": expected_auth}});
                return (
                    [("content-type", "text/event-stream")],
                    format!("data: {event}\n\n"),
                )
                    .into_response();
            }
            if payload["model"] == "reasoning-only" {
                return Json(json!({"choices":[{"message":{"reasoning_content":"OK"}}]}))
                    .into_response();
            }
            if payload["model"] != "test-model" || payload["stream"] != true {
                return (StatusCode::NOT_FOUND, expected_auth).into_response();
            }
            if payload["messages"][0]["content"] == "Reply briefly with OK." {
                assert_eq!(payload["max_tokens"], 64);
            } else if payload.to_string().contains("hold-this-turn") {
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
            ([ ("content-type", "text/event-stream") ], concat!(
                "data: {\"choices\":[{\"delta\":{\"content\":\"Verified local model reply\"}}]}\n\n",
                "data: [DONE]\n\n",
            )).into_response()
        }
    });
    let mock = Router::new()
        .route(
            "/v1/models",
            get(|| async { Json(json!({"data": [{"id": "test-model"}]})) }),
        )
        .route("/alternate/v1/chat/completions", completions.clone())
        .route("/v1/chat/completions", completions)
        .route(
            "/redirect/v1/chat/completions",
            post(|| async {
                (
                    StatusCode::TEMPORARY_REDIRECT,
                    [("location", "/v1/chat/completions")],
                )
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("mock bind");
    let endpoint = format!("http://{}", listener.local_addr().expect("mock addr"));
    let mock_task =
        tokio::spawn(async move { axum::serve(listener, mock).await.expect("mock serve") });

    let temp = TempDirGuard::new("dot-nexus-local-model");
    let data_dir = temp.path().join(".nexus");
    let data_dir_str = data_dir.to_string_lossy();
    let hub = spawn_hub_cli(
        &[
            "up",
            "--port",
            "0",
            "--no-mdns",
            "--save-tokens",
            "--data-dir",
            &data_dir_str,
        ],
        true,
    );
    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("client");
    let admin = hub.admin_token.clone().expect("admin");
    let profiles_url = format!("{}/api/v1/admin/llm", hub.base_url);
    let auth_get = |url: &str| client.get(url).bearer_auth(&admin);
    let auth_post = |url: &str| client.post(url).bearer_auth(&admin);
    assert_eq!(
        client
            .get(&profiles_url)
            .send()
            .await
            .expect("anonymous")
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        auth_get(&profiles_url)
            .header("origin", "http://example.invalid")
            .send()
            .await
            .expect("cross-origin")
            .status(),
        StatusCode::FORBIDDEN
    );
    let member: Value = auth_post(&format!("{}/api/v1/admin/humans", hub.base_url))
        .json(
            &json!({"human_id": "model-member", "display_name": "Model member", "role": "member"}),
        )
        .send()
        .await
        .expect("create member")
        .error_for_status()
        .expect("member created")
        .json()
        .await
        .expect("member JSON");
    for token in [
        member["token"].as_str().expect("member credential"),
        hub.worker_token.as_deref().expect("worker credential"),
    ] {
        assert_eq!(
            client
                .get(&profiles_url)
                .bearer_auth(token)
                .send()
                .await
                .expect("role rejected")
                .status(),
            StatusCode::FORBIDDEN
        );
    }
    assert_eq!(
        auth_get(&profiles_url)
            .header("host", "example.invalid")
            .send()
            .await
            .expect("non-local host")
            .status(),
        StatusCode::FORBIDDEN
    );

    assert_eq!(
        auth_get(&profiles_url)
            .header("origin", hub.base_url.replace("http:", "https:"))
            .send()
            .await
            .expect("wrong scheme")
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        auth_get(&profiles_url)
            .header(
                "host",
                format!("user@{}", hub.base_url.trim_start_matches("http://"))
            )
            .send()
            .await
            .expect("userinfo")
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        auth_get(&profiles_url)
            .header("sec-fetch-site", "Same-Origin")
            .send()
            .await
            .expect("same origin")
            .status(),
        StatusCode::OK
    );
    let models: Value = auth_post(&format!("{profiles_url}/models"))
        .json(&json!({"base_url": endpoint, "api_key": sentinel}))
        .send()
        .await
        .expect("models")
        .error_for_status()
        .expect("list models")
        .json()
        .await
        .expect("models JSON");
    assert_eq!(models["models"], json!(["test-model"]));
    for (url, model) in [
        (format!("{endpoint}/redirect"), "test-model"),
        (endpoint.clone(), "wrong-model"),
        (endpoint.clone(), "stream-error"),
        ("http://169.254.1.1/v1".to_owned(), "test-model"),
        ("http://[::ffff:169.254.1.1]/v1".to_owned(), "test-model"),
        ("http://192.0.2.1/v1".to_owned(), "test-model"),
        ("ftp://localhost/v1".to_owned(), "test-model"),
    ] {
        let response = auth_post(&format!("{profiles_url}/check"))
            .json(&json!({"base_url": url, "model_id": model, "api_key": sentinel}))
            .send()
            .await
            .expect("rejected check");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = response.text().await.expect("error body");
        assert!(
            !body.contains(&sentinel)
                && !body.contains("--base-url")
                && !body.contains("--api-key")
        );
    }

    let profile = json!({"worker_id": "test-llm", "display_name": "Test model", "base_url": endpoint, "model_id": "test-model", "api_key": sentinel});
    let response = auth_post(&format!("{profiles_url}/check"))
        .json(&json!({"base_url": endpoint, "model_id": "test-model", "api_key": sentinel}))
        .send()
        .await
        .expect("check");
    assert_eq!(response.status(), StatusCode::OK);
    assert!(!temp.path().join(".nexus.llm-workers/.probe").exists());
    let start_url = format!("{profiles_url}/start");
    let first = auth_post(&start_url).json(&profile).send();
    let second = auth_post(&start_url).json(&profile).send();
    let (first, second) = tokio::join!(first, second);
    let mut response = first.expect("start");
    let mut other = second.expect("simultaneous start");
    if other.status() == StatusCode::OK {
        std::mem::swap(&mut response, &mut other);
    }
    assert_eq!(other.status(), StatusCode::CONFLICT);
    let status = response.status();
    let response = response.text().await.expect("start response");
    assert!(!response.contains(&sentinel));
    assert_eq!(status, StatusCode::OK, "{response}");
    let registered: Value = serde_json::from_str(&response).expect("profile JSON");
    assert_eq!(registered["status"], "registered");
    assert_eq!(
        client
            .delete(format!("{profiles_url}/test-llm"))
            .bearer_auth(&admin)
            .send()
            .await
            .expect("delete running")
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        auth_post(&format!(
            "{}/api/v1/admin/workers/test-llm/token",
            hub.base_url
        ))
        .json(&json!({}))
        .send()
        .await
        .expect("rotate managed token")
        .status(),
        StatusCode::CONFLICT
    );
    let duplicate = auth_post(&format!("{profiles_url}/start"))
        .json(&profile)
        .send()
        .await
        .expect("duplicate");
    assert_eq!(duplicate.status(), StatusCode::CONFLICT);
    let worktree = temp.path().join(".nexus.llm-workers/test-llm/worktree-1");
    verify_owner_only_path(&worktree).expect("private worker directory");

    let rooms: RoomListResponse = auth_get(&format!("{}/api/v1/rooms", hub.base_url))
        .send()
        .await
        .expect("rooms")
        .json()
        .await
        .expect("rooms JSON");
    let general = rooms
        .rooms
        .iter()
        .find(|room| room.name == "general")
        .expect("general");
    let messages_url = format!("{}/api/v1/rooms/{}/messages", hub.base_url, general.room_id);
    auth_post(&messages_url)
        .json(&json!({"body_md": "@test-llm reply to this message"}))
        .send()
        .await
        .expect("post mention")
        .error_for_status()
        .expect("mention accepted");
    wait_until(Duration::from_secs(10), || async {
        auth_get(&messages_url)
            .send()
            .await
            .expect("messages")
            .text()
            .await
            .expect("message body")
            .contains("Verified local model reply")
    })
    .await;

    let db = rusqlite::Connection::open(data_dir.join("nexus.db")).expect("hub database");
    let count_runs = |status: &str| {
        db.query_row(
            "SELECT COUNT(*) FROM worker_runs WHERE worker_id = 'test-llm' AND status = ?1",
            [status],
            |row| row.get::<_, i64>(0),
        )
        .expect("count runs")
    };
    wait_until(Duration::from_secs(10), || async {
        count_runs("succeeded") == 1
    })
    .await;
    auth_post(&messages_url)
        .json(&json!({"body_md": "@test-llm hold-this-turn"}))
        .send()
        .await
        .expect("slow mention")
        .error_for_status()
        .expect("accepted");
    wait_until(Duration::from_secs(10), || async {
        count_runs("running") == 1
    })
    .await;
    auth_post(&format!("{profiles_url}/test-llm/stop"))
        .send()
        .await
        .expect("stop")
        .error_for_status()
        .expect("stop accepted");
    let stopped: Vec<Value> = auth_get(&profiles_url)
        .send()
        .await
        .expect("profiles")
        .json()
        .await
        .expect("profiles JSON");
    assert_eq!(stopped[0]["status"], "stopped");
    assert_eq!(count_runs("cancelled"), 1);
    assert_eq!(count_runs("running") + count_runs("queued"), 0);
    let worker: String = db
        .query_row(
            "SELECT status FROM workers WHERE worker_id = 'test-llm'",
            [],
            |row| row.get(0),
        )
        .expect("worker status");
    assert_eq!(worker, "offline");
    for file in ["nexus.db", "nexus.db-wal"] {
        if let Ok(bytes) = std::fs::read(data_dir.join(file)) {
            assert!(
                !bytes
                    .windows(sentinel.len())
                    .any(|window| window == sentinel.as_bytes())
            );
        }
    }
    // A reserved ID from a remote worker must fail before touching the filesystem or network.
    db.execute("INSERT INTO workers(worker_id, display_name, mode, adapter_kind, model_id, host_name, os_arch, status, last_heartbeat_at, updated_at)
        SELECT 'remote-test', display_name, mode, adapter_kind, model_id, host_name, os_arch, status, last_heartbeat_at, updated_at
        FROM workers WHERE worker_id = 'test-llm'", []).expect("seed remote worker");
    let mut remote = profile.clone();
    remote["worker_id"] = json!("remote-test");
    remote["model_id"] = json!("wrong-model");
    assert_eq!(
        auth_post(&start_url)
            .json(&remote)
            .send()
            .await
            .expect("remote conflict")
            .status(),
        StatusCode::CONFLICT
    );
    assert!(!temp.path().join(".nexus.llm-workers/remote-test").exists());

    let generation = || {
        db.query_row(
            "SELECT active_generation FROM workers WHERE worker_id = 'test-llm'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .expect("generation")
    };
    let initial = generation();
    let mut variant = profile.clone();
    variant["base_url"] = json!(format!("{endpoint}/v1/"));
    for step in 0..=3 {
        if step == 1 {
            client
                .delete(format!("{profiles_url}/test-llm"))
                .bearer_auth(&admin)
                .send()
                .await
                .expect("delete")
                .error_for_status()
                .expect("deleted");
        } else if step == 2 {
            variant["base_url"] = json!(format!("{endpoint}/alternate"));
        } else if step == 3 {
            variant["model_id"] = json!("reasoning-only");
        }
        auth_post(&start_url)
            .json(&variant)
            .send()
            .await
            .expect("restart")
            .error_for_status()
            .expect("registered again");
        assert_eq!(generation(), initial + step);
        let root = temp.path().join(".nexus.llm-workers/test-llm");
        assert!(root.join(format!("worktree-{}", step + 1)).is_dir());
        if step > 0 {
            let empty: bool = db.query_row("SELECT active_session_handle IS NULL AND turn_count_in_gen = 0 FROM workers WHERE worker_id='test-llm'", [], |row| row.get(0)).expect("fresh session");
            assert!(empty);
        }
        assert_eq!(count_runs("succeeded"), 1);
        assert_eq!(count_runs("cancelled"), 1);
        auth_post(&format!("{profiles_url}/test-llm/stop"))
            .send()
            .await
            .expect("stop")
            .error_for_status()
            .expect("stopped");
    }
    drop(db);
    drop(hub);

    let restarted = spawn_hub_cli(
        &[
            "up",
            "--port",
            "0",
            "--no-mdns",
            "--save-tokens",
            "--data-dir",
            &data_dir_str,
        ],
        false,
    );
    let profiles_url = format!("{}/api/v1/admin/llm", restarted.base_url);
    let restored: Vec<Value> = auth_get(&profiles_url)
        .send()
        .await
        .expect("profiles after reboot")
        .error_for_status()
        .expect("profiles restored")
        .json()
        .await
        .expect("profiles JSON");
    assert_eq!(restored[0]["status"], "stopped");
    assert_eq!(restored[0]["model_id"], "reasoning-only");
    assert_eq!(restored[0]["requires_api_key"], true);
    let mut no_key = variant.clone();
    no_key
        .as_object_mut()
        .expect("profile object")
        .remove("api_key");
    assert_eq!(
        auth_post(&format!("{profiles_url}/start"))
            .json(&no_key)
            .send()
            .await
            .expect("missing key")
            .status(),
        StatusCode::BAD_REQUEST
    );
    no_key["base_url"] = json!(format!("{endpoint}/alternate/v1/"));
    let missing = auth_post(&format!("{profiles_url}/start"))
        .json(&no_key)
        .send()
        .await
        .expect("alias");
    assert!(
        missing
            .text()
            .await
            .expect("key error")
            .contains("Enter the API key")
    );
    drop(restarted);

    let server = spawn_hub_cli(
        &[
            "hub",
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--no-mdns",
            "--data-dir",
            &data_dir_str,
        ],
        false,
    );
    assert_eq!(
        auth_get(&format!("{}/api/v1/admin/llm", server.base_url))
            .send()
            .await
            .expect("server route")
            .status(),
        StatusCode::NOT_FOUND
    );
    drop(server);

    let no_auth = spawn_hub_cli(
        &[
            "up",
            "--no-auth",
            "--port",
            "0",
            "--no-mdns",
            "--data-dir",
            &data_dir_str,
        ],
        false,
    );
    let login = client
        .post(format!("{}/api/v1/auth/no-auth-session", no_auth.base_url))
        .header("origin", &no_auth.base_url)
        .header("sec-fetch-site", "same-origin")
        .json(&json!({}))
        .send()
        .await
        .expect("local no-auth session")
        .error_for_status()
        .expect("session accepted");
    let cookie = login
        .headers()
        .get(SET_COOKIE)
        .expect("session cookie")
        .to_str()
        .expect("cookie header")
        .split(';')
        .next()
        .expect("cookie pair");
    assert_eq!(
        client
            .get(format!("{}/api/v1/admin/llm", no_auth.base_url))
            .header(COOKIE, cookie)
            .header("origin", &no_auth.base_url)
            .header("sec-fetch-site", "same-origin")
            .send()
            .await
            .expect("no-auth route")
            .status(),
        StatusCode::NOT_FOUND
    );
    mock_task.abort();
}

#[cfg(feature = "embedded-ui")]
fn find_disallowed_external_urls(asset_name: &str, body: &str) -> Vec<String> {
    // Allow strictly standard XML namespace URIs embedded by DOM/SVG libraries (never fetched).
    const ALLOWED_XML_NS_PREFIXES: &[&str] = &[
        "http://www.w3.org/2000/svg",
        "http://www.w3.org/1999/xhtml",
        "http://www.w3.org/1999/xlink",
        "http://www.w3.org/1998/Math/MathML",
    ];
    // Static upstream license/error-message strings compiled into bundled JS libraries (never fetched).
    const ALLOWED_JS_STATIC_LITERALS: &[&str] = &[
        "https://github.com/babel/babel/blob/main/packages/babel-helpers/LICENSE",
        "https://github.com/markedjs/marked",
    ];
    // Local model address presets are form values, and only used after an explicit admin action.
    const LOOPBACK_MODEL_PRESETS: &[&str] = &[
        "http://127.0.0.1:11434/v1",
        "http://127.0.0.1:1234/v1",
        "http://127.0.0.1:8000/v1",
    ];
    let is_js = asset_name.ends_with(".js");
    let mut findings = Vec::new();
    for scheme in ["https://", "http://", "wss://", "ws://"] {
        let mut rest = body;
        while let Some(pos) = rest.find(scheme) {
            let tail = &rest[pos..];
            let end = tail
                .find(|c: char| {
                    c.is_whitespace() || matches!(c, '"' | '\'' | '`' | ')' | '>' | '<' | ',' | ';')
                })
                .unwrap_or(tail.len());
            let candidate = &tail[..end];
            let after_scheme = &candidate[scheme.len()..];
            // Ignore bare scheme prefix constants (e.g., `"http://"` used by URL validators).
            if after_scheme.is_empty() {
                rest = &tail[scheme.len()..];
                continue;
            }
            let allowed = ALLOWED_XML_NS_PREFIXES
                .iter()
                .any(|prefix| candidate.starts_with(prefix))
                || (is_js
                    && (LOOPBACK_MODEL_PRESETS.contains(&candidate)
                        || ALLOWED_JS_STATIC_LITERALS
                            .iter()
                            .any(|prefix| candidate.starts_with(prefix))));
            if !allowed {
                findings.push(format!("{asset_name}: {candidate}"));
            }
            rest = &tail[scheme.len()..];
        }
    }
    findings
}

#[cfg(feature = "embedded-ui")]
fn extract_asset_paths_from_html(html: &str) -> Vec<String> {
    let mut paths = Vec::new();
    for attr in ["src=\"/assets/", "href=\"/assets/"] {
        let mut rest = html;
        while let Some(pos) = rest.find(attr) {
            let start = pos + attr.len() - "/assets/".len();
            let tail = &rest[start..];
            if let Some(end) = tail.find('"') {
                let p = tail[..end].to_owned();
                if !paths.contains(&p) {
                    paths.push(p);
                }
            }
            rest = &rest[pos + attr.len()..];
        }
    }
    paths
}

// ---------------------------------------------------------------------------
// 1. NFR-001 & BR-005: `dot-nexus up` <10s boot + embedded UI zero external URLs
// ---------------------------------------------------------------------------

#[tokio::test]
async fn nfr001_up_boots_under_10s_with_embedded_ui_zero_external_urls() {
    let tmp = TempDirGuard::new("dot-nexus-nfr001");
    let data_dir = tmp.path().join(".nexus");
    let data_dir_str = data_dir.to_string_lossy().to_string();

    let boot_start = Instant::now();
    let hub = spawn_hub_cli(
        &[
            "up",
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--data-dir",
            &data_dir_str,
            "--no-mdns",
        ],
        true,
    );
    let admin_token = hub.admin_token.as_deref().expect("admin token");
    assert!(admin_token.starts_with("dnx_h_admin_"));
    assert!(
        hub.worker_token
            .as_deref()
            .expect("worker token")
            .starts_with("dnx_w_")
    );

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("http client");

    let health = client
        .get(format!("{}/api/v1/health", hub.base_url))
        .send()
        .await
        .expect("GET /api/v1/health");
    assert_eq!(health.status(), reqwest::StatusCode::OK);
    let boot_elapsed = boot_start.elapsed();
    assert!(
        boot_elapsed < Duration::from_secs(10),
        "NFR-001 violated: `dot-nexus up` took {boot_elapsed:?} (> 10s)"
    );

    // Unauthenticated protected endpoints MUST return 401 (`FR-001`, `NFR-005`).
    for path in ["/api/v1/rooms", "/api/v1/workers", "/api/v1/locks"] {
        let resp = client
            .get(format!("{}{path}", hub.base_url))
            .send()
            .await
            .expect("unauth request");
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::UNAUTHORIZED,
            "expected 401 for unauthenticated {path}"
        );
    }

    // Human login issues `HttpOnly; SameSite=Strict` session cookie.
    let login = client
        .post(format!("{}/api/v1/auth/login", hub.base_url))
        .json(&json!({ "token": admin_token }))
        .send()
        .await
        .expect("POST /api/v1/auth/login");
    assert_eq!(login.status(), reqwest::StatusCode::OK);
    let set_cookie = login
        .headers()
        .get(SET_COOKIE)
        .and_then(|v| v.to_str().ok())
        .expect("Set-Cookie header on login");
    assert!(set_cookie.contains("HttpOnly"));
    assert!(set_cookie.contains("SameSite=Strict"));

    // Embedded Web UI assets MUST contain zero external network URLs (`BR-005`, `FR-011`).
    #[cfg(feature = "embedded-ui")]
    {
        let mut all_findings = Vec::new();
        let index_resp = client
            .get(format!("{}/", hub.base_url))
            .send()
            .await
            .expect("GET /");
        assert_eq!(index_resp.status(), reqwest::StatusCode::OK);
        let index_html = index_resp.text().await.expect("index html");
        assert!(index_html.contains("<!doctype html") || index_html.contains("<!DOCTYPE html"));
        all_findings.extend(find_disallowed_external_urls("index.html", &index_html));

        for static_path in ["/manifest.webmanifest", "/sw.js"] {
            let resp = client
                .get(format!("{}{static_path}", hub.base_url))
                .send()
                .await
                .expect("GET static PWA asset");
            assert_eq!(
                resp.status(),
                reqwest::StatusCode::OK,
                "expected 200 for {static_path}"
            );
            let text = resp.text().await.expect("static text");
            all_findings.extend(find_disallowed_external_urls(static_path, &text));
        }

        let asset_paths = extract_asset_paths_from_html(&index_html);
        assert!(
            !asset_paths.is_empty(),
            "embedded index.html must reference bundled /assets/* files"
        );
        for asset_path in asset_paths {
            let resp = client
                .get(format!("{}{asset_path}", hub.base_url))
                .send()
                .await
                .expect("GET bundled asset");
            assert_eq!(
                resp.status(),
                reqwest::StatusCode::OK,
                "expected 200 for {asset_path}"
            );
            let text = resp.text().await.expect("asset body");
            all_findings.extend(find_disallowed_external_urls(&asset_path, &text));
        }

        assert!(
            all_findings.is_empty(),
            "BR-005 violated: disallowed external URLs found in embedded UI: {all_findings:#?}"
        );
    }

    // When compiled with `--no-default-features` (`T2`, `REQ-086 R4`), `/` must return the
    // documented JSON `404 ERR_NOT_FOUND` disabled-UI contract rather than embedded HTML.
    #[cfg(not(feature = "embedded-ui"))]
    {
        let disabled_resp = client
            .get(format!("{}/", hub.base_url))
            .send()
            .await
            .expect("GET / without embedded-ui");
        assert_eq!(disabled_resp.status(), reqwest::StatusCode::NOT_FOUND);
        let ct = disabled_resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        assert!(
            ct.starts_with("application/json"),
            "expected JSON content-type when embedded-ui is disabled; got {ct}"
        );
        let body: Value = disabled_resp.json().await.expect("disabled UI JSON");
        assert_eq!(body["error"]["code"], "ERR_NOT_FOUND");
        assert!(
            body["error"]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("embedded-ui"),
            "expected disabled embedded-ui error message; got {body}"
        );
    }

    // `dot-nexus status` CLI works against the running hub.
    let status_out = Command::new(BIN_PATH)
        .args(["status", "--hub", &hub.base_url, "--token", admin_token])
        .output()
        .expect("run dot-nexus status");
    assert!(
        status_out.status.success(),
        "dot-nexus status failed: {}",
        String::from_utf8_lossy(&status_out.stderr)
    );
}

// ---------------------------------------------------------------------------
// 2. NFR-002: Full offline v0.1 E2E (hub + generic agent + MCP + UI API + handoff + guardrails)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn nfr002_airgapped_v01_full_e2e_with_generic_adapter_and_mcp() {
    let tmp = TempDirGuard::new("dot-nexus-nfr002");
    let data_dir = tmp.path().join("hub-data");
    let wt_alpha = tmp.path().join("wt-alpha");
    let wt_beta = tmp.path().join("wt-beta");
    let bin_dir = tmp.path().join("mock-bin");
    std::fs::create_dir_all(&wt_alpha).expect("wt-alpha");
    std::fs::create_dir_all(&wt_beta).expect("wt-beta");
    std::fs::create_dir_all(&bin_dir).expect("bin-dir");
    let mock_script = write_cross_platform_generic_agent_script(&bin_dir, "generic-worker");

    let data_dir_str = data_dir.to_string_lossy().to_string();
    let hub = spawn_hub_cli(
        &[
            "hub",
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--data-dir",
            &data_dir_str,
            "--no-mdns",
        ],
        true,
    );
    let admin_token = hub.admin_token.as_deref().expect("admin token");
    let worker_token = hub.worker_token.as_deref().expect("worker token");

    // Start two real `dot-nexus agent` daemons using the air-gapped `generic-command` adapter.
    let _agent_alpha = ChildGuard(
        Command::new(BIN_PATH)
            .args([
                "agent",
                "--hub",
                &hub.base_url,
                "--token",
                worker_token,
                "--worker-id",
                "alpha",
                "--adapter",
                "generic-command",
                "--worktree",
                &wt_alpha.to_string_lossy(),
                "--adapter-bin",
                &mock_script.to_string_lossy(),
                "--generic-durable-sessions",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn alpha agent"),
    );
    let _agent_beta = ChildGuard(
        Command::new(BIN_PATH)
            .args([
                "agent",
                "--hub",
                &hub.base_url,
                "--token",
                worker_token,
                "--worker-id",
                "beta",
                "--adapter",
                "generic-command",
                "--worktree",
                &wt_beta.to_string_lossy(),
                "--adapter-bin",
                &mock_script.to_string_lossy(),
                "--generic-durable-sessions",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn beta agent"),
    );

    // Start a real `dot-nexus mcp` stdio process connected to the hub.
    let mut mcp_child = ChildGuard(
        Command::new(BIN_PATH)
            .args([
                "mcp",
                "--hub",
                &hub.base_url,
                "--token",
                worker_token,
                "--worker-id",
                "mcp-peer",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn mcp-peer"),
    );
    let mut mcp_stdin = mcp_child.0.stdin.take().expect("mcp stdin");
    let mut mcp_stdout = BufReader::new(mcp_child.0.stdout.take().expect("mcp stdout"));

    fn mcp_call(
        stdin: &mut std::process::ChildStdin,
        stdout: &mut BufReader<std::process::ChildStdout>,
        req: Value,
    ) -> Value {
        let line = serde_json::to_string(&req).expect("serialize mcp req");
        writeln!(stdin, "{line}").expect("write mcp stdin");
        stdin.flush().expect("flush mcp stdin");
        let mut resp_line = String::new();
        stdout.read_line(&mut resp_line).expect("read mcp stdout");
        serde_json::from_str(resp_line.trim()).expect("parse mcp jsonrpc response")
    }

    // MCP initialize handshake.
    let init_resp = mcp_call(
        &mut mcp_stdin,
        &mut mcp_stdout,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": { "name": "nfr002-e2e", "version": "0.1.0" }
            }
        }),
    );
    assert!(
        init_resp.get("result").is_some(),
        "MCP init failed: {init_resp}"
    );
    writeln!(
        mcp_stdin,
        "{}",
        json!({ "jsonrpc": "2.0", "method": "notifications/initialized" })
    )
    .expect("write initialized notification");
    mcp_stdin.flush().expect("flush initialized");

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("http client");

    // Wait for `alpha`, `beta`, and `mcp-peer` to register online (`FR-006`).
    wait_until(Duration::from_secs(10), || async {
        let Ok(resp) = client
            .get(format!("{}/api/v1/workers", hub.base_url))
            .bearer_auth(admin_token)
            .send()
            .await
        else {
            return false;
        };
        let Ok(list) = resp.json::<WorkerListResponse>().await else {
            return false;
        };
        ["alpha", "beta", "mcp-peer"].iter().all(|id| {
            list.workers
                .iter()
                .any(|w| w.worker_id == *id && w.status != nexus_protocol::WorkerStatus::Offline)
        })
    })
    .await;

    // 1. Create a room (`FR-002`).
    let room_resp = client
        .post(format!("{}/api/v1/rooms", hub.base_url))
        .bearer_auth(admin_token)
        .json(&CreateRoomRequest {
            name: "airgap-e2e".to_owned(),
            description: Some("Air-gapped v0.1 release gate room".to_owned()),
            turn_budget: Some(6),
        })
        .send()
        .await
        .expect("create room");
    assert_eq!(room_resp.status(), reqwest::StatusCode::CREATED);
    let room_json: Value = room_resp.json().await.expect("room json");
    let room_id = room_json["room_id"]
        .as_str()
        .expect("room_id string")
        .to_owned();

    // 2. Media upload + HTTP Range download + SVG XSS neutralization (`FR-003`, `NFR-005`).
    let payload_bytes = b"0123456789abcdef-airgap-payload";
    let form = reqwest::multipart::Form::new().part(
        "file",
        reqwest::multipart::Part::bytes(payload_bytes.to_vec())
            .file_name("telemetry.bin")
            .mime_str("application/octet-stream")
            .expect("mime"),
    );
    let up_resp = client
        .post(format!("{}/api/v1/rooms/{room_id}/files", hub.base_url))
        .bearer_auth(admin_token)
        .multipart(form)
        .send()
        .await
        .expect("upload binary");
    assert_eq!(up_resp.status(), reqwest::StatusCode::CREATED);
    let up_json: Value = up_resp.json().await.expect("upload json");
    let att_id = up_json["attachment_id"].as_str().expect("attachment_id");

    let range_resp = client
        .get(format!("{}/api/v1/files/{att_id}", hub.base_url))
        .bearer_auth(admin_token)
        .header(RANGE, "bytes=0-9")
        .send()
        .await
        .expect("range download");
    assert_eq!(range_resp.status(), reqwest::StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        range_resp.bytes().await.expect("range bytes").as_ref(),
        b"0123456789"
    );

    let svg_form = reqwest::multipart::Form::new().part(
        "file",
        reqwest::multipart::Part::bytes(
            b"<svg xmlns='http://www.w3.org/2000/svg'><script>alert(1)</script></svg>".to_vec(),
        )
        .file_name("evil.svg")
        .mime_str("image/svg+xml")
        .expect("svg mime"),
    );
    let svg_up = client
        .post(format!("{}/api/v1/rooms/{room_id}/files", hub.base_url))
        .bearer_auth(admin_token)
        .multipart(svg_form)
        .send()
        .await
        .expect("upload svg");
    assert_eq!(svg_up.status(), reqwest::StatusCode::CREATED);
    let svg_id = svg_up.json::<Value>().await.expect("svg json")["attachment_id"]
        .as_str()
        .expect("svg att id")
        .to_owned();
    let svg_dl = client
        .get(format!("{}/api/v1/files/{svg_id}", hub.base_url))
        .bearer_auth(admin_token)
        .send()
        .await
        .expect("download svg");
    assert_eq!(svg_dl.status(), reqwest::StatusCode::OK);
    let csp = svg_dl
        .headers()
        .get("content-security-policy")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    let disp = svg_dl
        .headers()
        .get("content-disposition")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    assert!(
        csp.contains("sandbox"),
        "SVG download must include sandbox CSP: {csp}"
    );
    assert!(
        disp.starts_with("attachment"),
        "SVG download must force attachment disposition: {disp}"
    );

    // 3. Shared resource lock + FIFO promotion via MCP (`FR-005`, `FR-007`).
    let acq_resp = mcp_call(
        &mut mcp_stdin,
        &mut mcp_stdout,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "acquire_lock",
                "arguments": {
                    "resource": "robot-rig",
                    "ttl_sec": 60,
                    "wait_timeout_sec": 0,
                    "reason": "e2e-test"
                }
            }
        }),
    );
    let acq_text = acq_resp["result"]["content"][0]["text"]
        .as_str()
        .expect("acquire_lock content text");
    let acq_payload: Value = serde_json::from_str(acq_text).expect("acquire_lock json");
    assert_eq!(acq_payload["status"], "acquired");
    let lease_id = acq_payload["lock"]["lease_id"]
        .as_u64()
        .expect("lock.lease_id");

    let locks_resp: LockListResponse = client
        .get(format!("{}/api/v1/locks", hub.base_url))
        .bearer_auth(admin_token)
        .send()
        .await
        .expect("list locks")
        .json()
        .await
        .expect("locks json");
    assert!(
        locks_resp
            .locks
            .iter()
            .any(|l| l.resource_name == "robot-rig" && l.owner_worker_id == "mcp-peer")
    );

    let rel_resp = mcp_call(
        &mut mcp_stdin,
        &mut mcp_stdout,
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "release_lock",
                "arguments": { "resource": "robot-rig", "lease_id": lease_id }
            }
        }),
    );
    assert!(
        rel_resp["result"]["isError"] != Value::Bool(true),
        "release_lock failed: {rel_resp}"
    );

    // 4. Mention `@alpha` -> real generic-command daemon replies -> recorded in `worker_runs` (`FR-008`, `FR-016`).
    let mention_resp = client
        .post(format!("{}/api/v1/rooms/{room_id}/messages", hub.base_url))
        .bearer_auth(admin_token)
        .json(&PostMessageRequest {
            body_md: "@alpha please confirm offline readiness.".to_owned(),
            thread_id: None,
            attachment_ids: Vec::new(),
        })
        .send()
        .await
        .expect("post mention");
    assert_eq!(mention_resp.status(), reqwest::StatusCode::CREATED);
    let mention_created: Value = mention_resp.json().await.expect("mention json");
    let mention_seq_id = mention_created["message"]["seq_id"]
        .as_i64()
        .or_else(|| mention_created["seq_id"].as_i64())
        .expect("mention seq_id");

    wait_until(Duration::from_secs(15), || async {
        let Ok(resp) = client
            .get(format!("{}/api/v1/workers/alpha/runs", hub.base_url))
            .bearer_auth(admin_token)
            .send()
            .await
        else {
            return false;
        };
        let Ok(page) = resp.json::<WorkerRunListResponse>().await else {
            return false;
        };
        page.runs.iter().any(|r| {
            r.room_id == room_id
                && r.trigger_message_seq_id == Some(mention_seq_id)
                && r.result_message_seq_id.is_some()
                && r.status == nexus_protocol::WorkerRunStatus::Succeeded
        })
    })
    .await;

    // 5. Blind `Parallel Ask` thread across `alpha` and `beta`: deterministically hold `alpha`
    //    behind a release gate file so `beta` finishes first (`status == "open"`), verify
    //    `BlindGuard` hides `beta`'s unrevealed answer from `mcp-peer`, then release `alpha`
    //    and verify reveal of both answers (`FR-014`, `REQ-086 R3`, `REQ-087 R5`).
    let blind_gate_file = wt_alpha.join("blind_release.gate");
    let _ = std::fs::remove_file(&blind_gate_file);
    let thread_resp = client
        .post(format!("{}/api/v1/rooms/{room_id}/threads", hub.base_url))
        .bearer_auth(admin_token)
        .json(&CreateThreadRequest {
            debate: Default::default(),
            kind: ThreadKind::ParallelAsk,
            prompt_md: "BLIND_HOLD_ALPHA: Independently report your offline status.".to_owned(),
            participant_worker_ids: Some(vec!["alpha".to_owned(), "beta".to_owned()]),
            blind_mode: Some(true),
            max_turns: None,
            require_plan_approval: None,
        })
        .send()
        .await
        .expect("create parallel ask");
    assert_eq!(thread_resp.status(), reqwest::StatusCode::CREATED);
    let created_thread: CreateThreadResponse = thread_resp.json().await.expect("thread json");
    let thread_id = created_thread.thread.summary.thread_id;

    // Wait until fast worker `beta` completes while `alpha` is held at `blind_release.gate`,
    // and assert `BlindGuard` hides `beta`'s unrevealed answer from another worker (`mcp-peer`).
    wait_until(Duration::from_secs(15), || async {
        let Ok(resp) = client
            .get(format!("{}/api/v1/workers/beta/runs", hub.base_url))
            .bearer_auth(admin_token)
            .send()
            .await
        else {
            return false;
        };
        let Ok(page) = resp.json::<WorkerRunListResponse>().await else {
            return false;
        };
        page.runs.iter().any(|r| {
            r.room_id == room_id
                && r.thread_id.as_deref() == Some(thread_id.as_str())
                && r.result_message_seq_id.is_some()
                && r.status == nexus_protocol::WorkerRunStatus::Succeeded
        })
    })
    .await;

    let mid_read = mcp_call(
        &mut mcp_stdin,
        &mut mcp_stdout,
        json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "read_thread",
                "arguments": { "thread_id": thread_id }
            }
        }),
    );
    let mid_text = mid_read["result"]["content"][0]["text"]
        .as_str()
        .expect("read_thread content text");
    let mid_detail: Value = serde_json::from_str(mid_text).expect("read_thread json");
    if mid_detail["thread"]["status"].as_str() == Some("open") {
        let leaked_worker_msgs = mid_detail["messages"]
            .as_array()
            .map(|arr| arr.iter().filter(|m| m["sender_type"] == "worker").count())
            .unwrap_or(0);
        assert_eq!(
            leaked_worker_msgs, 0,
            "BlindGuard violation: unrevealed parallel_ask worker answer leaked to mcp-peer while status=open: {mid_detail}"
        );
    } else {
        panic!(
            "expected blind thread to still be open while alpha is held at release gate; got: {mid_detail}"
        );
    }

    // Release `alpha` deterministically now that pre-reveal blind isolation has been verified.
    std::fs::write(&blind_gate_file, b"release\n").expect("write blind_release.gate");

    wait_until(Duration::from_secs(20), || async {
        let Ok(resp) = client
            .get(format!("{}/api/v1/threads/{thread_id}", hub.base_url))
            .bearer_auth(admin_token)
            .send()
            .await
        else {
            return false;
        };
        let Ok(detail) = resp.json::<Value>().await else {
            return false;
        };
        let status = detail["thread"]["status"].as_str().unwrap_or_default();
        let answers = detail["messages"]
            .as_array()
            .map(|arr| arr.iter().filter(|m| m["sender_type"] == "worker").count())
            .unwrap_or(0);
        status == "completed" && answers >= 2
    })
    .await;

    // 6. Manual two-phase context handoff advances `alpha` generation 1 -> 2 (`FR-009`).
    let handoff_resp = client
        .post(format!("{}/api/v1/workers/alpha/handoff", hub.base_url))
        .bearer_auth(admin_token)
        .json(&json!({ "reason": "v0.1 release gate manual handoff" }))
        .send()
        .await
        .expect("POST /api/v1/workers/alpha/handoff");
    assert!(
        handoff_resp.status().is_success(),
        "manual handoff failed: status={} body={}",
        handoff_resp.status(),
        handoff_resp.text().await.unwrap_or_default()
    );

    wait_until(Duration::from_secs(15), || async {
        let Ok(resp) = client
            .get(format!("{}/api/v1/workers", hub.base_url))
            .bearer_auth(admin_token)
            .send()
            .await
        else {
            return false;
        };
        let Ok(list) = resp.json::<WorkerListResponse>().await else {
            return false;
        };
        list.workers
            .iter()
            .any(|w| w.worker_id == "alpha" && w.active_generation >= 2)
    })
    .await;

    // 7. Global Kill Switch & Resume via Admin CLI (`FR-010`) + Worker `403` RBAC (`BR-007`).
    let kill_out = Command::new(BIN_PATH)
        .args([
            "admin",
            "kill",
            "--hub",
            &hub.base_url,
            "--token",
            admin_token,
            "--scope",
            "global",
            "--reason",
            "v0.1 release gate drill",
        ])
        .output()
        .expect("run admin kill");
    assert!(kill_out.status.success());

    let resume_out = Command::new(BIN_PATH)
        .args([
            "admin",
            "resume",
            "--hub",
            &hub.base_url,
            "--token",
            admin_token,
            "--scope",
            "global",
        ])
        .output()
        .expect("run admin resume");
    assert!(resume_out.status.success());

    // Worker registration token cannot invoke Admin routes (`401`/`403` never `2xx`).
    let worker_admin_try = client
        .post(format!("{}/api/v1/admin/kill-switch", hub.base_url))
        .bearer_auth(worker_token)
        .json(&json!({ "scope": "global", "reason": "unauthorized" }))
        .send()
        .await
        .expect("worker admin attempt");
    assert!(
        matches!(
            worker_admin_try.status(),
            reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
        ),
        "worker token must never access admin route; got {}",
        worker_admin_try.status()
    );

    drop(mcp_stdin);
}

// ---------------------------------------------------------------------------
// 3. NFR-003: Hub sustains >= 20 concurrent workers (24 simultaneous WS workers)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn nfr003_hub_handles_24_concurrent_workers_reliably() {
    let tmp = TempDirGuard::new("dot-nexus-nfr003");
    let data_dir = tmp.path().join(".nexus");
    let data_dir_str = data_dir.to_string_lossy().to_string();

    let hub = spawn_hub_cli(
        &[
            "hub",
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--data-dir",
            &data_dir_str,
            "--no-mdns",
        ],
        true,
    );
    let admin_token = hub.admin_token.as_deref().expect("admin token");
    let worker_token = hub.worker_token.as_deref().expect("worker token");
    let ws_base = hub.base_url.replacen("http://", "ws://", 1);

    const WORKER_COUNT: usize = 24;
    let mut sockets = Vec::with_capacity(WORKER_COUNT);

    for idx in 0..WORKER_COUNT {
        let worker_id = format!("scale-w-{idx:02}");
        let mut req = format!("{ws_base}/ws/worker")
            .into_client_request()
            .expect("ws request");
        req.headers_mut().insert(
            "Authorization",
            format!("Bearer {worker_token}")
                .parse()
                .expect("auth header"),
        );
        let (mut ws, _) = connect_async(req)
            .await
            .unwrap_or_else(|e| panic!("worker {worker_id} ws connect failed: {e}"));

        let reg = WorkerClientFrame::Register(WorkerRegisterPayload {
            worker_id: worker_id.clone(),
            display_name: format!("Scale Worker {idx:02}"),
            mode: nexus_protocol::WorkerMode::Daemon,
            adapter_kind: AdapterKind::GenericCommand,
            model_id: "mock-local".to_owned(),
            supports_readonly_plan: false,
            host_name: "scale-host".to_owned(),
            os_arch: format!("{}/{}", std::env::consts::OS, std::env::consts::ARCH),
            worktree_path: Some(format!("/tmp/{worker_id}")),
            instance_id: format!("inst-{worker_id}"),
            takeover_ticket: None,
            active_run_ids: Vec::new(),
        });
        ws.send(WsMessage::Text(
            serde_json::to_string(&reg)
                .expect("serialize register")
                .into(),
        ))
        .await
        .expect("send register");

        // Wait for `worker.registered` ack on this socket.
        let ack_text = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(Ok(msg)) = ws.next().await {
                if let WsMessage::Text(txt) = msg {
                    return txt.to_string();
                }
            }
            panic!("worker {worker_id} socket closed before registered ack");
        })
        .await
        .expect("registered ack timeout");
        assert!(
            ack_text.contains("worker.registered"),
            "unexpected worker ws frame for {worker_id}: {ack_text}"
        );
        sockets.push(ws);
    }

    let client = reqwest::Client::new();
    let list: WorkerListResponse = client
        .get(format!("{}/api/v1/workers", hub.base_url))
        .bearer_auth(admin_token)
        .send()
        .await
        .expect("GET /api/v1/workers")
        .json()
        .await
        .expect("parse workers");

    let online_count = list
        .workers
        .iter()
        .filter(|w| {
            w.worker_id.starts_with("scale-w-") && w.status != nexus_protocol::WorkerStatus::Offline
        })
        .count();
    assert_eq!(
        online_count, WORKER_COUNT,
        "NFR-003 violated: expected {WORKER_COUNT} concurrent online workers, got {online_count}"
    );

    drop(sockets);
}

// ---------------------------------------------------------------------------
// 4. NFR-005 (REQ-003 R7 & R9): Auto-TLS + `export-ca` -> CA-trusted HTTPS/WSS + Tier 2 ACLs
// ---------------------------------------------------------------------------

#[tokio::test]
async fn nfr005_non_loopback_auto_tls_export_ca_trusted_https_wss_login_and_tier2_acl() {
    ensure_rustls_provider();
    let tmp = TempDirGuard::new("dot-nexus-nfr005");
    let data_dir = tmp.path().join(".nexus");
    let data_dir_str = data_dir.to_string_lossy().to_string();
    let exported_ca_path = tmp.path().join("exported-ca.pem");

    // Non-loopback default `0.0.0.0` automatically enables `rcgen` local CA + HTTPS/WSS (`ADR-002`).
    let hub = spawn_hub_cli(
        &[
            "hub",
            "--host",
            "0.0.0.0",
            "--port",
            "0",
            "--data-dir",
            &data_dir_str,
            "--no-mdns",
        ],
        true,
    );
    assert!(
        hub.base_url.starts_with("https://"),
        "non-loopback hub must bind HTTPS automatically; got {}",
        hub.base_url
    );
    assert!(
        hub.tls_pin.is_some(),
        "TLS startup banner must print SHA-256 --tls-pin"
    );
    let admin_token = hub.admin_token.as_deref().expect("admin token");

    // 1. Host-local `dot-nexus admin tls export-ca` exports local CA PEM (`REQ-003 R9`, `REQ-004 R7`).
    let export_out = Command::new(BIN_PATH)
        .args([
            "admin",
            "tls",
            "export-ca",
            "--data-dir",
            &data_dir_str,
            "--out",
            &exported_ca_path.to_string_lossy(),
        ])
        .output()
        .expect("run admin tls export-ca");
    assert!(
        export_out.status.success(),
        "export-ca failed: {}",
        String::from_utf8_lossy(&export_out.stderr)
    );
    let ca_pem_bytes = std::fs::read(&exported_ca_path).expect("read exported ca.pem");
    assert!(
        std::str::from_utf8(&ca_pem_bytes)
            .expect("utf8 ca")
            .contains("BEGIN CERTIFICATE")
    );

    // 2. Untrusted HTTPS client (without local CA) MUST fail TLS verification.
    let untrusted_client = reqwest::Client::builder()
        .use_rustls_tls()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("untrusted client");
    assert!(
        untrusted_client
            .get(format!("{}/api/v1/health", hub.base_url))
            .send()
            .await
            .is_err(),
        "untrusted HTTPS client without exported CA must fail certificate verification"
    );

    // 3. Client trusting the exported CA succeeds on HTTPS login with `Secure; HttpOnly; SameSite=Strict` cookie.
    let ca_cert = reqwest::Certificate::from_pem(&ca_pem_bytes).expect("parse reqwest ca cert");
    let trusted_client = reqwest::Client::builder()
        .use_rustls_tls()
        .add_root_certificate(ca_cert)
        .timeout(Duration::from_secs(5))
        .build()
        .expect("trusted client");

    let login = trusted_client
        .post(format!("{}/api/v1/auth/login", hub.base_url))
        .json(&json!({ "token": admin_token }))
        .send()
        .await
        .expect("trusted HTTPS login");
    assert_eq!(login.status(), reqwest::StatusCode::OK);
    let set_cookie = login
        .headers()
        .get(SET_COOKIE)
        .and_then(|v| v.to_str().ok())
        .expect("Set-Cookie header on HTTPS login")
        .to_owned();
    assert!(
        set_cookie.contains("Secure"),
        "HTTPS login cookie must set Secure attribute: {set_cookie}"
    );
    assert!(set_cookie.contains("HttpOnly"));
    assert!(set_cookie.contains("SameSite=Strict"));
    let cookie_pair = set_cookie
        .split(';')
        .next()
        .expect("cookie pair")
        .trim()
        .to_owned();

    // 4. CA-trusted `WSS /ws/ui` login receives `snapshot.init` (`REQ-003 R9`).
    let mut root_store = rustls::RootCertStore::empty();
    let mut ca_cursor = std::io::Cursor::new(&ca_pem_bytes);
    let parsed_certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut ca_cursor)
        .collect::<Result<Vec<_>, _>>()
        .expect("parse rustls ca certs");
    for cert in parsed_certs {
        root_store.add(cert).expect("add ca to root store");
    }
    let tls_client_cfg = rustls::ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_no_client_auth();

    let wss_url = format!("{}/ws/ui", hub.base_url.replacen("https://", "wss://", 1));
    let mut ws_req = wss_url.into_client_request().expect("wss request");
    ws_req
        .headers_mut()
        .insert(COOKIE, cookie_pair.parse().expect("cookie header"));
    ws_req
        .headers_mut()
        .insert("Origin", hub.base_url.parse().expect("origin header"));

    let (mut wss, _) = connect_async_tls_with_config(
        ws_req,
        None,
        false,
        Some(Connector::Rustls(Arc::new(tls_client_cfg))),
    )
    .await
    .expect("CA-trusted WSS /ws/ui handshake must succeed");

    let first_frame = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(Ok(msg)) = wss.next().await {
            if let WsMessage::Text(txt) = msg {
                return txt.to_string();
            }
        }
        panic!("WSS closed before snapshot.init");
    })
    .await
    .expect("WSS snapshot.init timeout");
    assert!(
        first_frame.contains("snapshot.init"),
        "expected snapshot.init over CA-trusted WSS, got: {first_frame}"
    );
    let _ = wss.close(None).await;

    // 5. Tier 2 OS owner-only permissions on `.nexus/`, `tls/`, `nexus.db`, `auth.json`, and keys (`NFR-005`, `R7`).
    for protected_path in [
        data_dir.clone(),
        data_dir.join("tls"),
        data_dir.join("nexus.db"),
        data_dir.join("auth.json"),
        data_dir.join("tls").join("key.pem"),
        data_dir.join("tls").join("ca-key.pem"),
    ] {
        verify_owner_only_path(&protected_path).unwrap_or_else(|err| {
            panic!(
                "Tier 2 owner-only ACL check failed for '{}': {err}",
                protected_path.display()
            )
        });
    }
}

// ---------------------------------------------------------------------------
// 5. NFR-006: Forced kill + restart preserves WAL data and clears expired locks/waiters
// ---------------------------------------------------------------------------

#[tokio::test]
async fn nfr006_forced_kill_and_restart_preserves_wal_and_clears_expired_locks_and_orphan_waiters()
{
    let tmp = TempDirGuard::new("dot-nexus-nfr006");
    let data_dir = tmp.path().join(".nexus");
    let data_dir_str = data_dir.to_string_lossy().to_string();

    let mut hub1 = spawn_hub_cli(
        &[
            "hub",
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--data-dir",
            &data_dir_str,
            "--no-mdns",
        ],
        true,
    );
    let admin_token = hub1.admin_token.clone().expect("admin token");
    let worker_token = hub1.worker_token.clone().expect("worker token");
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("http client");

    // Create a room, message, and attachment before forced kill.
    let room_json: Value = client
        .post(format!("{}/api/v1/rooms", hub1.base_url))
        .bearer_auth(&admin_token)
        .json(&CreateRoomRequest {
            name: "wal-recovery".to_owned(),
            description: Some("NFR-006 crash recovery test".to_owned()),
            turn_budget: Some(6),
        })
        .send()
        .await
        .expect("create room")
        .json()
        .await
        .expect("room json");
    let room_id = room_json["room_id"].as_str().expect("room_id").to_owned();

    let msg_resp = client
        .post(format!("{}/api/v1/rooms/{room_id}/messages", hub1.base_url))
        .bearer_auth(&admin_token)
        .json(&PostMessageRequest {
            body_md: "Persisted WAL message before abrupt SIGKILL.".to_owned(),
            thread_id: None,
            attachment_ids: Vec::new(),
        })
        .send()
        .await
        .expect("post message");
    assert_eq!(msg_resp.status(), reqwest::StatusCode::CREATED);

    let file_payload = b"crash-safe-attachment-bytes-nfr006";
    let up_json: Value = client
        .post(format!("{}/api/v1/rooms/{room_id}/files", hub1.base_url))
        .bearer_auth(&admin_token)
        .multipart(
            reqwest::multipart::Form::new().part(
                "file",
                reqwest::multipart::Part::bytes(file_payload.to_vec())
                    .file_name("wal-check.txt")
                    .mime_str("text/plain")
                    .expect("mime"),
            ),
        )
        .send()
        .await
        .expect("upload file")
        .json()
        .await
        .expect("upload json");
    let att_id = up_json["attachment_id"]
        .as_str()
        .expect("attachment_id")
        .to_owned();

    // Connect two WS workers: holder acquires a minimum-TTL (10s) lock; waiter enters FIFO queue.
    let ws_base = hub1.base_url.replacen("http://", "ws://", 1);
    let connect_worker = |worker_id: &str| {
        let ws_url = format!("{ws_base}/ws/worker");
        let token = worker_token.clone();
        let wid = worker_id.to_owned();
        async move {
            let mut req = ws_url.into_client_request().expect("ws req");
            req.headers_mut().insert(
                "Authorization",
                format!("Bearer {token}").parse().expect("hdr"),
            );
            let (mut ws, _) = connect_async(req).await.expect("ws connect");
            let reg = WorkerClientFrame::Register(WorkerRegisterPayload {
                worker_id: wid.clone(),
                display_name: wid.clone(),
                mode: nexus_protocol::WorkerMode::Daemon,
                adapter_kind: AdapterKind::GenericCommand,
                model_id: "mock-local".to_owned(),
                supports_readonly_plan: false,
                host_name: "recovery-host".to_owned(),
                os_arch: "test".to_owned(),
                worktree_path: Some("/tmp/wt".to_owned()),
                instance_id: format!("inst-{wid}"),
                takeover_ticket: None,
                active_run_ids: Vec::new(),
            });
            ws.send(WsMessage::Text(
                serde_json::to_string(&reg).expect("ser").into(),
            ))
            .await
            .expect("send reg");
            let ack = tokio::time::timeout(Duration::from_secs(5), async {
                while let Some(Ok(msg)) = ws.next().await {
                    if let WsMessage::Text(txt) = msg {
                        return txt.to_string();
                    }
                }
                panic!("ws closed");
            })
            .await
            .expect("ack");
            let v: Value = serde_json::from_str(&ack).expect("parse ack");
            let conn_token = v["payload"]["conn_token"]
                .as_str()
                .expect("conn_token")
                .to_owned();
            (ws, conn_token)
        }
    };

    let (_ws_holder, holder_conn_tok) = connect_worker("lock-holder").await;
    let (_ws_waiter, waiter_conn_tok) = connect_worker("lock-waiter").await;

    let acq1 = client
        .post(format!("{}/api/v1/locks/crash-rig/acquire", hub1.base_url))
        .bearer_auth(&holder_conn_tok)
        .json(&json!({ "ttl_sec": 10, "wait_timeout_sec": 0 }))
        .send()
        .await
        .expect("holder acquire");
    assert_eq!(acq1.status(), reqwest::StatusCode::OK);
    let acq1_json: Value = acq1.json().await.expect("holder acquire json");
    assert_eq!(acq1_json["status"], "acquired");
    let crash_lease_id = acq1_json["lock"]["lease_id"]
        .as_i64()
        .expect("holder lease_id");

    let acq2 = client
        .post(format!("{}/api/v1/locks/crash-rig/acquire", hub1.base_url))
        .bearer_auth(&waiter_conn_tok)
        .json(&json!({ "ttl_sec": 60, "wait_timeout_sec": 0 }))
        .send()
        .await
        .expect("waiter queue");
    assert_eq!(acq2.status(), reqwest::StatusCode::OK);
    let acq2_json: Value = acq2.json().await.expect("waiter queue json");
    assert_eq!(acq2_json["status"], "queued");

    // Verify both the active lock and FIFO waiter exist BEFORE simulating power loss (`REQ-086 R5`).
    let pre_kill_locks: LockListResponse = client
        .get(format!("{}/api/v1/locks", hub1.base_url))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("list locks before kill")
        .json()
        .await
        .expect("pre-kill locks json");
    assert!(
        pre_kill_locks
            .locks
            .iter()
            .any(|l| l.resource_name == "crash-rig" && l.owner_worker_id == "lock-holder"),
        "active lock must exist before kill: {:?}",
        pre_kill_locks.locks
    );
    assert!(
        pre_kill_locks
            .waiters
            .iter()
            .any(|w| w.resource_name == "crash-rig" && w.worker_id == "lock-waiter"),
        "FIFO waiter must exist before kill: {:?}",
        pre_kill_locks.waiters
    );

    // Abruptly terminate the hub process (`SIGKILL` / `TerminateProcess`) to simulate power loss.
    hub1._guard.0.kill().expect("force kill hub1");
    let _ = hub1._guard.0.wait();
    drop(_ws_holder);
    drop(_ws_waiter);

    // Wait past the 10-second lock TTL so boot recovery must sweep both the expired lock and orphan waiter.
    tokio::time::sleep(Duration::from_secs(11)).await;

    // Restart hub on the exact same `--data-dir`.
    let mut hub2 = spawn_hub_cli(
        &[
            "hub",
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--data-dir",
            &data_dir_str,
            "--no-mdns",
        ],
        false,
    );

    // 0. Assert the structured boot-recovery log line emitted BEFORE `spawn_expiry_sweeper`
    //    recorded `expired_locks=1` and `cleared_waiters=1` (`REQ-087 R3`), proving cleanup was
    //    performed by `recover_on_boot` itself rather than the periodic sweeper.
    {
        let stdout_snapshot = hub2.stdout_lines.join("\n");
        let recovery_line = hub2
            .stdout_lines
            .iter()
            .find(|l| l.contains("completed SQLite boot recovery"))
            .unwrap_or_else(|| {
                panic!("missing boot recovery structured log in hub2 stdout:\n{stdout_snapshot}")
            });
        assert!(
            recovery_line.contains("expired_locks=1"),
            "boot recovery log must report expired_locks=1; got: {recovery_line}"
        );
        assert!(
            recovery_line.contains("cleared_waiters=1"),
            "boot recovery log must report cleared_waiters=1; got: {recovery_line}"
        );
    }

    // BEFORE calling `GET /api/v1/locks` (which itself runs `sweep_expired_in_tx`), query the
    // SQLite WAL database read-only to prove `recover_on_boot` itself cleared the expired lock,
    // marked its lease `expired`, and purged all orphaned FIFO waiters (`REQ-086 R5`).
    {
        let ro_conn = rusqlite::Connection::open_with_flags(
            data_dir.join("nexus.db"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .expect("open nexus.db read-only after restart");
        let remaining_locks: i64 = ro_conn
            .query_row("SELECT COUNT(*) FROM locks", [], |r| r.get(0))
            .expect("count locks");
        let remaining_waiters: i64 = ro_conn
            .query_row("SELECT COUNT(*) FROM lock_waiters", [], |r| r.get(0))
            .expect("count lock_waiters");
        let lease_status: String = ro_conn
            .query_row(
                "SELECT status FROM lock_leases WHERE lease_id = ?1",
                [crash_lease_id],
                |r| r.get(0),
            )
            .expect("query lock_leases status");
        assert_eq!(
            remaining_locks, 0,
            "recover_on_boot itself must clear expired locks before any API call"
        );
        assert_eq!(
            remaining_waiters, 0,
            "recover_on_boot itself must clear orphaned FIFO waiters before any API call"
        );
        assert_eq!(
            lease_status, "expired",
            "expired lock lease history must be marked 'expired' by recover_on_boot"
        );
    }

    // A restarted hub can reuse the previous port. Open a fresh connection pool and confirm HTTP
    // readiness after the direct SQLite checks, before testing any of the recovered APIs.
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(5))
        .build()
        .expect("restart HTTP client");
    let health_url = format!("{}/api/v1/health", hub2.base_url);
    let ready_by = Instant::now() + Duration::from_secs(3);
    let health_body = loop {
        if let Some(status) = hub2._guard.0.try_wait().expect("poll restarted hub status") {
            panic!(
                "restarted hub at {} exited with {status} (previous address {})",
                hub2.base_url, hub1.base_url
            );
        }
        let remaining = ready_by.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "restart health check expired at {health_url}"
        );
        let response = async {
            let response = client
                .get(&health_url)
                .timeout(remaining.min(Duration::from_millis(250)))
                .send()
                .await?;
            assert_eq!(
                response.status(),
                reqwest::StatusCode::OK,
                "restarted hub health status"
            );
            response.bytes().await
        }
        .await;
        match response {
            Ok(body) => break body,
            Err(err) => {
                let remaining = ready_by.saturating_duration_since(Instant::now());
                assert!(
                    !remaining.is_zero(),
                    "restart health check failed at {health_url} (previous address {}): {err:#}",
                    hub1.base_url
                );
                tokio::time::sleep(remaining.min(Duration::from_millis(25))).await;
            }
        }
    };
    let health: HealthResponse =
        serde_json::from_slice(&health_body).expect("restarted hub health response");
    assert_eq!(health.status, "ok");

    // 1. Committed room, message, and attachment survived intact.
    let rooms: RoomListResponse = client
        .get(format!("{}/api/v1/rooms", hub2.base_url))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("list rooms after restart")
        .json()
        .await
        .expect("rooms json");
    assert!(rooms.rooms.iter().any(|r| r.room_id == room_id));

    let msgs: Value = client
        .get(format!("{}/api/v1/rooms/{room_id}/messages", hub2.base_url))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("list messages after restart")
        .json()
        .await
        .expect("msgs json");
    assert!(
        msgs["messages"]
            .as_array()
            .expect("messages array")
            .iter()
            .any(|m| {
                m["body_md"]
                    .as_str()
                    .unwrap_or_default()
                    .contains("Persisted WAL message before abrupt SIGKILL.")
            }),
        "WAL committed message lost after abrupt kill"
    );

    let dl = client
        .get(format!("{}/api/v1/files/{att_id}", hub2.base_url))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("download file after restart");
    assert_eq!(dl.status(), reqwest::StatusCode::OK);
    assert_eq!(dl.bytes().await.expect("dl bytes").as_ref(), file_payload);

    // 2. Expired lock and orphaned FIFO waiter are both empty in the API response (`NFR-006`, `REQ-086 R5`).
    let locks: LockListResponse = client
        .get(format!("{}/api/v1/locks", hub2.base_url))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("list locks after restart")
        .json()
        .await
        .expect("locks json");
    assert!(
        locks.locks.is_empty(),
        "expired lock must be cleared on boot recovery; remaining: {:?}",
        locks.locks
    );
    assert!(
        locks.waiters.is_empty(),
        "orphaned FIFO waiter must be cleared on boot recovery; remaining: {:?}",
        locks.waiters
    );
}

// ---------------------------------------------------------------------------
// 6. REQ-086 R1: Auto-TLS initialization/renewal happens strictly AFTER `.nexus.lock` ownership
// ---------------------------------------------------------------------------

#[tokio::test]
async fn r1_non_loopback_second_hub_does_not_mutate_tls_and_concurrent_first_boot_produces_consistent_ca()
 {
    let tmp = TempDirGuard::new("dot-nexus-r1-tls-lock");

    // Part A: An active loopback hub owns `data_dir_a` (no `.nexus/tls` directory exists).
    // A second non-loopback hub pointing at the same `--data-dir` MUST fail on `.nexus.lock`
    // BEFORE creating or mutating `.nexus/tls`, leaving the first hub healthy.
    let data_dir_a = tmp.path().join("hub-a");
    let data_dir_a_str = data_dir_a.to_string_lossy().to_string();
    let hub_a = spawn_hub_cli(
        &[
            "hub",
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--data-dir",
            &data_dir_a_str,
            "--no-mdns",
        ],
        true,
    );
    assert!(
        !data_dir_a.join("tls").exists(),
        "loopback hub must not have auto-TLS directory"
    );

    let contender_out = Command::new(BIN_PATH)
        .args([
            "hub",
            "--host",
            "0.0.0.0",
            "--port",
            "0",
            "--data-dir",
            &data_dir_a_str,
            "--no-mdns",
        ])
        .output()
        .expect("run contending non-loopback hub");
    assert!(
        !contender_out.status.success(),
        "second non-loopback hub must be rejected while first hub holds .nexus.lock"
    );
    assert!(
        !data_dir_a.join("tls").exists(),
        "rejected second non-loopback hub must NEVER create or mutate .nexus/tls before acquiring .nexus.lock"
    );

    let plain_client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("plain client");
    let health = plain_client
        .get(format!("{}/api/v1/health", hub_a.base_url))
        .send()
        .await
        .expect("first hub remains healthy");
    assert_eq!(health.status(), reqwest::StatusCode::OK);
    drop(hub_a);

    // Part B: Two concurrent first-boot non-loopback hubs race on a fresh `--data-dir`.
    // Exactly one wins `.nexus.lock` and initializes `.nexus/tls` atomically; the loser fails.
    // Restarting after exporting the winner's CA must allow full CA-trusted HTTPS + WSS login.
    let data_dir_b = tmp.path().join("hub-b");
    let data_dir_b_str = data_dir_b.to_string_lossy().to_string();

    let spawn_racer = |dir: String| {
        std::thread::spawn(move || {
            let mut child = Command::new(BIN_PATH)
                .args([
                    "hub",
                    "--host",
                    "0.0.0.0",
                    "--port",
                    "0",
                    "--data-dir",
                    &dir,
                    "--no-mdns",
                ])
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .expect("spawn racing non-loopback hub");
            let stdout = child.stdout.take().expect("stdout");
            let stderr = child.stderr.take().expect("stderr");
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stderr);
                let mut line = String::new();
                while reader.read_line(&mut line).unwrap_or(0) > 0 {
                    line.clear();
                }
            });
            let (tx, rx) = std::sync::mpsc::channel::<String>();
            std::thread::spawn(move || {
                let reader = BufReader::new(stdout);
                for line in reader.lines().map_while(Result::ok) {
                    let _ = tx.send(line);
                }
            });

            let deadline = Instant::now() + Duration::from_secs(12);
            let mut base_url: Option<String> = None;
            let mut admin_token: Option<String> = None;
            let mut expect_admin = false;
            while Instant::now() < deadline {
                if let Ok(line) = rx.recv_timeout(Duration::from_millis(50)) {
                    if expect_admin {
                        expect_admin = false;
                        admin_token = Some(line.trim().to_owned());
                    } else if let Some(idx) = line.find(" listening on ") {
                        let raw = line[idx + " listening on ".len()..].trim();
                        base_url = Some(raw.replace("://0.0.0.0:", "://127.0.0.1:"));
                    } else if line.starts_with("Initial Admin token (") {
                        expect_admin = true;
                    }
                    if let (Some(u), Some(tok)) = (base_url.as_ref(), admin_token.as_ref()) {
                        let u = u.clone();
                        let tok = tok.clone();
                        std::thread::spawn(move || while rx.recv().is_ok() {});
                        return Ok((ChildGuard(child), u, tok));
                    }
                }
                if let Ok(Some(status)) = child.try_wait() {
                    return Err(format!("racer exited early with status {status}"));
                }
            }
            let _ = child.kill();
            let _ = child.wait();
            Err("racer timed out before printing startup banner".to_owned())
        })
    };

    let t1 = spawn_racer(data_dir_b_str.clone());
    let t2 = spawn_racer(data_dir_b_str.clone());
    let r1 = t1.join().expect("join racer 1");
    let r2 = t2.join().expect("join racer 2");

    let (mut winner_guard, _winner_url, admin_token) = match (r1, r2) {
        (Ok(w), Err(_)) | (Err(_), Ok(w)) => w,
        (Ok(_), Ok(_)) => panic!("both concurrent hubs succeeded on the same --data-dir"),
        (Err(e1), Err(e2)) => {
            panic!("neither concurrent hub won .nexus.lock: r1={e1}; r2={e2}")
        }
    };

    // Export the winner's CA, stop the winner cleanly, and restart a fresh non-loopback hub.
    let exported_ca_path = tmp.path().join("r1-winner-ca.pem");
    let export_out = Command::new(BIN_PATH)
        .args([
            "admin",
            "tls",
            "export-ca",
            "--data-dir",
            &data_dir_b_str,
            "--out",
            &exported_ca_path.to_string_lossy(),
        ])
        .output()
        .expect("export winner CA");
    assert!(
        export_out.status.success(),
        "export-ca failed: {}",
        String::from_utf8_lossy(&export_out.stderr)
    );
    let ca_pem_bytes = std::fs::read(&exported_ca_path).expect("read exported winner CA");

    let _ = winner_guard.0.kill();
    let _ = winner_guard.0.wait();
    drop(winner_guard);

    let restarted = spawn_hub_cli(
        &[
            "hub",
            "--host",
            "0.0.0.0",
            "--port",
            "0",
            "--data-dir",
            &data_dir_b_str,
            "--no-mdns",
        ],
        false,
    );
    assert!(restarted.base_url.starts_with("https://"));

    let ca_cert = reqwest::Certificate::from_pem(&ca_pem_bytes).expect("parse reqwest ca cert");
    let trusted_client = reqwest::Client::builder()
        .use_rustls_tls()
        .add_root_certificate(ca_cert)
        .timeout(Duration::from_secs(5))
        .build()
        .expect("trusted client");
    let login = trusted_client
        .post(format!("{}/api/v1/auth/login", restarted.base_url))
        .json(&json!({ "token": admin_token }))
        .send()
        .await
        .expect("HTTPS login after restart using winner CA");
    assert_eq!(login.status(), reqwest::StatusCode::OK);
    let set_cookie = login
        .headers()
        .get(SET_COOKIE)
        .and_then(|v| v.to_str().ok())
        .expect("Set-Cookie header")
        .to_owned();
    assert!(set_cookie.contains("Secure"));
    let cookie_pair = set_cookie
        .split(';')
        .next()
        .expect("cookie pair")
        .trim()
        .to_owned();

    let mut root_store = rustls::RootCertStore::empty();
    let mut ca_cursor = std::io::Cursor::new(&ca_pem_bytes);
    for cert in rustls_pemfile::certs(&mut ca_cursor)
        .collect::<Result<Vec<_>, _>>()
        .expect("parse rustls ca certs")
    {
        root_store.add(cert).expect("add ca to root store");
    }
    let tls_client_cfg = rustls::ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_no_client_auth();
    let wss_url = format!(
        "{}/ws/ui",
        restarted.base_url.replacen("https://", "wss://", 1)
    );
    let mut ws_req = wss_url.into_client_request().expect("wss request");
    ws_req
        .headers_mut()
        .insert(COOKIE, cookie_pair.parse().expect("cookie header"));
    ws_req
        .headers_mut()
        .insert("Origin", restarted.base_url.parse().expect("origin header"));

    let (mut wss, _) = connect_async_tls_with_config(
        ws_req,
        None,
        false,
        Some(Connector::Rustls(Arc::new(tls_client_cfg))),
    )
    .await
    .expect("WSS /ws/ui with winner CA must succeed after restart");
    let first_frame = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(Ok(msg)) = wss.next().await {
            if let WsMessage::Text(txt) = msg {
                return txt.to_string();
            }
        }
        panic!("WSS closed before snapshot.init");
    })
    .await
    .expect("WSS snapshot.init timeout");
    assert!(
        first_frame.contains("snapshot.init"),
        "expected snapshot.init after restart, got: {first_frame}"
    );
    let _ = wss.close(None).await;
}

#[test]
fn r2_blind_gate_mock_adapter_fails_on_timeout_and_succeeds_when_released() {
    let dir = TempDirGuard::new("r2-blind-gate-adapter");
    let wt_alpha = dir.path().join("wt-alpha");
    std::fs::create_dir_all(&wt_alpha).expect("create wt-alpha");
    let script = write_cross_platform_generic_agent_script(dir.path(), "mock-agent");

    let run_once = |program: &Path, args: &[&str]| -> std::process::Output {
        let mut child = Command::new(program)
            .args(args)
            .current_dir(&wt_alpha)
            .env("NEXUS_TEST_BLIND_GATE_TIMEOUT_MS", "200")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn mock generic adapter");
        {
            let mut stdin = child.stdin.take().expect("take stdin");
            stdin
                .write_all(b"BLIND_HOLD_ALPHA: verify gate")
                .expect("write prompt");
        }
        child.wait_with_output().expect("wait mock generic adapter")
    };

    // 1. Without `blind_release.gate`, the adapter MUST fail instead of printing a success reply.
    let gate_file = wt_alpha.join("blind_release.gate");
    let _ = std::fs::remove_file(&gate_file);
    let timed_out = run_once(&script, &[]);
    assert!(
        !timed_out.status.success(),
        "adapter must exit non-zero on blind gate timeout; stdout={}, stderr={}",
        String::from_utf8_lossy(&timed_out.stdout),
        String::from_utf8_lossy(&timed_out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&timed_out.stderr).contains("blind_release.gate timeout"),
        "expected timeout diagnostic on stderr; got: {}",
        String::from_utf8_lossy(&timed_out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&timed_out.stdout).trim().is_empty(),
        "timed-out adapter must not emit a normal reply; got: {}",
        String::from_utf8_lossy(&timed_out.stdout)
    );

    // 2. With `blind_release.gate` present, the adapter MUST succeed normally.
    std::fs::write(&gate_file, b"release\n").expect("write gate file");
    let released = run_once(&script, &[]);
    assert!(
        released.status.success(),
        "adapter must succeed when gate file exists; stderr={}",
        String::from_utf8_lossy(&released.stderr)
    );
    assert!(
        String::from_utf8_lossy(&released.stdout)
            .contains("Air-gapped generic worker response OK."),
        "expected normal reply on stdout; got: {}",
        String::from_utf8_lossy(&released.stdout)
    );

    // 3. On Windows hosts where a POSIX `sh` is available, also exercise `MOCK_GENERIC_AGENT_SH`.
    #[cfg(windows)]
    {
        let sh_candidates = [
            PathBuf::from("sh"),
            PathBuf::from(r"C:\Program Files\Git\bin\sh.exe"),
            PathBuf::from(r"C:\Program Files\Git\usr\bin\sh.exe"),
        ];
        if let Some(sh_bin) = sh_candidates.into_iter().find(|cand| {
            Command::new(cand)
                .arg("-c")
                .arg("exit 0")
                .status()
                .map(|s| s.success())
                .unwrap_or(false)
        }) {
            let sh_script = dir.path().join("mock-agent.sh");
            std::fs::write(&sh_script, MOCK_GENERIC_AGENT_SH).expect("write mock generic sh");
            let sh_arg = sh_script.to_string_lossy().to_string();

            let _ = std::fs::remove_file(&gate_file);
            let sh_timeout = run_once(&sh_bin, &[sh_arg.as_str()]);
            assert!(
                !sh_timeout.status.success(),
                "POSIX adapter must exit non-zero on blind gate timeout; stdout={}, stderr={}",
                String::from_utf8_lossy(&sh_timeout.stdout),
                String::from_utf8_lossy(&sh_timeout.stderr)
            );
            assert!(
                String::from_utf8_lossy(&sh_timeout.stderr).contains("blind_release.gate timeout"),
                "expected POSIX timeout diagnostic on stderr; got: {}",
                String::from_utf8_lossy(&sh_timeout.stderr)
            );
            assert!(
                String::from_utf8_lossy(&sh_timeout.stdout)
                    .trim()
                    .is_empty(),
                "timed-out POSIX adapter must not emit a normal reply; got: {}",
                String::from_utf8_lossy(&sh_timeout.stdout)
            );

            std::fs::write(&gate_file, b"release\n").expect("write gate file for sh");
            let sh_released = run_once(&sh_bin, &[sh_arg.as_str()]);
            assert!(
                sh_released.status.success(),
                "POSIX adapter must succeed when gate file exists; stderr={}",
                String::from_utf8_lossy(&sh_released.stderr)
            );
            assert!(
                String::from_utf8_lossy(&sh_released.stdout)
                    .contains("Air-gapped generic worker response OK."),
                "expected POSIX normal reply on stdout; got: {}",
                String::from_utf8_lossy(&sh_released.stdout)
            );
        }
    }
}
