//! Integration tests for the 5 concrete `AgentAdapter` implementations, Clean Env / worktree
//! isolation, stdin EOF closing, process-tree cancellation, and Hub+Daemon end-to-end flows
//! (`ADR-003`, `interface_contract.md` §5, `REQ-003 R1`).

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use nexus_agent::{
    AdapterError, AdapterEvent, AdapterInvokeRequest, AdapterInvokeResult, AgentAdapter,
    AgentDaemon, AgentDaemonConfig, ClaudeCodeAdapter, ClaudeCodeConfig, CodexAdapter, CodexConfig,
    GeminiAdapter, GeminiConfig, GenericCommandAdapter, GenericCommandConfig, GenericStdinMode,
    OpenAiCompatibleAdapter, OpenAiCompatibleConfig, build_adapter,
    validate_and_canonicalize_worktree,
};
use nexus_core::domain::model::HubConfig;
use nexus_core::infra::store::HubStore;
use nexus_core::{AppState, BoundHubServer, build_router};
use nexus_protocol::{
    AdapterKind, ContextMetric, ContextMetricKind, ErrorCode, ExecutionMode, SecretToken,
    TokenUsage, new_uuid_v7,
};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn make_temp_dir(prefix: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("{prefix}-{}", new_uuid_v7()));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

#[cfg(windows)]
fn resolve_windows_ps_bin() -> &'static str {
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            if dir.join("pwsh.exe").is_file() {
                return "pwsh.exe";
            }
        }
    }
    "powershell.exe"
}

/// Writes a cross-platform mock CLI script executable directly by `CreateProcess` (`.cmd` on
/// Windows invoking PowerShell `-File`, POSIX `#!/bin/sh` on Unix).
fn write_mock_cli_script(dir: &Path, name: &str, ps_body: &str, sh_body: &str) -> PathBuf {
    #[cfg(windows)]
    {
        let _ = sh_body;
        let ps_bin = resolve_windows_ps_bin();
        let ps1_path = dir.join(format!("{name}.ps1"));
        let cmd_path = dir.join(format!("{name}.cmd"));
        std::fs::write(&ps1_path, ps_body).expect("write ps1 script");
        let cmd_body = format!(
            "@echo off\r\nset \"MOCK_RAW_ARGS=%*\"\r\n{ps_bin} -NoProfile -NonInteractive -InputFormat None -ExecutionPolicy Bypass -File \"{}\"\r\nexit /b %ERRORLEVEL%\r\n",
            ps1_path.display()
        );
        std::fs::write(&cmd_path, cmd_body).expect("write cmd wrapper");
        cmd_path
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = ps_body;
        let sh_path = dir.join(format!("{name}.sh"));
        let full = format!("#!/bin/sh\nset -eu\n{sh_body}\n");
        std::fs::write(&sh_path, full).expect("write sh script");
        let mut perms = std::fs::metadata(&sh_path).expect("stat").permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&sh_path, perms).expect("chmod +x");
        sh_path
    }
}

/// Writes a cross-platform wrapper script that forwards all argv intact to its inner PowerShell
/// (`$args`) or POSIX shell (`"$@"`) body so sandbox wrappers can execute real inner commands.
fn write_passthrough_wrapper_script(
    dir: &Path,
    name: &str,
    ps_body: &str,
    sh_body: &str,
) -> PathBuf {
    #[cfg(windows)]
    {
        let _ = sh_body;
        let ps_bin = resolve_windows_ps_bin();
        let ps1_path = dir.join(format!("{name}.ps1"));
        let cmd_path = dir.join(format!("{name}.cmd"));
        std::fs::write(&ps1_path, ps_body).expect("write ps1 wrapper");
        let cmd_body = format!(
            "@echo off\r\n{ps_bin} -NoProfile -NonInteractive -InputFormat None -ExecutionPolicy Bypass -File \"{}\" %*\r\nexit /b %ERRORLEVEL%\r\n",
            ps1_path.display()
        );
        std::fs::write(&cmd_path, cmd_body).expect("write cmd wrapper");
        cmd_path
    }
    #[cfg(unix)]
    {
        write_mock_cli_script(dir, name, ps_body, sh_body)
    }
}

fn base_request(worktree: &Path) -> AdapterInvokeRequest {
    AdapterInvokeRequest {
        run_id: new_uuid_v7(),
        generation: 1,
        execution_mode: ExecutionMode::Normal,
        prompt: "Summarize module boundaries.".to_owned(),
        system_skills_block: Some("Always verify tests.".to_owned()),
        session_handle: None,
        worktree_path: worktree.to_path_buf(),
        timeout: Duration::from_secs(30),
    }
}

// ---------------------------------------------------------------------------
// 1. OpenAiCompatibleAdapter (`wiremock`)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn managed_chat_redacts_split_echoes_and_never_forwards_raw_failures() {
    let worktree = make_temp_dir("managed-chat");
    let mock = MockServer::start().await;
    let key = new_uuid_v7();
    let (left, right) = key.split_at(8);
    let echo = format!(
        "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
        json!({"choices":[{"delta":{"content":left,"reasoning_content":left}}]}),
        json!({"choices":[{"delta":{"content":right,"reasoning_content":right}}]})
    );
    let mut config = OpenAiCompatibleConfig::new(mock.uri(), "managed");
    config.api_key = Some(SecretToken::new(key.clone()));
    let adapter = OpenAiCompatibleAdapter::try_new_managed(config)
        .await
        .expect("adapter");
    for (kind, body) in [
        ("text/event-stream", echo),
        ("text/event-stream", "data: {invalid\n\n".to_owned()),
        (
            "application/json",
            json!({"error":{"message":key},"choices":[{"message":{"content":"not a success"}}]})
                .to_string(),
        ),
        ("application/json", "{broken".to_owned()),
    ] {
        mock.reset().await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(body.clone(), kind))
            .mount(&mock)
            .await;
        let (tx, mut rx) = mpsc::channel(16);
        let result = adapter
            .invoke(base_request(&worktree), CancellationToken::new(), tx)
            .await;
        assert!(rx.recv().await.is_none());
        if body.contains("[DONE]") {
            let response = result.expect("redacted");
            assert_eq!(response.final_text, "[REDACTED]");
            assert_eq!(response.reasoning_text.as_deref(), Some("[REDACTED]"));
        } else {
            let err = result.expect_err("invalid response").to_string();
            assert!(!err.contains(&key) && !err.contains("line 1") && !err.contains("SSE chunk"));
            assert!(err.contains("The model server"));
        }
    }
    let (tx, _) = mpsc::channel(1);
    let err = adapter
        .invoke(
            base_request(&worktree.join("missing-worktree")),
            CancellationToken::new(),
            tx,
        )
        .await
        .expect_err("invalid worktree")
        .to_string();
    assert!(!err.contains("missing-worktree") && !err.contains("invalid adapter worktree"));
    std::fs::remove_dir(&worktree).expect("empty directory");
}

#[tokio::test]
async fn openai_compatible_streams_sse_separates_reasoning_and_tracks_exact_context() {
    let mock_server = MockServer::start().await;
    let worktree = make_temp_dir("dot-nexus-oai-sse");
    let session_dir = make_temp_dir("dot-nexus-oai-sessions");

    let sse_body = concat!(
        "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"delta\":{\"reasoning_content\":\"Analyzing architecture... \"}}]}\n\n",
        "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"delta\":{\"content\":\"Hello <thi\"}}]}\n\n",
        "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"delta\":{\"content\":\"nk>hidden step</thi\"}}]}\n\n",
        "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"delta\":{\"content\":\"nk>world!\"}}]}\n\n",
        "data: {\"id\":\"chatcmpl-1\",\"choices\":[],\"usage\":{\"prompt_tokens\":4096,\"completion_tokens\":128,\"prompt_tokens_details\":{\"cached_tokens\":1024}}}\n\n",
        "data: [DONE]\n\n"
    );

    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .and(header("authorization", "Bearer test-local-key"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(sse_body, "text/event-stream; charset=utf-8"),
        )
        .up_to_n_times(1)
        .expect(1)
        .mount(&mock_server)
        .await;

    let adapter = OpenAiCompatibleAdapter::try_new(OpenAiCompatibleConfig {
        base_url: mock_server.uri(),
        model_id: "deepseek-r1:14b".to_owned(),
        api_key: Some(SecretToken::new("test-local-key")),
        context_window_tokens: 16_384,
        tls_ca: None,
        session_store_dir: Some(session_dir.clone()),
        ..OpenAiCompatibleConfig::new("", "")
    })
    .expect("valid openai adapter");

    assert_eq!(adapter.kind(), AdapterKind::OpenAiCompatible);
    assert_eq!(adapter.model_id(), "deepseek-r1:14b");
    assert!(adapter.supports_enforced_readonly_plan());

    let mut req = base_request(&worktree);
    let run1_id = req.run_id.clone();
    req.execution_mode = ExecutionMode::ReadOnlyPlan;
    let (tx, mut rx) = mpsc::channel(32);

    let res = adapter
        .invoke(req, CancellationToken::new(), tx)
        .await
        .expect("SSE invocation succeeds");

    let mut out_deltas = String::new();
    let mut reason_deltas = String::new();
    while let Some(ev) = rx.recv().await {
        match ev {
            AdapterEvent::OutputDelta(t) => out_deltas.push_str(&t),
            AdapterEvent::ReasoningDelta(r) => reason_deltas.push_str(&r),
        }
    }

    assert_eq!(res.final_text, "Hello world!");
    assert_eq!(out_deltas, "Hello world!");
    assert_eq!(
        res.reasoning_text.as_deref(),
        Some("Analyzing architecture... hidden step")
    );
    assert_eq!(reason_deltas, "Analyzing architecture... hidden step");
    assert_eq!(
        res.usage,
        Some(TokenUsage {
            input_tokens: 4096,
            output_tokens: 128,
            cache_creation_input_tokens: 0,
            cache_read_input_tokens: 1024,
        })
    );
    // 4096 / 16384 = 25.0%
    assert_eq!(res.context_metric, ContextMetric::Exact { pct: 25.0 });
    let handle = res.session_handle.expect("session handle issued");
    // Before hub `Succeeded` commit, history MUST remain staged (not written to disk, `REQ-052 R5`).
    assert!(!session_dir.join(format!("{handle}.json")).exists());
    adapter
        .commit_run_session(&run1_id)
        .await
        .expect("commit staged turn");
    // Duplicate commit MUST be idempotent.
    adapter
        .commit_run_session(&run1_id)
        .await
        .expect("idempotent duplicate commit");
    assert!(session_dir.join(format!("{handle}.json")).exists());

    // Turn 2: verify persisted multi-turn history is replayed and `tools` is never sent.
    let json_reply = json!({
        "id": "chatcmpl-2",
        "choices": [{
            "message": {
                "role": "assistant",
                "content": "Follow-up confirmed."
            }
        }],
        "usage": {
            "prompt_tokens": 8192,
            "completion_tokens": 32
        }
    });
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json_reply))
        .expect(1)
        .mount(&mock_server)
        .await;

    let mut req2 = base_request(&worktree);
    req2.prompt = "Second turn question".to_owned();
    req2.session_handle = Some(handle.clone());
    let (tx2, _rx2) = mpsc::channel(16);
    let res2 = adapter
        .invoke(req2, CancellationToken::new(), tx2)
        .await
        .expect("Turn 2 JSON fallback succeeds");
    assert_eq!(res2.final_text, "Follow-up confirmed.");
    assert_eq!(res2.session_handle.as_deref(), Some(handle.as_str()));
    assert_eq!(res2.context_metric, ContextMetric::Exact { pct: 50.0 });

    let received = mock_server.received_requests().await.expect("requests");
    assert_eq!(received.len(), 2);
    let body1: Value = serde_json::from_slice(&received[0].body).expect("body1 json");
    assert!(body1.get("tools").is_none(), "tools must never be sent");
    assert!(
        body1["messages"][0]["content"]
            .as_str()
            .unwrap_or("")
            .contains("READ_ONLY_PLAN")
    );
    let body2: Value = serde_json::from_slice(&received[1].body).expect("body2 json");
    let msgs2 = body2["messages"].as_array().expect("messages array");
    // system + turn1 user + turn1 assistant + turn2 user = 4 messages
    assert_eq!(msgs2.len(), 4);
    assert_eq!(msgs2[1]["role"], "user");
    assert_eq!(msgs2[2]["role"], "assistant");
    assert_eq!(msgs2[2]["content"], "Hello world!");
    assert_eq!(msgs2[3]["content"], "Second turn question");

    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&session_dir);
}

#[tokio::test]
async fn openai_compatible_honors_cancellation_and_does_not_pollute_history_on_error() {
    let mock_server = MockServer::start().await;
    let worktree = make_temp_dir("dot-nexus-oai-cancel");

    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(10)))
        .mount(&mock_server)
        .await;

    let adapter = OpenAiCompatibleAdapter::try_new(OpenAiCompatibleConfig::new(
        mock_server.uri(),
        "qwen3:32b",
    ))
    .expect("adapter");

    let cancel = CancellationToken::new();
    let cancel_trigger = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        cancel_trigger.cancel();
    });

    let (tx, _rx) = mpsc::channel(8);
    let err = adapter
        .invoke(base_request(&worktree), cancel, tx)
        .await
        .expect_err("delayed request must cancel promptly");
    assert!(matches!(err, AdapterError::Cancelled(_)));

    // Now test HTTP 500 error isolation.
    let err_server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(500).set_body_string("backend overloaded"))
        .mount(&err_server)
        .await;
    let err_adapter = OpenAiCompatibleAdapter::try_new(OpenAiCompatibleConfig::new(
        err_server.uri(),
        "qwen3:32b",
    ))
    .expect("adapter");
    let (tx2, _rx2) = mpsc::channel(8);
    let err2 = err_adapter
        .invoke(base_request(&worktree), CancellationToken::new(), tx2)
        .await
        .expect_err("HTTP 500 must fail cleanly");
    assert!(matches!(err2, AdapterError::BackendFailure(_)));

    let _ = std::fs::remove_dir_all(&worktree);
}

// ---------------------------------------------------------------------------
// 2. ClaudeCodeAdapter, CodexAdapter, GeminiAdapter via mock CLI executables
// ---------------------------------------------------------------------------

#[tokio::test]
async fn claude_codex_and_gemini_adapters_execute_mock_clis_with_eof_and_readonly_flags() {
    let worktree = make_temp_dir("dot-nexus-cli-mocks");
    let bin_dir = make_temp_dir("dot-nexus-cli-bins");

    // 2a. Mock Claude CLI: reads stdin to EOF, verifies `--permission-mode plan` and `--resume`,
    // emits multi-iteration stream-json proving `iterations[-1]` is used instead of `modelUsage`.
    let mock_claude = write_mock_cli_script(
        &bin_dir,
        "mock_claude",
        r#"
$stdin = [Console]::In.ReadToEnd()
$joinedArgs = $env:MOCK_RAW_ARGS
if (-not ($joinedArgs -like '*--permission-mode plan*')) {
    [Console]::Error.WriteLine("missing --permission-mode plan: $joinedArgs")
    exit 2
}
if (-not ($joinedArgs -like '*--resume prev-claude-1*')) {
    [Console]::Error.WriteLine("missing --resume: $joinedArgs")
    exit 3
}
if (-not ($stdin -like '*Assigned Skills*')) {
    [Console]::Error.WriteLine("missing skills in stdin")
    exit 4
}
Write-Output '{"type":"system","subtype":"init","session_id":"claude-sess-99"}'
Write-Output '{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"Plan "}}}'
Write-Output '{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"ready."}}}'
Write-Output '{"type":"result","subtype":"success","is_error":false,"session_id":"claude-sess-99","result":"Plan ready.","usage":{"input_tokens":88888,"output_tokens":100,"iterations":[{"input_tokens":1000,"cache_creation_input_tokens":0,"cache_read_input_tokens":0,"output_tokens":50},{"input_tokens":5000,"cache_creation_input_tokens":10000,"cache_read_input_tokens":25000,"output_tokens":50}]},"modelUsage":{"claude-sonnet":{"inputTokens":999999,"contextWindow":200000}}}'
"#,
        r#"
stdin_text=$(cat)
case " $* " in
  *"--permission-mode plan"*) ;;
  *) echo "missing --permission-mode plan: $*" >&2; exit 2 ;;
esac
case " $* " in
  *"--resume prev-claude-1"*) ;;
  *) echo "missing --resume: $*" >&2; exit 3 ;;
esac
case "$stdin_text" in
  *"Assigned Skills"*) ;;
  *) echo "missing skills in stdin" >&2; exit 4 ;;
esac
printf '%s\n' '{"type":"system","subtype":"init","session_id":"claude-sess-99"}'
printf '%s\n' '{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"Plan "}}}'
printf '%s\n' '{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"ready."}}}'
printf '%s\n' '{"type":"result","subtype":"success","is_error":false,"session_id":"claude-sess-99","result":"Plan ready.","usage":{"input_tokens":88888,"output_tokens":100,"iterations":[{"input_tokens":1000,"cache_creation_input_tokens":0,"cache_read_input_tokens":0,"output_tokens":50},{"input_tokens":5000,"cache_creation_input_tokens":10000,"cache_read_input_tokens":25000,"output_tokens":50}]},"modelUsage":{"claude-sonnet":{"inputTokens":999999,"contextWindow":200000}}}'
"#,
    );

    let claude = ClaudeCodeAdapter::new(ClaudeCodeConfig {
        binary: mock_claude,
        model_id: "claude-sonnet".to_owned(),
        pass_model_flag: true,
        context_window_override: None,
        extra_args: Vec::new(),
        ..ClaudeCodeConfig::default()
    });
    assert!(claude.supports_enforced_readonly_plan());

    let mut req = base_request(&worktree);
    req.execution_mode = ExecutionMode::ReadOnlyPlan;
    req.session_handle = Some("prev-claude-1".to_owned());
    let (tx, mut rx) = mpsc::channel(16);
    let claude_res = claude
        .invoke(req, CancellationToken::new(), tx)
        .await
        .expect("mock claude succeeds");
    assert_eq!(claude_res.final_text, "Plan ready.");
    assert_eq!(claude_res.session_handle.as_deref(), Some("claude-sess-99"));
    // Last iteration: (5000 + 10000 + 25000) / 200000 = 20.0%
    assert_eq!(
        claude_res.context_metric,
        ContextMetric::Exact { pct: 20.0 }
    );
    let mut streamed = String::new();
    while let Some(ev) = rx.recv().await {
        if let AdapterEvent::OutputDelta(d) = ev {
            streamed.push_str(&d);
        }
    }
    assert_eq!(streamed, "Plan ready.");

    // 2b. Mock Codex CLI.
    let mock_codex = write_mock_cli_script(
        &bin_dir,
        "mock_codex",
        r#"
$null = [Console]::In.ReadToEnd()
$joinedArgs = $env:MOCK_RAW_ARGS
if (-not ($joinedArgs -like '*--sandbox read-only*')) {
    [Console]::Error.WriteLine("missing --sandbox read-only: $joinedArgs")
    exit 2
}
Write-Output '{"type":"thread.started","thread_id":"codex-thr-7"}'
Write-Output '{"type":"item.completed","item":{"id":"m1","type":"agent_message","text":"Codex plan OK"}}'
Write-Output '{"type":"turn.completed","usage":{"input_tokens":15000,"cached_input_tokens":5000,"output_tokens":90,"context_window":100000}}'
"#,
        r#"
cat >/dev/null
case " $* " in
  *"--sandbox read-only"*) ;;
  *) echo "missing --sandbox read-only: $*" >&2; exit 2 ;;
esac
printf '%s\n' '{"type":"thread.started","thread_id":"codex-thr-7"}'
printf '%s\n' '{"type":"item.completed","item":{"id":"m1","type":"agent_message","text":"Codex plan OK"}}'
printf '%s\n' '{"type":"turn.completed","usage":{"input_tokens":15000,"cached_input_tokens":5000,"output_tokens":90,"context_window":100000}}'
"#,
    );

    let codex = CodexAdapter::new(CodexConfig {
        binary: mock_codex,
        ..CodexConfig::default()
    });
    assert!(codex.supports_enforced_readonly_plan());
    let mut req_codex = base_request(&worktree);
    req_codex.execution_mode = ExecutionMode::ReadOnlyPlan;
    let (tx_c, _rx_c) = mpsc::channel(16);
    let codex_res = codex
        .invoke(req_codex, CancellationToken::new(), tx_c)
        .await
        .expect("mock codex succeeds");
    assert_eq!(codex_res.final_text, "Codex plan OK");
    assert_eq!(codex_res.session_handle.as_deref(), Some("codex-thr-7"));
    assert_eq!(codex_res.context_metric, ContextMetric::Exact { pct: 15.0 });

    // 2c. Mock Gemini CLI.
    let mock_gemini = write_mock_cli_script(
        &bin_dir,
        "mock_gemini",
        r#"
$null = [Console]::In.ReadToEnd()
$joinedArgs = $env:MOCK_RAW_ARGS
if (-not ($joinedArgs -like '*--approval-mode plan*')) {
    [Console]::Error.WriteLine("missing --approval-mode plan: $joinedArgs")
    exit 2
}
Write-Output '{"type":"init","session_id":"gem-sess-3"}'
Write-Output '{"type":"message","role":"assistant","content":"Gemini ","delta":true}'
Write-Output '{"type":"message","role":"assistant","content":"plan OK","delta":true}'
Write-Output '{"type":"result","status":"success","stats":{"input_tokens":20000,"output_tokens":75,"context_window":200000}}'
"#,
        r#"
cat >/dev/null
case " $* " in
  *"--approval-mode plan"*) ;;
  *) echo "missing --approval-mode plan: $*" >&2; exit 2 ;;
esac
printf '%s\n' '{"type":"init","session_id":"gem-sess-3"}'
printf '%s\n' '{"type":"message","role":"assistant","content":"Gemini ","delta":true}'
printf '%s\n' '{"type":"message","role":"assistant","content":"plan OK","delta":true}'
printf '%s\n' '{"type":"result","status":"success","stats":{"input_tokens":20000,"output_tokens":75,"context_window":200000}}'
"#,
    );

    let gemini = GeminiAdapter::new(GeminiConfig {
        binary: mock_gemini,
        ..GeminiConfig::default()
    });
    assert!(gemini.supports_enforced_readonly_plan());
    let mut req_gemini = base_request(&worktree);
    req_gemini.execution_mode = ExecutionMode::ReadOnlyPlan;
    let (tx_g, _rx_g) = mpsc::channel(16);
    let gemini_res = gemini
        .invoke(req_gemini, CancellationToken::new(), tx_g)
        .await
        .expect("mock gemini succeeds");
    assert_eq!(gemini_res.final_text, "Gemini plan OK");
    assert_eq!(gemini_res.session_handle.as_deref(), Some("gem-sess-3"));
    assert_eq!(
        gemini_res.context_metric,
        ContextMetric::Exact { pct: 10.0 }
    );

    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&bin_dir);
}

// ---------------------------------------------------------------------------
// 3. GenericCommandAdapter: Clean Env, Worktree Isolation, JSON Envelope,
//    ReadOnlyPlan Enforcement, and Process-Tree Cancellation
// ---------------------------------------------------------------------------

#[tokio::test]
async fn generic_adapter_enforces_clean_env_worktree_json_meta_and_readonly_rejection() {
    let worktree = make_temp_dir("dot-nexus-generic-wt");
    let bin_dir = make_temp_dir("dot-nexus-generic-bin");

    // Confirm the parent cargo test process actually has `CARGO_PKG_NAME` set, so proving
    // its absence inside the child genuinely verifies `env_clear()` Clean Env isolation.
    assert!(
        std::env::var("CARGO_PKG_NAME").is_ok(),
        "cargo test parent environment must contain CARGO_PKG_NAME"
    );

    // Script reads JSON envelope from stdin, prints cwd & checks no `DOT_NEXUS_*` / `NEXUS_*`
    // or non-allowlisted parent variables (`CARGO_PKG_NAME`) leaked, and emits structured JSON.
    let script = write_mock_cli_script(
        &bin_dir,
        "mock_generic",
        r#"
$raw = [Console]::In.ReadToEnd()
$envLeaks = Get-ChildItem Env: | Where-Object { $_.Name -match '^(DOT_NEXUS_|NEXUS_|DNX_|HUMAN_TOKEN|CARGO_PKG_NAME)$' }
if ($envLeaks) {
    [Console]::Error.WriteLine("ENV LEAK DETECTED: $($envLeaks.Name -join ',')")
    exit 9
}
$obj = $raw | ConvertFrom-Json
$cwd = (Get-Location).Path
$out = @{
    final_text = "ECHO:$($obj.prompt)|CWD:$cwd"
    reasoning_text = "generic reasoning"
    session_handle = "gen-sess-1"
    context_pct = 12.5
} | ConvertTo-Json -Compress
Write-Output $out
"#,
        r#"
raw=$(cat)
if env | grep -E '^(DOT_NEXUS_|NEXUS_|DNX_|HUMAN_TOKEN|CARGO_PKG_NAME)=' >/dev/null 2>&1; then
  echo "ENV LEAK DETECTED" >&2
  exit 9
fi
cwd=$(pwd)
printf '{"final_text":"ECHO:%s|CWD:%s","reasoning_text":"generic reasoning","session_handle":"gen-sess-1","context_pct":12.5}\n' "ok" "$cwd"
"#,
    );

    let mut cfg = GenericCommandConfig::new(script, Vec::new());
    cfg.stdin_mode = GenericStdinMode::JsonEnvelope;
    let adapter = GenericCommandAdapter::try_new(cfg).expect("generic adapter");
    assert!(!adapter.supports_enforced_readonly_plan());

    // ReadOnlyPlan MUST be rejected without spawning.
    let mut ro_req = base_request(&worktree);
    ro_req.execution_mode = ExecutionMode::ReadOnlyPlan;
    let (tx_ro, _rx_ro) = mpsc::channel(4);
    let ro_err = adapter
        .invoke(ro_req, CancellationToken::new(), tx_ro)
        .await
        .expect_err("unsandboxed generic adapter must reject ReadOnlyPlan");
    assert!(matches!(
        ro_err,
        AdapterError::ReadOnlyPlanUnsupported(AdapterKind::GenericCommand)
    ));

    // `.nexus` worktree MUST be rejected.
    let bad_wt = worktree.join(".nexus");
    std::fs::create_dir_all(&bad_wt).expect("mkdir .nexus");
    let mut bad_req = base_request(&bad_wt);
    bad_req.execution_mode = ExecutionMode::Normal;
    let (tx_bad, _rx_bad) = mpsc::channel(4);
    let bad_err = adapter
        .invoke(bad_req, CancellationToken::new(), tx_bad)
        .await
        .expect_err(".nexus worktree must be rejected");
    assert!(matches!(bad_err, AdapterError::BackendFailure(_)));

    // Normal execution succeeds with Clean Env, worktree cwd, and parsed JSON metadata.
    let (tx, mut rx) = mpsc::channel(16);
    let res = adapter
        .invoke(base_request(&worktree), CancellationToken::new(), tx)
        .await
        .expect("generic command succeeds");

    let canonical_wt = std::fs::canonicalize(&worktree)
        .unwrap_or_else(|_| worktree.clone())
        .to_string_lossy()
        .into_owned();
    assert!(
        res.final_text.contains(
            &worktree
                .file_name()
                .expect("dirname")
                .to_string_lossy()
                .to_string()
        ) || res.final_text.contains(&canonical_wt),
        "expected cwd inside worktree, got: {}",
        res.final_text
    );
    assert_eq!(res.reasoning_text.as_deref(), Some("generic reasoning"));
    assert_eq!(res.session_handle.as_deref(), Some("gen-sess-1"));
    assert_eq!(res.context_metric, ContextMetric::Exact { pct: 12.5 });

    let mut saw_reasoning = false;
    let mut saw_output = false;
    while let Some(ev) = rx.recv().await {
        match ev {
            AdapterEvent::ReasoningDelta(_) => saw_reasoning = true,
            AdapterEvent::OutputDelta(_) => saw_output = true,
        }
    }
    assert!(saw_reasoning && saw_output);

    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&bin_dir);
}

#[tokio::test]
async fn process_tree_cancellation_terminates_child_and_grandchild_and_honors_timeout() {
    let worktree = make_temp_dir("dot-nexus-cancel-tree");
    let bin_dir = make_temp_dir("dot-nexus-cancel-bin");
    let pid_file = worktree.join("grandchild.pid");

    // Spawns a long-sleeping grandchild, writes grandchild PID to `grandchild.pid`, prints READY,
    // and sleeps until killed.
    let pid_file_str = pid_file.to_string_lossy().into_owned();
    let script = write_mock_cli_script(
        &bin_dir,
        "mock_sleeper",
        &format!(
            r#"
$p = Start-Process -FilePath "ping.exe" -ArgumentList "-n","61","127.0.0.1" -PassThru -WindowStyle Hidden
Set-Content -Path "{pid_file_str}" -Value $p.Id
Write-Output "READY"
[Console]::Out.Flush()
Start-Sleep -Seconds 60
"#
        ),
        &format!(
            r#"
sleep 60 &
echo $! > "{pid_file_str}"
echo "READY"
wait
"#
        ),
    );

    let adapter =
        GenericCommandAdapter::try_new(GenericCommandConfig::new(script.clone(), Vec::new()))
            .expect("sleeper adapter");

    let cancel = CancellationToken::new();
    let (tx, mut rx) = mpsc::channel(8);

    let cancel_trigger = cancel.clone();
    let cancel_started = Arc::new(std::sync::Mutex::new(None::<tokio::time::Instant>));
    let cancel_started_writer = Arc::clone(&cancel_started);
    let trigger_task = tokio::spawn(async move {
        // Wait until the child signals READY (grandchild spawned), then cancel.
        while let Some(ev) = rx.recv().await {
            if let AdapterEvent::OutputDelta(line) = ev {
                if line.contains("READY") {
                    *cancel_started_writer.lock().expect("lock") =
                        Some(tokio::time::Instant::now());
                    cancel_trigger.cancel();
                    break;
                }
            }
        }
    });

    let err = adapter
        .invoke(base_request(&worktree), cancel, tx)
        .await
        .expect_err("cancelled sleeper must return AdapterError::Cancelled");
    let _ = trigger_task.await;
    let cancel_elapsed = cancel_started
        .lock()
        .expect("lock")
        .map(|t| t.elapsed())
        .unwrap_or_default();

    assert!(matches!(err, AdapterError::Cancelled(_)));
    assert!(
        cancel_elapsed < Duration::from_secs(10),
        "cancellation took too long after READY: {cancel_elapsed:?}"
    );

    // Verify grandchild PID is no longer alive (Job Object / ProcessGroup killed the whole tree).
    if let Ok(pid_raw) = std::fs::read_to_string(&pid_file) {
        if let Ok(pid) = pid_raw.trim().parse::<u32>() {
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert!(
                !is_pid_alive(pid),
                "grandchild PID {pid} survived process-tree cancellation!"
            );
        }
    }

    // Hard timeout verification.
    let mut timeout_req = base_request(&worktree);
    timeout_req.timeout = Duration::from_millis(600);
    let (tx_to, _rx_to) = mpsc::channel(8);
    let timeout_err = adapter
        .invoke(timeout_req, CancellationToken::new(), tx_to)
        .await
        .expect_err("sleeper exceeding timeout must return TimedOut");
    assert!(matches!(timeout_err, AdapterError::TimedOut(_)));

    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&bin_dir);
}

fn is_pid_alive(pid: u32) -> bool {
    #[cfg(windows)]
    {
        let out = std::process::Command::new("tasklist")
            .args(["/FI", &format!("PID eq {pid}"), "/NH"])
            .output();
        match out {
            Ok(o) => String::from_utf8_lossy(&o.stdout).contains(&pid.to_string()),
            Err(_) => false,
        }
    }
    #[cfg(unix)]
    {
        std::process::Command::new("kill")
            .args(["-0", &pid.to_string()])
            .status()
            .is_ok_and(|s| s.success())
    }
}

// ---------------------------------------------------------------------------
// 4. Factory validation & Hub + AgentDaemon E2E with concrete OpenAiCompatible
// ---------------------------------------------------------------------------

#[test]
fn adapter_factory_validates_required_fields_for_openai_and_generic() {
    let worktree = std::env::temp_dir();

    let oai_missing_url = AgentDaemonConfig::with_defaults(
        "http://127.0.0.1:7700",
        "oai-worker",
        AdapterKind::OpenAiCompatible,
        &worktree,
    );
    let err = build_adapter(&oai_missing_url)
        .err()
        .expect("missing --base-url must fail");
    assert_eq!(err.code, ErrorCode::ErrValidation);

    let generic_missing_bin = AgentDaemonConfig::with_defaults(
        "http://127.0.0.1:7700",
        "gen-worker",
        AdapterKind::GenericCommand,
        &worktree,
    );
    let err2 = build_adapter(&generic_missing_bin)
        .err()
        .expect("missing --adapter-bin must fail");
    assert_eq!(err2.code, ErrorCode::ErrValidation);
}

#[tokio::test]
async fn hub_and_daemon_end_to_end_dispatch_with_concrete_openai_compatible_adapter() {
    // 1. Start mock OpenAI-compatible SSE LLM server (`wiremock`).
    let mock_llm = MockServer::start().await;
    let sse_reply = concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"E2E \"}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"content\":\"adapter reply!\"}}]}\n\n",
        "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":3277,\"completion_tokens\":42}}\n\n",
        "data: [DONE]\n\n"
    );
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(sse_reply, "text/event-stream; charset=utf-8"),
        )
        .expect(1)
        .mount(&mock_llm)
        .await;

    // 2. Start real `nexus-core` hub on loopback.
    let data_dir = make_temp_dir("dot-nexus-e2e-hub");
    let worktree = make_temp_dir("dot-nexus-e2e-wt");
    let store = HubStore::in_memory().expect("in-memory hub store");
    let hub_cfg = HubConfig {
        data_dir: data_dir.clone(),
        bind_host: "127.0.0.1".to_owned(),
        auth_enabled: true,
        tls_enabled: false,
        is_up_mode: true,
        save_tokens: false,
        allow_insecure_http: false,
        ..HubConfig::default()
    };
    let (state, _publisher) = AppState::with_defaults(hub_cfg, store);
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let admin_token = boot
        .initial_admin_token
        .expect("admin token")
        .expose()
        .to_owned();
    let worker_token = boot.initial_worker_token.expect("worker token");

    let state = Arc::new(state);
    let router = build_router(Arc::clone(&state));
    let server = BoundHubServer::bind("127.0.0.1", 0, router, None)
        .await
        .expect("bind hub");
    let hub_addr = server.local_addr();
    let hub_shutdown = CancellationToken::new();
    let hub_task = {
        let s = hub_shutdown.clone();
        tokio::spawn(async move {
            let _ = server.serve_until(s).await;
        })
    };

    // 3. Start `AgentDaemon::try_new` wired to the concrete `OpenAiCompatibleAdapter`.
    let mut cfg = AgentDaemonConfig::with_defaults(
        format!("http://{hub_addr}"),
        "qwen-local",
        AdapterKind::OpenAiCompatible,
        &worktree,
    );
    cfg.worker_token = Some(worker_token);
    cfg.model_id = Some("qwen3:32b".to_owned());
    cfg.base_url = Some(mock_llm.uri());
    cfg.context_window_tokens = Some(32_768);

    let daemon = AgentDaemon::try_new(cfg).expect("try_new builds OpenAiCompatibleAdapter");
    let mut state_rx = daemon.subscribe_state();
    let daemon_shutdown = CancellationToken::new();
    let daemon_task = {
        let d = daemon.clone();
        let s = daemon_shutdown.clone();
        tokio::spawn(async move { d.run_until(s).await })
    };

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if state_rx.borrow().connected {
                break;
            }
            state_rx.changed().await.expect("state channel");
        }
    })
    .await
    .expect("daemon connected");

    // 4. Human posts `@qwen-local` in `#general` -> triggers dispatch -> real OpenAI adapter -> reply posted.
    let http = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("http client");
    let post_resp = http
        .post(format!("http://{hub_addr}/api/v1/rooms/general/messages"))
        .header("authorization", format!("Bearer {admin_token}"))
        .json(&json!({ "body_md": "@qwen-local Please confirm adapter wiring." }))
        .send()
        .await
        .expect("post mention");
    assert_eq!(post_resp.status(), reqwest::StatusCode::CREATED);

    // 5. Wait for worker reply message and exact context metric on `/api/v1/workers`.
    let mut reply_found = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        let msgs_val: Value = http
            .get(format!("http://{hub_addr}/api/v1/rooms/general/messages"))
            .header("authorization", format!("Bearer {admin_token}"))
            .send()
            .await
            .expect("get messages")
            .json()
            .await
            .expect("messages json");
        if msgs_val["messages"].as_array().is_some_and(|arr| {
            arr.iter()
                .any(|m| m["sender_id"] == "qwen-local" && m["body_md"] == "E2E adapter reply!")
        }) {
            reply_found = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        reply_found,
        "concrete OpenAiCompatibleAdapter reply was not posted to #general"
    );

    let workers_val: Value = http
        .get(format!("http://{hub_addr}/api/v1/workers"))
        .header("authorization", format!("Bearer {admin_token}"))
        .send()
        .await
        .expect("get workers")
        .json()
        .await
        .expect("workers json");
    let worker_entry = workers_val["workers"]
        .as_array()
        .expect("workers array")
        .iter()
        .find(|w| w["worker_id"] == "qwen-local")
        .expect("qwen-local registered");
    assert_eq!(worker_entry["adapter_kind"], "open_ai_compatible");
    assert_eq!(worker_entry["model_id"], "qwen3:32b");
    assert_eq!(worker_entry["supports_readonly_plan"], true);
    assert_eq!(
        worker_entry["context_metric_kind"],
        serde_json::to_value(ContextMetricKind::Exact).expect("json")
    );
    let pct = worker_entry["context_pct"]
        .as_f64()
        .expect("context_pct recorded");
    assert!((pct - 10.0).abs() < 0.1, "expected ~10.0%, got {pct}");

    daemon_shutdown.cancel();
    daemon_task.await.expect("join daemon").expect("clean exit");
    hub_shutdown.cancel();
    let _ = hub_task.await;
    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn generic_adapter_supports_sandboxed_readonly_plan_and_estimated_context_generation_reset() {
    let worktree = make_temp_dir("dot-nexus-generic-sbx-wt");
    let bin_dir = make_temp_dir("dot-nexus-generic-sbx-bin");

    // Pre-create an existing file and nested subdirectory inside `worktree` so the live
    // `ReadOnlyPlan` responder can also verify OS protection of existing root + nested files.
    let existing_root_file = worktree.join("existing_source.txt");
    let existing_nested_dir = worktree.join("src_nested");
    std::fs::create_dir_all(&existing_nested_dir).expect("create nested dir");
    std::fs::write(&existing_root_file, "immutable-root").expect("write existing root");
    std::fs::write(existing_nested_dir.join("mod.rs"), "immutable-nested")
        .expect("write existing nested");

    // Plain-text responder echoing stdin length and emitting 2 streamed lines; when invoked under
    // `--worker-flag`, verifies root create + existing root modify + nested create are ALL denied.
    let responder = write_mock_cli_script(
        &bin_dir,
        "plain_responder",
        r#"
$stdin = [Console]::In.ReadToEnd()
Write-Output "LINE1:$($stdin.Length)"
if ($env:SANDBOX_GUARD_TAG) {
    $cwd = (Get-Location).ProviderPath
    $ok = $true
    try { [System.IO.File]::WriteAllText((Join-Path $cwd ".plan-mode-check.tmp"), "x"); $ok = $false } catch [System.UnauthorizedAccessException] {}
    try { [System.IO.File]::AppendAllText((Join-Path $cwd "existing_source.txt"), "x"); $ok = $false } catch [System.UnauthorizedAccessException] {}
    try { [System.IO.File]::WriteAllText((Join-Path $cwd "src_nested\new.tmp"), "x"); $ok = $false } catch [System.UnauthorizedAccessException] {}
    $probeStatus = if ($ok) { "RO_ENFORCED" } else { "WRITE_ALLOWED" }
    Write-Output "SANDBOXED:$($env:SANDBOX_GUARD_TAG)|$probeStatus"
}
Write-Output "LINE2:OK"
"#,
        r#"
stdin=$(cat)
printf 'LINE1:%s\n' "${#stdin}"
if [ -n "${SANDBOX_GUARD_TAG:-}" ]; then
  ok=1
  if (printf x > .plan-mode-check.tmp) 2>/dev/null; then rm -f .plan-mode-check.tmp; ok=0; fi
  if (printf x >> existing_source.txt) 2>/dev/null; then ok=0; fi
  if (printf x > src_nested/new.tmp) 2>/dev/null; then rm -f src_nested/new.tmp; ok=0; fi
  if [ "$ok" -eq 1 ]; then
    echo "SANDBOXED:${SANDBOX_GUARD_TAG}|RO_ENFORCED"
  else
    echo "SANDBOXED:${SANDBOX_GUARD_TAG}|WRITE_ALLOWED"
  fi
fi
echo "LINE2:OK"
"#,
    );

    // Real OS-enforcing sandbox wrapper: applies inheritable OS read-only policy
    // (`icacls /inheritance:r /grant:r "...:(OI)(CI)(RX)"` on Windows, `chmod -R a-w .` on Unix)
    // across the entire worktree root + subdirectories, executes the real inner probe or worker
    // command intact, and restores permissions on exit (`REQ-053 R2/R3`, `REQ-054 R1`).
    let enforcing_sandbox = write_passthrough_wrapper_script(
        &bin_dir,
        "enforcing_sandbox",
        r#"
$argv = @($args)
$guardTag = ""
if ($argv.Count -gt 0 -and $argv[0] -eq "--ro-guard") {
    $guardTag = "--ro-guard"
    if ($argv.Count -gt 1) {
        $argv = @($argv[1..($argv.Count - 1)])
    } else {
        $argv = @()
    }
}
if ($argv.Count -eq 0) { exit 2 }
$prog = $argv[0]
$rest = if ($argv.Count -gt 1) { @($argv[1..($argv.Count - 1)]) } else { @() }
$cwd = (Get-Location).ProviderPath
$env:SANDBOX_GUARD_TAG = $guardTag
$acl = Get-Acl $cwd
$rights = [System.Security.AccessControl.FileSystemRights]::WriteData -bor [System.Security.AccessControl.FileSystemRights]::AppendData -bor [System.Security.AccessControl.FileSystemRights]::Delete -bor [System.Security.AccessControl.FileSystemRights]::DeleteSubdirectoriesAndFiles
$inherit = [System.Security.AccessControl.InheritanceFlags]::ContainerInherit -bor [System.Security.AccessControl.InheritanceFlags]::ObjectInherit
$rule = New-Object System.Security.AccessControl.FileSystemAccessRule($env:USERNAME, $rights, $inherit, [System.Security.AccessControl.PropagationFlags]::None, [System.Security.AccessControl.AccessControlType]::Deny)
$acl.AddAccessRule($rule)
Set-Acl $cwd $acl
try {
    if ([Console]::IsInputRedirected) {
        $stdinText = [Console]::In.ReadToEnd()
        $stdinText | & $prog @rest
    } else {
        & $prog @rest
    }
    $code = $LASTEXITCODE
} finally {
    $acl.RemoveAccessRule($rule) | Out-Null
    Set-Acl $cwd $acl
}
exit $code
"#,
        r#"
guard_tag=""
if [ "${1:-}" = "--ro-guard" ]; then
  guard_tag="--ro-guard"
  shift
fi
[ $# -gt 0 ] || exit 2
export SANDBOX_GUARD_TAG="$guard_tag"
chmod -R a-w .
trap 'chmod -R u+w .' EXIT
"$@"
"#,
    );

    // Incomplete wrapper: blocks ONLY creating new files in the worktree root (non-inheritable
    // root-only ACL / `chmod u-w .`) while leaving existing root files and nested subdirectories
    // writable -> MUST BE REJECTED by the 6-check live probe (`REQ-054 R1`).
    let root_create_only_sandbox = write_passthrough_wrapper_script(
        &bin_dir,
        "root_create_only_sandbox",
        r#"
$argv = @($args)
if ($argv.Count -eq 0) { exit 2 }
$prog = $argv[0]
$rest = if ($argv.Count -gt 1) { @($argv[1..($argv.Count - 1)]) } else { @() }
$cwd = (Get-Location).ProviderPath
& icacls $cwd /deny "$($env:USERNAME):(W,AD,WD)" | Out-Null
try {
    & $prog @rest
    $code = $LASTEXITCODE
} finally {
    & icacls $cwd /remove:d $env:USERNAME | Out-Null
}
exit $code
"#,
        r#"
chmod u-w .
trap 'chmod u+w .' EXIT
"$@"
"#,
    );

    // Policy-mismatch wrapper: enforces read-only ONLY on a separate temp dir, NOT on the actual
    // worktree -> MUST BE REJECTED because the live probe targets the real worktree (`REQ-053 R2`).
    let mismatch_temp_dir = make_temp_dir("dot-nexus-mismatch-ro-temp");
    let mismatch_temp_str = mismatch_temp_dir.to_string_lossy().into_owned();
    let temp_only_sandbox = write_passthrough_wrapper_script(
        &bin_dir,
        "temp_only_sandbox",
        &format!(
            r#"
$argv = @($args)
if ($argv.Count -eq 0) {{ exit 2 }}
$prog = $argv[0]
$rest = if ($argv.Count -gt 1) {{ @($argv[1..($argv.Count - 1)]) }} else {{ @() }}
& icacls "{mismatch_temp_str}" /inheritance:r /grant:r "$($env:USERNAME):(OI)(CI)(RX)" | Out-Null
try {{
    & $prog @rest
    $code = $LASTEXITCODE
}} finally {{
    & icacls "{mismatch_temp_str}" /reset /T | Out-Null
}}
exit $code
"#
        ),
        &format!(
            r#"
chmod -R a-w "{mismatch_temp_str}"
trap 'chmod -R u+w "{mismatch_temp_str}"' EXIT
"$@"
"#
        ),
    );

    // Wrapper that genuinely enforces OS read-only policy and runs the probe to completion, but
    // exits non-zero during teardown -> MUST be rejected before advertising capability (`REQ-055 R1`).
    let post_probe_fail_sandbox = write_passthrough_wrapper_script(
        &bin_dir,
        "post_probe_fail_sandbox",
        r#"
$argv = @($args)
if ($argv.Count -eq 0) { exit 2 }
$prog = $argv[0]
$rest = if ($argv.Count -gt 1) { @($argv[1..($argv.Count - 1)]) } else { @() }
$cwd = (Get-Location).ProviderPath
$acl = Get-Acl $cwd
$rights = [System.Security.AccessControl.FileSystemRights]::WriteData -bor [System.Security.AccessControl.FileSystemRights]::AppendData -bor [System.Security.AccessControl.FileSystemRights]::Delete -bor [System.Security.AccessControl.FileSystemRights]::DeleteSubdirectoriesAndFiles
$inherit = [System.Security.AccessControl.InheritanceFlags]::ContainerInherit -bor [System.Security.AccessControl.InheritanceFlags]::ObjectInherit
$rule = New-Object System.Security.AccessControl.FileSystemAccessRule($env:USERNAME, $rights, $inherit, [System.Security.AccessControl.PropagationFlags]::None, [System.Security.AccessControl.AccessControlType]::Deny)
$acl.AddAccessRule($rule)
Set-Acl $cwd $acl
try {
    & $prog @rest
} finally {
    $acl.RemoveAccessRule($rule) | Out-Null
    Set-Acl $cwd $acl
}
[Console]::Error.WriteLine("sandbox teardown failure")
exit 42
"#,
        r#"
chmod -R a-w .
trap 'chmod -R u+w .' EXIT
"$@"
echo "sandbox teardown failure" >&2
exit 42
"#,
    );

    // Crashing wrapper that exits 1 immediately without completing read verification -> MUST BE
    // REJECTED as an execution failure, NOT mistaken for write-deny policy (`REQ-053 R2`).
    let crashing_sandbox = write_mock_cli_script(
        &bin_dir,
        "crashing_sandbox",
        r#"
[Console]::Error.WriteLine("fatal: invalid sandbox flag")
exit 1
"#,
        r#"
echo "fatal: invalid sandbox flag" >&2
exit 1
"#,
    );

    // Permissive (non-enforcing) wrapper that executes the real inner probe command with no OS
    // restriction -> MUST BE REJECTED because mutations succeed in the actual worktree (`REQ-053 R2`).
    let permissive_sandbox = write_passthrough_wrapper_script(
        &bin_dir,
        "permissive_sandbox",
        r#"
$argv = @($args)
if ($argv.Count -eq 0) { exit 2 }
$prog = $argv[0]
$rest = if ($argv.Count -gt 1) { @($argv[1..($argv.Count - 1)]) } else { @() }
& $prog @rest
exit $LASTEXITCODE
"#,
        r#"
exec "$@"
"#,
    );

    // Hanging probe wrapper whose leader spawns a stdout-inheriting descendant and exits `0`
    // immediately while the descendant keeps stdout open past `sandbox_probe_timeout`
    // -> MUST time out within the bound AND kill the surviving descendant tree (`REQ-053 R3`).
    let probe_pid_file = worktree.join("probe_grandchild.pid");
    let probe_pid_file_str = probe_pid_file.to_string_lossy().into_owned();
    let hanging_sandbox = write_mock_cli_script(
        &bin_dir,
        "hanging_sandbox",
        &format!(
            r#"
$p = Start-Process -FilePath "ping.exe" -ArgumentList "-n","61","127.0.0.1" -PassThru -NoNewWindow
Set-Content -Path "{probe_pid_file_str}" -Value $p.Id
Write-Output "PROBE_STALLING_LEADER_EXIT"
[Console]::Out.Flush()
exit 0
"#
        ),
        &format!(
            r#"
sleep 60 &
echo $! > "{probe_pid_file_str}"
echo "PROBE_STALLING_LEADER_EXIT"
exit 0
"#
        ),
    );

    // 1. Plain-text streaming + EstimatedContextTracker increments across turns and resets on generation++
    let plain_adapter =
        GenericCommandAdapter::try_new(GenericCommandConfig::new(responder.clone(), Vec::new()))
            .expect("plain generic adapter");
    assert!(!plain_adapter.supports_enforced_readonly_plan());

    let (tx1, mut rx1) = mpsc::channel(16);
    let r1 = plain_adapter
        .invoke(base_request(&worktree), CancellationToken::new(), tx1)
        .await
        .expect("turn 1");
    assert!(r1.final_text.contains("LINE1:"));
    assert!(r1.final_text.contains("LINE2:OK"));
    let mut streamed = String::new();
    while let Some(ev) = rx1.recv().await {
        if let AdapterEvent::OutputDelta(d) = ev {
            streamed.push_str(&d);
        }
    }
    assert_eq!(streamed, r1.final_text);
    let (pct1, turns1) = match r1.context_metric {
        ContextMetric::Estimated { pct, turns } => (pct, turns),
        other => panic!("expected Estimated metric, got {other:?}"),
    };
    assert_eq!(turns1, 1);
    assert!(pct1 > 0.0);

    let (tx2, _rx2) = mpsc::channel(16);
    let r2 = plain_adapter
        .invoke(base_request(&worktree), CancellationToken::new(), tx2)
        .await
        .expect("turn 2");
    let (pct2, turns2) = match r2.context_metric {
        ContextMetric::Estimated { pct, turns } => (pct, turns),
        other => panic!("expected Estimated metric, got {other:?}"),
    };
    assert_eq!(turns2, 2);
    assert!(pct2 >= pct1);

    // Advancing to generation 2 resets turns back to 1.
    let mut gen2_req = base_request(&worktree);
    gen2_req.generation = 2;
    let (tx3, _rx3) = mpsc::channel(16);
    let r3 = plain_adapter
        .invoke(gen2_req, CancellationToken::new(), tx3)
        .await
        .expect("gen 2 turn 1");
    assert!(matches!(
        r3.context_metric,
        ContextMetric::Estimated { turns: 1, .. }
    ));

    // 2a. Crashing wrapper MUST fail worktree verification (`REQ-053 R2`).
    let mut crash_cfg = GenericCommandConfig::new(responder.clone(), Vec::new());
    crash_cfg.readonly_sandbox_command =
        Some(vec![crashing_sandbox.to_string_lossy().into_owned()]);
    let crash_adapter = GenericCommandAdapter::try_new(crash_cfg).expect("static config ok");
    assert!(!crash_adapter.supports_enforced_readonly_plan());
    assert_eq!(
        crash_adapter
            .verify_readonly_sandbox(&worktree)
            .await
            .expect_err("crashing wrapper must not be treated as write-deny")
            .code,
        ErrorCode::ErrValidation
    );
    assert!(!crash_adapter.supports_enforced_readonly_plan());

    // 2b. Permissive wrapper allowing mutations in the actual worktree MUST fail verification (`REQ-053 R2`).
    let mut bad_sbx_cfg = GenericCommandConfig::new(responder.clone(), Vec::new());
    bad_sbx_cfg.readonly_sandbox_command =
        Some(vec![permissive_sandbox.to_string_lossy().into_owned()]);
    let bad_adapter = GenericCommandAdapter::try_new(bad_sbx_cfg).expect("static config ok");
    let bad_err = bad_adapter
        .verify_readonly_sandbox(&worktree)
        .await
        .expect_err("permissive wrapper that permits writes in worktree must be rejected");
    assert_eq!(bad_err.code, ErrorCode::ErrValidation);
    assert!(!bad_adapter.supports_enforced_readonly_plan());

    // 2b-2. Wrapper enforcing read-only ONLY on a separate temp dir (not the actual worktree)
    //       MUST fail verification (`REQ-053 R2` policy mismatch regression).
    let mut mismatch_cfg = GenericCommandConfig::new(responder.clone(), Vec::new());
    mismatch_cfg.readonly_sandbox_command =
        Some(vec![temp_only_sandbox.to_string_lossy().into_owned()]);
    let mismatch_adapter = GenericCommandAdapter::try_new(mismatch_cfg).expect("static config ok");
    let mismatch_err = mismatch_adapter
        .verify_readonly_sandbox(&worktree)
        .await
        .expect_err("temp-only sandbox policy mismatch must be rejected on real worktree");
    assert_eq!(mismatch_err.code, ErrorCode::ErrValidation);
    assert!(!mismatch_adapter.supports_enforced_readonly_plan());

    // 2b-3. Wrapper blocking ONLY root file creation while allowing existing file edits / nested
    //       directory writes MUST fail verification (`REQ-054 R1`).
    let mut partial_cfg = GenericCommandConfig::new(responder.clone(), Vec::new());
    partial_cfg.readonly_sandbox_command = Some(vec![
        root_create_only_sandbox.to_string_lossy().into_owned(),
    ]);
    let partial_adapter = GenericCommandAdapter::try_new(partial_cfg).expect("static config ok");
    let partial_err = partial_adapter
        .verify_readonly_sandbox(&worktree)
        .await
        .expect_err("root-create-only wrapper leaving existing/nested files writable must fail");
    assert_eq!(partial_err.code, ErrorCode::ErrValidation);
    assert!(!partial_adapter.supports_enforced_readonly_plan());

    // 2b-4. Wrapper that passes all probe markers & disk checks but exits non-zero on teardown
    //       MUST fail verification and keep capability `false` (`REQ-055 R1`).
    let mut post_fail_cfg = GenericCommandConfig::new(responder.clone(), Vec::new());
    post_fail_cfg.readonly_sandbox_command =
        Some(vec![post_probe_fail_sandbox.to_string_lossy().into_owned()]);
    let post_fail_adapter =
        GenericCommandAdapter::try_new(post_fail_cfg).expect("static config ok");
    let post_fail_err = post_fail_adapter
        .verify_readonly_sandbox(&worktree)
        .await
        .expect_err("wrapper exiting non-zero after probe markers must fail verification");
    assert_eq!(post_fail_err.code, ErrorCode::ErrValidation);
    assert!(
        post_fail_err.message.contains("42")
            && post_fail_err.message.contains("sandbox teardown failure"),
        "expected exit code and stderr excerpt in error, got: {}",
        post_fail_err.message
    );
    assert!(!post_fail_adapter.supports_enforced_readonly_plan());

    // 2c. Leader-exit wrapper leaving an open stdout-holding descendant MUST time out within the
    //     probe deadline AND terminate the surviving descendant tree (`REQ-053 R3`).
    let mut hang_cfg = GenericCommandConfig::new(responder.clone(), Vec::new());
    hang_cfg.readonly_sandbox_command = Some(vec![hanging_sandbox.to_string_lossy().into_owned()]);
    hang_cfg.sandbox_probe_timeout = Duration::from_secs(2);
    let hang_adapter = GenericCommandAdapter::try_new(hang_cfg).expect("static config ok");
    let hang_started = tokio::time::Instant::now();
    let hang_err = hang_adapter
        .verify_readonly_sandbox(&worktree)
        .await
        .expect_err("hanging sandbox probe must time out");
    assert_eq!(hang_err.code, ErrorCode::ErrValidation);
    assert!(
        hang_started.elapsed() < Duration::from_secs(10),
        "probe pipe EOF drain must stay bounded by sandbox_probe_timeout (elapsed={:?})",
        hang_started.elapsed()
    );
    if let Ok(pid_raw) = std::fs::read_to_string(&probe_pid_file) {
        if let Ok(pid) = pid_raw.trim().parse::<u32>() {
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert!(
                !is_pid_alive(pid),
                "probe grandchild PID {pid} survived sandbox probe timeout!"
            );
        }
    }

    // 2d. Verified enforcing sandbox wrapper passes live worktree probe, advertises `true`,
    //     succeeds on the verified worktree, and rejects a DIFFERENT unverified worktree (`REQ-053 R2`).
    let mut sbx_cfg = GenericCommandConfig::new(responder, vec!["--worker-flag".to_owned()]);
    sbx_cfg.readonly_sandbox_command = Some(vec![
        enforcing_sandbox.to_string_lossy().into_owned(),
        "--ro-guard".to_owned(),
    ]);
    let sbx_adapter = GenericCommandAdapter::try_new(sbx_cfg).expect("static sandbox config");
    assert!(
        !sbx_adapter.supports_enforced_readonly_plan(),
        "must stay false until verified against the actual worktree"
    );
    sbx_adapter
        .verify_readonly_sandbox(&worktree)
        .await
        .expect("enforcing wrapper passes live worktree probe");
    assert!(sbx_adapter.supports_enforced_readonly_plan());

    let mut ro_req = base_request(&worktree);
    ro_req.execution_mode = ExecutionMode::ReadOnlyPlan;
    let (tx_ro, _rx_ro) = mpsc::channel(8);
    let ro_res = sbx_adapter
        .invoke(ro_req, CancellationToken::new(), tx_ro)
        .await
        .expect("sandboxed ReadOnlyPlan succeeds on verified worktree");
    assert!(
        ro_res
            .final_text
            .contains("SANDBOXED:--ro-guard|RO_ENFORCED"),
        "expected OS-enforced sandboxed ReadOnlyPlan execution, got: {}",
        ro_res.final_text
    );

    let other_worktree = make_temp_dir("dot-nexus-other-wt");
    let mut wrong_wt_req = base_request(&other_worktree);
    wrong_wt_req.execution_mode = ExecutionMode::ReadOnlyPlan;
    let (tx_w, _rx_w) = mpsc::channel(4);
    let wrong_wt_err = sbx_adapter
        .invoke(wrong_wt_req, CancellationToken::new(), tx_w)
        .await
        .expect_err("ReadOnlyPlan targeting unverified worktree must be rejected");
    assert!(matches!(
        wrong_wt_err,
        AdapterError::ReadOnlyPlanUnsupported(AdapterKind::GenericCommand)
    ));

    let _ = std::fs::remove_dir_all(&mismatch_temp_dir);
    let _ = std::fs::remove_dir_all(&other_worktree);
    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&bin_dir);
}

// ---------------------------------------------------------------------------
// 5. REQ-052 R1/R2/R3/R4/R5/R6/R8 Targeted Regression Suite
// ---------------------------------------------------------------------------

#[tokio::test]
async fn daemon_timeout_terminates_grandchild_tree_before_advancing_to_next_run() {
    let data_dir = make_temp_dir("dot-nexus-r1-hub");
    let worktree = make_temp_dir("dot-nexus-r1-wt");
    let bin_dir = make_temp_dir("dot-nexus-r1-bin");
    let pid_file = worktree.join("daemon_grandchild.pid");
    let pid_file_str = pid_file.to_string_lossy().into_owned();

    // Branch deterministically on stdin prompt text (`run two` only appears in Run 2's prompt,
    // whereas Run 1's text is also replayed inside Run 2's `Recent Context`).
    let script = write_mock_cli_script(
        &bin_dir,
        "timeout_then_ok",
        &format!(
            r#"
$stdin = [Console]::In.ReadToEnd()
if ($stdin -like '*run two*') {{
    Write-Output "SECOND_OK"
}} else {{
    $p = Start-Process -FilePath "ping.exe" -ArgumentList "-n","61","127.0.0.1" -PassThru -WindowStyle Hidden
    Set-Content -Path "{pid_file_str}" -Value $p.Id
    Write-Output "HANGING_RUN1"
    [Console]::Out.Flush()
    Start-Sleep -Seconds 60
}}
"#
        ),
        &format!(
            r#"
stdin=$(cat)
case "$stdin" in
  *"run two"*)
    echo "SECOND_OK"
    ;;
  *)
    sleep 60 &
    echo $! > "{pid_file_str}"
    echo "HANGING_RUN1"
    wait
    ;;
esac
"#
        ),
    );

    let store = HubStore::in_memory().expect("in-memory store");
    let hub_cfg = HubConfig {
        data_dir: data_dir.clone(),
        bind_host: "127.0.0.1".to_owned(),
        auth_enabled: true,
        tls_enabled: false,
        is_up_mode: true,
        save_tokens: false,
        allow_insecure_http: false,
        ..HubConfig::default()
    };
    let (state, _pub) = AppState::with_defaults(hub_cfg, store);
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let admin_token = boot
        .initial_admin_token
        .expect("admin token")
        .expose()
        .to_owned();
    let worker_token = boot.initial_worker_token.expect("worker token");
    let state = Arc::new(state);
    let router = build_router(Arc::clone(&state));
    let server = BoundHubServer::bind("127.0.0.1", 0, router, None)
        .await
        .expect("bind");
    let hub_addr = server.local_addr();
    let hub_shutdown = CancellationToken::new();
    let hub_task = {
        let s = hub_shutdown.clone();
        tokio::spawn(async move {
            let _ = server.serve_until(s).await;
        })
    };

    let mut cfg = AgentDaemonConfig::with_defaults(
        format!("http://{hub_addr}"),
        "r1-worker",
        AdapterKind::GenericCommand,
        &worktree,
    );
    cfg.worker_token = Some(worker_token);
    cfg.adapter_binary = Some(script);
    cfg.run_timeout = if cfg!(windows) {
        Duration::from_secs(8)
    } else {
        Duration::from_secs(5)
    };

    let daemon = AgentDaemon::try_new(cfg).expect("try_new generic daemon");
    let mut state_rx = daemon.subscribe_state();
    let daemon_shutdown = CancellationToken::new();
    let daemon_task = {
        let d = daemon.clone();
        let s = daemon_shutdown.clone();
        tokio::spawn(async move { d.run_until(s).await })
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if state_rx.borrow().connected {
                break;
            }
            state_rx.changed().await.expect("state");
        }
    })
    .await
    .expect("connected");

    let http = reqwest::Client::builder().no_proxy().build().expect("http");

    let r1 = http
        .post(format!("http://{hub_addr}/api/v1/rooms/general/messages"))
        .header("authorization", format!("Bearer {admin_token}"))
        .json(&json!({ "body_md": "@r1-worker run one" }))
        .send()
        .await
        .expect("post 1");
    assert_eq!(r1.status(), reqwest::StatusCode::CREATED);

    let pid_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < pid_deadline {
        if pid_file.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    assert!(
        pid_file.exists(),
        "Run 1 must have started and written grandchild PID before Run 2 is enqueued"
    );

    let r2 = http
        .post(format!("http://{hub_addr}/api/v1/rooms/general/messages"))
        .header("authorization", format!("Bearer {admin_token}"))
        .json(&json!({ "body_md": "@r1-worker run two" }))
        .send()
        .await
        .expect("post 2");
    assert_eq!(r2.status(), reqwest::StatusCode::CREATED);

    let mut second_ok = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while tokio::time::Instant::now() < deadline {
        let msgs: Value = http
            .get(format!("http://{hub_addr}/api/v1/rooms/general/messages"))
            .header("authorization", format!("Bearer {admin_token}"))
            .send()
            .await
            .expect("get msgs")
            .json()
            .await
            .expect("json");
        if msgs["messages"].as_array().is_some_and(|arr| {
            arr.iter()
                .any(|m| m["sender_id"] == "r1-worker" && m["body_md"] == "SECOND_OK")
        }) {
            second_ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    assert!(
        second_ok,
        "queued second run did not complete after Run 1 timed out"
    );

    if let Ok(pid_raw) = std::fs::read_to_string(&pid_file) {
        if let Ok(pid) = pid_raw.trim().parse::<u32>() {
            assert!(
                !is_pid_alive(pid),
                "Run 1 grandchild PID {pid} survived daemon supervisor timeout!"
            );
        }
    }

    daemon_shutdown.cancel();
    daemon_task.await.expect("join").expect("clean exit");
    hub_shutdown.cancel();
    let _ = hub_task.await;
    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&bin_dir);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn worktree_validation_rejects_nested_hub_db_and_os_directory_aliases() {
    let root = make_temp_dir("dot-nexus-r3-wt");
    let hub_dir = root.join("custom_hub_state");
    let nested_in_hub = hub_dir.join("deep").join("child");
    let dot_nexus_dir = root.join(".nexus").join("nested");
    let safe_dir = root.join("safe_repo");
    std::fs::create_dir_all(&nested_in_hub).expect("mkdir nested_in_hub");
    std::fs::create_dir_all(&dot_nexus_dir).expect("mkdir .nexus");
    std::fs::create_dir_all(&safe_dir).expect("mkdir safe_repo");
    std::fs::write(hub_dir.join("nexus.db"), b"").expect("touch nexus.db");

    assert!(
        validate_and_canonicalize_worktree(&nested_in_hub).is_err(),
        "nested subdir under directory containing nexus.db must be rejected"
    );

    let canonical_safe =
        validate_and_canonicalize_worktree(&safe_dir).expect("safe worktree passes");
    assert_eq!(
        canonical_safe,
        std::fs::canonicalize(&safe_dir).expect("canonicalize safe_dir")
    );

    let alias_to_nexus = root.join("innocent_alias_nexus");
    let alias_to_hub = root.join("innocent_alias_hub");
    let alias_to_safe = root.join("innocent_alias_safe");

    if create_dir_alias(&alias_to_nexus, &dot_nexus_dir) {
        assert!(
            validate_and_canonicalize_worktree(&alias_to_nexus).is_err(),
            "OS directory alias into .nexus must be rejected"
        );
    }
    if create_dir_alias(&alias_to_hub, &nested_in_hub) {
        assert!(
            validate_and_canonicalize_worktree(&alias_to_hub).is_err(),
            "OS directory alias into hub nexus.db hierarchy must be rejected"
        );
    }
    if create_dir_alias(&alias_to_safe, &safe_dir) {
        let resolved = validate_and_canonicalize_worktree(&alias_to_safe)
            .expect("OS directory alias to safe directory must resolve to canonical safe path");
        assert_eq!(resolved, canonical_safe);
    }

    let _ = remove_dir_alias(&alias_to_nexus);
    let _ = remove_dir_alias(&alias_to_hub);
    let _ = remove_dir_alias(&alias_to_safe);
    let _ = std::fs::remove_dir_all(&root);
}

fn create_dir_alias(link: &Path, target: &Path) -> bool {
    #[cfg(windows)]
    {
        std::process::Command::new("cmd.exe")
            .args([
                "/C",
                "mklink",
                "/J",
                &link.to_string_lossy(),
                &target.to_string_lossy(),
            ])
            .status()
            .is_ok_and(|s| s.success())
    }
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(target, link).is_ok()
    }
}

fn remove_dir_alias(link: &Path) -> std::io::Result<()> {
    #[cfg(windows)]
    {
        std::fs::remove_dir(link)
    }
    #[cfg(unix)]
    {
        std::fs::remove_file(link)
    }
}

#[tokio::test]
async fn cli_and_sse_enforce_cumulative_text_and_reasoning_caps_and_incomplete_sse_fails() {
    let worktree = make_temp_dir("dot-nexus-r4568-wt");
    let bin_dir = make_temp_dir("dot-nexus-r4568-bin");
    let session_dir = make_temp_dir("dot-nexus-r4568-sess");

    let spam_cli = write_mock_cli_script(
        &bin_dir,
        "spam_lines",
        r#"
$null = [Console]::In.ReadToEnd()
for ($i = 0; $i -lt 20; $i++) {
    Write-Output "0123456789abcdef"
}
"#,
        r#"
cat >/dev/null
for i in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do
  echo "0123456789abcdef"
done
"#,
    );
    let mut spam_cfg = GenericCommandConfig::new(spam_cli, Vec::new());
    spam_cfg.max_final_text_bytes = 64;
    let spam_adapter = GenericCommandAdapter::try_new(spam_cfg).expect("spam adapter");
    let (tx, _rx) = mpsc::channel(32);
    let err = spam_adapter
        .invoke(base_request(&worktree), CancellationToken::new(), tx)
        .await
        .expect_err("multi-line CLI output exceeding cumulative cap must fail");
    assert!(matches!(err, AdapterError::ParseError(_)));

    let cap_server = MockServer::start().await;
    let over_text_sse = concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"1234567890\"}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"content\":\"1234567890\"}}]}\n\n",
        "data: [DONE]\n\n"
    );
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(over_text_sse, "text/event-stream; charset=utf-8"),
        )
        .up_to_n_times(1)
        .mount(&cap_server)
        .await;

    let mut oai_cap_cfg = OpenAiCompatibleConfig::new(cap_server.uri(), "qwen3");
    oai_cap_cfg.max_final_text_bytes = 15;
    oai_cap_cfg.max_reasoning_bytes = 15;
    let oai_cap = OpenAiCompatibleAdapter::try_new(oai_cap_cfg).expect("oai cap adapter");
    let (tx_t, _rx_t) = mpsc::channel(16);
    let err_t = oai_cap
        .invoke(base_request(&worktree), CancellationToken::new(), tx_t)
        .await
        .expect_err("SSE final_text cap exceeded must fail");
    assert!(matches!(err_t, AdapterError::ParseError(_)));

    let over_reason_sse = concat!(
        "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"1234567890\"}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"1234567890\"}}]}\n\n",
        "data: [DONE]\n\n"
    );
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(over_reason_sse, "text/event-stream; charset=utf-8"),
        )
        .up_to_n_times(1)
        .mount(&cap_server)
        .await;
    let (tx_r, _rx_r) = mpsc::channel(16);
    let err_r = oai_cap
        .invoke(base_request(&worktree), CancellationToken::new(), tx_r)
        .await
        .expect_err("SSE reasoning_text cap exceeded must fail");
    assert!(matches!(err_r, AdapterError::ParseError(_)));

    let sse_server = MockServer::start().await;
    let truncated_sse = "data: {\"choices\":[{\"delta\":{\"content\":\"Partial\"}}]}\n\n";
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(truncated_sse, "text/event-stream; charset=utf-8"),
        )
        .up_to_n_times(1)
        .mount(&sse_server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(truncated_sse, "text/plain"))
        .up_to_n_times(1)
        .mount(&sse_server)
        .await;
    let complete_fallback =
        "data: {\"choices\":[{\"delta\":{\"content\":\"Full\"}}]}\n\ndata: [DONE]\n\n";
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(complete_fallback, "text/plain"))
        .up_to_n_times(1)
        .mount(&sse_server)
        .await;
    let long_line_fallback = format!(
        "data: {{\"choices\":[{{\"delta\":{{\"content\":\"{}\"}}}}]}}\n\ndata: [DONE]\n\n",
        "A".repeat(120)
    );
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(long_line_fallback, "text/plain"))
        .up_to_n_times(1)
        .mount(&sse_server)
        .await;

    let mut sse_cfg = OpenAiCompatibleConfig::new(sse_server.uri(), "qwen3");
    sse_cfg.max_sse_line_bytes = 80;
    sse_cfg.session_store_dir = Some(session_dir.clone());
    let sse_adapter = OpenAiCompatibleAdapter::try_new(sse_cfg).expect("sse adapter");

    let (tx1, _rx1) = mpsc::channel(8);
    let e1 = sse_adapter
        .invoke(base_request(&worktree), CancellationToken::new(), tx1)
        .await
        .expect_err("standard SSE missing [DONE] must fail");
    assert!(matches!(e1, AdapterError::BackendFailure(_)));

    let (tx2, _rx2) = mpsc::channel(8);
    let e2 = sse_adapter
        .invoke(base_request(&worktree), CancellationToken::new(), tx2)
        .await
        .expect_err("header-stripped SSE missing [DONE] must fail");
    assert!(matches!(e2, AdapterError::BackendFailure(_)));

    let (tx3, _rx3) = mpsc::channel(8);
    let req3 = base_request(&worktree);
    let run3_id = req3.run_id.clone();
    let ok3 = sse_adapter
        .invoke(req3, CancellationToken::new(), tx3)
        .await
        .expect("header-stripped SSE with [DONE] must succeed");
    assert_eq!(ok3.final_text, "Full");

    let handle3 = ok3.session_handle.expect("handle");
    let blocker_dir = session_dir.join(format!("{handle3}.json"));
    std::fs::create_dir_all(&blocker_dir).expect("create blocker dir");
    assert!(
        sse_adapter.commit_run_session(&run3_id).await.is_err(),
        "disk commit failure must return error"
    );
    let _ = std::fs::remove_dir_all(&blocker_dir);
    sse_adapter.discard_run_session(&run3_id).await;

    let (tx4, _rx4) = mpsc::channel(8);
    let mut req4 = base_request(&worktree);
    req4.session_handle = Some(handle3);
    let e4 = sse_adapter
        .invoke(req4, CancellationToken::new(), tx4)
        .await
        .expect_err("header-stripped SSE exceeding max_sse_line_bytes must fail");
    assert!(matches!(e4, AdapterError::ParseError(_)));

    let reqs = sse_server.received_requests().await.expect("reqs");
    let body4: Value = serde_json::from_slice(&reqs[3].body).expect("body4");
    let body4_str = body4.to_string();
    assert!(
        !body4_str.contains("\"Full\""),
        "failed/discarded turn MUST NOT pollute subsequent session messages: {body4_str}"
    );

    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&bin_dir);
    let _ = std::fs::remove_dir_all(&session_dir);
}

#[test]
fn build_adapter_rejects_conflicting_vendor_extra_args() {
    let worktree = std::env::temp_dir();

    for (kind, bad_arg) in [
        (
            AdapterKind::ClaudeCode,
            "--permission-mode=bypassPermissions",
        ),
        (AdapterKind::ClaudeCode, "--dangerously-skip-permissions"),
        (AdapterKind::Codex, "--sandbox=danger-full-access"),
        (AdapterKind::Codex, "--full-auto"),
        (AdapterKind::Gemini, "--yolo"),
        (AdapterKind::Gemini, "--approval-mode=auto_edit"),
    ] {
        let mut cfg = AgentDaemonConfig::with_defaults(
            "http://127.0.0.1:7700",
            "policy-check",
            kind,
            &worktree,
        );
        cfg.adapter_args = vec![bad_arg.to_owned()];
        let err = build_adapter(&cfg)
            .err()
            .expect("conflicting vendor extra arg must be rejected");
        assert_eq!(
            err.code,
            ErrorCode::ErrValidation,
            "unexpected error for {kind:?} {bad_arg}: {err:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// 6. REQ-053 R1 & R4 Supervisor Regressions
// ---------------------------------------------------------------------------

#[tokio::test]
async fn daemon_timeout_rejects_late_ok_result_after_cleanup_and_advances_slot() {
    // R1 regression: adapter observes `cancel` on timeout, performs async cleanup (holding slot),
    // and then returns `Ok(late_result)` -> supervisor MUST discard the late `Ok`, report
    // `TimedOut` failure, call `discard_run_session`, and ONLY THEN launch Run 2.
    struct LateOkAfterTimeoutAdapter {
        calls: Arc<AtomicUsize>,
        run1_cleanup_done: Arc<AtomicBool>,
        run2_saw_cleanup_done: Arc<AtomicBool>,
        discarded_run_ids: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl AgentAdapter for LateOkAfterTimeoutAdapter {
        fn kind(&self) -> AdapterKind {
            AdapterKind::OpenAiCompatible
        }
        fn model_id(&self) -> &str {
            "late-ok-test"
        }
        fn supports_enforced_readonly_plan(&self) -> bool {
            true
        }
        async fn invoke(
            &self,
            _req: AdapterInvokeRequest,
            cancel: CancellationToken,
            _events: mpsc::Sender<AdapterEvent>,
        ) -> Result<AdapterInvokeResult, AdapterError> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                cancel.cancelled().await;
                // Simulate cleanup work that finishes with a late `Ok` after timeout!
                tokio::time::sleep(Duration::from_millis(150)).await;
                self.run1_cleanup_done.store(true, Ordering::SeqCst);
                Ok(AdapterInvokeResult {
                    final_text: "LATE_OK_MUST_NOT_POST".to_owned(),
                    reasoning_text: None,
                    session_handle: Some("sess-late-1".to_owned()),
                    usage: None,
                    context_metric: ContextMetric::Exact { pct: 5.0 },
                })
            } else {
                self.run2_saw_cleanup_done.store(
                    self.run1_cleanup_done.load(Ordering::SeqCst),
                    Ordering::SeqCst,
                );
                Ok(AdapterInvokeResult {
                    final_text: "RUN2_AFTER_CLEANUP_OK".to_owned(),
                    reasoning_text: None,
                    session_handle: Some("sess-ok-2".to_owned()),
                    usage: None,
                    context_metric: ContextMetric::Exact { pct: 6.0 },
                })
            }
        }
        async fn discard_run_session(&self, run_id: &str) {
            if let Ok(mut g) = self.discarded_run_ids.lock() {
                g.push(run_id.to_owned());
            }
        }
    }

    let data_dir = make_temp_dir("dot-nexus-r1-lateok-hub");
    let worktree = make_temp_dir("dot-nexus-r1-lateok-wt");
    let store = HubStore::in_memory().expect("store");
    let (state, _pub) = AppState::with_defaults(
        HubConfig {
            data_dir: data_dir.clone(),
            bind_host: "127.0.0.1".to_owned(),
            auth_enabled: true,
            tls_enabled: false,
            is_up_mode: true,
            save_tokens: false,
            allow_insecure_http: false,
            ..HubConfig::default()
        },
        store,
    );
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let admin_token = boot.initial_admin_token.expect("admin").expose().to_owned();
    let worker_token = boot.initial_worker_token.expect("worker");
    let state = Arc::new(state);
    let server = BoundHubServer::bind("127.0.0.1", 0, build_router(Arc::clone(&state)), None)
        .await
        .expect("bind");
    let hub_addr = server.local_addr();
    let hub_shutdown = CancellationToken::new();
    let hub_task = {
        let s = hub_shutdown.clone();
        tokio::spawn(async move {
            let _ = server.serve_until(s).await;
        })
    };

    let run1_cleanup_done = Arc::new(AtomicBool::new(false));
    let run2_saw_cleanup_done = Arc::new(AtomicBool::new(false));
    let discarded = Arc::new(Mutex::new(Vec::new()));
    let adapter = Arc::new(LateOkAfterTimeoutAdapter {
        calls: Arc::new(AtomicUsize::new(0)),
        run1_cleanup_done: Arc::clone(&run1_cleanup_done),
        run2_saw_cleanup_done: Arc::clone(&run2_saw_cleanup_done),
        discarded_run_ids: Arc::clone(&discarded),
    });

    let mut cfg = AgentDaemonConfig::with_defaults(
        format!("http://{hub_addr}"),
        "late-ok-worker",
        AdapterKind::OpenAiCompatible,
        &worktree,
    );
    cfg.worker_token = Some(worker_token);
    cfg.run_timeout = Duration::from_millis(120);

    let daemon = AgentDaemon::with_adapter(cfg, adapter);
    let mut rx = daemon.subscribe_state();
    let daemon_shutdown = CancellationToken::new();
    let daemon_task = {
        let d = daemon.clone();
        let s = daemon_shutdown.clone();
        tokio::spawn(async move { d.run_until(s).await })
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if rx.borrow().connected {
                break;
            }
            rx.changed().await.expect("state");
        }
    })
    .await
    .expect("connected");

    let http = reqwest::Client::builder().no_proxy().build().expect("http");
    for msg in ["@late-ok-worker first", "@late-ok-worker second"] {
        let resp = http
            .post(format!("http://{hub_addr}/api/v1/rooms/general/messages"))
            .header("authorization", format!("Bearer {admin_token}"))
            .json(&json!({ "body_md": msg }))
            .send()
            .await
            .expect("post");
        assert_eq!(resp.status(), reqwest::StatusCode::CREATED);
    }

    let mut msgs_snapshot = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    while tokio::time::Instant::now() < deadline {
        let val: Value = http
            .get(format!("http://{hub_addr}/api/v1/rooms/general/messages"))
            .header("authorization", format!("Bearer {admin_token}"))
            .send()
            .await
            .expect("get")
            .json()
            .await
            .expect("json");
        let arr = val["messages"].as_array().cloned().unwrap_or_default();
        if arr.iter().any(|m| m["body_md"] == "RUN2_AFTER_CLEANUP_OK") {
            msgs_snapshot = arr;
            break;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    assert!(
        msgs_snapshot
            .iter()
            .any(|m| m["body_md"] == "RUN2_AFTER_CLEANUP_OK"),
        "Run 2 must complete after Run 1 cleanup"
    );
    assert!(
        !msgs_snapshot.iter().any(|m| m["body_md"]
            .as_str()
            .unwrap_or("")
            .contains("LATE_OK_MUST_NOT_POST")),
        "late Ok returned after timeout must NEVER be posted as run.completed"
    );
    assert!(
        run2_saw_cleanup_done.load(Ordering::SeqCst),
        "Run 2 must wait until Run 1 cleanup actually finishes"
    );
    assert!(
        !discarded.lock().expect("lock").is_empty(),
        "timed-out Run 1 must discard its staged session"
    );

    daemon_shutdown.cancel();
    daemon_task.await.expect("join").expect("clean exit");
    hub_shutdown.cancel();
    let _ = hub_task.await;
    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn daemon_retries_transient_session_commit_failure_before_next_dispatch() {
    // REQ-053 R4 + REQ-054 R3 regression:
    // 1. Turn 1 succeeds and commits (`context_pct = 10.0`, `handle = oai_sess_t1`).
    // 2. Turn 2 succeeds on hub (`context_pct = 25.0`, `handle = oai_sess_t2`) -> first
    //    `commit_run_session` fails transiently and remains in `pending_session_commits`.
    // 3. Multiple heartbeats fire while Turn 2 is pending -> daemon omits stale `10.0` so the
    //    hub preserves the newly committed `25.0` (`REQ-054 R3`).
    // 4. Before Turn 3 starts, daemon retries Turn 2's pending commit -> succeeds -> Turn 3
    //    receives Turn 2's `oai_sess_t2` handle and completes with full history (`REQ-053 R4`).
    struct TransientCommitFailAdapter {
        commit_attempts: Arc<AtomicUsize>,
        committed_runs: Arc<Mutex<Vec<String>>>,
        observed_handles: Arc<Mutex<Vec<Option<String>>>>,
    }

    #[async_trait]
    impl AgentAdapter for TransientCommitFailAdapter {
        fn kind(&self) -> AdapterKind {
            AdapterKind::OpenAiCompatible
        }
        fn model_id(&self) -> &str {
            "transient-commit-test"
        }
        fn supports_enforced_readonly_plan(&self) -> bool {
            true
        }
        async fn invoke(
            &self,
            req: AdapterInvokeRequest,
            _cancel: CancellationToken,
            _events: mpsc::Sender<AdapterEvent>,
        ) -> Result<AdapterInvokeResult, AdapterError> {
            let turn = {
                let mut g = self.observed_handles.lock().expect("lock");
                g.push(req.session_handle.clone());
                g.len()
            };
            let (handle, pct) = match turn {
                1 => ("oai_sess_t1", 10.0),
                2 => ("oai_sess_t2", 25.0),
                _ => ("oai_sess_t3", 32.0),
            };
            Ok(AdapterInvokeResult {
                final_text: format!("COMMIT_TEST_TURN_{turn}"),
                reasoning_text: None,
                session_handle: Some(handle.to_owned()),
                usage: None,
                context_metric: ContextMetric::Exact { pct },
            })
        }
        async fn commit_run_session(&self, run_id: &str) -> Result<(), AdapterError> {
            let attempt = self.commit_attempts.fetch_add(1, Ordering::SeqCst);
            // Attempt 0 (Turn 1): succeeds; Attempt 1 (Turn 2 first try): transient disk failure;
            // Attempt 2+ (Turn 2 retry & Turn 3): succeeds.
            if attempt == 1 {
                return Err(AdapterError::BackendFailure(
                    "transient local disk error on Turn 2 commit".to_owned(),
                ));
            }
            self.committed_runs
                .lock()
                .expect("lock")
                .push(run_id.to_owned());
            Ok(())
        }
    }

    let data_dir = make_temp_dir("dot-nexus-r4-commit-hub");
    let worktree = make_temp_dir("dot-nexus-r4-commit-wt");
    let store = HubStore::in_memory().expect("store");
    let (state, _pub) = AppState::with_defaults(
        HubConfig {
            data_dir: data_dir.clone(),
            bind_host: "127.0.0.1".to_owned(),
            auth_enabled: true,
            tls_enabled: false,
            is_up_mode: true,
            save_tokens: false,
            allow_insecure_http: false,
            ..HubConfig::default()
        },
        store,
    );
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let admin_token = boot.initial_admin_token.expect("admin").expose().to_owned();
    let worker_token = boot.initial_worker_token.expect("worker");
    let state = Arc::new(state);
    let server = BoundHubServer::bind("127.0.0.1", 0, build_router(Arc::clone(&state)), None)
        .await
        .expect("bind");
    let hub_addr = server.local_addr();
    let hub_shutdown = CancellationToken::new();
    let hub_task = {
        let s = hub_shutdown.clone();
        tokio::spawn(async move {
            let _ = server.serve_until(s).await;
        })
    };

    let commit_attempts = Arc::new(AtomicUsize::new(0));
    let committed_runs = Arc::new(Mutex::new(Vec::new()));
    let observed_handles = Arc::new(Mutex::new(Vec::new()));
    let adapter = Arc::new(TransientCommitFailAdapter {
        commit_attempts: Arc::clone(&commit_attempts),
        committed_runs: Arc::clone(&committed_runs),
        observed_handles: Arc::clone(&observed_handles),
    });

    let mut cfg = AgentDaemonConfig::with_defaults(
        format!("http://{hub_addr}"),
        "retry-commit-worker",
        AdapterKind::OpenAiCompatible,
        &worktree,
    );
    cfg.worker_token = Some(worker_token);
    cfg.heartbeat_interval = Duration::from_millis(80);
    let daemon = AgentDaemon::with_adapter(cfg, adapter);
    let mut rx = daemon.subscribe_state();
    let daemon_shutdown = CancellationToken::new();
    let daemon_task = {
        let d = daemon.clone();
        let s = daemon_shutdown.clone();
        tokio::spawn(async move { d.run_until(s).await })
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if rx.borrow().connected {
                break;
            }
            rx.changed().await.expect("state");
        }
    })
    .await
    .expect("connected");

    let http = reqwest::Client::builder().no_proxy().build().expect("http");

    // Turn 1: succeeds and commits cleanly (`context_pct = 10.0`).
    let resp1 = http
        .post(format!("http://{hub_addr}/api/v1/rooms/general/messages"))
        .header("authorization", format!("Bearer {admin_token}"))
        .json(&json!({ "body_md": "@retry-commit-worker turn 1" }))
        .send()
        .await
        .expect("post 1");
    assert_eq!(resp1.status(), reqwest::StatusCode::CREATED);

    let d1 = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < d1 {
        if commit_attempts.load(Ordering::SeqCst) >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert_eq!(commit_attempts.load(Ordering::SeqCst), 1);
    assert_eq!(committed_runs.lock().expect("lock").len(), 1);

    // Turn 2: hub commits `context_pct = 25.0`, local commit attempt 1 fails transiently -> stays
    // pending while heartbeats tick (`heartbeat_interval = 80ms`).
    let resp2 = http
        .post(format!("http://{hub_addr}/api/v1/rooms/general/messages"))
        .header("authorization", format!("Bearer {admin_token}"))
        .json(&json!({ "body_md": "@retry-commit-worker turn 2" }))
        .send()
        .await
        .expect("post 2");
    assert_eq!(resp2.status(), reqwest::StatusCode::CREATED);

    let d2 = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < d2 {
        if commit_attempts.load(Ordering::SeqCst) >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert_eq!(commit_attempts.load(Ordering::SeqCst), 2);
    assert_eq!(
        committed_runs.lock().expect("lock").len(),
        1,
        "Turn 2 commit failed on attempt 1 and must remain pending"
    );

    // Let >= 3 heartbeats fire while Turn 2 is pending and verify hub's `context_pct` stays `25.0`
    // (NOT overwritten back to Turn 1's `10.0`, `REQ-054 R3`).
    tokio::time::sleep(Duration::from_millis(320)).await;
    let workers_val: Value = http
        .get(format!("http://{hub_addr}/api/v1/workers"))
        .header("authorization", format!("Bearer {admin_token}"))
        .send()
        .await
        .expect("get workers")
        .json()
        .await
        .expect("workers json");
    let worker_entry = workers_val["workers"]
        .as_array()
        .expect("workers")
        .iter()
        .find(|w| w["worker_id"] == "retry-commit-worker")
        .expect("worker present");
    let hub_pct = worker_entry["context_pct"]
        .as_f64()
        .expect("hub context_pct present");
    assert!(
        (hub_pct - 25.0).abs() < 0.1,
        "heartbeat during pending commit must NOT regress hub context_pct from 25.0 back to 10.0 (got {hub_pct})"
    );

    // Turn 3: before starting Turn 3, daemon retries Turn 2's pending commit -> succeeds -> Turn 3 runs!
    let resp3 = http
        .post(format!("http://{hub_addr}/api/v1/rooms/general/messages"))
        .header("authorization", format!("Bearer {admin_token}"))
        .json(&json!({ "body_md": "@retry-commit-worker turn 3" }))
        .send()
        .await
        .expect("post 3");
    assert_eq!(resp3.status(), reqwest::StatusCode::CREATED);

    let mut turn3_posted = false;
    let d3 = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < d3 {
        let val: Value = http
            .get(format!("http://{hub_addr}/api/v1/rooms/general/messages"))
            .header("authorization", format!("Bearer {admin_token}"))
            .send()
            .await
            .expect("get")
            .json()
            .await
            .expect("json");
        if val["messages"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|m| m["body_md"] == "COMMIT_TEST_TURN_3"))
        {
            turn3_posted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert!(
        turn3_posted,
        "Turn 3 must succeed after Turn 2 pending commit retry"
    );
    assert!(
        commit_attempts.load(Ordering::SeqCst) >= 3,
        "Turn 2 pending commit must have been retried"
    );
    let handles = observed_handles.lock().expect("lock").clone();
    assert_eq!(handles.len(), 3);
    assert_eq!(handles[0], None);
    assert_eq!(handles[1].as_deref(), Some("oai_sess_t1"));
    assert_eq!(
        handles[2].as_deref(),
        Some("oai_sess_t2"),
        "Turn 3 must receive Turn 2's handle after retry succeeded"
    );

    daemon_shutdown.cancel();
    daemon_task.await.expect("join").expect("clean exit");
    hub_shutdown.cancel();
    let _ = hub_task.await;
    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn daemon_rejects_ok_past_absolute_deadline_even_when_timer_task_has_not_preempted() {
    // REQ-054 R2 regression:
    // Run 1 crosses the absolute `run_timeout` deadline synchronously via blocking sleep inside
    // `invoke` and immediately returns `Ok` BEFORE the separate supervisor timer task can be
    // scheduled to flip the race latch. The daemon MUST still classify Run 1 as `TimedOut` via
    // its single pre-computed `Instant` deadline, discard Run 1's session, and allow Run 2 to pass.
    struct PastDeadlineImmediateOkAdapter {
        calls: Arc<AtomicUsize>,
        discarded_run_ids: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl AgentAdapter for PastDeadlineImmediateOkAdapter {
        fn kind(&self) -> AdapterKind {
            AdapterKind::OpenAiCompatible
        }
        fn model_id(&self) -> &str {
            "past-deadline-ok-test"
        }
        fn supports_enforced_readonly_plan(&self) -> bool {
            true
        }
        async fn invoke(
            &self,
            _req: AdapterInvokeRequest,
            _cancel: CancellationToken,
            _events: mpsc::Sender<AdapterEvent>,
        ) -> Result<AdapterInvokeResult, AdapterError> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                // Intentionally block synchronously past the 80ms deadline without yielding so the
                // separate timer task never wins the latch first (`REQ-054 R2`).
                std::thread::sleep(Duration::from_millis(180));
                Ok(AdapterInvokeResult {
                    final_text: "PAST_DEADLINE_OK_MUST_NOT_POST".to_owned(),
                    reasoning_text: None,
                    session_handle: Some("sess-past-deadline".to_owned()),
                    usage: None,
                    context_metric: ContextMetric::Exact { pct: 5.0 },
                })
            } else {
                Ok(AdapterInvokeResult {
                    final_text: "RUN2_AFTER_ABSOLUTE_DEADLINE_OK".to_owned(),
                    reasoning_text: None,
                    session_handle: Some("sess-ok-2".to_owned()),
                    usage: None,
                    context_metric: ContextMetric::Exact { pct: 6.0 },
                })
            }
        }
        async fn discard_run_session(&self, run_id: &str) {
            if let Ok(mut g) = self.discarded_run_ids.lock() {
                g.push(run_id.to_owned());
            }
        }
    }

    let data_dir = make_temp_dir("dot-nexus-r2-abs-hub");
    let worktree = make_temp_dir("dot-nexus-r2-abs-wt");
    let store = HubStore::in_memory().expect("store");
    let (state, _pub) = AppState::with_defaults(
        HubConfig {
            data_dir: data_dir.clone(),
            bind_host: "127.0.0.1".to_owned(),
            auth_enabled: true,
            tls_enabled: false,
            is_up_mode: true,
            save_tokens: false,
            allow_insecure_http: false,
            ..HubConfig::default()
        },
        store,
    );
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let admin_token = boot.initial_admin_token.expect("admin").expose().to_owned();
    let worker_token = boot.initial_worker_token.expect("worker");
    let state = Arc::new(state);
    let server = BoundHubServer::bind("127.0.0.1", 0, build_router(Arc::clone(&state)), None)
        .await
        .expect("bind");
    let hub_addr = server.local_addr();
    let hub_shutdown = CancellationToken::new();
    let hub_task = {
        let s = hub_shutdown.clone();
        tokio::spawn(async move {
            let _ = server.serve_until(s).await;
        })
    };

    let discarded = Arc::new(Mutex::new(Vec::new()));
    let adapter = Arc::new(PastDeadlineImmediateOkAdapter {
        calls: Arc::new(AtomicUsize::new(0)),
        discarded_run_ids: Arc::clone(&discarded),
    });

    let mut cfg = AgentDaemonConfig::with_defaults(
        format!("http://{hub_addr}"),
        "abs-deadline-worker",
        AdapterKind::OpenAiCompatible,
        &worktree,
    );
    cfg.worker_token = Some(worker_token);
    cfg.run_timeout = Duration::from_millis(80);
    let daemon = AgentDaemon::with_adapter(cfg, adapter);
    let mut rx = daemon.subscribe_state();
    let daemon_shutdown = CancellationToken::new();
    let daemon_task = {
        let d = daemon.clone();
        let s = daemon_shutdown.clone();
        tokio::spawn(async move { d.run_until(s).await })
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if rx.borrow().connected {
                break;
            }
            rx.changed().await.expect("state");
        }
    })
    .await
    .expect("connected");

    let http = reqwest::Client::builder().no_proxy().build().expect("http");
    for msg in [
        "@abs-deadline-worker slow first",
        "@abs-deadline-worker fast second",
    ] {
        let resp = http
            .post(format!("http://{hub_addr}/api/v1/rooms/general/messages"))
            .header("authorization", format!("Bearer {admin_token}"))
            .json(&json!({ "body_md": msg }))
            .send()
            .await
            .expect("post");
        assert_eq!(resp.status(), reqwest::StatusCode::CREATED);
    }

    let mut msgs_snapshot = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    while tokio::time::Instant::now() < deadline {
        let val: Value = http
            .get(format!("http://{hub_addr}/api/v1/rooms/general/messages"))
            .header("authorization", format!("Bearer {admin_token}"))
            .send()
            .await
            .expect("get")
            .json()
            .await
            .expect("json");
        let arr = val["messages"].as_array().cloned().unwrap_or_default();
        if arr
            .iter()
            .any(|m| m["body_md"] == "RUN2_AFTER_ABSOLUTE_DEADLINE_OK")
        {
            msgs_snapshot = arr;
            break;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    assert!(
        msgs_snapshot
            .iter()
            .any(|m| m["body_md"] == "RUN2_AFTER_ABSOLUTE_DEADLINE_OK"),
        "Run 2 must complete normally"
    );
    assert!(
        !msgs_snapshot.iter().any(|m| m["body_md"]
            .as_str()
            .unwrap_or("")
            .contains("PAST_DEADLINE_OK_MUST_NOT_POST")),
        "Ok returned past the absolute deadline MUST be rejected as TimedOut even without timer preemption"
    );
    assert!(
        !discarded.lock().expect("lock").is_empty(),
        "past-deadline Run 1 must discard its staged session"
    );

    daemon_shutdown.cancel();
    daemon_task.await.expect("join").expect("clean exit");
    hub_shutdown.cancel();
    let _ = hub_task.await;
    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn daemon_connected_cancel_discards_late_staged_session_after_active_removal() {
    // R4 cancel-ordering regression:
    // When a connected kill/cancel removes the run from `active_runs` BEFORE the adapter finishes
    // and stages a late turn result, the empty-entry branch of `LocalRunFinished` MUST still call
    // `discard_run_session(&run_id)` so staged turns never leak.
    struct LateStagedOnCancelAdapter {
        started: Arc<tokio::sync::Notify>,
        staged_run_id: Arc<Mutex<Option<String>>>,
        discarded_run_ids: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl AgentAdapter for LateStagedOnCancelAdapter {
        fn kind(&self) -> AdapterKind {
            AdapterKind::OpenAiCompatible
        }
        fn model_id(&self) -> &str {
            "cancel-discard-test"
        }
        fn supports_enforced_readonly_plan(&self) -> bool {
            true
        }
        async fn invoke(
            &self,
            req: AdapterInvokeRequest,
            cancel: CancellationToken,
            _events: mpsc::Sender<AdapterEvent>,
        ) -> Result<AdapterInvokeResult, AdapterError> {
            self.started.notify_one();
            cancel.cancelled().await;
            // Delay slightly so the daemon removes `active_runs` first, then return a late Ok
            // simulating a staged turn that raced with cancellation.
            tokio::time::sleep(Duration::from_millis(100)).await;
            if let Ok(mut g) = self.staged_run_id.lock() {
                *g = Some(req.run_id);
            }
            Ok(AdapterInvokeResult {
                final_text: "LATE_CANCELLED_RESULT".to_owned(),
                reasoning_text: None,
                session_handle: Some("oai_sess_cancelled".to_owned()),
                usage: None,
                context_metric: ContextMetric::Exact { pct: 5.0 },
            })
        }
        async fn discard_run_session(&self, run_id: &str) {
            if let Ok(mut g) = self.discarded_run_ids.lock() {
                g.push(run_id.to_owned());
            }
        }
    }

    let data_dir = make_temp_dir("dot-nexus-r4-cancel-hub");
    let worktree = make_temp_dir("dot-nexus-r4-cancel-wt");
    let store = HubStore::in_memory().expect("store");
    let (state, _pub) = AppState::with_defaults(
        HubConfig {
            data_dir: data_dir.clone(),
            bind_host: "127.0.0.1".to_owned(),
            auth_enabled: true,
            tls_enabled: false,
            is_up_mode: true,
            save_tokens: false,
            allow_insecure_http: false,
            ..HubConfig::default()
        },
        store,
    );
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let admin_token = boot.initial_admin_token.expect("admin").expose().to_owned();
    let worker_token = boot.initial_worker_token.expect("worker");
    let state = Arc::new(state);
    let server = BoundHubServer::bind("127.0.0.1", 0, build_router(Arc::clone(&state)), None)
        .await
        .expect("bind");
    let hub_addr = server.local_addr();
    let hub_shutdown = CancellationToken::new();
    let hub_task = {
        let s = hub_shutdown.clone();
        tokio::spawn(async move {
            let _ = server.serve_until(s).await;
        })
    };

    let started = Arc::new(tokio::sync::Notify::new());
    let staged_run_id = Arc::new(Mutex::new(None));
    let discarded_run_ids = Arc::new(Mutex::new(Vec::new()));
    let adapter = Arc::new(LateStagedOnCancelAdapter {
        started: Arc::clone(&started),
        staged_run_id: Arc::clone(&staged_run_id),
        discarded_run_ids: Arc::clone(&discarded_run_ids),
    });

    let mut cfg = AgentDaemonConfig::with_defaults(
        format!("http://{hub_addr}"),
        "cancel-discard-worker",
        AdapterKind::OpenAiCompatible,
        &worktree,
    );
    cfg.worker_token = Some(worker_token);
    let daemon = AgentDaemon::with_adapter(cfg, adapter);
    let mut rx = daemon.subscribe_state();
    let daemon_shutdown = CancellationToken::new();
    let daemon_task = {
        let d = daemon.clone();
        let s = daemon_shutdown.clone();
        tokio::spawn(async move { d.run_until(s).await })
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if rx.borrow().connected {
                break;
            }
            rx.changed().await.expect("state");
        }
    })
    .await
    .expect("connected");

    let http = reqwest::Client::builder().no_proxy().build().expect("http");
    let post_resp = http
        .post(format!("http://{hub_addr}/api/v1/rooms/general/messages"))
        .header("authorization", format!("Bearer {admin_token}"))
        .json(&json!({ "body_md": "@cancel-discard-worker start work" }))
        .send()
        .await
        .expect("post");
    assert_eq!(post_resp.status(), reqwest::StatusCode::CREATED);

    tokio::time::timeout(Duration::from_secs(5), started.notified())
        .await
        .expect("adapter invoked");

    // Trigger connected room kill switch so the daemon cancels & removes the active run before
    // the adapter finishes and stages its late turn.
    let kill_resp = http
        .post(format!("http://{hub_addr}/api/v1/admin/kill-switch"))
        .header("authorization", format!("Bearer {admin_token}"))
        .json(&json!({ "scope": "global", "reason": "r4 cancel discard test" }))
        .send()
        .await
        .expect("kill");
    assert!(
        kill_resp.status().is_success(),
        "kill switch failed: {}",
        kill_resp.status()
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut discarded_match = false;
    while tokio::time::Instant::now() < deadline {
        let maybe_id = staged_run_id.lock().expect("lock").clone();
        if let Some(ref rid) = maybe_id {
            if discarded_run_ids.lock().expect("lock").contains(rid) {
                discarded_match = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert!(
        discarded_match,
        "late staged run MUST be discarded via discard_run_session even when active_runs entry was already removed"
    );

    daemon_shutdown.cancel();
    daemon_task.await.expect("join").expect("clean exit");
    hub_shutdown.cancel();
    let _ = hub_task.await;
    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&data_dir);
}
