//! Integration tests for the 5 concrete `AgentAdapter` implementations, Clean Env / worktree
//! isolation, stdin EOF closing, process-tree cancellation, and Hub+Daemon end-to-end flows
//! (`ADR-003`, `interface_contract.md` §5, `REQ-003 R1`).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use nexus_agent::{
    AdapterError, AdapterEvent, AdapterInvokeRequest, AgentAdapter, AgentDaemon, AgentDaemonConfig,
    ClaudeCodeAdapter, ClaudeCodeConfig, CodexAdapter, CodexConfig, GeminiAdapter, GeminiConfig,
    GenericCommandAdapter, GenericCommandConfig, GenericStdinMode, OpenAiCompatibleAdapter,
    OpenAiCompatibleConfig, build_adapter,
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

/// Writes a cross-platform mock CLI script executable directly by `CreateProcess` (`.cmd` on
/// Windows invoking PowerShell `-File`, POSIX `#!/bin/sh` on Unix).
fn write_mock_cli_script(dir: &Path, name: &str, ps_body: &str, sh_body: &str) -> PathBuf {
    #[cfg(windows)]
    {
        let _ = sh_body;
        let ps1_path = dir.join(format!("{name}.ps1"));
        let cmd_path = dir.join(format!("{name}.cmd"));
        std::fs::write(&ps1_path, ps_body).expect("write ps1 script");
        let cmd_body = format!(
            "@echo off\r\nset \"MOCK_RAW_ARGS=%*\"\r\npowershell -NoProfile -NonInteractive -ExecutionPolicy Bypass -File \"{}\"\r\n",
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

fn base_request(worktree: &Path) -> AdapterInvokeRequest {
    AdapterInvokeRequest {
        run_id: new_uuid_v7(),
        generation: 1,
        execution_mode: ExecutionMode::Normal,
        prompt: "Summarize module boundaries.".to_owned(),
        system_skills_block: Some("Always verify tests.".to_owned()),
        session_handle: None,
        worktree_path: worktree.to_path_buf(),
        timeout: Duration::from_secs(15),
    }
}

// ---------------------------------------------------------------------------
// 1. OpenAiCompatibleAdapter (`wiremock`)
// ---------------------------------------------------------------------------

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
    })
    .expect("valid openai adapter");

    assert_eq!(adapter.kind(), AdapterKind::OpenAiCompatible);
    assert_eq!(adapter.model_id(), "deepseek-r1:14b");
    assert!(adapter.supports_enforced_readonly_plan());

    let mut req = base_request(&worktree);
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
$p = Start-Process -FilePath "powershell.exe" -ArgumentList "-NoProfile","-Command","Start-Sleep -Seconds 60" -PassThru -WindowStyle Hidden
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
    let trigger_task = tokio::spawn(async move {
        // Wait until the child signals READY (grandchild spawned), then cancel.
        while let Some(ev) = rx.recv().await {
            if let AdapterEvent::OutputDelta(line) = ev {
                if line.contains("READY") {
                    cancel_trigger.cancel();
                    break;
                }
            }
        }
    });

    let started = tokio::time::Instant::now();
    let err = adapter
        .invoke(base_request(&worktree), cancel, tx)
        .await
        .expect_err("cancelled sleeper must return AdapterError::Cancelled");
    let elapsed = started.elapsed();
    let _ = trigger_task.await;

    assert!(matches!(err, AdapterError::Cancelled(_)));
    assert!(
        elapsed < Duration::from_secs(10),
        "cancellation took too long: {elapsed:?}"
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

    // Plain-text responder echoing stdin length and emitting 2 streamed lines.
    let responder = write_mock_cli_script(
        &bin_dir,
        "plain_responder",
        r#"
$stdin = [Console]::In.ReadToEnd()
Write-Output "LINE1:$($stdin.Length)"
Write-Output "LINE2:OK"
"#,
        r#"
stdin=$(cat)
printf 'LINE1:%s\nLINE2:OK\n' "${#stdin}"
"#,
    );

    // Mock OS sandbox wrapper that records invocation and emits a marker line.
    let sandbox_wrapper = write_mock_cli_script(
        &bin_dir,
        "mock_sandbox",
        r#"
$stdin = [Console]::In.ReadToEnd()
Write-Output "SANDBOXED:$($env:MOCK_RAW_ARGS)|LEN:$($stdin.Length)"
"#,
        r#"
stdin=$(cat)
printf 'SANDBOXED:%s|LEN:%s\n' "$*" "${#stdin}"
"#,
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

    // 2. Sandboxed GenericCommandAdapter reports `supports_enforced_readonly_plan() == true`
    //    and routes `ExecutionMode::ReadOnlyPlan` through the sandbox wrapper.
    let mut sbx_cfg = GenericCommandConfig::new(responder, vec!["--worker-flag".to_owned()]);
    sbx_cfg.readonly_sandbox_command = Some(vec![
        sandbox_wrapper.to_string_lossy().into_owned(),
        "--ro-guard".to_owned(),
    ]);
    let sbx_adapter = GenericCommandAdapter::try_new(sbx_cfg).expect("sandboxed generic adapter");
    assert!(sbx_adapter.supports_enforced_readonly_plan());

    let mut ro_req = base_request(&worktree);
    ro_req.execution_mode = ExecutionMode::ReadOnlyPlan;
    let (tx_ro, _rx_ro) = mpsc::channel(8);
    let ro_res = sbx_adapter
        .invoke(ro_req, CancellationToken::new(), tx_ro)
        .await
        .expect("sandboxed ReadOnlyPlan succeeds");
    assert!(
        ro_res.final_text.contains("SANDBOXED:") && ro_res.final_text.contains("--ro-guard"),
        "expected sandbox wrapper execution, got: {}",
        ro_res.final_text
    );

    let _ = std::fs::remove_dir_all(&worktree);
    let _ = std::fs::remove_dir_all(&bin_dir);
}
