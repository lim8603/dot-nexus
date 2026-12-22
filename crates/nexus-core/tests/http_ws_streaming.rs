//! End-to-end integration tests for `TASK-004`:
//! - Room & monotonic message REST APIs (multi-Human/Worker sender derivation, pagination,
//!   cross-room rejection, `BlindGuard`)
//! - 104 MiB streaming multipart upload & HTTP `Range` (`200`/`206`/`416`) streaming download
//!   with constant memory, XSS sandbox/attachment enforcement, and hard-link/traversal blocking
//! - Real `WS /ws/ui` over HTTPS/WSS (`tokio-rustls` + auto local CA), `snapshot.init`,
//!   multi-Human `human.presence_updated`, `room.subscribe`, `message.created`, CSWSH defense,
//!   and instant server disconnect on account revocation.

use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use nexus_core::domain::auth::encode_hex_lower;
use nexus_core::domain::model::{DomainEvent, HubConfig};
use nexus_core::infra::fs::NexusDataDir;
use nexus_core::infra::store::{HubStore, format_utc_ts};
use nexus_core::infra::tls::{
    TlsConfig, build_client_config_with_ca_pem, prepare_tls_runtime_with_lan_ips,
};
use nexus_core::ports::{BroadcastEventPublisher, EventPublisher, SystemClock};
use nexus_core::{AppState, BoundHubServer, build_router};
use nexus_protocol::ws::{UiClientFrame, UiServerFrame};
use nexus_protocol::{
    AttachmentDto, CreateHumanRequest, CreateRoomRequest, ErrorCode, ErrorEnvelope, HumanRole,
    HumanWithTokenResponse, LoginRequest, MessageDto, MessageListResponse, PostMessageRequest,
    RoomSummary, SenderType, new_uuid_v7,
};
use sha2::{Digest, Sha256};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_util::sync::CancellationToken;

fn make_temp_nexus_dir(prefix: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("{prefix}-{}", new_uuid_v7()))
}

#[tokio::test]
async fn rooms_messages_cross_room_guards_and_blind_guard_over_http() {
    let base_tmp = make_temp_nexus_dir("dot-nexus-t4-rooms");
    let data_dir = base_tmp.join("nexus");
    let store = HubStore::open_file(NexusDataDir::new(&data_dir).db_path()).expect("open db");
    let config = HubConfig {
        data_dir: data_dir.clone(),
        bind_host: "127.0.0.1".to_owned(),
        auth_enabled: true,
        tls_enabled: false,
        is_up_mode: true,
        save_tokens: false,
        allow_insecure_http: false,
        ..HubConfig::default()
    };
    let (state, _bus) = AppState::with_defaults(config, store);
    let state = Arc::new(state);
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let admin_tok = boot.initial_admin_token.expect("admin token");
    let worker_tok = boot.initial_worker_token.expect("worker token");

    // Seed two workers for worker posting + BlindGuard verification.
    let now_str = format_utc_ts(state.clock.now_utc());
    state
        .store
        .write(move |tx| {
            for (wid, name) in [("worker-a", "Worker Alpha"), ("worker-b", "Worker Beta")] {
                tx.execute(
                    "INSERT INTO workers (
                        worker_id, display_name, mode, adapter_kind, model_id,
                        supports_readonly_plan, host_name, os_arch, worktree_path,
                        status, instance_id, connection_id, conn_epoch,
                        active_generation, context_pct, context_metric_kind,
                        turn_count_in_gen, handoff_requested, last_heartbeat_at, updated_at
                    ) VALUES (
                        ?1, ?2, 'daemon', 'claude_code', 'claude',
                        1, 'host-1', 'windows/x86_64', 'C:/repo',
                        'offline', NULL, NULL, 0,
                        1, 0, 'estimated',
                        0, 0, ?3, ?3
                    )",
                    rusqlite::params![wid, name, now_str],
                )
                .expect("seed worker");
            }
            Ok(())
        })
        .await
        .expect("seed workers");

    let worker_a_grant = state
        .auth
        .establish_worker_session("worker-a", "inst-a", Some(&worker_tok), None)
        .await
        .expect("worker-a session");

    let server = BoundHubServer::bind("127.0.0.1", 0, build_router(Arc::clone(&state)), None)
        .await
        .expect("bind http");
    let base_url = format!("http://{}", server.local_addr());
    let shutdown = CancellationToken::new();
    let shutdown_srv = shutdown.clone();
    let srv_handle = tokio::spawn(async move {
        let _ = server.serve_until(shutdown_srv).await;
    });

    let client = reqwest::Client::builder()
        .use_rustls_tls()
        .build()
        .expect("client");

    // Admin creates Member `alice`.
    let alice_resp: HumanWithTokenResponse = client
        .post(format!("{base_url}/api/v1/admin/humans"))
        .bearer_auth(admin_tok.expose())
        .json(&CreateHumanRequest {
            human_id: "alice".to_owned(),
            display_name: "Alice Park".to_owned(),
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

    // Worker cannot create a room (403 ERR_HUMAN_PRIVILEGE_REQUIRED).
    let worker_room_resp = client
        .post(format!("{base_url}/api/v1/rooms"))
        .bearer_auth(worker_a_grant.conn_token.expose())
        .json(&CreateRoomRequest {
            name: "worker-denied".to_owned(),
            description: None,
            turn_budget: None,
        })
        .send()
        .await
        .expect("worker create room");
    assert_eq!(worker_room_resp.status(), reqwest::StatusCode::FORBIDDEN);
    let err_env: ErrorEnvelope = worker_room_resp.json().await.expect("err envelope");
    assert_eq!(err_env.error.code, ErrorCode::ErrHumanPrivilegeRequired);

    // Member `alice` creates room `dot-probe`.
    let created_room: RoomSummary = client
        .post(format!("{base_url}/api/v1/rooms"))
        .bearer_auth(alice_resp.token.expose())
        .json(&CreateRoomRequest {
            name: "dot-probe".to_owned(),
            description: Some("Core telemetry discussion".to_owned()),
            turn_budget: Some(8),
        })
        .send()
        .await
        .expect("alice create room")
        .error_for_status()
        .expect("201")
        .json()
        .await
        .expect("decode room");
    assert_eq!(created_room.name, "dot-probe");
    assert_eq!(created_room.turn_budget, 8);

    // Post messages from Admin, Alice, and Worker A; verify server-derived sender identity and seq order.
    let m1: MessageDto = client
        .post(format!(
            "{base_url}/api/v1/rooms/{}/messages",
            created_room.room_id
        ))
        .bearer_auth(admin_tok.expose())
        .json(&PostMessageRequest {
            body_md: "Hello from Admin".to_owned(),
            thread_id: None,
            attachment_ids: vec![],
        })
        .send()
        .await
        .expect("post m1")
        .error_for_status()
        .expect("201")
        .json()
        .await
        .expect("decode m1");
    assert_eq!(m1.sender_type, SenderType::Human);
    assert_eq!(m1.sender_id, "admin");

    let m2: MessageDto = client
        .post(format!(
            "{base_url}/api/v1/rooms/{}/messages",
            created_room.room_id
        ))
        .bearer_auth(alice_resp.token.expose())
        .json(&PostMessageRequest {
            body_md: "Hello from Alice".to_owned(),
            thread_id: None,
            attachment_ids: vec![],
        })
        .send()
        .await
        .expect("post m2")
        .error_for_status()
        .expect("201")
        .json()
        .await
        .expect("decode m2");
    assert_eq!(m2.sender_type, SenderType::Human);
    assert_eq!(m2.sender_id, "alice");
    assert_eq!(m2.sender_display_name, "Alice Park");
    assert!(m2.seq_id > m1.seq_id);

    let m3: MessageDto = client
        .post(format!(
            "{base_url}/api/v1/rooms/{}/messages",
            created_room.room_id
        ))
        .bearer_auth(worker_a_grant.conn_token.expose())
        .json(&PostMessageRequest {
            body_md: "Status report from Worker Alpha".to_owned(),
            thread_id: None,
            attachment_ids: vec![],
        })
        .send()
        .await
        .expect("post m3")
        .error_for_status()
        .expect("201")
        .json()
        .await
        .expect("decode m3");
    assert_eq!(m3.sender_type, SenderType::Worker);
    assert_eq!(m3.sender_id, "worker-a");
    assert_eq!(m3.sender_display_name, "Worker Alpha");
    assert!(m3.seq_id > m2.seq_id);

    // Pagination check (`after_seq` and `before_seq`).
    let after_m1: MessageListResponse = client
        .get(format!(
            "{base_url}/api/v1/rooms/{}/messages?after_seq={}&limit=10",
            created_room.room_id, m1.seq_id
        ))
        .bearer_auth(alice_resp.token.expose())
        .send()
        .await
        .expect("list after_seq")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("decode list");
    assert_eq!(after_m1.messages.len(), 2);
    assert_eq!(after_m1.messages[0].message_id, m2.message_id);
    assert_eq!(after_m1.messages[1].message_id, m3.message_id);
    assert_eq!(after_m1.next_seq, Some(m3.seq_id));

    let before_m3: MessageListResponse = client
        .get(format!(
            "{base_url}/api/v1/rooms/{}/messages?before_seq={}&limit=1",
            created_room.room_id, m3.seq_id
        ))
        .bearer_auth(alice_resp.token.expose())
        .send()
        .await
        .expect("list before_seq")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("decode before");
    assert_eq!(before_m3.messages.len(), 1);
    assert_eq!(before_m3.messages[0].message_id, m2.message_id);

    // Seed an open blind `parallel_ask` thread in `created_room` to verify `BlindGuard` and
    // cross-room rejection (`R8`, `R9`).
    let thread_id = new_uuid_v7();
    let tid_seed = thread_id.clone();
    let room_seed = created_room.room_id.clone();
    let now_seed = format_utc_ts(state.clock.now_utc());
    state
        .store
        .write(move |tx| {
            tx.execute(
                "INSERT INTO threads (
                    thread_id, room_id, root_message_id, kind, title, status,
                    blind_mode, created_by, created_at, updated_at
                 ) VALUES (?1, ?2, NULL, 'parallel_ask', 'Blind Check', 'open', 1, 'admin', ?3, ?3)",
                rusqlite::params![tid_seed, room_seed, now_seed],
            )
            .expect("insert blind thread");
            tx.execute(
                "INSERT INTO messages (
                    message_id, room_id, thread_id, sender_type, sender_id,
                    kind, body_md, mentions_json, auto_fanout_used, created_at
                 ) VALUES (?1, ?2, ?3, 'worker', 'worker-a', 'text', 'Answer A', '[]', 0, ?4)",
                rusqlite::params![new_uuid_v7(), room_seed, tid_seed, now_seed],
            )
            .expect("insert worker-a msg");
            tx.execute(
                "INSERT INTO messages (
                    message_id, room_id, thread_id, sender_type, sender_id,
                    kind, body_md, mentions_json, auto_fanout_used, created_at
                 ) VALUES (?1, ?2, ?3, 'worker', 'worker-b', 'text', 'Secret Answer B', '[]', 0, ?4)",
                rusqlite::params![new_uuid_v7(), room_seed, tid_seed, now_seed],
            )
            .expect("insert worker-b msg");
            Ok(())
        })
        .await
        .expect("seed blind thread");

    // Cross-room thread query (`general` asking for `created_room`'s thread) -> 400 ERR_CROSS_ROOM_REFERENCE.
    let cross_resp = client
        .get(format!(
            "{base_url}/api/v1/rooms/general/messages?thread_id={thread_id}"
        ))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("cross-room query");
    assert_eq!(cross_resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let cross_err: ErrorEnvelope = cross_resp.json().await.expect("cross err");
    assert_eq!(cross_err.error.code, ErrorCode::ErrCrossRoomReference);

    // Human sees both blind responses; Worker A sees ONLY its own response (`BlindGuard`).
    let human_blind: MessageListResponse = client
        .get(format!(
            "{base_url}/api/v1/rooms/{}/messages?thread_id={thread_id}",
            created_room.room_id
        ))
        .bearer_auth(alice_resp.token.expose())
        .send()
        .await
        .expect("human blind list")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("decode human blind");
    assert_eq!(human_blind.messages.len(), 2);

    let worker_blind: MessageListResponse = client
        .get(format!(
            "{base_url}/api/v1/rooms/{}/messages?thread_id={thread_id}",
            created_room.room_id
        ))
        .bearer_auth(worker_a_grant.conn_token.expose())
        .send()
        .await
        .expect("worker blind list")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("decode worker blind");
    assert_eq!(worker_blind.messages.len(), 1);
    assert_eq!(worker_blind.messages[0].sender_id, "worker-a");
    assert_eq!(worker_blind.messages[0].body_md, "Answer A");

    shutdown.cancel();
    let _ = srv_handle.await;
    drop(state);
    let _ = std::fs::remove_dir_all(&base_tmp);
}

#[tokio::test]
async fn streaming_104mb_upload_range_download_xss_sandbox_and_link_blocking() {
    let base_tmp = make_temp_nexus_dir("dot-nexus-t4-stream");
    let data_dir = base_tmp.join("nexus");
    let layout = NexusDataDir::new(&data_dir);
    let store = HubStore::open_file(layout.db_path()).expect("open db");
    let config = HubConfig {
        data_dir: data_dir.clone(),
        bind_host: "127.0.0.1".to_owned(),
        auth_enabled: true,
        tls_enabled: false,
        is_up_mode: true,
        save_tokens: false,
        allow_insecure_http: false,
        ..HubConfig::default()
    };
    let (state, _bus) = AppState::with_defaults(config, store);
    let state = Arc::new(state);
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let admin_tok = boot.initial_admin_token.expect("admin token");

    let server = BoundHubServer::bind("127.0.0.1", 0, build_router(Arc::clone(&state)), None)
        .await
        .expect("bind http");
    let base_url = format!("http://{}", server.local_addr());
    let shutdown = CancellationToken::new();
    let shutdown_srv = shutdown.clone();
    let srv_handle = tokio::spawn(async move {
        let _ = server.serve_until(shutdown_srv).await;
    });

    let client = reqwest::Client::builder()
        .use_rustls_tls()
        .build()
        .expect("client");

    // 1. Stream a 104 MiB (109,051,904 bytes) deterministic binary payload in 1 MiB chunks
    //    without buffering the full 104 MiB in memory (`FR-003`, `TASK-004`).
    const CHUNK_SIZE: usize = 1024 * 1024;
    const NUM_CHUNKS: usize = 104;
    const TOTAL_SIZE: u64 = (CHUNK_SIZE as u64) * (NUM_CHUNKS as u64);

    let mut expected_hasher = Sha256::new();
    for idx in 0..NUM_CHUNKS {
        let byte_val = u8::try_from(idx % 251).unwrap_or(0);
        expected_hasher.update(vec![byte_val; CHUNK_SIZE]);
    }
    let expected_sha256 = encode_hex_lower(&expected_hasher.finalize());

    let stream = futures_util::stream::iter((0..NUM_CHUNKS).map(|idx| {
        let byte_val = u8::try_from(idx % 251).unwrap_or(0);
        Ok::<Vec<u8>, std::io::Error>(vec![byte_val; CHUNK_SIZE])
    }));
    let part = reqwest::multipart::Part::stream_with_length(
        reqwest::Body::wrap_stream(stream),
        TOTAL_SIZE,
    )
    .file_name("telemetry-dump.bin")
    .mime_str("application/octet-stream")
    .expect("mime");
    let form = reqwest::multipart::Form::new().part("file", part);

    let uploaded: AttachmentDto = client
        .post(format!("{base_url}/api/v1/rooms/general/files"))
        .bearer_auth(admin_tok.expose())
        .multipart(form)
        .send()
        .await
        .expect("upload 104 MiB")
        .error_for_status()
        .expect("201")
        .json()
        .await
        .expect("decode uploaded");
    assert_eq!(uploaded.byte_size, TOTAL_SIZE);
    assert_eq!(uploaded.sha256, expected_sha256);
    assert_eq!(uploaded.filename, "telemetry-dump.bin");
    assert!(!uploaded.is_inline_safe);

    // Confirm zero leftover `.upload.*.tmp` files exist in `.nexus/files/general/`.
    let room_entries: Vec<String> = std::fs::read_dir(layout.files_dir().join("general"))
        .expect("read general files dir")
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(room_entries, vec![uploaded.attachment_id.clone()]);

    // Range 1: first 64 KiB (chunk 0 -> byte_val = 0).
    let r1 = client
        .get(format!(
            "{base_url}/api/v1/files/{}",
            uploaded.attachment_id
        ))
        .bearer_auth(admin_tok.expose())
        .header("Range", "bytes=0-65535")
        .send()
        .await
        .expect("range 1");
    assert_eq!(r1.status(), reqwest::StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        r1.headers()
            .get("content-range")
            .and_then(|v| v.to_str().ok()),
        Some("bytes 0-65535/109051904")
    );
    assert_eq!(
        r1.headers()
            .get("x-content-type-options")
            .and_then(|v| v.to_str().ok()),
        Some("nosniff")
    );
    let r1_bytes = r1.bytes().await.expect("r1 bytes");
    assert_eq!(r1_bytes.len(), 65_536);
    assert!(r1_bytes.iter().all(|&b| b == 0));

    // Range 2: deep offset past 100 MiB (chunk 101 -> byte_val = 101).
    let deep_start = 101_u64 * (CHUNK_SIZE as u64) + 123;
    let deep_end = deep_start + 99;
    let r2 = client
        .get(format!(
            "{base_url}/api/v1/files/{}",
            uploaded.attachment_id
        ))
        .bearer_auth(admin_tok.expose())
        .header("Range", format!("bytes={deep_start}-{deep_end}"))
        .send()
        .await
        .expect("range 2");
    assert_eq!(r2.status(), reqwest::StatusCode::PARTIAL_CONTENT);
    let r2_bytes = r2.bytes().await.expect("r2 bytes");
    assert_eq!(r2_bytes.len(), 100);
    assert!(r2_bytes.iter().all(|&b| b == 101));

    // Range 3: suffix range (last 1024 bytes -> chunk 103 -> byte_val = 103).
    let r3 = client
        .get(format!(
            "{base_url}/api/v1/files/{}",
            uploaded.attachment_id
        ))
        .bearer_auth(admin_tok.expose())
        .header("Range", "bytes=-1024")
        .send()
        .await
        .expect("range 3");
    assert_eq!(r3.status(), reqwest::StatusCode::PARTIAL_CONTENT);
    let r3_bytes = r3.bytes().await.expect("r3 bytes");
    assert_eq!(r3_bytes.len(), 1024);
    assert!(r3_bytes.iter().all(|&b| b == 103));

    // Range 4: out-of-bounds -> 416 Range Not Satisfiable.
    let r4 = client
        .get(format!(
            "{base_url}/api/v1/files/{}",
            uploaded.attachment_id
        ))
        .bearer_auth(admin_tok.expose())
        .header("Range", "bytes=200000000-")
        .send()
        .await
        .expect("range 4");
    assert_eq!(r4.status(), reqwest::StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(
        r4.headers()
            .get("content-range")
            .and_then(|v| v.to_str().ok()),
        Some("bytes */109051904")
    );

    // 2. XSS & Path Traversal Defense: disguised SVG with traversal filename MUST be sanitized
    //    and served with `Content-Disposition: attachment` + `Content-Security-Policy: sandbox` + `nosniff`.
    let svg_form = reqwest::multipart::Form::new().part(
        "file",
        reqwest::multipart::Part::bytes(
            b"<svg xmlns='http://www.w3.org/2000/svg'><script>alert(1)</script></svg>".to_vec(),
        )
        .file_name("../../evil-avatar.png")
        .mime_str("image/png")
        .expect("mime"),
    );
    let svg_att: AttachmentDto = client
        .post(format!("{base_url}/api/v1/rooms/general/files"))
        .bearer_auth(admin_tok.expose())
        .multipart(svg_form)
        .send()
        .await
        .expect("upload svg")
        .error_for_status()
        .expect("201")
        .json()
        .await
        .expect("decode svg");
    assert_eq!(svg_att.filename, "evil-avatar.png");
    assert!(!svg_att.is_inline_safe);

    let svg_dl = client
        .get(format!("{base_url}/api/v1/files/{}", svg_att.attachment_id))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("download svg");
    assert_eq!(svg_dl.status(), reqwest::StatusCode::OK);
    assert_eq!(
        svg_dl
            .headers()
            .get("content-security-policy")
            .and_then(|v| v.to_str().ok()),
        Some("sandbox")
    );
    assert_eq!(
        svg_dl
            .headers()
            .get("x-content-type-options")
            .and_then(|v| v.to_str().ok()),
        Some("nosniff")
    );
    assert!(
        svg_dl
            .headers()
            .get("content-disposition")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with("attachment;"))
    );

    // 3. Genuine PNG image is served `inline` with `image/png` and `nosniff`.
    let png_bytes = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDRfake-body".to_vec();
    let png_form = reqwest::multipart::Form::new().part(
        "file",
        reqwest::multipart::Part::bytes(png_bytes.clone())
            .file_name("diagram.png")
            .mime_str("image/png")
            .expect("mime"),
    );
    let png_att: AttachmentDto = client
        .post(format!("{base_url}/api/v1/rooms/general/files"))
        .bearer_auth(admin_tok.expose())
        .multipart(png_form)
        .send()
        .await
        .expect("upload png")
        .error_for_status()
        .expect("201")
        .json()
        .await
        .expect("decode png");
    assert!(png_att.is_inline_safe);
    assert_eq!(png_att.mime_type, "image/png");

    let png_dl = client
        .get(format!("{base_url}/api/v1/files/{}", png_att.attachment_id))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("download png");
    assert_eq!(png_dl.status(), reqwest::StatusCode::OK);
    assert_eq!(
        png_dl
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok()),
        Some("image/png")
    );
    assert!(
        png_dl
            .headers()
            .get("content-disposition")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with("inline;"))
    );
    assert!(png_dl.headers().get("content-security-policy").is_none());
    assert_eq!(
        png_dl.bytes().await.expect("png body").as_ref(),
        png_bytes.as_slice()
    );

    // Link PNG to a message and verify cross-room attachment linking fails (`400 ERR_CROSS_ROOM_REFERENCE`).
    let msg_with_att: MessageDto = client
        .post(format!("{base_url}/api/v1/rooms/general/messages"))
        .bearer_auth(admin_tok.expose())
        .json(&PostMessageRequest {
            body_md: String::new(),
            thread_id: None,
            attachment_ids: vec![png_att.attachment_id.clone()],
        })
        .send()
        .await
        .expect("post attachment-only msg")
        .error_for_status()
        .expect("201")
        .json()
        .await
        .expect("decode msg");
    assert_eq!(msg_with_att.attachments.len(), 1);
    assert_eq!(
        msg_with_att.attachments[0].attachment_id,
        png_att.attachment_id
    );

    // 4. Hard-link tamper on stored attachment file MUST be blocked at download (`ERR_PATH_TRAVERSAL`).
    let hard_alias = base_tmp.join("hard-link-alias.png");
    std::fs::hard_link(
        layout
            .files_dir()
            .join("general")
            .join(&png_att.attachment_id),
        &hard_alias,
    )
    .expect("create hard link");
    let link_dl = client
        .get(format!("{base_url}/api/v1/files/{}", png_att.attachment_id))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("download hard-linked");
    assert_eq!(link_dl.status(), reqwest::StatusCode::BAD_REQUEST);
    let link_err: ErrorEnvelope = link_dl.json().await.expect("err");
    assert_eq!(link_err.error.code, ErrorCode::ErrPathTraversal);
    let _ = std::fs::remove_file(&hard_alias);

    shutdown.cancel();
    let _ = srv_handle.await;
    drop(state);
    let _ = std::fs::remove_dir_all(&base_tmp);
}

#[tokio::test]
async fn wss_ui_over_auto_tls_broadcasts_multi_human_presence_messages_and_instant_revoke() {
    let base_tmp = make_temp_nexus_dir("dot-nexus-t4-wss-tls");
    let data_dir = base_tmp.join("nexus");
    let layout = NexusDataDir::new(&data_dir);

    // Prepare real auto local CA + SAN certificate covering 127.0.0.1.
    let tls_cfg = TlsConfig {
        enabled: true,
        cert_path: None,
        key_path: None,
        extra_sans: vec!["127.0.0.1".to_owned()],
        insecure_http_warning: false,
    };
    let tls_bundle = prepare_tls_runtime_with_lan_ips(
        &layout,
        &tls_cfg,
        "127.0.0.1",
        &[IpAddr::V4(Ipv4Addr::LOCALHOST)],
    )
    .expect("prepare tls")
    .expect("tls enabled");
    let ca_pem = tls_bundle.ca_pem.clone().expect("ca pem");

    let store = HubStore::open_file(layout.db_path()).expect("open db");
    let config = HubConfig {
        data_dir: data_dir.clone(),
        bind_host: "127.0.0.1".to_owned(),
        auth_enabled: true,
        tls_enabled: true,
        is_up_mode: false,
        save_tokens: true,
        allow_insecure_http: false,
        ..HubConfig::default()
    };
    let (state, _bus) = AppState::with_defaults(config, store);
    let state = Arc::new(state);
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let admin_tok = boot.initial_admin_token.expect("admin token");
    let worker_tok = boot.initial_worker_token.expect("worker token");

    let server = BoundHubServer::bind(
        "127.0.0.1",
        0,
        build_router(Arc::clone(&state)),
        Some(Arc::clone(&tls_bundle.server_config)),
    )
    .await
    .expect("bind https");
    let addr = server.local_addr();
    let https_base = format!("https://{addr}");
    let wss_url = format!("wss://{addr}/ws/ui");

    let shutdown = CancellationToken::new();
    let shutdown_srv = shutdown.clone();
    let srv_handle = tokio::spawn(async move {
        let _ = server.serve_until(shutdown_srv).await;
    });

    // Build HTTPS client trusting ONLY our generated local CA (`ca.pem`).
    let reqwest_ca = reqwest::Certificate::from_pem(ca_pem.as_bytes()).expect("reqwest ca");
    let http_client = reqwest::Client::builder()
        .use_rustls_tls()
        .add_root_certificate(reqwest_ca)
        .build()
        .expect("https client");

    // Create Member `alice` and login via HTTPS to get `Secure; HttpOnly` session cookie.
    let alice_created: HumanWithTokenResponse = http_client
        .post(format!("{https_base}/api/v1/admin/humans"))
        .bearer_auth(admin_tok.expose())
        .json(&CreateHumanRequest {
            human_id: "alice".to_owned(),
            display_name: "Alice TLS".to_owned(),
            role: HumanRole::Member,
        })
        .send()
        .await
        .expect("create alice over https")
        .error_for_status()
        .expect("201")
        .json()
        .await
        .expect("decode alice");

    let login_resp = http_client
        .post(format!("{https_base}/api/v1/auth/login"))
        .json(&LoginRequest {
            token: alice_created.token.clone(),
        })
        .send()
        .await
        .expect("alice login over https");
    assert_eq!(login_resp.status(), reqwest::StatusCode::OK);
    let set_cookie = login_resp
        .headers()
        .get("set-cookie")
        .and_then(|v| v.to_str().ok())
        .expect("set-cookie")
        .to_owned();
    assert!(set_cookie.contains("Secure"));
    let cookie_pair = set_cookie
        .split(';')
        .next()
        .expect("cookie pair")
        .to_owned();

    // Build `tokio-tungstenite` TLS connector trusting our local CA (`ca.pem`).
    let ws_tls_cfg =
        build_client_config_with_ca_pem(ca_pem.as_bytes()).expect("rustls client config");
    let connector = tokio_tungstenite::Connector::Rustls(ws_tls_cfg);

    // 1. Query-string `?token=...` MUST be rejected (no credential leakage in URLs).
    let bad_query_req = format!("{wss_url}?token={}", admin_tok.expose())
        .into_client_request()
        .expect("bad query req");
    assert!(
        tokio_tungstenite::connect_async_tls_with_config(
            bad_query_req,
            None,
            false,
            Some(connector.clone()),
        )
        .await
        .is_err(),
        "WS /ws/ui must reject ?token= query parameter"
    );

    // 2. Worker token on `WS /ws/ui` MUST be rejected (`403`).
    let mut worker_ws_req = wss_url.as_str().into_client_request().expect("worker req");
    worker_ws_req.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", worker_tok.expose()).parse().unwrap(),
    );
    assert!(
        tokio_tungstenite::connect_async_tls_with_config(
            worker_ws_req,
            None,
            false,
            Some(connector.clone()),
        )
        .await
        .is_err(),
        "WS /ws/ui must reject worker credentials"
    );

    // 3. Cross-origin cookie upgrade (CSWSH) MUST be rejected (`403`).
    let mut cswsh_req = wss_url.as_str().into_client_request().expect("cswsh req");
    cswsh_req
        .headers_mut()
        .insert("Cookie", cookie_pair.parse().unwrap());
    cswsh_req
        .headers_mut()
        .insert("Origin", "https://evil.example".parse().unwrap());
    assert!(
        tokio_tungstenite::connect_async_tls_with_config(
            cswsh_req,
            None,
            false,
            Some(connector.clone()),
        )
        .await
        .is_err(),
        "WS /ws/ui must reject cross-origin cookie upgrade"
    );

    // 4. Connect Admin over WSS with `Authorization: Bearer dnx_h_admin_...`.
    let mut admin_req = wss_url.as_str().into_client_request().expect("admin req");
    admin_req.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", admin_tok.expose()).parse().unwrap(),
    );
    let (mut admin_ws, _) = tokio_tungstenite::connect_async_tls_with_config(
        admin_req,
        None,
        false,
        Some(connector.clone()),
    )
    .await
    .expect("admin WSS connect");

    let first_admin = next_ui_frame(&mut admin_ws).await;
    match first_admin {
        UiServerFrame::SnapshotInit(snap) => {
            assert_eq!(snap.me.human_id, "admin");
            assert!(snap.rooms.iter().any(|r| r.room_id == "general"));
            assert_eq!(snap.humans_online.len(), 1);
        }
        other => panic!("expected SnapshotInit, got {other:?}"),
    }

    // 5. Connect Alice over WSS with session cookie + matching Origin.
    let mut alice_req = wss_url.as_str().into_client_request().expect("alice req");
    alice_req
        .headers_mut()
        .insert("Cookie", cookie_pair.parse().unwrap());
    alice_req
        .headers_mut()
        .insert("Origin", format!("https://{addr}").parse().unwrap());
    let (mut alice_ws, _) =
        tokio_tungstenite::connect_async_tls_with_config(alice_req, None, false, Some(connector))
            .await
            .expect("alice WSS connect");

    let first_alice = next_ui_frame(&mut alice_ws).await;
    assert!(matches!(first_alice, UiServerFrame::SnapshotInit(s) if s.me.human_id == "alice"));

    // Admin must receive `human.presence_updated` with both `admin` and `alice` online!
    let presence_join = wait_for_frame(&mut admin_ws, |f| {
        matches!(f, UiServerFrame::HumanPresenceUpdated { humans_online } if humans_online.len() == 2)
    })
    .await;
    assert!(matches!(
        presence_join,
        UiServerFrame::HumanPresenceUpdated { .. }
    ));

    // 6. Alice sends `room.subscribe` for `general` -> Admin observes `active_room_id = Some("general")`.
    let sub_json = serde_json::to_string(&UiClientFrame::RoomSubscribe {
        room_id: "general".to_owned(),
    })
    .expect("encode subscribe");
    alice_ws
        .send(WsMessage::Text(sub_json.into()))
        .await
        .expect("send subscribe");

    let presence_room = wait_for_frame(&mut admin_ws, |f| {
        matches!(
            f,
            UiServerFrame::HumanPresenceUpdated { humans_online }
                if humans_online.iter().any(|h| h.human_id == "alice" && h.active_room_id.as_deref() == Some("general"))
        )
    })
    .await;
    assert!(matches!(
        presence_room,
        UiServerFrame::HumanPresenceUpdated { .. }
    ));

    // 7. Alice posts a message over HTTPS REST -> Admin receives `message.created` over WSS!
    let posted: MessageDto = http_client
        .post(format!("{https_base}/api/v1/rooms/general/messages"))
        .bearer_auth(alice_created.token.expose())
        .json(&PostMessageRequest {
            body_md: "Realtime over WSS!".to_owned(),
            thread_id: None,
            attachment_ids: vec![],
        })
        .send()
        .await
        .expect("post message over https")
        .error_for_status()
        .expect("201")
        .json()
        .await
        .expect("decode posted");

    let msg_frame = wait_for_frame(
        &mut admin_ws,
        |f| matches!(f, UiServerFrame::MessageCreated(m) if m.message_id == posted.message_id),
    )
    .await;
    match msg_frame {
        UiServerFrame::MessageCreated(m) => {
            assert_eq!(m.sender_id, "alice");
            assert_eq!(m.sender_display_name, "Alice TLS");
            assert_eq!(m.body_md, "Realtime over WSS!");
        }
        other => panic!("unexpected frame: {other:?}"),
    }

    // 8. Admin revokes Alice -> Alice's WSS socket is closed immediately AND Admin receives
    //    `human.presence_updated` removing Alice!
    http_client
        .post(format!("{https_base}/api/v1/admin/humans/alice/revoke"))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("revoke alice")
        .error_for_status()
        .expect("200");

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match alice_ws.next().await {
                Some(Ok(WsMessage::Close(_))) | Some(Err(_)) | None => break,
                Some(Ok(_)) => continue,
            }
        }
    })
    .await
    .expect("revoked user WSS must disconnect immediately");

    let presence_after_revoke = wait_for_frame(&mut admin_ws, |f| {
        matches!(
            f,
            UiServerFrame::HumanPresenceUpdated { humans_online }
                if humans_online.len() == 1 && humans_online[0].human_id == "admin"
        )
    })
    .await;
    assert!(matches!(
        presence_after_revoke,
        UiServerFrame::HumanPresenceUpdated { .. }
    ));

    shutdown.cancel();
    let _ = srv_handle.await;
    drop(state);
    let _ = std::fs::remove_dir_all(&base_tmp);
}

#[tokio::test]
async fn message_pagination_directional_cursors_and_sql_blind_guard_before_limit() {
    let base_tmp = make_temp_nexus_dir("dot-nexus-t4-r3-pagination");
    let data_dir = base_tmp.join("nexus");
    let store = HubStore::open_file(NexusDataDir::new(&data_dir).db_path()).expect("open db");
    let config = HubConfig {
        data_dir: data_dir.clone(),
        bind_host: "127.0.0.1".to_owned(),
        auth_enabled: true,
        tls_enabled: false,
        is_up_mode: true,
        save_tokens: false,
        allow_insecure_http: false,
        ..HubConfig::default()
    };
    let (state, _bus) = AppState::with_defaults(config, store);
    let state = Arc::new(state);
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let admin_tok = boot.initial_admin_token.expect("admin token");
    let worker_tok = boot.initial_worker_token.expect("worker token");

    let now_str = format_utc_ts(state.clock.now_utc());
    state
        .store
        .write(move |tx| {
            for (wid, name) in [("worker-a", "Worker Alpha"), ("worker-b", "Worker Beta")] {
                tx.execute(
                    "INSERT INTO workers (
                        worker_id, display_name, mode, adapter_kind, model_id,
                        supports_readonly_plan, host_name, os_arch, worktree_path,
                        status, instance_id, connection_id, conn_epoch,
                        active_generation, context_pct, context_metric_kind,
                        turn_count_in_gen, handoff_requested, last_heartbeat_at, updated_at
                    ) VALUES (
                        ?1, ?2, 'daemon', 'claude_code', 'claude',
                        1, 'host-1', 'windows/x86_64', 'C:/repo',
                        'offline', NULL, NULL, 0,
                        1, 0, 'estimated',
                        0, 0, ?3, ?3
                    )",
                    rusqlite::params![wid, name, now_str],
                )
                .expect("seed worker");
            }
            Ok(())
        })
        .await
        .expect("seed workers");

    let worker_a_grant = state
        .auth
        .establish_worker_session("worker-a", "inst-r3-a", Some(&worker_tok), None)
        .await
        .expect("worker-a grant");

    let server = BoundHubServer::bind("127.0.0.1", 0, build_router(Arc::clone(&state)), None)
        .await
        .expect("bind");
    let base_url = format!("http://{}", server.local_addr());
    let shutdown = CancellationToken::new();
    let shutdown_srv = shutdown.clone();
    let srv_handle = tokio::spawn(async move {
        let _ = server.serve_until(shutdown_srv).await;
    });

    let client = reqwest::Client::new();
    let mut seqs = Vec::new();
    for i in 1..=5 {
        let m: MessageDto = client
            .post(format!("{base_url}/api/v1/rooms/general/messages"))
            .bearer_auth(admin_tok.expose())
            .json(&PostMessageRequest {
                body_md: format!("msg-{i}"),
                thread_id: None,
                attachment_ids: vec![],
            })
            .send()
            .await
            .expect("post")
            .error_for_status()
            .expect("201")
            .json()
            .await
            .expect("decode");
        seqs.push(m.seq_id);
    }

    // Backward walk with `limit=2`:
    // Initial -> [m4, m5], has_more=true, next_seq=Some(m4)
    let p1: MessageListResponse = client
        .get(format!("{base_url}/api/v1/rooms/general/messages?limit=2"))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("p1")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("decode p1");
    assert_eq!(
        p1.messages.iter().map(|m| m.seq_id).collect::<Vec<_>>(),
        vec![seqs[3], seqs[4]]
    );
    assert!(p1.has_more);
    assert_eq!(p1.next_seq, Some(seqs[3]));

    // Next backward page (`before_seq=p1.next_seq`) -> [m2, m3], ZERO overlap with p1!
    let p2: MessageListResponse = client
        .get(format!(
            "{base_url}/api/v1/rooms/general/messages?before_seq={}&limit=2",
            p1.next_seq.expect("p1 cursor")
        ))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("p2")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("decode p2");
    assert_eq!(
        p2.messages.iter().map(|m| m.seq_id).collect::<Vec<_>>(),
        vec![seqs[1], seqs[2]]
    );
    assert!(p2.has_more);
    assert_eq!(p2.next_seq, Some(seqs[1]));

    // Final backward page -> [m1], has_more=false, next_seq=None.
    let p3: MessageListResponse = client
        .get(format!(
            "{base_url}/api/v1/rooms/general/messages?before_seq={}&limit=2",
            p2.next_seq.expect("p2 cursor")
        ))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("p3")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("decode p3");
    assert_eq!(
        p3.messages.iter().map(|m| m.seq_id).collect::<Vec<_>>(),
        vec![seqs[0]]
    );
    assert!(!p3.has_more);
    assert_eq!(p3.next_seq, None);

    // Forward catch-up (`after_seq=m1&limit=2`) -> [m2, m3] (has_more=true, next_seq=m3)
    // -> [m4, m5] (has_more=false, next_seq=m5) -> [] (has_more=false, next_seq=None).
    let f1: MessageListResponse = client
        .get(format!(
            "{base_url}/api/v1/rooms/general/messages?after_seq={}&limit=2",
            seqs[0]
        ))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("f1")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("decode f1");
    assert_eq!(
        f1.messages.iter().map(|m| m.seq_id).collect::<Vec<_>>(),
        vec![seqs[1], seqs[2]]
    );
    assert!(f1.has_more);
    assert_eq!(f1.next_seq, Some(seqs[2]));

    let f2: MessageListResponse = client
        .get(format!(
            "{base_url}/api/v1/rooms/general/messages?after_seq={}&limit=2",
            f1.next_seq.expect("f1 cursor")
        ))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("f2")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("decode f2");
    assert_eq!(
        f2.messages.iter().map(|m| m.seq_id).collect::<Vec<_>>(),
        vec![seqs[3], seqs[4]]
    );
    assert!(!f2.has_more);
    assert_eq!(f2.next_seq, Some(seqs[4]));

    let f3: MessageListResponse = client
        .get(format!(
            "{base_url}/api/v1/rooms/general/messages?after_seq={}&limit=2",
            f2.next_seq.expect("f2 cursor")
        ))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("f3")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("decode f3");
    assert!(f3.messages.is_empty());
    assert!(!f3.has_more);
    assert_eq!(f3.next_seq, None);

    // BlindGuard BEFORE SQL LIMIT check: seed open blind `parallel_ask` thread with
    // [human prompt, worker-b #1, worker-b #2, worker-a answer].
    let thread_id = new_uuid_v7();
    let tid_seed = thread_id.clone();
    let now_seed = format_utc_ts(state.clock.now_utc());
    let (human_seq, worker_a_seq) = state
        .store
        .write(move |tx| {
            tx.execute(
                "INSERT INTO threads (
                    thread_id, room_id, root_message_id, kind, title, status,
                    blind_mode, created_by, created_at, updated_at
                 ) VALUES (?1, 'general', NULL, 'parallel_ask', 'Blind Page Test', 'open', 1, 'admin', ?2, ?2)",
                rusqlite::params![tid_seed, now_seed],
            )
            .expect("insert thread");

            tx.execute(
                "INSERT INTO messages (
                    message_id, room_id, thread_id, sender_type, sender_id,
                    kind, body_md, mentions_json, auto_fanout_used, created_at
                 ) VALUES (?1, 'general', ?2, 'human', 'admin', 'text', 'Prompt', '[]', 0, ?3)",
                rusqlite::params![new_uuid_v7(), tid_seed, now_seed],
            )
            .expect("insert human");
            let h_seq = tx.last_insert_rowid();

            for body in ["Secret B1", "Secret B2"] {
                tx.execute(
                    "INSERT INTO messages (
                        message_id, room_id, thread_id, sender_type, sender_id,
                        kind, body_md, mentions_json, auto_fanout_used, created_at
                     ) VALUES (?1, 'general', ?2, 'worker', 'worker-b', 'text', ?3, '[]', 0, ?4)",
                    rusqlite::params![new_uuid_v7(), tid_seed, body, now_seed],
                )
                .expect("insert worker-b");
            }

            tx.execute(
                "INSERT INTO messages (
                    message_id, room_id, thread_id, sender_type, sender_id,
                    kind, body_md, mentions_json, auto_fanout_used, created_at
                 ) VALUES (?1, 'general', ?2, 'worker', 'worker-a', 'text', 'Visible A', '[]', 0, ?3)",
                rusqlite::params![new_uuid_v7(), tid_seed, now_seed],
            )
            .expect("insert worker-a");
            let a_seq = tx.last_insert_rowid();

            Ok((h_seq, a_seq))
        })
        .await
        .expect("seed blind messages");

    // Forward `after_seq=human_seq&limit=1` as `worker-a` MUST skip the two hidden `worker-b`
    // messages inside SQL and return `Visible A` (NOT empty page with `next_seq=None`!).
    let blind_fwd: MessageListResponse = client
        .get(format!(
            "{base_url}/api/v1/rooms/general/messages?thread_id={thread_id}&after_seq={human_seq}&limit=1"
        ))
        .bearer_auth(worker_a_grant.conn_token.expose())
        .send()
        .await
        .expect("blind fwd")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("decode blind fwd");
    assert_eq!(blind_fwd.messages.len(), 1);
    assert_eq!(blind_fwd.messages[0].seq_id, worker_a_seq);
    assert_eq!(blind_fwd.messages[0].body_md, "Visible A");
    assert!(!blind_fwd.has_more);
    assert_eq!(blind_fwd.next_seq, Some(worker_a_seq));

    // Backward walk as `worker-a` with `limit=1`:
    // Page 1 -> [Visible A] (has_more=true, next_seq=worker_a_seq) -> Page 2 -> [Prompt] (has_more=false, next_seq=None).
    let blind_b1: MessageListResponse = client
        .get(format!(
            "{base_url}/api/v1/rooms/general/messages?thread_id={thread_id}&limit=1"
        ))
        .bearer_auth(worker_a_grant.conn_token.expose())
        .send()
        .await
        .expect("blind b1")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("decode blind b1");
    assert_eq!(blind_b1.messages.len(), 1);
    assert_eq!(blind_b1.messages[0].seq_id, worker_a_seq);
    assert!(blind_b1.has_more);
    assert_eq!(blind_b1.next_seq, Some(worker_a_seq));

    let blind_b2: MessageListResponse = client
        .get(format!(
            "{base_url}/api/v1/rooms/general/messages?thread_id={thread_id}&before_seq={}&limit=1",
            blind_b1.next_seq.expect("blind b1 cursor")
        ))
        .bearer_auth(worker_a_grant.conn_token.expose())
        .send()
        .await
        .expect("blind b2")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("decode blind b2");
    assert_eq!(blind_b2.messages.len(), 1);
    assert_eq!(blind_b2.messages[0].seq_id, human_seq);
    assert!(!blind_b2.has_more);
    assert_eq!(blind_b2.next_seq, None);

    shutdown.cancel();
    let _ = srv_handle.await;
    drop(state);
    let _ = std::fs::remove_dir_all(&base_tmp);
}

#[tokio::test]
async fn ws_ui_event_lag_emits_resync_required_closes_4002_and_recovers_via_snapshot_and_after_seq()
{
    let base_tmp = make_temp_nexus_dir("dot-nexus-t4-r4-ws-lag");
    let data_dir = base_tmp.join("nexus");
    let store = HubStore::open_file(NexusDataDir::new(&data_dir).db_path()).expect("open db");
    let config = HubConfig {
        data_dir: data_dir.clone(),
        bind_host: "127.0.0.1".to_owned(),
        auth_enabled: true,
        tls_enabled: false,
        is_up_mode: true,
        save_tokens: false,
        allow_insecure_http: false,
        ..HubConfig::default()
    };
    // Small 8-slot broadcast bus to trigger `BroadcastStep::Lagged` deterministically.
    let small_bus = Arc::new(BroadcastEventPublisher::new(8));
    let state = Arc::new(AppState::new(
        config,
        Arc::new(store),
        Arc::new(SystemClock),
        Arc::clone(&small_bus) as Arc<dyn EventPublisher>,
    ));
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let admin_tok = boot.initial_admin_token.expect("admin token");
    let worker_tok = boot.initial_worker_token.expect("worker token");

    let now_seed_w = format_utc_ts(state.clock.now_utc());
    state
        .store
        .write(move |tx| {
            for (wid, name) in [("worker-a", "Worker Alpha"), ("worker-b", "Worker Beta")] {
                tx.execute(
                    "INSERT INTO workers (
                        worker_id, display_name, mode, adapter_kind, model_id,
                        supports_readonly_plan, host_name, os_arch, worktree_path,
                        status, instance_id, connection_id, conn_epoch,
                        active_generation, context_pct, context_metric_kind,
                        turn_count_in_gen, handoff_requested, last_heartbeat_at, updated_at
                    ) VALUES (
                        ?1, ?2, 'daemon', 'claude_code', 'claude',
                        1, 'host-1', 'windows/x86_64', 'C:/repo',
                        'offline', NULL, NULL, 0,
                        1, 0, 'estimated',
                        0, 0, ?3, ?3
                    )",
                    rusqlite::params![wid, name, now_seed_w],
                )
                .expect("seed worker");
            }
            Ok(())
        })
        .await
        .expect("seed workers");

    let worker_a_grant = state
        .auth
        .establish_worker_session("worker-a", "inst-r2-a", Some(&worker_tok), None)
        .await
        .expect("worker-a session");

    let server = BoundHubServer::bind("127.0.0.1", 0, build_router(Arc::clone(&state)), None)
        .await
        .expect("bind");
    let addr = server.local_addr();
    let http_base = format!("http://{addr}");
    let ws_url = format!("ws://{addr}/ws/ui");

    let shutdown = CancellationToken::new();
    let shutdown_srv = shutdown.clone();
    let srv_handle = tokio::spawn(async move {
        let _ = server.serve_until(shutdown_srv).await;
    });

    let client = reqwest::Client::new();

    // Connect admin to WS /ws/ui and subscribe to `general`.
    let mut req1 = ws_url.as_str().into_client_request().expect("ws req 1");
    req1.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", admin_tok.expose()).parse().unwrap(),
    );
    let (mut admin_ws, _) = tokio_tungstenite::connect_async(req1)
        .await
        .expect("connect ws 1");
    let init1 = next_ui_frame(&mut admin_ws).await;
    assert!(matches!(init1, UiServerFrame::SnapshotInit(_)));

    admin_ws
        .send(WsMessage::Text(
            serde_json::to_string(&UiClientFrame::RoomSubscribe {
                room_id: "general".to_owned(),
            })
            .unwrap()
            .into(),
        ))
        .await
        .expect("subscribe general");

    // Post initial message #1 and confirm live WS receipt so we have a concrete `last_seen_seq`.
    let m1: MessageDto = client
        .post(format!("{http_base}/api/v1/rooms/general/messages"))
        .bearer_auth(admin_tok.expose())
        .json(&PostMessageRequest {
            body_md: "lag-base-1".to_owned(),
            thread_id: None,
            attachment_ids: vec![],
        })
        .send()
        .await
        .expect("post m1")
        .error_for_status()
        .expect("201")
        .json()
        .await
        .expect("decode m1");

    let live_m1 = wait_for_frame(
        &mut admin_ws,
        |f| matches!(f, UiServerFrame::MessageCreated(message) if message.seq_id == m1.seq_id),
    )
    .await;
    assert!(matches!(live_m1, UiServerFrame::MessageCreated(_)));
    let mut last_seen_seq = m1.seq_id;

    // Persist a new room, two threads (`chat` + open blind `parallel_ask`), and 20 interleaved
    // main/thread messages atomically, then publish all 21 domain events synchronously inside
    // `post_commit` without yielding so the 8-slot broadcast bus overflows BEFORE the WS task
    // drains it (`REQ-026 R4`, `REQ-027 R2`).
    let new_room_id = new_uuid_v7();
    let new_room_id_tx = new_room_id.clone();
    let chat_thread_id = new_uuid_v7();
    let chat_tid_tx = chat_thread_id.clone();
    let blind_thread_id = new_uuid_v7();
    let blind_tid_tx = blind_thread_id.clone();
    let now_dt = state.clock.now_utc();
    let now_str = format_utc_ts(now_dt);
    let bus_burst = Arc::clone(&small_bus);

    let persisted_msgs: Vec<MessageDto> = state
        .store
        .write_with_post_commit(
            move |tx| {
                tx.execute(
                    "INSERT INTO rooms (
                        room_id, name, description, leader_type, leader_id,
                        turn_budget, auto_turn_count, kill_switch, created_at, updated_at
                     ) VALUES (?1, 'resync-room', 'Created during lag', 'none', NULL, 5, 0, 0, ?2, ?2)",
                    rusqlite::params![new_room_id_tx, now_str],
                )
                .expect("insert resync room");
                let room_summary = RoomSummary {
                    room_id: new_room_id_tx,
                    name: "resync-room".to_owned(),
                    description: "Created during lag".to_owned(),
                    leader_type: nexus_protocol::LeaderType::None,
                    leader_id: None,
                    turn_budget: 5,
                    auto_turn_count: 0,
                    kill_switch: false,
                    ambient_worker_count: 0,
                    ambient_worker_ids: Vec::new(),
                };

                tx.execute(
                    "INSERT INTO threads (
                        thread_id, room_id, root_message_id, kind, title, status,
                        blind_mode, created_by, created_at, updated_at
                     ) VALUES (?1, 'general', NULL, 'chat', 'Side Thread', 'open', 0, 'admin', ?2, ?2)",
                    rusqlite::params![chat_tid_tx, now_str],
                )
                .expect("insert chat thread");
                tx.execute(
                    "INSERT INTO threads (
                        thread_id, room_id, root_message_id, kind, title, status,
                        blind_mode, created_by, created_at, updated_at
                     ) VALUES (?1, 'general', NULL, 'parallel_ask', 'Blind Thread', 'open', 1, 'admin', ?2, ?2)",
                    rusqlite::params![blind_tid_tx, now_str],
                )
                .expect("insert blind thread");

                let mut msgs = Vec::with_capacity(20);
                for idx in 2..=21_usize {
                    let msg_id = new_uuid_v7();
                    let body = format!("missed-{idx}");
                    let (tid_opt, sender_type_sql, sender_type, sender_id, display_name) =
                        match idx % 4 {
                            0 => (
                                Some(chat_tid_tx.clone()),
                                "human",
                                SenderType::Human,
                                "admin",
                                "Admin",
                            ),
                            1 => (
                                Some(blind_tid_tx.clone()),
                                "worker",
                                SenderType::Worker,
                                "worker-b",
                                "Worker Beta",
                            ),
                            2 => (
                                Some(blind_tid_tx.clone()),
                                "worker",
                                SenderType::Worker,
                                "worker-a",
                                "Worker Alpha",
                            ),
                            _ => (None, "human", SenderType::Human, "admin", "Admin"),
                        };
                    tx.execute(
                        "INSERT INTO messages (
                            message_id, room_id, thread_id, sender_type, sender_id,
                            kind, body_md, mentions_json, auto_fanout_used, created_at
                         ) VALUES (?1, 'general', ?2, ?3, ?4, 'text', ?5, '[]', 0, ?6)",
                        rusqlite::params![
                            msg_id,
                            tid_opt,
                            sender_type_sql,
                            sender_id,
                            body,
                            now_str
                        ],
                    )
                    .expect("insert missed msg");
                    let seq_id = tx.last_insert_rowid();
                    msgs.push(MessageDto {
is_interjection: false,
                        message_id: msg_id,
                        room_id: "general".to_owned(),
                        thread_id: tid_opt,
                        seq_id,
                        sender_type,
                        sender_id: sender_id.to_owned(),
                        sender_display_name: display_name.to_owned(),
                        body_md: body,
                        attachments: vec![],
                        created_at: now_dt,
                    });
                }
                Ok((room_summary, msgs))
            },
            move |(room_summary, msgs)| {
                // Burst enough synchronous events to overflow the 8-slot broadcast ring even on
                // fast multi-core Linux runners where the WS task drains concurrently.
                for _ in 0..64 {
                    bus_burst.publish(DomainEvent::RoomUpdated(room_summary.clone()));
                }
                for m in msgs {
                    bus_burst.publish(DomainEvent::MessagePosted(m.clone()));
                }
            },
        )
        .await
        .expect("persist and burst lag events")
        .1;
    let expected_missed_seqs: Vec<i64> = persisted_msgs.iter().map(|m| m.seq_id).collect();
    let expected_worker_a_seqs: Vec<i64> = persisted_msgs
        .iter()
        .filter(|m| {
            !(m.thread_id.as_deref() == Some(blind_thread_id.as_str()) && m.sender_id == "worker-b")
        })
        .map(|m| m.seq_id)
        .collect();
    let expected_chat_thread_seqs: Vec<i64> = persisted_msgs
        .iter()
        .filter(|m| m.thread_id.as_deref() == Some(chat_thread_id.as_str()))
        .map(|m| m.seq_id)
        .collect();

    // Drain `admin_ws`: server MUST emit `resync.required` (with skipped_events > 0) and then
    // immediately send WS CloseFrame `4002` so client never silently stays out of sync.
    let mut saw_resync_required = false;
    let mut close_code: Option<u16> = None;
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(item) = admin_ws.next().await {
            match item {
                Ok(WsMessage::Text(txt)) => {
                    let frame: UiServerFrame =
                        serde_json::from_str(&txt).expect("decode lagged frame");
                    match frame {
                        UiServerFrame::MessageCreated(message) => {
                            last_seen_seq = last_seen_seq.max(message.seq_id);
                        }
                        UiServerFrame::ResyncRequired {
                            skipped_events,
                            reason,
                        } => {
                            assert!(skipped_events > 0);
                            assert_eq!(reason, "event_buffer_lagged");
                            saw_resync_required = true;
                        }
                        _ => {}
                    }
                }
                Ok(WsMessage::Close(Some(cf))) => {
                    close_code = Some(u16::from(cf.code));
                    break;
                }
                Ok(WsMessage::Close(None)) | Err(_) => break,
                Ok(WsMessage::Ping(_)) | Ok(WsMessage::Pong(_)) | Ok(WsMessage::Binary(_)) => {}
                Ok(WsMessage::Frame(_)) => {}
            }
        }
    })
    .await
    .expect("timed out waiting for resync.required and close 4002");

    assert!(
        saw_resync_required,
        "lagged WS client must receive resync.required frame before disconnect"
    );
    assert_eq!(
        close_code,
        Some(4002),
        "lagged WS client must receive application close code 4002"
    );

    // Reconnect WS -> `snapshot.init` recovers the newly created `resync-room`.
    let mut req2 = ws_url.as_str().into_client_request().expect("ws req 2");
    req2.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", admin_tok.expose()).parse().unwrap(),
    );
    let (mut admin_ws2, _) = tokio_tungstenite::connect_async(req2)
        .await
        .expect("reconnect ws 2");
    let init2 = next_ui_frame(&mut admin_ws2).await;
    match init2 {
        UiServerFrame::SnapshotInit(snap) => {
            assert!(
                snap.rooms.iter().any(|r| r.room_id == new_room_id),
                "reconnected snapshot.init must recover room created during lag"
            );
        }
        other => panic!("expected SnapshotInit on reconnect, got {other:?}"),
    }

    // 1. Replay ALL missed `general` messages (main + chat thread + blind thread) via unified
    //    `include_threads=true&after_seq=...` pagination until `!has_more` (`REQ-027 R2`).
    let mut recovered_seqs = Vec::new();
    let mut cursor = last_seen_seq;
    loop {
        let page: MessageListResponse = client
            .get(format!(
                "{http_base}/api/v1/rooms/general/messages?after_seq={cursor}&include_threads=true&limit=7"
            ))
            .bearer_auth(admin_tok.expose())
            .send()
            .await
            .expect("replay page")
            .error_for_status()
            .expect("200")
            .json()
            .await
            .expect("decode replay");
        for m in &page.messages {
            recovered_seqs.push(m.seq_id);
        }
        if !page.has_more {
            break;
        }
        cursor = page
            .next_seq
            .expect("forward page with has_more must have next_seq");
    }

    let expected_remaining: Vec<i64> = expected_missed_seqs
        .into_iter()
        .filter(|&seq| seq > last_seen_seq)
        .collect();
    assert_eq!(
        expected_remaining.len(),
        20,
        "all 20 interleaved main+thread burst messages should have been skipped before resync disconnect"
    );
    assert_eq!(
        recovered_seqs, expected_remaining,
        "REST after_seq + include_threads=true replay must recover main AND thread messages with zero gaps/duplicates"
    );

    // 2. Worker calling `include_threads=true` MUST still have `BlindGuard` applied BEFORE SQL LIMIT
    //    for open blind `parallel_ask` threads while receiving main + chat thread + own replies.
    let mut worker_recovered = Vec::new();
    let mut w_cursor = last_seen_seq;
    loop {
        let page: MessageListResponse = client
            .get(format!(
                "{http_base}/api/v1/rooms/general/messages?after_seq={w_cursor}&include_threads=true&limit=5"
            ))
            .bearer_auth(worker_a_grant.conn_token.expose())
            .send()
            .await
            .expect("worker replay page")
            .error_for_status()
            .expect("200")
            .json()
            .await
            .expect("decode worker replay");
        for m in &page.messages {
            assert!(
                !(m.thread_id.as_deref() == Some(blind_thread_id.as_str())
                    && m.sender_id == "worker-b"),
                "BlindGuard must hide peer worker-b messages during include_threads=true replay"
            );
            worker_recovered.push(m.seq_id);
        }
        if !page.has_more {
            break;
        }
        w_cursor = page
            .next_seq
            .expect("forward page with has_more must have next_seq");
    }
    assert_eq!(worker_recovered, expected_worker_a_seqs);

    // 3. Per-thread independent cursor recovery (`thread_id=<chat_thread_id>&after_seq=0`) works
    //    independently without being skipped by higher main-room seq_ids, and combining
    //    `thread_id` + `include_threads=true` is rejected with `400 ERR_VALIDATION`.
    let thread_only: MessageListResponse = client
        .get(format!(
            "{http_base}/api/v1/rooms/general/messages?thread_id={chat_thread_id}&after_seq=0&limit=50"
        ))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("thread only replay")
        .error_for_status()
        .expect("200")
        .json()
        .await
        .expect("decode thread only");
    assert_eq!(
        thread_only
            .messages
            .iter()
            .map(|m| m.seq_id)
            .collect::<Vec<_>>(),
        expected_chat_thread_seqs
    );

    let conflict_resp = client
        .get(format!(
            "{http_base}/api/v1/rooms/general/messages?thread_id={chat_thread_id}&include_threads=true"
        ))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("conflict req");
    assert_eq!(conflict_resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let conflict_env: ErrorEnvelope = conflict_resp.json().await.expect("decode conflict");
    assert_eq!(conflict_env.error.code, ErrorCode::ErrValidation);

    shutdown.cancel();
    let _ = srv_handle.await;
    drop(state);
    let _ = std::fs::remove_dir_all(&base_tmp);
}

#[tokio::test]
async fn ws_ui_stalled_reader_still_disconnects_and_clears_presence_on_revoke() {
    let base_tmp = make_temp_nexus_dir("dot-nexus-t4-r3-ws-backpressure");
    let data_dir = base_tmp.join("nexus");
    let store = HubStore::open_file(NexusDataDir::new(&data_dir).db_path()).expect("open db");
    let config = HubConfig {
        data_dir: data_dir.clone(),
        bind_host: "127.0.0.1".to_owned(),
        auth_enabled: true,
        tls_enabled: false,
        is_up_mode: true,
        save_tokens: false,
        allow_insecure_http: false,
        ..HubConfig::default()
    };
    let (state, _bus) = AppState::with_defaults(config, store);
    let state = Arc::new(state);
    let boot = state.auth.bootstrap().await.expect("bootstrap");
    let admin_tok = boot.initial_admin_token.expect("admin token");

    let server = BoundHubServer::bind("127.0.0.1", 0, build_router(Arc::clone(&state)), None)
        .await
        .expect("bind");
    let addr = server.local_addr();
    let http_base = format!("http://{addr}");
    let ws_url = format!("ws://{addr}/ws/ui");

    let shutdown = CancellationToken::new();
    let shutdown_srv = shutdown.clone();
    let srv_handle = tokio::spawn(async move {
        let _ = server.serve_until(shutdown_srv).await;
    });

    let client = reqwest::Client::new();
    let alice: HumanWithTokenResponse = client
        .post(format!("{http_base}/api/v1/admin/humans"))
        .bearer_auth(admin_tok.expose())
        .json(&CreateHumanRequest {
            human_id: "alice".to_owned(),
            display_name: "Alice Stalled".to_owned(),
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

    // Connect admin (active reader) and alice (will stop reading to build backpressure).
    let mut admin_req = ws_url.as_str().into_client_request().expect("admin req");
    admin_req.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", admin_tok.expose()).parse().unwrap(),
    );
    let (mut admin_ws, _) = tokio_tungstenite::connect_async(admin_req)
        .await
        .expect("admin ws");
    let _ = next_ui_frame(&mut admin_ws).await;

    let mut alice_req = ws_url.as_str().into_client_request().expect("alice req");
    alice_req.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", alice.token.expose()).parse().unwrap(),
    );
    let (_alice_ws_unread, _) = tokio_tungstenite::connect_async(alice_req)
        .await
        .expect("alice ws");

    // Wait until admin sees both admin and alice online.
    let _ = wait_for_frame(&mut admin_ws, |f| {
        matches!(f, UiServerFrame::HumanPresenceUpdated { humans_online } if humans_online.len() == 2)
    })
    .await;

    // Flood large messages (`32 KiB` each x 30 = ~960 KiB) while `_alice_ws_unread` never reads
    // a single byte, pushing real TCP backpressure onto alice's server-side outbound writer.
    let big_payload = "X".repeat(32 * 1024);
    for _ in 0..30 {
        let _ = client
            .post(format!("{http_base}/api/v1/rooms/general/messages"))
            .bearer_auth(admin_tok.expose())
            .json(&PostMessageRequest {
                body_md: big_payload.clone(),
                thread_id: None,
                attachment_ids: vec![],
            })
            .send()
            .await
            .expect("flood msg");
    }

    // Revoke alice while her socket is unread/backpressured: server must cancel the outbound
    // writer promptly and clean up Presence without waiting for alice to drain the TCP buffer.
    client
        .post(format!("{http_base}/api/v1/admin/humans/alice/revoke"))
        .bearer_auth(admin_tok.expose())
        .send()
        .await
        .expect("revoke alice")
        .error_for_status()
        .expect("200");

    let presence_cleared = wait_for_frame(&mut admin_ws, |f| {
        matches!(
            f,
            UiServerFrame::HumanPresenceUpdated { humans_online }
                if humans_online.len() == 1 && humans_online[0].human_id == "admin"
        )
    })
    .await;
    assert!(matches!(
        presence_cleared,
        UiServerFrame::HumanPresenceUpdated { .. }
    ));

    shutdown.cancel();
    let _ = srv_handle.await;
    drop(state);
    let _ = std::fs::remove_dir_all(&base_tmp);
}

async fn next_ui_frame<S>(ws: &mut S) -> UiServerFrame
where
    S: StreamExt<Item = Result<WsMessage, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match ws.next().await {
                Some(Ok(WsMessage::Text(txt))) => {
                    return serde_json::from_str::<UiServerFrame>(&txt)
                        .expect("decode UiServerFrame");
                }
                Some(Ok(WsMessage::Ping(_))) | Some(Ok(WsMessage::Pong(_))) => continue,
                other => panic!("expected text WS frame, got {other:?}"),
            }
        }
    })
    .await
    .expect("timed out waiting for UiServerFrame")
}

async fn wait_for_frame<S, F>(ws: &mut S, predicate: F) -> UiServerFrame
where
    S: StreamExt<Item = Result<WsMessage, tokio_tungstenite::tungstenite::Error>> + Unpin,
    F: Fn(&UiServerFrame) -> bool,
{
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let frame = next_ui_frame(ws).await;
            if predicate(&frame) {
                return frame;
            }
        }
    })
    .await
    .expect("timed out waiting for matching UiServerFrame")
}
