# Interface Contract

> 인터페이스 명세 — `dot-nexus`의 HTTP REST API, WebSocket 프레임, MCP 툴, CLI `AgentAdapter` 트레이트 및 CLI 서브커맨드 계약

---

## 문서 정보

| 항목 | 내용 |
|---|---|
| 인터페이스 이름 | `dot-nexus` Hub / Agent / MCP / Adapter / CLI 통합 프로토콜 v1 |
| 관련 Intent | `INT-001` |
| 프로토콜 | HTTP/1.1 REST (JSON + Multipart + Range) · WebSocket (JSON) · MCP (JSON-RPC 2.0 over stdio) · Rust Trait (`AgentAdapter`) |
| 버전 | v1.0 (Review — Design 완료 후 Gate 3 승인 대상) |
| 관련 ADR | `ADR-001`~`ADR-006` |

---

## 1. 개요

중앙 허브(`nexus-core`)가 단일 프로토콜 Provider 역할을 수행하고, 내장 Web UI(`web/`), Human CLI(`dot-nexus admin`), 에이전트 데몬(`nexus-agent`), MCP 브리지(`nexus-mcp`), 향후 확장 클라이언트(`FR-013`: TUI·VS Code·LAN 모바일)가 Consumer로 접속한다.

**Provider:** `nexus-core` (Hub Server) · `nexus-agent` (Adapter Host)
**Consumer:** Embedded Web UI · `dot-nexus admin` · `dot-nexus agent` · `dot-nexus mcp` · Post-MVP Clients

### 공통 응답 및 에러 규약

모든 HTTP 에러 응답은 아래 단일 JSON 엔벨로프를 반환한다.

```json
{
  "error": {
    "code": "ERR_HUMAN_PRIVILEGE_REQUIRED",
    "message": "This endpoint requires Human privileges.",
    "details": {}
  }
}
```

| HTTP 상태 | 에러 코드 | 설명 | 처리 방법 |
|---|---|---|---|
| `400` | `ERR_VALIDATION` | 입력 스키마/범위 오류 (TTL 범위, 턴 예산 범위 등) | 필드 검증 오류 안내 |
| `400` | `ERR_PATH_TRAVERSAL` | 파일/스킬 경로 이탈 문자 포함 | 요청 차단 및 보안 로그 |
| `400` | `ERR_SKILL_SIZE_LIMIT` | 스킬 단건(`32 KiB`) 또는 워커 합산(`64 KiB`) 초과 | 크기 축소 안내 |
| `401` | `ERR_UNAUTHORIZED` | 미인증 또는 잘못된 토큰/만료 세션 | 로그인 화면 이동 또는 토큰 재확인 |
| `403` | `ERR_HUMAN_PRIVILEGE_REQUIRED` | 워커 자격 증명/채널로 Human 전용 엔드포인트 호출 (`BR-007`) | 즉시 거부, 재시도 금지 |
| `403` | `ERR_NOT_LEADER` | 비지휘자 에이전트의 `transfer_leader` 시도 (`BR-003`) | 거부 안내 |
| `403` | `ERR_NOT_LOCK_OWNER` | 비소유자의 `release_lock`/`renew_lock` 시도 (`BR-004`) | 거부 안내 |
| `404` | `ERR_NOT_FOUND` | 방·스레드·워커·첨부·락·스킬 미존재 | 리소스 부재 처리 |
| `409` | `ERR_WORKER_ID_CONFLICT` | 활성 `@worker-id` 중복 등록 충돌 (`D7`) | `--takeover` 명시 또는 ID 변경 |
| `409` | `ERR_HANDOFF_CONFLICT` | 이미 진행 중인 핸드오프 또는 MCP 단독 워커 핸드오프 요청 | 예약 안내 또는 수동 요약 힌트 |
| `409` | `ERR_KILL_SWITCH_ACTIVE` | Kill Switch 활성 중 자율 디스패치/스레드 시작 시도 | Human `Resume` 필요 안내 |
| `429` | `ERR_TURN_BUDGET_EXHAUSTED` | 방 또는 스레드 자율 턴 예산 소진 | Human 개입/확인 대기 |
| `507` | `ERR_INSUFFICIENT_STORAGE` | 로컬 디스크 여유 공간 부족(`ENOSPC`) | 임시 파일 정리 후 오류 반환 |

---

## 2. HTTP REST API 계약 (`/api/v1`)

### 2.1 인증 및 권한 경계 (`ADR-002`, `BR-007`)

| 경로 | 메서드 | 접근 스코프 | 설명 |
|---|---|---|---|
| `/`, `/assets/*`, `/manifest.webmanifest`, `/sw.js`, `/icons/*` | `GET` | `Public` | 내장 Web UI 정적 자산 (`rust-embed`) |
| `/api/v1/health` | `GET` | `Public` | 허브 생존·버전·프로토콜 버전 확인 |
| `/api/v1/auth/mode` | `GET` | `Public` | `{ "auth_enabled": bool }` 반환 (로그인 화면 분기용) |
| `/api/v1/auth/login` | `POST` | `Public` | `{ "token": "dnx_h_..." }` 검증 후 `Set-Cookie: dnx_session=<id>; HttpOnly; SameSite=Strict; Path=/` 발급 |
| `/api/v1/auth/no-auth-session` | `POST` | `Public (--no-auth only)` | `--no-auth` 모드에서 브라우저 Web UI(`Sec-Fetch-Site: same-origin` CSRF 확인, `dnx_w_`·`X-Nexus-Client: worker\|mcp` 거부)에 자동 Human 세션 쿠키 발급 *(원시 HTTP 스푸핑까지 암호학적으로 차단하려면 기본 이중 토큰 모드 사용, `ADR-002`)* |
| `/api/v1/auth/logout` | `POST` | `Human` | 현재 세션 쿠키 폐기 |

> 기본 모드에서 위 공개 경로 외 모든 `/api/v1/*` 및 `/ws/*` 요청은 미인증 시 `401 Unauthorized`로 100% 차단한다.

### 2.2 방 · 메시지 · 파일 · 미디어 (`Human | Worker`)

| 경로 | 메서드 | 요청 / 응답 핵심 | 비고 |
|---|---|---|---|
| `/api/v1/rooms` | `GET` | 방 목록(`room_id`, `name`, `leader`, `turn_budget`, `auto_turn_count`, `kill_switch`) | 기본 방 `#general` 포함 |
| `/api/v1/rooms` | `POST` | `{ "name": "dot-probe", "description": "...", "turn_budget": 6 }` → `201 Room` | 슬러그 검증 |
| `/api/v1/rooms/:room_id/messages` | `GET` | Query: `after_seq?`, `before_seq?`, `thread_id?`, `limit?(default 50, max 200)` → `{ "messages": [...], "next_seq": ... }` | `thread_id` 미지정 시 메인 타임라인 반환 |
| `/api/v1/rooms/:room_id/messages` | `POST` | `{ "body_md": "...", "thread_id": null, "attachment_ids": [...] }` → `201 Message` | 멘션 파싱·턴 예산 검증·브로드캐스트 트리거 |
| `/api/v1/rooms/:room_id/files` | `POST` | `multipart/form-data` 스트리밍 업로드 → `201 Attachment` | 디스크 스트리밍, 단절/`ENOSPC` 시 임시 파일 자동 삭제 |
| `/api/v1/files/:attachment_id` | `GET` | HTTP `Range` 스트리밍 다운로드 | `X-Content-Type-Options: nosniff`; `is_inline_safe=false`(`.html`/`.svg`)는 `Content-Disposition: attachment` + `Content-Security-Policy: sandbox` 강제 |
| `/api/v1/rooms/:room_id/leader/transfer` | `POST` | `{ "target_type": "worker"\|"human", "target_id": "...", "reason": "..." }` → `200 Room` | **현재 지휘자만 허용** (비지휘자 `403 ERR_NOT_LEADER`) |

### 2.3 스레드 (`Parallel Ask` · `Debate` · `Mission`) (`Human | Worker`)

| 경로 | 메서드 | 접근 스코프 | 요청 / 응답 핵심 |
|---|---|---|---|
| `/api/v1/rooms/:room_id/threads` | `GET` | `Human \| Worker` | 방 내 스레드 목록(상태·결론 요약·참여자 현황) |
| `/api/v1/rooms/:room_id/threads` | `POST` | `Human` (생성) | `kind`: `parallel_ask` \| `debate` \| `mission`, `prompt_md`, `participant_worker_ids`, `blind_mode?`, `moderator_id?`, `max_rounds?`, `max_turns?`, `time_limit_sec?`, `completion_criteria?`, `require_plan_approval?` → `201 { thread, root_message }` |
| `/api/v1/threads/:thread_id` | `GET` | `Human \| Worker` | 스레드 메타 + 참여자 + `mission_tasks` + 하위 메시지 목록 |
| `/api/v1/threads/:thread_id/tasks` | `POST` / `PATCH` | `Human \| Moderator Worker` | 자율 미션 하위 작업(`mission_tasks`) 생성 및 상태 갱신 |
| `/api/v1/threads/:thread_id/conclude` | `POST` | `Human \| Moderator Worker` | 토론/미션 의장의 최종 요약·결론 제출 → `conclusion_message_id` 고정 및 `Completed` 전이 |

> **데몬 의장 구조화 출력 규약:** `ThreadOrchestrator`가 `daemon` 워커 의장에게 계획 수립 또는 최종 결론을 요청할 때는 펜스드 JSON 블록(`` ```nexus-plan `` / `` ```nexus-conclude ``) 형식을 지시한다. 허브가 정상 파싱하면 `mission_tasks` 또는 `conclusion_message_id`로 구조화 반영하며, LLM 출력이 형식에서 벗어나 파싱에 실패하더라도 스레드를 중단시키지 않고 원문 마크다운을 안전 폴백 저장 + 경고 이벤트를 남긴다.

### 2.4 공유 자원 락 및 FIFO 대기 큐 (`Human | Worker`)

| 경로 | 메서드 | 요청 / 응답 핵심 |
|---|---|---|
| `/api/v1/locks` | `GET` | 전체 활성 락 및 자원별 FIFO `waiters` 배열 반환 |
| `/api/v1/locks/:resource/acquire` | `POST` | `{ "worker_id": "...", "connection_id": "...", "reason": "...", "ttl_sec": 300, "wait_timeout_sec": 30, "queue_timeout_sec": 600 }` → `200 { "status": "acquired", "lock": {...} }` 또는 `{ "status": "queued", "position": 2, "owner": {...}, "expires_at": "..." }` |
| `/api/v1/locks/:resource/renew` | `POST` | `{ "worker_id": "...", "ttl_sec": 300 }` → `200 Lock` (비소유자 `403`) |
| `/api/v1/locks/:resource/release` | `POST` | `{ "worker_id": "..." }` → `200 { "released": true, "promoted_worker_id": "..." }` (비소유자 `403`) |
| `/api/v1/locks/:resource/wait` | `DELETE` | Query: `worker_id` → 대기 큐 자진 취소 |

### 2.5 워커 · 업무 이력 · 핸드오프 · 스킬 읽기 (`Human | Worker`)

| 경로 | 메서드 | 요청 / 응답 핵심 |
|---|---|---|
| `/api/v1/workers` | `GET` | 등록 워커 전체 상태(`status`, `context_pct`, `context_metric_kind`, `active_generation`, `skills`, `host_name`, `worktree_path`) |
| `/api/v1/workers/:worker_id/runs` | `GET` | Query: `status?`, `room_id?`, `limit?(default 50)` → 워커별 업무 지시 이력(`worker_runs`) 최신순 조회 (`FR-016`) |
| `/api/v1/workers/:worker_id/handoff` | `POST` | `{ "trigger_kind": "manual"\|"boundary", "note": "..." }` → `202 { "handoff_id": "...", "status": "scheduled"\|"pending" }` (`Human` 또는 방 현재 지휘자만 허용; `mcp_only` 워커는 `409` + 수동 요약 힌트 반환) |
| `/api/v1/skills` | `GET` | `.nexus/skills/` 공용 스킬 목록(`slug`, `name`, `description`, `byte_size`, `sha256`) |
| `/api/v1/skills/:slug` | `GET` | 스킬 본문(`SKILL.md`) 조회 |

### 2.6 Human 전용 관리 API (`/api/v1/admin/*` — `Human` ONLY, 워커 `403`)

| 경로 | 메서드 | 설명 (`BR-007`) |
|---|---|---|
| `/api/v1/admin/rooms/:room_id/leader` | `PUT` | 방 지휘자 강제 지정·교체 (`{ "leader_type", "leader_id" }`) |
| `/api/v1/admin/rooms/:room_id/budget` | `PUT` | 방 턴 예산 상한(`0`~`50`) 변경 |
| `/api/v1/admin/locks/:resource/force-release` | `POST` | 점유 중 락 강제 해제 + FIFO 선두 활성 대기자 원자 승격 |
| `/api/v1/admin/locks/:resource/waiters/:worker_id` | `DELETE` | 특정 대기자 강제 취소 |
| `/api/v1/admin/kill-switch` | `POST` | `{ "scope": "room"\|"global", "room_id": "...", "reason": "..." }` — 실행 중 호출 취소·대기 큐 비움·활성 스레드 취소 |
| `/api/v1/admin/resume` | `POST` | `{ "scope": "room"\|"global", "room_id": "..." }` — Kill Switch 명시적 해제 (`BR-006`) |
| `/api/v1/admin/threads/:thread_id/approve` | `POST` | 자율 미션 계획 체크포인트 승인(`AwaitingApproval` → `Executing`) 또는 수정 요청/취소 (`BR-008`) |
| `/api/v1/admin/threads/:thread_id/moderator` | `PUT` | 토론/미션 의장 강제 교체 및 `Paused` 재개 |
| `/api/v1/admin/skills` | `POST` / `PUT` / `DELETE` | `.nexus/skills/<slug>/SKILL.md` 등록·수정·삭제 (단건 `<= 32 KiB`, `slug` 경로 이탈 차단) |
| `/api/v1/admin/workers/:worker_id/skills` | `PUT` | 워커별 할당 스킬 목록·우선순위 교체 (합산 `<= 64 KiB`) → 대상 데몬에 즉시 동기화 |

---

## 3. WebSocket 프로토콜 계약

모든 프레임은 `{ "type": "<event_name>", "payload": { ... } }` 형식의 JSON 텍스트 프레임이다. Heartbeat는 WS Ping/Pong `5`초 주기, 무응답 `15`초 시 연결 단절 처리한다.

### 3.1 `WS /ws/ui` (Human 전용)

- **인증:** `dnx_session` 쿠키 또는 `Sec-WebSocket-Protocol` / 쿼리 미사용 헤더(`Authorization: Bearer dnx_h_...`, 브라우저에서는 쿠키 자동 전송). `dnx_w_` 거부(`403`).
- **Server → Client 이벤트:**
  - `snapshot.init`: 초기 방 목록, 워커 목록, 락/FIFO 큐, 전역/방 Kill Switch 상태
  - `room.updated` / `message.created` / `message.stream_delta` (실시간 진행 표시용 임시 스트림)
  - `thread.created` / `thread.updated` / `mission_tasks.updated`
  - `worker.updated` / `worker_run.updated`
  - `lock.updated` (락 소유자 + FIFO 대기 목록 스냅샷)
  - `kill_switch.updated` / `skills.updated` / `handoff.updated`
- **Client → Server 이벤트:**
  - `room.subscribe` (`{ "room_id": "..." }`)

### 3.2 `WS /ws/worker` (`dot-nexus agent` · `dot-nexus mcp` 전용)

- **인증:** `Authorization: Bearer dnx_w_...` (기본 모드). `--no-auth` 시 인증 생략하되 Admin 프레임은 동일하게 거부(`403`).
- **Client → Server 프레임:**
  - `worker.register`: `{ "worker_id", "display_name", "mode": "daemon"|"mcp_only", "adapter_kind", "host_name", "os_arch", "worktree_path", "instance_id", "takeover": bool }`
    - 응답: `worker.registered` (`{ "connection_id", "active_generation", "active_session_handle", "assigned_skills": [...], "pending_handoff": { "handoff_id", "from_generation", "summary_rel_path" } | null }`) 또는 충돌 시 `error` (`ERR_WORKER_ID_CONFLICT`, `409`, `D7`).
  - `worker.heartbeat`: `{ "status": "idle"|"busy", "context_pct", "context_metric_kind", "turn_count_in_gen" }`
  - `run.started` / `run.stream_delta` / `run.completed` / `run.failed`: 실행 결과·토큰·새 `session_handle` 보고
  - `handoff.phase1_saved`: `{ "handoff_id", "from_generation", "summary_rel_path", "cowork_linked" }`
  - `handoff.commit`: `{ "handoff_id", "from_generation", "new_session_handle" }` → 허브가 단일 `BEGIN IMMEDIATE` 트랜잭션 커밋 후 `handoff.committed` 응답 (`ADR-005`)
- **Server → Client 프레임:**
  - `dispatch.request`: `{ "run_id", "room_id", "thread_id", "trigger_kind", "prompt_md", "recent_context": [...], "assigned_skills": [...], "session_handle", "blind_mode": bool }`
  - `dispatch.cancel`: `{ "run_id", "reason": "kill_switch"|"timeout"|"thread_cancelled" }` — 데몬이 `CancellationToken` 발동 및 자식 프로세스 그룹 강제 종료
  - `handoff.trigger`: `{ "handoff_id", "trigger_kind", "from_generation", "note" }`
  - `lock.promoted`: `{ "resource_name", "lock": {...} }` — FIFO 선두 승격 즉시 통지
  - `skills.synced`: `{ "skills": [{ "slug", "name", "content_md", "sha256" }] }`

---

## 4. MCP 서버 계약 (`dot-nexus mcp`)

`dot-nexus mcp --hub <URL> --token <dnx_w_...> --worker-id <ID>`는 **JSON-RPC 2.0 over stdio** (MCP `2025-03-26`)로 동작하며, 내부적으로 허브 `WS /ws/worker`에 `mode: "mcp_only"` 경량 세션을 유지한다(`ADR-004`).

| MCP Tool 이름 | 입력 파라미터 | 반환 요약 | 비고 |
|---|---|---|---|
| `post` | `room_id`, `body_md`, `thread_id?` | `{ message_id, seq_id }` | 방/스레드 메시지 게시 |
| `read_inbox` | `room_id`, `after_seq?`, `thread_id?`, `limit?` | `{ messages: [...], latest_seq }` | 방/스레드 대화 조회 |
| `list_rooms` | *(없음)* | `{ rooms: [...] }` | 방 목록·지휘자 조회 |
| `acquire_lock` | `resource`, `reason?`, `ttl_sec?(300)`, `wait_timeout_sec?(30, 0..120)` | `{ status: "acquired"\|"queued", lock?, position?, owner?, expires_at? }` | Bounded Blocking Wait + 멱등 재대기 (`ADR-004`) |
| `cancel_lock_wait` | `resource` | `{ cancelled: bool }` | FIFO 대기 자진 취소 |
| `renew_lock` | `resource`, `ttl_sec?(300)` | `{ lock }` | 소유자만 허용 (`403`) |
| `release_lock` | `resource` | `{ released: bool, promoted_worker_id? }` | 소유자만 허용 (`403`) |
| `list_locks` | *(없음)* | `{ locks: [...], waiters: [...] }` | 전체 락·FIFO 큐 상태 |
| `transfer_leader` | `room_id`, `target_type`, `target_id`, `reason?` | `{ room }` | 현재 지휘자만 허용 (`403`) |
| `list_workers` | *(없음)* | `{ workers: [...] }` | 워커 상태·컨텍스트 % 조회 |
| `list_threads` | `room_id`, `status?` | `{ threads: [...] }` | 스레드·토론·미션 조회 |
| `read_thread` | `thread_id` | `{ thread, tasks, messages }` | 스레드 상세·미션 체크리스트 조회 |
| `upsert_mission_task` | `thread_id`, `task_id?`, `title`, `description?`, `assignee_worker_id?`, `status?` | `{ task }` | 자율 미션 의장(Moderator) 워커 전용 하위 작업 생성·갱신 (비의장 `403`) |
| `conclude_thread` | `thread_id`, `summary_md`, `consensus_md?`, `conclusion_md` | `{ thread, conclusion_message_id }` | 토론/미션 의장(Moderator) 워커 전용 결론 보고·완료 전이 (비의장 `403`) |
| `list_skills` | *(없음)* | `{ skills: [...] }` | 공용 스킬 목록 읽기 전용 |

> **보안 불변식 (`BR-007`):** `force_release_lock`, `kill_switch`, `resume`, `set_leader`, `approve_mission`, `manage_skills` 등 Human 전용 툴은 MCP 툴 목록에 **일체 등록하지 않는다.**

---

## 5. CLI `AgentAdapter` Rust 트레이트 계약 (`nexus-agent`)

```rust
#[async_trait]
pub trait AgentAdapter: Send + Sync {
    fn kind(&self) -> AdapterKind;

    async fn invoke(
        &self,
        req: AdapterInvokeRequest,
        cancel: CancellationToken,
        events: mpsc::Sender<AdapterEvent>,
    ) -> Result<AdapterInvokeResult, AdapterError>;
}

pub struct AdapterInvokeRequest {
    pub run_id: String,
    pub prompt: String,
    pub system_skills_block: Option<String>, // FR-017 assigned skills (<= 64 KiB)
    pub session_handle: Option<String>,      // None for fresh session / bootstrap
    pub worktree_path: PathBuf,
    pub timeout: Duration,
}

pub struct AdapterInvokeResult {
    pub final_text: String,
    pub reasoning_text: Option<String>,      // DeepSeek-R1 / Qwen3 separated thinking
    pub session_handle: Option<String>,
    pub usage: Option<TokenUsage>,
    pub context_metric: ContextMetric,       // Exact { pct } | Estimated { pct, turns }
}
```

**어댑터 공통 강제 규칙 (`B1` 실측 반영, `ADR-003`):**
1. **stdin EOF 즉시 닫기:** 자식 CLI 프로세스에 프롬프트를 파이프 기록한 직후 stdin 핸들을 `drop`해 EOF를 닫는다(Claude `2.1.330` 3초 지연 함정 방지).
2. **프로세스 그룹 취소:** `cancel` 발동 또는 타임아웃 시 자식 프로세스뿐 아니라 하위 프로세스 트리 전체를 종료한다(Windows Job Object / Unix `killpg`).
3. **컨텍스트 % 계산:** Claude Code는 누적 `modelUsage`가 아닌 마지막 호출(`usage.iterations[-1]`)의 `input_tokens + cache_creation_input_tokens + cache_read_input_tokens`를 `contextWindow`로 나눈 값을 사용한다.

---

## 6. CLI 서브커맨드 계약 (`dot-nexus`)

| 명령 | 기본 바인드 / 동작 | 주요 옵션 |
|---|---|---|
| `dot-nexus up` | 올인원(허브 + Web UI + 로컬 에이전트), 기본 **`127.0.0.1:7700`** | `--host 0.0.0.0`, `--port`, `--data-dir .nexus`, `--no-auth`, `--no-mdns`, `--worker-config` |
| `dot-nexus hub` | 중앙 허브 전용, 기본 **`0.0.0.0:7700`** | `--host`, `--port`, `--data-dir .nexus`, `--no-auth`, `--no-mdns` |
| `dot-nexus agent` | 상시 대기 워커 데몬 (유휴 RSS <= 20 MB) | `--hub <URL>` (생략 시 mDNS 탐색), `--token <dnx_w_...>`, `--worker-id`, `--adapter`, `--worktree`, `--takeover`, `--model`, `--base-url` |
| `dot-nexus mcp` | MCP stdio 서버 (IDE/CLI AI 호스트 연결) | `--hub <URL>`, `--token <dnx_w_...>`, `--worker-id` |
| `dot-nexus admin <cmd>` | Human 전용 CLI 제어 (`.nexus/auth.json`의 `dnx_h_` 또는 `--token`) | `kill --scope room\|global`, `resume`, `leader set`, `lock force-release`, `mission approve`, `skill add\|assign` |
| `dot-nexus status` | 허브 연결·방·워커·락·Kill Switch 요약 출력 | `--hub`, `--token` |

---

## 7. 제약 사항

| 항목 | 값 |
|---|---|
| 최대 텍스트 메시지 크기 | `256 KiB` |
| 최대 첨부 파일 크기 | 로컬 디스크 허용 한도 내 스트리밍 (기본 단일 파일 상한 `2 GiB`, 설정 가능; `100 MB+` 검증 필수 `FR-003`) |
| HTTP API 기본 타임아웃 | 일반 JSON `30s`, `acquire_lock` Bounded Wait 최대 `125s`, 파일 업로드/다운로드 스트리밍 무제한(유휴 소켓 타임아웃 `60s`) |
| WebSocket Heartbeat / 단절 판정 | Ping `5s` / 타임아웃 `15s` |
| 인증 방식 | `dnx_h_` (Human Bearer / `HttpOnly` 세션 쿠키) · `dnx_w_` (Worker Bearer) · 명시적 `--no-auth` 예외 (`ADR-002`) |

---

## 8. 가정 및 출처

- **가정:** `ASM-001` (LAN 직접 도달), `ASM-002` (어댑터 비대화형 실행).
- **근거:** `ADR-001`~`ADR-006`, `requirement_spec.md` v0.3, `functional_spec.md` v0.3, `knowledge_base.md` (`B1`).
