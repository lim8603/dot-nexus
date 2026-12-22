# Interface Contract

> 인터페이스 명세 — `dot-nexus`의 HTTP REST API, WebSocket 프레임, MCP 툴, CLI `AgentAdapter` 트레이트 및 CLI 서브커맨드 계약

---

## 문서 정보

| 항목 | 내용 |
|---|---|
| 인터페이스 이름 | `dot-nexus` Hub / Agent / MCP / Adapter / CLI 통합 프로토콜 v1 |
| 관련 Intent | `INT-001` |
| 프로토콜 | HTTP/1.1 & HTTPS(TLS 1.3 `rustls`) REST (JSON + Multipart + Range) · WS/WSS (JSON) · MCP (JSON-RPC 2.0 over stdio) · Rust Trait (`AgentAdapter`) |
| 버전 | v1.9 (Approved — 2026-11-27 Human Design Gate 3 승인; `REQ-010` R1 해소: 허브 `DispatchFence (RwLock)` + `WorkerOutboundGate` 단일 직렬화 구간으로 DB 취소 커밋·게이트 등록·FIFO 적재 순서 완전 보장) |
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
| `400` | `ERR_VALIDATION` | 입력 스키마/범위 오류 (TTL, 턴 예산, 평가 점수 1~5, `target_kind` 모순 등) | 필드 검증 오류 안내 |
| `400` | `ERR_PATH_TRAVERSAL` | 파일/스킬 경로 이탈 문자 포함 | 요청 차단 및 보안 로그 |
| `400` | `ERR_CROSS_ROOM_REFERENCE` | 타 방 스레드·첨부·메시지·실행 ID 교차 참조 (`R9`) | 요청 차단 |
| `400` | `ERR_READONLY_PLAN_UNSUPPORTED` | 강제 읽기 전용 경계 미지원 어댑터의 게이트 미션 `Planning` 참여 시도 (`REQ-003 R1`) | 지원 어댑터 선택 또는 샌드박스 구성 안내 |
| `400` | `ERR_WORKER_NOT_PARTICIPANT` | 스레드 평가 대상 워커가 `thread_participants`에 미존재 (`REQ-003 R3`) | 참여 워커 확인 |
| `400` | `ERR_SKILL_SIZE_LIMIT` | 스킬 단건(`32 KiB`) 또는 워커 합산(`64 KiB`) 초과 | 크기 축소 안내 |
| `401` | `ERR_UNAUTHORIZED` | 미인증 또는 잘못된 토큰/만료·폐기 세션 | 로그인 화면 이동 또는 토큰 재확인 |
| `401` | `ERR_CONNECTION_TOKEN_REQUIRED` | 장기 `dnx_w_` 토큰으로 연결 의존 REST 경로 호출 (`REQ-003 R5`) | `WS /ws/worker` 등록 후 발급된 `dnx_c_` 사용 |
| `403` | `ERR_HUMAN_PRIVILEGE_REQUIRED` | 워커 자격 증명/채널로 Human 또는 Admin 전용 엔드포인트 호출 (`BR-007`) | 즉시 거부, 재시도 금지 |
| `403` | `ERR_ADMIN_PRIVILEGE_REQUIRED` | `member` 권한으로 `admin` 전용 엔드포인트(`/api/v1/admin/*`) 호출 (`FR-019`) | 관리자 권한 필요 안내 |
| `403` | `ERR_FORBIDDEN_NOT_OWNER_OR_ADMIN` | 비소유 `member`가 타인 미션 승인/보정/재개 또는 타인 평가 삭제 시도 (`FR-019`) | 생성자 또는 관리자만 허용 안내 |
| `403` | `ERR_NOT_LEADER` | 비지휘자 에이전트의 `transfer_leader` 또는 비의장의 결론/작업 변경 시도 (`BR-003`) | 거부 안내 |
| `403` | `ERR_NOT_LOCK_OWNER` | 비소유자의 `release_lock`/`renew_lock` 시도 (`BR-004`) | 거부 안내 |
| `404` | `ERR_NOT_FOUND` | 방·스레드·워커·사용자·첨부·락·스킬·평가 미존재 | 리소스 부재 처리 |
| `409` | `ERR_WORKER_ID_CONFLICT` | 활성 `@worker-id` 중복 등록 충돌 (`D7`, `R2`) | `Admin` `kick`/인수 티켓 발급 또는 ID 변경 |
| `409` | `ERR_LAST_ADMIN_PROTECTED` | 마지막 활성 `admin` 계정의 폐기(`revoke`) 또는 `member` 강등 시도 (`FR-019`) | 다른 `admin` 선지정 안내 |
| `409` | `ERR_STALE_CONNECTION` | 교체·만료된 구 연결(`conn_epoch` 불일치)에서 도착한 프레임/요청 (`R2`) | 구 소켓 폐기 및 무시 |
| `409` | `ERR_STALE_LEASE` | 만료·종료된 구 락 점유(`lease_id` 불일치)의 지연 `renew`/`release` (`R3`) | 구 점유 폐기, 재획득 필요 |
| `409` | `ERR_PLAN_LOCKED` | `AwaitingApproval` 동결 상태 변경 또는 `Paused` 중 워커의 계획 변경 시도 (`R5`, `REQ-005 R1`) | Human 보정/승인 대기 |
| `409` | `ERR_PLAN_VERSION_MISMATCH` | `ready-for-approval`/`approve`의 `expected_plan_version`과 현재 DB `plan_version` 불일치 (`R5`, `REQ-005 R1`) | UI 최신 계획 재조회 후 재시도 |
| `409` | `ERR_EVAL_TARGET_NOT_TERMINAL` | 진행 중(`queued`/`running`) 실행 또는 미종결 스레드 평가 시도 (`REQ-003 R3`) | 종결 후 재시도 |
| `409` | `ERR_RUN_NOT_SUCCEEDED` | `mission_tasks` `done` 전이에서 `status != 'succeeded'`인 미확정(`running` 등) `completed_run_id` 참조 (`REQ-007 R2`) | 실행 성공 확정 후 완료 보고 |
| `409` | `ERR_RUN_OUTCOME_NOT_DONE` | `mission_tasks` `done` 전이에서 `worker_runs.mission_task_outcome != 'done'`(`in_progress`/`blocked`/`invalid`/`NULL`) 실행을 완료 근거로 제출 (`REQ-009 R1`) | 유효 `done` 결과 확보 후 완료 보고 |
| `409` | `ERR_STALE_TASK_REVISION` | 재오픈·범위 변경으로 `task_revision`이 올라간 작업에 구 개정의 `completed_run_id`로 `done` 전이 시도 (`REQ-008 R1`) | 최신 개정 실행 완료 후 보고 |
| `409` | `ERR_RUN_CANCELLED` | Kill Switch/취소 확정된 `run_id`의 지연 완료 보고 (`R7`) | 결과 게시·후속 디스패치 차단 |
| `409` | `ERR_SKILL_INTEGRITY_MISMATCH` | `.nexus/skills/` 디스크 파일 SHA-256과 SQLite 고정 해시 불일치 (`R1`) | 로드 거부 및 `Admin` 경고 |
| `409` | `ERR_HANDOFF_CONFLICT` | 이미 진행 중인 핸드오프 또는 MCP 단독 워커 핸드오프 요청 | 예약 안내 또는 수동 요약 힌트 |
| `409` | `ERR_KILL_SWITCH_ACTIVE` | Kill Switch 활성 중 자율 디스패치/스레드 시작 시도 | `Admin` `Resume` 필요 안내 |
| `429` | `ERR_TURN_BUDGET_EXHAUSTED` | 방 또는 스레드 자율 턴 예산 소진 | Human 개입/확인 대기 |
| `500` | `ERR_INTERNAL` | 예기치 않은 허브 내부 오류 (DB/IO 예외 등, 민감 정보 미노출) | 서버 로그 확인 및 재시도 |
| `501` / `-32601` | `ERR_FEATURE_NOT_ENABLED` | 해당 마일스톤 미활성 기능/MCP 툴 직접 호출 (`R10`) | 릴리즈 버전 확인 |
| `507` | `ERR_INSUFFICIENT_STORAGE` | 로컬 디스크 여유 공간 부족(`ENOSPC`) | 임시 파일 정리 후 오류 반환 |

> **내부 상태 전이·실행 실패 사유 코드 분리:** `ERR_PLAN_PARSE_FAILED`(§2.3 `Planning → Paused` 전이 사유), `ERR_DISPATCH_SEND_FAILED`(§3.2 `running → failed` 송신 실패 사유), `ERR_HUB_RESTARTED`(부팅 복구 `queued`/`running → cancelled` 사유, `ADR-006`)는 DB/시스템 이벤트에 기록되는 내부 사유 코드(`InternalReasonCode`)로, 위 공개 HTTP `ErrorCode` 응답 표와는 타입 경계로 분리한다.

---

## 2. HTTP REST API 계약 (`/api/v1`)

### 2.1 인증, 전송 보호(TLS), 3계층 RBAC (`Admin` / `Member` / `Worker`) (`ADR-002`, `BR-007`, `FR-019`)

- **전송 보호 및 최초 브라우저 신뢰 (`R11`, `REQ-003 R9`, `REQ-004 R7`):** 루프백(`127.0.0.1`/`::1`)은 평문 HTTP/WS 허용. 비루프백 LAN 바인딩(`hub` 기본 `0.0.0.0`, `up --host 0.0.0.0`)은 `.nexus/tls/` 자동 생성 로컬 CA+SAN 인증서(`rcgen`+`rustls`) 또는 사내 PKI `--tls-cert`/`--tls-key` 기반 **HTTPS/WSS 기본 강제** 및 세션 쿠키 **`Secure; HttpOnly; SameSite=Strict`** 적용. 내장 로컬 CA의 최초 배포는 원격 HTTPS 호출 없이 **허브 호스트 로컬에서** `dot-nexus admin tls export-ca --data-dir .nexus --out ca.pem`으로 공개 `ca.pem`과 SHA-256 지문을 추출해 검증된 경로(USB·사내 공유·MDM)로 원격 단말 OS/브라우저에 1회 등록한다(`GET /api/v1/admin/tls/ca.pem`은 이미 신뢰가 확보된 관리 연결에서의 재조회용). `up --host 0.0.0.0`은 LAN 전송은 암호화되나 OS 격리 등급은 여전히 **Tier 1(동일 OS 사용자)**임을 기동 로그·UI 배지에 명시한다(`REQ-003 R7`).
- **토큰·역할별 허용 경로 및 무효화 매트릭스 (`REQ-003 R5`, `REQ-004 R3`, `FR-019`):**

| 자격 증명 / 역할 | 허용 경로 | 차단 경로 | 무효화 시점 (`--no-auth` 포함) |
|---|---|---|---|
| 없음 (`Public`) | `/`, 정적 UI 자산, `GET /api/v1/health`, `GET /api/v1/auth/mode`, `POST /api/v1/auth/login` | 기타 모든 `/api/v1/*`, `/ws/*` (`401`) | 해당 없음 |
| `dnx_h_<id>_` / `dnx_session` (`Admin`) | 공용 REST, Human 공용, `Owner\|Admin`, `/api/v1/admin/*`, `WS /ws/ui` | 없음 | 로그아웃 / 만료 / 토큰 회전·폐기 / `up` 프로세스 종료(메모리 토큰) |
| `dnx_h_<id>_` / `dnx_session` (`Member`) | 공용 REST, Human 공용(방 생성·스레드 생성·**본인 평가 행 등록/수정/삭제**), 본인 소유 미션 제어, `WS /ws/ui` | `/api/v1/admin/*` (`403 ERR_ADMIN_PRIVILEGE_REQUIRED`), 타인 미션 제어·타인 평가 삭제 (`403 ERR_FORBIDDEN_NOT_OWNER_OR_ADMIN`) | 로그아웃 / 만료 / `Admin`의 토큰 회전·폐기 시 기존 세션·WS 즉시 종료 |
| 장기 `dnx_w_` / 워커 전용 `dnx_w_<id>_` | **오직 `WS /ws/worker` 핸드셰이크(`worker.register`)만 허용** | **모든 공용 REST 호출 `401 ERR_CONNECTION_TOKEN_REQUIRED`**, Human/Admin 경로 `403` | `admin worker token` 회전 시 구 토큰 즉시 폐기 + 활성 연결 강제 `kick` |
| 연결 세션 토큰 `dnx_c_` (WS 등록 시 메모리 발급) | 모든 워커 공용 REST(`/rooms` 조회, `/messages`, `/files`, `/locks`, `/threads` 조회·작업·결론, `/workers`, `/skills`·`/leaderboard` 읽기) | Human 공용·`Owner\|Admin`·`/api/v1/admin/*`·`WS /ws/ui` (`403 ERR_HUMAN_PRIVILEGE_REQUIRED`) | WS 단절 · `kick` · 승인된 인수 · 토큰 회전 시 즉시 폐기(`409 ERR_STALE_CONNECTION`). **`--no-auth`에서도 `dnx_c_` 강제 동일** |

| 경로 | 메서드 | 접근 스코프 | 설명 |
|---|---|---|---|
| `/`, `/assets/*`, `/manifest.webmanifest`, `/sw.js`, `/icons/*` | `GET` | `Public` | 내장 Web UI 정적 자산 (`rust-embed`) |
| `/api/v1/health` | `GET` | `Public` | 허브 생존·버전·프로토콜 버전·TLS 활성 여부 확인 |
| `/api/v1/auth/mode` | `GET` | `Public` | `{ "auth_enabled": bool, "tls_enabled": bool, "is_up_mode": bool }` 반환 (`is_up_mode`는 `SCR-001` Tier 1 안내 배지용) |
| `/api/v1/auth/login` | `POST` | `Public` | `{ "token": "dnx_h_<id>_..." }` 검증 후 세션 쿠키 발급 + `{ "human_id", "display_name", "role" }` 반환 (`FR-019`) |
| `/api/v1/auth/no-auth-session` | `POST` | `Public (--no-auth only)` | `{ "display_name"?: "..." }` — `--no-auth` 모드에서 브라우저 Web UI(`Sec-Fetch-Site: same-origin` CSRF 확인, 워커 헤더 거부)에 `local-admin`(`role='admin'`) 세션 쿠키 발급 |
| `/api/v1/auth/me` | `GET` | `Human (Admin \| Member)` | 현재 인증 사용자 `{ "human_id", "display_name", "role" }` 반환 (`FR-019`) |
| `/api/v1/auth/logout` | `POST` | `Human (Admin \| Member)` | 현재 세션 쿠키 폐기 |
| `/api/v1/humans/presence` | `GET` | `Human (Admin \| Member)` | 현재 접속 중인 Human 목록(`human_id`, `display_name`, `role`, `active_room_id`, `connected_at`) 조회 (`FR-019`) |

> 기본 모드에서 위 공개 경로 외 모든 `/api/v1/*` 및 `/ws/*` 요청은 미인증 시 `401 Unauthorized`로 100% 차단한다.

### 2.2 방 · 메시지 · 파일 · 미디어 (`Human | Authenticated Worker`)

| 경로 | 메서드 | 접근 스코프 | 요청 / 응답 핵심 |
|---|---|---|---|
| `/api/v1/rooms` | `GET` | `Human \| Worker` | 방 목록(`room_id`, `name`, `leader`, `turn_budget`, `auto_turn_count`, `kill_switch`, `ambient_worker_count`, `ambient_worker_ids`) — 기본 방 `#general` 포함 |
| `/api/v1/rooms` | `POST` | `Human (Admin \| Member)` | `{ "name": "dot-probe", "description": "...", "turn_budget": 6 }` → `201 Room` (슬러그 검증; 워커 `403`) |
| `/api/v1/rooms/:room_id/messages` | `GET` | `Human \| Worker` | Query: `after_seq?`, `before_seq?`, `thread_id?`, `include_threads?(default false, thread_id와 상호 배타)`, `limit?(default 50, max 200)` → `{ "messages": [...(sender_id, sender_display_name, thread_id 포함, 항상 seq_id 오름차순)], "next_seq": ..., "has_more": bool }` (기본은 메인 타임라인 `thread_id IS NULL`, `include_threads=true`는 해당 방의 메인+모든 스레드 메시지를 단조 `seq_id` 순 통합 재생; Worker 요청 시 단일 스레드 및 `include_threads=true` 모두 SQL `LIMIT` 이전에 `BlindGuard` 적용 `R8`/`REQ-026 R3`/`REQ-027 R2`, `thread_id` 동일 방 검증 `R9`; 정방향 `after_seq` 시 `next_seq = 마지막 seq_id`, 역방향 `before_seq`/초기 조회 시 과거 잔여(`has_more=true`)가 있으면 `next_seq = 최소 seq_id`·없으면 `null`) |
| `/api/v1/rooms/:room_id/messages` | `POST` | `Human \| Worker` | `{ "body_md": "...", "thread_id": null, "attachment_ids": [...] }` → `201 Message` (`sender_id`는 서버 인증 주체에서 자동 파생, `thread_id`/`attachment_ids` 동일 방 검증 `400 ERR_CROSS_ROOM_REFERENCE`, 멘션·상시 청취·턴 예산 처리) |
| `/api/v1/rooms/:room_id/files` | `POST` | `Human \| Worker` | `multipart/form-data` 스트리밍 업로드 → `201 Attachment` (단절/`ENOSPC` 시 임시 파일 자동 삭제) |
| `/api/v1/files/:attachment_id` | `GET` | `Human \| Worker` | HTTP `Range` 스트리밍 다운로드 (`X-Content-Type-Options: nosniff`; `is_inline_safe=false`는 `Content-Disposition: attachment` + `Content-Security-Policy: sandbox` 강제) |
| `/api/v1/rooms/:room_id/leader/transfer` | `POST` | `Human \| Worker` | `{ "target_type": "worker"\|"human", "target_id": "...", "reason": "..." }` → `200 Room` (서버 인증 주체가 **현재 지휘자일 때만 허용**, 비지휘자 `403 ERR_NOT_LEADER`, `R2`) |

### 2.3 스레드 (`Parallel Ask` · `Debate` · `Mission`) (`Human | Authenticated Worker`)

| 경로 | 메서드 | 접근 스코프 | 요청 / 응답 핵심 |
|---|---|---|---|
| `/api/v1/rooms/:room_id/threads` | `GET` | `Human \| Worker` | 선택 쿼리 `status` → `{ threads: [...] }`. 방 내 스레드 목록(상태·`created_by`·`plan_version`·`approved_plan_version`·`approved_by_human_id`·`approved_by_display_name`·`approved_at`·결론 요약·참여자 현황, `REQ-006 R2`). 개별 응답 메타와 참여자 현황에는 상세 조회와 같은 블라인드 규칙을 적용한다. |
| `/api/v1/rooms/:room_id/threads` | `POST` | `Human (Admin \| Member)` | `kind`: `parallel_ask` \| `debate` \| `mission`, `prompt_md`, `participant_worker_ids`, `blind_mode?`, `moderator_id?`, `moderator_type?` (`human` 또는 `worker`), `max_rounds?`, `max_turns?`(**모든 미션 `3..=100`**, 미만 시 `400 ERR_VALIDATION`, `REQ-006 R7`), `time_limit_sec?`, `completion_criteria?`, `require_plan_approval?` → `201 { thread, root_message }` |
| `/api/v1/threads/:thread_id` | `GET` | `Human \| Worker` | `{ thread, root_message, tasks, messages, debate_rounds? }`. 토론의 `debate_rounds`는 라운드별 발언 메시지 ID 배열이며 `thread`는 `current_round`, `max_rounds`, `deadline_at`, `summary_deadline_at`, `conclusion_message_id`, `conclusion_fallback`을 제공한다. `thread`에는 승인 메타(`approved_by_human_id`·`approved_by_display_name`·`approved_at`), 루트 메시지 ID, 블라인드 옵션, 참여자가 포함된다. 블라인드가 열린 동안 Worker 요청에는 자기 답변·실패 사유만 노출하며, 다른 참여자의 상태는 `pending`으로 표시한다. Human은 진행률·실패 사유·답변 전체를 조회한다(`R8`). `thread`(목록 응답 포함)는 일시정지 시 복귀할 단계 `paused_from_status`(`planning`\|`executing`)와 원인 코드 `pause_reason`을 제공하며 그 밖에는 `null`이다. `tasks`는 실행 근거로 완료한 작업에 `completed_by_worker_id`·`completed_adapter_kind`·`completed_model_id`를 포함한다(수동 완료·미완료 작업에서는 생략). |
| `/api/v1/threads/:thread_id/tasks` | `POST` / `PATCH` / `DELETE` | `Human(Owner\|Admin) \| Moderator Worker` | **단계별 규칙 (`R5`, `REQ-005 R1, R2`, `REQ-007 R1, R2`, `REQ-008 R1`, `REQ-009 R1`):** ① `Planning`: 작업 생성·수정·삭제 시 `plan_version += 1`(기존 비완료 작업의 `title`/`description`/`assignee_worker_id` 변경 시 `task_revision += 1`). ② **`Paused`(`paused_from_status='planning'`)**: **`Human(Owner\|Admin)` 전용 수동 계획 보정 허용** (`title`, `description`, `assignee_worker_id`, `seq` 편집 및 추가/삭제, 편집마다 `plan_version += 1` + 범위 수정 작업 `task_revision += 1`, 타이머 정지 유지; 워커 호출 `409 ERR_PLAN_LOCKED`, 비소유 `Member` `403 ERR_FORBIDDEN_NOT_OWNER_OR_ADMIN`). ③ `AwaitingApproval`: 워커·비승인 경로 변경 동결(`409 ERR_PLAN_LOCKED`). ④ `Executing`: 워커는 `status`/`result_message_id`/`completed_run_id` 갱신만 자율 허용(범위 변경 시 수정된 작업의 `task_revision += 1` + `AwaitingApproval` 재승인 회귀, 미변경 작업의 `task_revision`과 이전 승인 기록 보존). **워커의 `status='done'` 전이는 데몬 `run.completed`와 완전히 동일한 단일 판정 규칙을 강제한다 — 동일 방·스레드·`trigger_kind='mission'`·`mission_phase='executing'`·불변 `(worker_runs.mission_task_id, worker_runs.mission_task_revision) == (task_id, task_revision)`(구 개정 불일치 `409 ERR_STALE_TASK_REVISION`, 타 작업·미배정 `400`)·`worker_runs.status == 'succeeded'`(`running` 시 `409 ERR_RUN_NOT_SUCCEEDED`)·`worker_runs.mission_task_outcome == 'done'`(`in_progress`/`blocked`/`invalid`/`NULL` 시 `409 ERR_RUN_OUTCOME_NOT_DONE`)가 모두 검증된 `completed_run_id`만 허용한다.** 완료 스냅샷은 해당 `worker_runs`에서만 파생. Human 수동 완료는 `completed_run_id = NULL`·모델 스냅샷 `NULL`(리더보드 제외). `done → 비완료` 명시적 재오픈 시 완료 스냅샷 5개 컬럼 전체 `NULL` 초기화 + `task_revision += 1`. |
| `/api/v1/threads/:thread_id/ready-for-approval` | `POST` | `Human (Owner \| Admin)` | `{ "expected_plan_version": N }` — `Paused`(`paused_from='planning'`) 상태에서 Human 수동 계획 보정 완료 후 `expected_plan_version == plan_version` CAS 검증(`409 ERR_PLAN_VERSION_MISMATCH`) → 타이머 정지 유지한 채 `AwaitingApproval`로 동결 전환 (`REQ-004 R2`, `REQ-005 R1`) |
| `/api/v1/threads/:thread_id/approve` | `POST` | `Human (Owner \| Admin)` | `{ "expected_plan_version": N, "action": "approve"\|"revise"\|"cancel", "note"?: "..." }` — 공통 선행 조건: `status == 'awaiting_approval'` AND `expected_plan_version == plan_version` (`409 ERR_PLAN_VERSION_MISMATCH`). **액션별 분기 (`REQ-007 R3`):** ① **`action="approve"`**: `approved_plan_version = plan_version`, `approved_by_human_id = current_human_id`, `approved_at = now` 기록 → `Executing` 전이 + 타이머 재개(`deadline_at = now + remaining_time_sec`); ② **`action="revise"`**: 기존 `approved_plan_version`/`approved_by_human_id`/`approved_at` 보존 + 선택 `note` 게시 → `Planning` 전이 + 타이머 재개; ③ **`action="cancel"`**: 기존 승인 기록 보존 → `Cancelled` 종결(타이머 정지 유지). 공통 응답 `200 { thread(approved_by_human_id, approved_by_display_name, approved_at 포함) }` |
| `/api/v1/threads/:thread_id/resume` | `POST` | `Human (Owner \| Admin)` | `Paused` 스레드 재개 — 반드시 `paused_from_status`로 복귀(`paused_from='executing'` + `require_plan_approval=1`이면 `approved_plan_version == plan_version` 필수 검증, `REQ-004 R2`) |
| `/api/v1/threads/:thread_id/moderator` | `PUT` | `Human (Owner \| Admin)` | 토론/미션 의장 교체 (`resume: true` 동반 시 `paused_from_status` 복귀 규칙 및 승인 불변식 동일 적용, `REQ-004 R2`). 미션 실행 단계에는 접속 중인 데몬 또는 MCP 전용 워커를 의장으로 지정할 수 있다. 읽기 전용 계획 단계의 의장은 강제 읽기 전용을 지원하는 데몬이어야 한다. |
| `/api/v1/threads/:thread_id/conclude` | `POST` | `Human(Owner\|Admin) \| Moderator` | 개별 응답은 Human 생성자 또는 Admin이 본문 없이 호출한다. 미완료 실행과 참여자를 취소하고 스레드를 `Completed`로 바꾼 뒤 스레드 요약을 반환한다. 토론은 권한 확인 후 본문을 해석한다. 빈 본문·공백·빈 JSON 객체는 남은 라운드를 끝내고 결론 단계로 전환한다. `{ summary_md, consensus_md?, conclusion_md }`는 제출자 명의로 동일 스레드에 저장하고 `conclusion_message_id`를 고정한다. 워커 의장이 예약된 결론 슬롯에서 직접 제출하면 해당 실행도 같은 메시지를 결과로 가리킨다. 아직 보내지 않은 실행(MCP 전용 의장 등)은 `succeeded`가 되고, 실행 중인 데몬 실행은 `cancelled`(`debate_concluded`)로 닫고 취소 프레임을 보내며 늦은 데몬 결과를 `ERR_RUN_CANCELLED`로 거부한다. 미션은 구조화 본문이 필수이며 상태와 무관하게 먼저 검사한다(빈 본문·공백 필드 `400 ERR_VALIDATION`). Kill Switch 활성 중이면 `409 ERR_KILL_SWITCH_ACTIVE`다. 새 결론은 `Summarizing`에서만 저장하고, 마감 상태(`Completed`·`TimedOut`·`Cancelled`·`BudgetExhausted`)는 `200`과 현재 요약을 돌려주며, 나머지 활성 상태는 `409 ERR_PLAN_LOCKED`다. 워커는 미션 의장만 허용한다(비의장 `403 ERR_NOT_LEADER`, 비활성 연결 `409 ERR_STALE_CONNECTION`). |

`TASK-013`에서 `POST /rooms/:room_id/threads`가 지원하는 종류는 `parallel_ask`다. `blind_mode` 기본값은 `true`다. `participant_worker_ids`를 생략하면 전체 활성 워커를 선택하며, 명시 선택과 자동 선택 모두 서로 다른 워커 둘 이상이 필요하다. 명시 선택에 오프라인 워커가 있으면 해당 실행을 실패로 기록하고 다른 워커는 진행한다. 데몬 워커는 `dispatch.request`와 `run.completed`를 사용한다. MCP 전용 워커는 `list_threads`와 `read_thread`로 질문을 확인하고 해당 스레드에 `post`로 응답한다. 블라인드 공개 시점은 마지막 참여자 종결 또는 Human 조기 종료다.

개별 응답 실행의 실패 사유는 참여자 현황에서 조회한다. 이전 버전이 저장한 실패 시스템 메시지에도 스레드가 열린 동안 워커용 블라인드 필터를 적용한다.

토론 의장의 데몬·MCP 응답은 하나의 결론 메시지로 저장하며 실행 이력과 스레드가 같은 메시지를 가리킨다. 구조화 응답의 원본은 실시간 스트림에 표시하지 않는다. 실행 중인 토론에서 허브가 재기동하면 기존 마감 시각을 유지하면서 자동 라운드 진행에만 최대 30초의 재접속 시간을 둔다. 이미 사용한 의장 결론 슬롯은 재기동 후 다시 호출하지 않는다.

미션은 결론 대기(`Summarizing`)에 들어갈 때 예약된 결론 턴 1개를 누적 사용량 `used_turns`에 더한다. 마지막 일반 턴까지 쓰고 들어온 경우에만 `used_turns == max_turns`가 되며, 일찍 완료한 미션은 그보다 작다. 의장이 접속 중인 데몬이면 같은 트랜잭션에서 결론 실행(`mission_phase='summarizing'`) 1건을 예약한다. MCP 전용 의장이나 접속하지 않은 의장에게는 실행을 보내지 않고 슬롯 안에서 REST·MCP 결론을 기다린다. 그동안 의장이 데몬으로 접속하면 그때 결론 실행 1건을 보낸다(턴 추가 없음). 결론 실행을 보낸 뒤 의장이 이탈하거나 실행이 실패하면 슬롯을 기다리지 않고 폴백한다. REST·MCP 결론도 타이머와 같은 판정을 쓰므로, 실행 실패가 기록된 뒤의 제출은 타이머보다 먼저 와도 같은 폴백으로 마감한다. 의장 이탈은 허브가 단절을 기록한 시점부터 적용되며, 그 전에 같은 데몬이 기존 실행으로 재접속하면 그 실행을 이어 간다. 슬롯은 결론 대기 진입 후 60초이며 절대 기한이 더 이르면 기한까지다. 의장이 이탈하거나 실행이 실패하거나 빈 응답·형식 오류를 내거나 슬롯을 넘기면 허브가 체크리스트 현황 보고(형식 오류는 원문 보고)로 `conclusion_fallback = 1`과 함께 `Completed` 마감한다. 기한이 먼저 오면 결론 실행을 취소하고 늦은 결론을 버린 뒤 `TimedOut`으로 마감한다. 전송 직전과 결과 수신 시 모두 기한·슬롯·의장 변경을 검사하며, 늦은 데몬 결과는 `ERR_RUN_CANCELLED`로 거부한다. 결론은 데몬·REST·MCP 중 먼저 커밋된 하나만 고정된다. REST·MCP 결론이 먼저 고정되면 의장의 결론 실행은 `cancelled`로 닫고 취소 프레임을 보내며, 이후 도착한 데몬 결과는 `ERR_RUN_CANCELLED`로 거부한다. Kill Switch 활성 중이면 `409 ERR_KILL_SWITCH_ACTIVE`다. 이미 마감된 미션(`Completed`·`TimedOut`·`Cancelled`·`BudgetExhausted`)에 늦게 낸 REST·MCP 결론은 오류 없이 현재 스레드 요약을 반환하고 입력은 버린다. 요청이 기한·슬롯 경과를 먼저 감지하면 타이머와 같은 마감을 기록한 뒤 그 요약을 반환한다. 응답의 `conclusion_fallback`과 `conclusion_message_id`로 고정 여부를 확인한다. 미션 스레드는 `current_round`·`max_rounds`를 내보내지 않는다.

미션의 `time_limit_sec` 범위는 `60..=14400`이다. 계획 단계의 `POST /tasks` 본문은 `{ title, description?, assignee_worker_id?, seq? }`다. `PATCH /tasks`는 `task_id`와 바꿀 필드를 받으며 `assignee_worker_id: null`로 배정을 해제한다. 제목의 앞뒤 공백은 제거하고 값이 그대로인 `PATCH`는 계획 버전을 유지한다. `DELETE /tasks`는 `{ task_id }`를 받는다. 추가·수정은 `{ task, plan_version }`, 삭제는 `{ plan_version }`을 반환한다. 계획 동결·승인·재개·의장 교체 응답은 `{ thread }`다.

`Executing`에서는 `PATCH /tasks`에 `status`, `result_message_id`, `completed_run_id`를 지정할 수 있다. 워커 의장이 `done`을 제출할 때 `completed_run_id`가 필요하다. 함께 지정한 결과 메시지는 실행이 저장한 결과와 일치해야 한다. Human 소유자 또는 관리자가 실행 근거 없이 수동 완료하면 워커·모델 귀속을 비운다. 배정 실행은 한 미션에 한 턴씩 예약하고 작업 ID와 개정을 고정한다. 담당자를 지정한 경우 그 데몬에 보내고, 미지정 작업은 데몬 의장 또는 접속 중인 데몬 참여자가 맡는다. 어댑터·모델은 실제 전송 시점의 값을 기록한다. 절대 기한을 넘기면 새 호출과 체크리스트 승격을 중단하고, 이미 시작된 일반 턴은 실행 이력으로 남긴 뒤 시간 초과로 마감한다.

계획에 작업이 한 건도 없으면 제출·승인을 거부한다. 완전 자율 실행 중에는 마지막 작업을 삭제할 수 없으며, 이미 빈 체크리스트로 실행에 들어간 미션은 계획을 보정할 수 있도록 일시정지한다. 체크리스트가 있고 취소되지 않은 작업을 모두 완료했으면 결론 대기로 전환한다. 취소된 작업은 완료로 기록하거나 완료 집계에 포함하지 않는다. 재승인 대기에서 계획 수정으로 돌아가거나 일반 턴 예산이 소진되면 이전에 배정한 활성 실행을 같은 트랜잭션에서 취소한다.

> **데몬 구조화 출력 규약 (`REQ-003 R8`, `REQ-008 R2`, `REQ-009 R1`):** `ThreadOrchestrator`가 `daemon` 워커에게 계획 수립·배정 작업 실행·최종 결론을 요청할 때는 아래 펜스드 JSON 블록 3종을 지시한다.
> - **`` ```nexus-plan `` (`Planning` 단계):** JSON 본문은 `{ "expected_plan_version": N, "tasks": [{ "task_id"?, "title", "description"?, "assignee_worker_id"? }] }`다. 기존 작업을 유지하거나 수정할 때 `task_id`를 포함한다. `expected_plan_version`을 생략하면 초기 버전 `0`으로 처리한다. 파싱 실패(`ERR_PLAN_PARSE_FAILED`) 또는 버전 불일치(`ERR_PLAN_VERSION_MISMATCH`) 시 작업을 변경하지 않고 원문을 보존하며 **`Paused` (`paused_from='planning'`, 타이머 일시정지)**로 전이한다. `Human(Owner|Admin)`은 작업을 수동 보정하고 `ready-for-approval`로 제출하거나 계획을 재시도할 수 있다.
> - **`` ```nexus-task-result `` (`Executing` 배정 작업 단계, `REQ-008 R2`, `REQ-009 R1`):** JSON 스키마 `{ "task_id": "<uuid>", "task_revision": 1, "outcome": "done" | "in_progress" | "blocked", "summary_md": "..." }`. `run.completed`에서 허브는 항상 `worker_runs.status = 'succeeded'`와 응답 메시지를 저장하고 파싱 판정을 **`worker_runs.mission_task_outcome`**에 영속 기록한다: ① 블록 누락·JSON/필드 오류·`(task_id, task_revision)`과 `worker_runs.(mission_task_id, mission_task_revision)` 불일치 시 **`mission_task_outcome = 'invalid'`**로 저장하고 작업을 승격하지 않으며 경고 시스템 노트를 남긴다; ② 일치하는 `outcome = "in_progress" | "blocked"`는 **`mission_task_outcome = outcome`** 저장 후(현재 `mission_tasks.task_revision` 일치 시) 완료 스냅샷 없이 `mission_tasks.status`만 갱신하고 `mission_tasks.updated`를 발행한다; ③ 일치하는 `outcome = "done"`은 **`mission_task_outcome = 'done'`**을 저장하고, `threads.status == 'executing'` AND 현재 `mission_tasks.task_revision == worker_runs.mission_task_revision`일 때만 `run.completed`와 **동일 `BEGIN IMMEDIATE` 트랜잭션**에서 `worker_runs.status = 'succeeded'`, `worker_runs.mission_task_outcome = 'done'`, `mission_tasks.status = 'done'`(완료 스냅샷 5개 컬럼 고정)을 원자 커밋하고 `mission_tasks.updated`·`worker_run.updated`를 발행한다. REST `PATCH /tasks`와 MCP `upsert_mission_task`도 동일한 `worker_runs.mission_task_outcome == 'done'` 검증을 공유하므로 `in_progress`/`blocked`/`invalid` 실행은 어느 경로에서도 완료 근거로 승격될 수 없다(`409 ERR_RUN_OUTCOME_NOT_DONE`).
> - **`` ```nexus-conclude `` (`Summarizing` 단계):** 파싱 실패 · 의장 이탈 · `60s` 타임아웃 시 원문 마크다운(또는 허브 결정론적 폴백 보고)을 `conclusion_message_id`로 저장하고 `conclusion_fallback = 1` + 경고 게시 후 **`Completed`**로 마감한다(단, 요약 중 `now >= deadline_at` 도달 시 즉시 취소·폐기 후 `TimedOut`).

### 2.4 공유 자원 락 및 FIFO 대기 큐 (`Human | Authenticated Worker`)

> 모든 락 요청의 주체(`worker_id`, `connection_id`)는 요청 바디가 아닌 **서버 인증 컨텍스트**에서 자동 도출한다(`R2`).

| 경로 | 메서드 | 요청 / 응답 핵심 |
|---|---|---|
| `/api/v1/locks` | `GET` | 전체 활성 락(`lease_id` 포함), 자원별 FIFO `waiters` 배열, 및 서버 락 커밋 단조 리비전 `revision` (`hub_state.lock_revision`, `REQ-045 R2`) 반환 |
| `/api/v1/locks/:resource/acquire` | `POST` | `{ "reason": "...", "ttl_sec": 300, "wait_timeout_sec": 30, "queue_timeout_sec": 600, "request_id"?: "...", "require_delivery_ack"?: false }` → `200 { "status": "acquired", "lock": { ..., "lease_id": 42 } }` 또는 `{ "status": "queued", "position": 2, "owner": {...}, "expires_at": "..." }` (승인형 미션의 `Planning`/`AwaitingApproval` 참여 워커와 읽기 전용 계획 실행 중인 워커의 신규 획득·대기·승격 차단, `409 ERR_PLAN_LOCKED`; 선택 `request_id`로 신규 대기·획득·승격 원자 귀속, `REQ-057 R1`; `require_delivery_ack: true` 시 `/confirm` 또는 `/renew` 전까지 `delivery_confirmed = 0` 유지, `REQ-058 R1/R3`) |
| `/api/v1/locks/:resource/renew` | `POST` | `{ "lease_id": 42, "ttl_sec": 300 }` → `200 Lock` (비소유자 `403`, 구 점유 `409 ERR_STALE_LEASE`, `R3`; `delivery_confirmed = 1` 확정) |
| `/api/v1/locks/:resource/release` | `POST` | `{ "lease_id": 42 }` → `200 { "released": true, "promoted_worker_id": "...", "promoted_lease_id": 43 }` (비소유자 `403`, 구 점유 `409 ERR_STALE_LEASE`, `R3`) |
| `/api/v1/locks/:resource/confirm` | `POST` | `{ "lease_id": 42, "request_id"?: "...", "stage"?: "publishing"\|"published" }` (기본 `"published"`) → `200 { "confirmed": true\|false, "remaining_ttl_ms"?: 299850 }` — 3단계 전달 확인(`delivery_state`: `0=Pending`, `1=Publishing`, `2=Published`, `ADR-004`, `REQ-058`~`071`). ① `stage="publishing"`: `stdout` 공개 직전 `Pending(0) -> Publishing(1)` 전이. `request_id` 제공 시 `lock_cancelled_requests` 툼스톤 및 활성 `lock_request_refs` 존재를 검증해 취소된 요청의 지연 확인을 `confirmed: false`로 거절하고 참조를 복원하지 않으며(`request_id` 생략 시 기존 호환 분기 유지), 소유 WS가 살아 있는 동안 `publish_grace_until = NULL`을 유지한다. `confirmed: true` 응답에는 허브 시각 기준 잔여 유효 시간 `remaining_ttl_ms`를 포함해 분리 호스트 시계 오차 환경에서도 MCP가 `attempt_started + remaining_ttl_ms` 단조 시계 기한으로 사전 검사·큐 삽입~개행 완료 단일 기한(전용 OS 스레드 `SyncStdoutWriter`로 실제 OS 파이프 쓰기 완료 확인, 본문 완료→기한 재확인→1바이트 `\n` 2단계 쓰기, 허브 만료 `200ms` 전 쓰기 마감 및 **이미 끝난 `\n` 완료 통지를 취소·마감보다 우선 채택하며 `Writing` 중 정상 EOF 시 `wait_deadline`까지 완료 통지를 대기**해 호스트가 읽은 락을 `Written`으로 확정; 실제로 정체된 **락 보유 프레임(`acquired_locks`/`min_lock_deadline`)의 `\n`에 한해** 실시간 `stalled_newline_abort` 취소 토큰을 발동해 stdin EOF 선행 여부와 무관하게 5s in-flight·3s 드레인 대기를 즉시 중단하고 만료 전 CLI 프로세스 종료; 락이 없는 일반 응답의 `\n` 정체는 비상 종료를 세우지 않아 이미 공개된 락의 3s 드레인을 보존)·최종 확인(백오프·재연결 대기·HTTP 왕복 전 구간)을 동일 기준으로 통제한다(`REQ-064 R2/R3`, `REQ-065 R1/R3`, `REQ-066 R1`, `REQ-067 R1/R2`, `REQ-068 R1`). ② `stage="published"`: `stdout` 개행(`\n`)의 실제 OS 쓰기 완료 직후 `Published(2)`로 승격·`publish_grace_until = NULL`·`lock_request_refs` 정리하여 지연 롤백·WS 단절·재기동에도 TTL까지 영구 보존. 첫 시도부터 MCP `PublishFinalizerPool`이 `(resource, lease_id)`당 단일 엔트리로 추적하며 동시 실행 상한(`64`)을 개별 HTTP 시도에만 적용해 일시 실패 시 백오프 중 슬롯을 즉시 반납하고 `fresh_queue`(`attempt == 0`) 최대 3회 연속 디스패치 뒤 `retry_queue`에 최소 25% 실행 슬롯을 보장한다(`REQ-066 R2`). 동일 `(resource, lease_id)` 재획득 시 미만료 생존 엔트리는 만료 정리 전에 기한을 연장하고 이미 취소된 엔트리에는 병합하지 않고 새 `task_id` 엔트리로 교체하며(`REQ-066 R3`), 허브 재기동·WS 재연결 중 구 `dnx_c_` 토큰이 `401 ERR_UNAUTHORIZED`를 받으면 백그라운드 WS 세션에 `notify_token_unauthorized`로 반열림 구 소켓 즉시 재연결(진행 중 `Ping`/`Pong`/`Heartbeat` 송신 중에도 `send_ws_msg_interruptible`로 즉시 인터럽트)을 유도하고 동일 구 토큰으로 중복 요청하지 않은 채 `wait_for_fresh_conn_token_after`로 토큰 교체를 대기해 새 `dnx_c_`로 최종 확인을 복구한다(엔트리당 생애 인증 복구 상한 `2`회 초과 시 공유 WS를 더 이상 끊지 않고 오류 기록 후 확정 종료하며, WS 전환 없이 유한 상한 `1.5s` 초과 또는 `Fatal`/`Stopped` 세션도 확정 종료, `REQ-069 R1`, `REQ-070 R1`, `REQ-071 R1/R2`). `release_lock`/`renew_lock` 성공 시 진행 중 첫 시도까지 즉시 취소·세션 툼스톤 등록으로 늦은 재시도 시작을 차단하고, 정상 EOF·개행 후 `flush` 실패·비-락 응답 개행 정체 종료 시 WS 종료 전 최대 `3s` 동안 실행 중·대기열 전체를 드레인한다(`REQ-064 R1/R4`, `REQ-065 R2/R3`, `REQ-067 R2`). 미확정 `Pending(0)`은 WS 단절·대체·재기동 시 즉시 반납·FIFO 승격하며, 종료 드레인(`3s`) 안에 미복구되거나 비상/강제 종료된 `Publishing(1)`은 WS 단절·대체 또는 허브 재기동 시점부터 `publish_grace_until = now + lock_publishing_grace_sec`(기본 `5s`) 유예 타이머가 시작되어 만료 시 1초 스윕·부팅 복구·락 진입점에서 자동 회수·선두 대기자 승격(모호 구간 재개 시 호스트는 `renew_lock(lease_id)`로 소유권 확인) |
| `/api/v1/locks/:resource/wait` | `DELETE` | 현재 인증 워커의 대기 큐 자진 취소. 선택 쿼리 `?request_id=<id>&release_if_acquired=<bool>&rollback_confirmed=<bool>` 지정 시 단일 `BEGIN IMMEDIATE` 트랜잭션에서 취소 툼스톤을 기록하고 해당 `request_id`가 생성한 대기 행을 제거한다. `release_if_acquired=true`이면: ① **`Pending(0)` 또는 `Publishing(1)` 미공개 락**에서는 다중 재획득 참조(`lock_request_refs`)에서 해당 `request_id` 참조만 제거하고, **남은 참조가 0이 될 때만**(`Publishing(1)`은 `rollback_confirmed=true` 동반 시) 원창설·후속 재획득 구분 없이 락을 원자 반납·FIFO 선두 대기자 승격한다(동시 재획득 참조가 남아 있으면 보존); ② **`Published(2)` 공개 완료 락**(이전 세션·REST·이미 `stage="published"` 또는 `renew`로 확정된 후속 호출)은 `rollback_confirmed` 여부와 무관하게 **절대 반납하지 않고 보존**한다(`REQ-057 R1`, `REQ-058 R1`, `REQ-059 R1`, `REQ-060 R1/R2/R4`, `REQ-061 R1/R2`; `request_id` 없이 `release_if_acquired=true` 또는 `rollback_confirmed=true`는 `400 ERR_VALIDATION`) |

### 2.5 워커 · 업무 이력 · 핸드오프 · 스킬·평가·리더보드

| 경로 | 메서드 | 접근 스코프 | 요청 / 응답 핵심 |
|---|---|---|---|
| `/api/v1/workers` | `GET` | `Human \| Worker` | 등록 워커 전체 상태(`status`, `context_pct`, `context_metric_kind`, `active_generation`, `skills`, `host_name`, `worktree_path`, `handoff_requested`) |
| `/api/v1/workers/:worker_id/runs` | `GET` | `Human \| Worker` | Query: `status?`, `room_id?`, `hide_no_reply?(default false)`, `before_run_id?`, `limit?(default 50, max 200)` → `{ runs: [...], has_more, next_before_run_id? }` 워커별 업무 지시 이력(`worker_runs` 전체 메타·불변 `adapter_kind`/`model_id`·`generation`·`trigger_message_id`/`trigger_message_seq_id`·`result_message_id`/`result_message_seq_id`·`prompt_preview`·`started_at`/`finished_at`/`duration_ms`·`input_tokens`/`output_tokens`·`error_message`·`mission_phase`/`mission_task_id`/`mission_task_revision`/`mission_task_outcome`·`suppressed_no_reply`·`created_at`) 최신순(`created_at DESC, run_id DESC`) 키셋 페이지네이션 조회 (`FR-016`, `REQ-006 R1`, `REQ-009 R1`). 타 워커 조회 시 블라인드 활성(`open`) `parallel_ask` 실행 행과 커서 프로빙은 `BlindGuard`(`R8`)로 SQL `LIMIT` 이전에 차단한다. |
| `/api/v1/workers/:worker_id/handoff` | `POST` | `Human \| Room Leader Worker` | `{ "trigger_kind"?: "manual"\|"boundary"\|"threshold", "note"?: "...", "room_id"?: "..." }` → `202 { "handoff_id": "...", "status": "scheduled"\|"pending", "from_generation": N }` (계획 실행이 대기 중이거나 진행 중이면 `409 ERR_PLAN_LOCKED`. 먼저 핸드오프를 예약했다면 같은 의장으로 새 계획 실행 예약 시 `409 ERR_HANDOFF_CONFLICT`. `mcp_only` 워커는 `409 ERR_HANDOFF_CONFLICT`와 `details.manual_summary_prompt` 수동 요약 힌트를 반환) |
| `/api/v1/skills` | `GET` | `Human \| Worker` | `.nexus/skills/` 공용 스킬 목록(`slug`, `name`, `description`, `byte_size`, `sha256`) |
| `/api/v1/skills/:slug` | `GET` | `Human \| Worker` | 스킬 본문(`SKILL.md`) 조회 (SQLite `sha256` 검증 실패 시 `409 ERR_SKILL_INTEGRITY_MISMATCH`, `R1`) |
| `/api/v1/evaluations` | `POST` / `PUT` | `Human (Self Only: Admin \| Member)` | `{ "target_kind": "run", "run_id": "...", "score": 1..5, "dimensions"?, "comment"? }` 또는 `{ "target_kind": "thread", "thread_id": "...", "worker_id": "...", "score": 1..5, ... }` — **요청자 본인(`evaluator_human_id == current_human_id`) 행만 등록·수정(`UPSERT`)**(`Admin`도 타인 평가 덮어쓰기 불가, 본인 평가만 독립 작성; 종결·참여 검증 및 불변 모델 스냅샷 파생; 워커 `403 ERR_HUMAN_PRIVILEGE_REQUIRED`, `FR-018`, `REQ-006 R6`) |
| `/api/v1/evaluations/:eval_id` | `DELETE` | `Human (Evaluator \| Admin)` | 고유 `eval_id` 기준 평가 **삭제** — 작성자 본인 또는 `Admin`만 허용 (비소유 `Member` `403 ERR_FORBIDDEN_NOT_OWNER_OR_ADMIN`, 워커 `403`, `REQ-006 R6`) |
| `/api/v1/leaderboard` | `GET` | `Human \| Worker` | Query: `group_by?=worker\|model`, `room_id?`, `adapter_kind?`, `model_id?`, `days?`, `sort?=bayesian\|avg\|total\|success_rate` → 평가(`worker_evaluations`, 다중 평가자 합산·재평가 시 최초 모델 스냅샷 유지)·실행(`worker_runs`, `trigger_kind!='handoff'`, `suppressed_no_reply=0`, 분모=`succeeded+failed+cancelled`)·미션(`mission_tasks` `status='done'`, `completed_at >= cutoff`, `mission_phase='executing'`·`(mission_task_id, mission_task_revision)`·`status='succeeded'`·**`mission_task_outcome='done'`**이 검증된 `completed_run_id` 유래 `completed_by_worker_id IS NOT NULL` 기준, Human 수동 완료 제외) 원본 단위 선집계(CTE) 결합 순위 반환 (`REQ-003 R4`, `REQ-004 R4`, `REQ-005 R2`, `REQ-006 R1`, `REQ-009 R1`) |

### 2.6 `Admin` 전용 관리 API (`/api/v1/admin/*` — `Admin` ONLY, `Member` `403 ERR_ADMIN_PRIVILEGE_REQUIRED`, `Worker` `403 ERR_HUMAN_PRIVILEGE_REQUIRED`)

| 경로 | 메서드 | 설명 (`BR-007`, `FR-019`, `FR-020`) |
|---|---|---|
| `/api/v1/admin/humans` | `GET` / `POST` | Human 계정 목록 조회 / 신규 계정 생성(`{ "human_id", "display_name", "role": "admin"\|"member" }` → `201 { human, token: "dnx_h_<id>_..." }` 1회 반환, `FR-019`) |
| `/api/v1/admin/humans/:human_id` | `PATCH` | 표시명·역할(`admin`\|`member`) 변경 (마지막 활성 `admin` 강등 시 `409 ERR_LAST_ADMIN_PROTECTED`) |
| `/api/v1/admin/humans/:human_id/rotate-token` | `POST` | 개별 Human 토큰 즉시 회전 + 기존 세션·활성 `WS /ws/ui` 즉시 무효화 |
| `/api/v1/admin/humans/:human_id/revoke` | `POST` | 계정 비활성화(`is_active=0`, 기존 세션·WS 즉시 종료; 과거 메시지·평가 이력 보존; 마지막 활성 `admin` 시 `409 ERR_LAST_ADMIN_PROTECTED`) |
| `/api/v1/admin/rooms/:room_id` | `DELETE` | 방 전체 삭제(`pending_file_deletions` 커밋 후 멱등 파일 정리, `REQ-004 R6`) |
| `/api/v1/admin/rooms/:room_id/leader` | `PUT` | 방 지휘자 강제 지정·교체 (`{ "leader_type", "leader_id" }`) |
| `/api/v1/admin/rooms/:room_id/budget` | `PUT` | 방 턴 예산 상한(`0`~`50`) 변경 |
| `/api/v1/admin/rooms/:room_id/ambient-workers` | `GET` / `PUT` / `DELETE` | 방별 상시 청취 워커(`room_ambient_workers`, 활성 방당 최대 `3`명) 조회·배치/수정·해제 (`FR-020`, `MS-5`). 세 메서드 모두 변경 뒤 전체 목록 `200 { room_id, workers: [{ room_id, worker_id, display_name, enabled, listen_worker_messages, debounce_ms, cooldown_sec, interjection_policy_md, last_triggered_at, updated_by_human_id, updated_at }] }`를 반환한다. `PUT` 본문은 `{ worker_id, enabled?, listen_worker_messages?, debounce_ms?, cooldown_sec?, interjection_policy_md? }`이며 생략한 값은 저장된 값(신규는 기본값)을 쓴다. `DELETE`는 `?worker_id=`로 지정하고 배치되지 않은 워커는 `404`다. 범위 위반, 활성 4명째, `mcp_only` 워커는 `400 ERR_VALIDATION`이다. |
| `/api/v1/admin/locks/:resource/force-release` | `POST` | 점유 중 락 강제 해제 + FIFO 선두 활성 대기자 원자 승격(새 `lease_id` 발급) |
| `/api/v1/admin/locks/:resource/waiters/:worker_id` | `DELETE` | 특정 대기자 강제 취소 |
| `/api/v1/admin/kill-switch` | `POST` | `{ "scope": "room"\|"global", "room_id": "...", "reason": "..." }` → `200 { "state": { "global", "rooms", "revision" }, "cancelled_runs", "cancelled_threads" }` (`revision`은 `hub_state.kill_switch_revision` 단조 증가값, `REQ-044 R2`) — 실행 중 일반·상시 청취 호출 취소·디바운스/대기 큐 비움·`Summarizing` 포함 전 활성 스레드 취소 (`R7`) |
| `/api/v1/admin/resume` | `POST` | `{ "scope": "room"\|"global", "room_id": "..." }` → `200 { "global", "rooms", "revision" }` — Kill Switch 명시적 해제 및 `hub_state.kill_switch_revision` 증가 (`BR-006`, `REQ-044 R2`) |
| `/api/v1/admin/workers/:worker_id/token` | `POST` | 특정 워커 전용 토큰(`dnx_w_<id>_...`) 발급·회전 (`R2`) |
| `/api/v1/admin/workers/:worker_id/kick` | `POST` | 활성 워커 연결 강제 종료(`conn_epoch += 1`) (`R2`) |
| `/api/v1/admin/workers/:worker_id/takeover-ticket` | `POST` | 1회성 인수 티켓(`dnx_t_...`, 유효 60초) 발급 (`R2`) |
| `/api/v1/admin/skills` | `POST` / `PUT` / `DELETE` | `.nexus/skills/<slug>/SKILL.md` 등록·수정·삭제 및 SQLite `sha256` 고정 (단건 `<= 32 KiB`, `slug` 경로 이탈 차단, `R1`) |
| `/api/v1/admin/skills/reload` | `POST` | `Admin` 명시 승인 하에 `.nexus/skills/` 재스캔 및 SQLite `sha256` 갱신 (`R1`) |
| `/api/v1/admin/workers/:worker_id/skills` | `PUT` | 워커별 할당 스킬 목록·우선순위 교체 (합산 `<= 64 KiB`) → 대상 데몬에 즉시 동기화 |
| `/api/v1/admin/tls/ca.pem` | `GET` | 이미 신뢰가 확보된 관리 연결에서 공개 CA 인증서(`ca.pem`)·지문 재조회 (최초 신뢰 부트스트랩은 허브 로컬 `dot-nexus admin tls export-ca --data-dir .nexus` 사용, `REQ-004 R7`) |

---

### 2.7 허브 PC 관리자용 LLM 워커 (`ADR-007`, `TASK-023`)

인증 활성화 루프백 `up`에서만 `/api/v1/admin/llm`을 등록한다. 기존 관리자 인증과 함께 루프백 Host·동일 출처를 확인한다. 아래 POST 본문에는 지정 필드만 사용할 수 있다.

| 경로 | 메서드 | 요청과 결과 |
|---|---|---|
| `/api/v1/admin/llm` | GET | 프로필 배열. `worker_id`, `display_name`, `base_url`, `model_id`, `context_window_tokens`, `requires_api_key`, `verified_at`, `status`를 제공한다. 현재 프로세스에서 등록 또는 실행 실패 시 정제된 `error_message`도 반환한다. |
| `/api/v1/admin/llm/models` | POST | `{ base_url, api_key? }` → `{ models: string[] }` |
| `/api/v1/admin/llm/check` | POST | `{ base_url, model_id, context_window_tokens?, api_key? }` → `{ ok: true }` |
| `/api/v1/admin/llm/start` | POST | 연결 확인 요청 필드와 `worker_id`, `display_name`을 받는다. 연결을 다시 검증하고 저장한 뒤, 등록 완료 프로필을 반환한다. |
| `/api/v1/admin/llm/:worker_id/stop` | POST | 진행·대기 중인 일반 실행을 취소하고 워커 자격 폐기와 송신 채널 분리를 마치면 `{ ok: true }`를 반환한다. |
| `/api/v1/admin/llm/:worker_id` | DELETE | 중지된 프로필을 제거한다. 워커 이력은 유지한다. |

관리 워커 ID 충돌과 중복 기동은 `409 ERR_WORKER_ID_CONFLICT`, 접근 정책 위반은 `403`, 주소·모델 검증 실패는 `400 ERR_VALIDATION`으로 응답한다. 모델 API 키나 모델 서버가 반환한 원본 오류는 응답에 포함하지 않는다. 프로필 상태 `registered`는 허브 연결을 뜻하며 모델 응답 여부는 별도로 확인한다.

---

## 3. WebSocket 프로토콜 계약

모든 프레임은 `{ "type": "<event_name>", "payload": { ... } }` 형식의 JSON 텍스트 프레임이다. Heartbeat는 WS Ping/Pong `5`초 주기, 무응답 `15`초 시 연결 단절 처리한다.

### 3.1 `WS /ws/ui` (Human 전용 — `Admin` | `Member`)

- **인증:** `dnx_session` 쿠키 또는 `Sec-WebSocket-Protocol` / 쿼리 미사용 헤더(`Authorization: Bearer dnx_h_<id>_...`, 브라우저에서는 쿠키 자동 전송). `dnx_w_`·`dnx_c_` 거부(`403`). 사용자 `revoke`/`rotate-token` 시 서버가 즉시 소켓 종료.
- **Server → Client 이벤트:**
  - `snapshot.init`: 현재 사용자(`me`), 접속 중 Human 목록(`humans_online`), 초기 방 목록(`rooms`), 워커 목록(`workers`), 락/FIFO 큐(`locks`, `waiters`) + `lock_revision` (`hub_state.lock_revision`), 전역/방 Kill Switch 상태(`kill_switch: { global, rooms, revision }`, `hub_state.kill_switch_revision`) — 서버는 단일 SQLite `BEGIN DEFERRED` 읽기 트랜잭션으로 전체 필드를 일관된 WAL 스냅샷에서 조회한다 (`REQ-045 R1/R2`)
  - `human.presence_updated` (다중 Human 접속·이탈·방 이동 실시간 브로드캐스트, `FR-019`)
  - `room.updated` / `ambient.updated`(`{ room_id, ambient_worker_count, ambient_worker_ids }`, 설정값만 바뀌어도 발행) / `message.created`(상시 청취 개입이면 `is_interjection: true`, 아니면 생략. REST 메시지 목록도 같다) / `message.stream_delta` (실시간 진행 표시용 임시 스트림 — **`trigger_kind == 'ambient'` 실행은 최종 `[[NO_REPLY]]` 판정 전까지 `message.stream_delta`를 발행하지 않는다**, `REQ-006 R8`)
  - `thread.created` / `thread.updated` (`approved_plan_version`, `approved_by_human_id`, `approved_by_display_name`, `approved_at` 포함 `REQ-006 R2`) / `mission_tasks.updated`
  - `worker.updated` / `worker_run.updated`
  - 데몬 또는 MCP 응답, 조기 종료, 워커 오프라인 전환으로 개별 응답이 완료되면 허브는 커밋된 실행의 `worker_run.updated`를 먼저 발행하고 이어 `thread.updated`를 발행한다. 오프라인 전환으로 실패한 실행도 포함한다.
  - `lock.updated` (`{ "locks": [...], "waiters": [...], "revision": number }` — 락 소유자 + FIFO 대기 목록 전체 스냅샷과 `hub_state.lock_revision`, `REQ-045 R2`)
  - `kill_switch.updated` (`{ "global": bool, "rooms": [...], "revision": number }` — `hub_state.kill_switch_revision`, `REQ-044 R2`) / `skills.updated` / `handoff.updated`
  - **REST·WS 리비전 순서 보장 규칙 (`REQ-044 R2`, `REQ-045 R1/R2`, `REQ-046 R1`):** 락 리비전(`hub_state.lock_revision`: `GET /api/v1/locks`의 `revision`, `lock.updated`의 `revision`, `snapshot.init`의 `lock_revision`)과 Kill Switch 리비전(`hub_state.kill_switch_revision`: `POST /api/v1/admin/kill-switch`·`resume` 응답, `kill_switch.updated`, `snapshot.init.kill_switch`의 `revision`)은 **서로 독립된 단조 증가 카운터**이며 허브 재기동 이후에도 SQLite에 영속 유지된다. 클라이언트는 각 도메인별로 현재 세션에서 적용한 최고 리비전을 유지하고, REST 응답·WS 이벤트·재접속 `snapshot.init` 중 어느 경로로든 **더 낮은 리비전의 상태가 도착하면 폐기하고 기존 상태를 유지**한다. 또한 `snapshot.init`과 `room.updated`로 방 목록을 반영할 때는 `rooms[].kill_switch` 플래그를 채택된 권위 `kill_switch.rooms`에 맞춰 정규화해 지연 프레임이 Stop/Resume 표시를 되돌리지 않도록 한다.
  - `resync.required` (`{ "skipped_events": number, "reason": "event_buffer_lagged" | "slow_consumer_backpressure" }` — 느린 수신자가 이벤트 버스 버퍼 또는 소켓 송신 큐를 초과해 유실이 발생하면 즉시 발행 후 WS Close `4002`로 연결을 종료한다(소켓 송신 자체가 유한 타임아웃 내에 진행되지 않거나 세션이 취소되면 Close 전달 완료를 무기한 대기하지 않고 소켓을 즉시 폐기해 Presence를 정리한다, `REQ-027 R3`). 클라이언트는 재접속해 `snapshot.init`으로 방/워커/락/Presence 상태를 복원하고, 방 단위 통합 커서 `GET /api/v1/rooms/:room_id/messages?after_seq=<last_room_seq>&include_threads=true&limit=200` 또는 열람 중인 각 타임라인별 독립 커서(`thread_id` 생략 메인 타임라인 + `thread_id=<tid>`)를 `has_more=false`까지 반복 조회해 메인·스레드 누락 메시지를 `seq_id` 중복 제거와 함께 완전 복구한다, `REQ-026 R4`, `REQ-027 R2`)
- **Client → Server 이벤트:**
  - `room.subscribe` (`{ "room_id": "..." }`)

### 3.2 `WS /ws/worker` (`dot-nexus agent` · `dot-nexus mcp` 전용)

- **인증:** `Authorization: Bearer dnx_w_...` (또는 워커 전용 `dnx_w_<id>_...`). 비루프백 LAN에서는 기본 WSS(`--tls-ca`/`--tls-pin`) 강제(`R11`). `--no-auth` 시 인증 생략하되 Admin 프레임은 동일하게 거부(`403`).
- **단절 데드맨 타이머 & 선행 취소 툼스톤 (`R7`, `REQ-009 R2`, `REQ-047 R4`):** `dot-nexus agent`가 `Busy` 실행 중 WS가 단절되면 `disconnect_grace_sec`(기본 `30s`, 허용 범위 `5..=120s` — CLI 파서와 데몬 시작 경로 양쪽에서 강제 검증) 내에 재연결되지 않을 경우 로컬에서 스스로 `CancellationToken`을 발동해 자식 프로세스 그룹을 종료한다. 또한 데몬은 연결 단위 **`cancelled_run_ids` 툼스톤 집합**(최근 1,024건 / 10분 TTL; 미시작 `dispatch.cancel` 및 `worker.registered.cancelled_run_ids` 적재)을 유지해 툼스톤에 등록된 `run_id`의 뒤늦은 `dispatch.request`가 도착하면 자식 프로세스를 기동하지 않고 즉시 폐기(`run.started` 미전송)한다.
- **종료 코드 구분 (`REQ-047 R3`):**
  - `Close 4001`: Admin `kick`, 승인된 `takeover`, 워커 토큰 회전·자격 폐기, 또는 `ERR_STALE_CONNECTION` — 데몬은 활성 실행을 즉시 취소하고 프로세스를 치명적 종료한다.
  - `Close 4002`: 허브 아웃바운드 송신 큐 포화 등 일시적 백프레셔 단절 — 장기 자격이 유효하므로 데몬은 종료하지 않고 자동 재접속하며, 포화 유발 취소 실행은 다음 `worker.register`의 `cancelled_run_ids` 조정으로 즉시 폐기된다.
- **허브 `DispatchFence (RwLock)` + 워커별 `WorkerOutboundGate`(단일 FIFO WS 송신 큐) 단일 직렬화 구간 및 워커 단일 슬롯 대기열 (`REQ-009 R2`, `REQ-010 R1`, `REQ-047 R1`):**
  - 단방향 락 계층(`DispatchFence → WorkerOutboundGate → HubStore`, 비동기 WS 소켓 I/O는 락 외부 전용 송신 태스크 처리)으로 DB 전이와 메모리 내 논블로킹 FIFO 적재를 하나의 직렬화 구간으로 묶는다.
  - **워커 단일 슬롯 수거(`drain_next_queued_run`, `REQ-047 R1`, `REQ-048 R1`, `REQ-049 R2`):** 데몬 등록 직후(`worker.registered` 송신 완료), 새 `queued` 예약, 기존 실행의 종결(`succeeded`/`failed`)·취소(`cancelled`), 브로드캐스트 지연 복구 시 허브는 `DispatchFence.read() + WorkerOutboundGate(worker_id) + HubStore` 단일 구간 안에서 워커의 활성 연결과 진행 중 실행 부재(`running == 0`)를 원자 검증한 뒤 가장 오래된 적격 `queued` 1건(`created_at ASC, run_id ASC`)만 `running`으로 선점하고 `workers.status = 'busy'`와 함께 `dispatch.request`를 적재한다. 워커가 `Busy`인 동안 추가 멘션은 `queued`에 남고, 오프라인 중 예약된 실행은 정상 재접속 직후 자동 수거된다. 데몬 측도 서버 보고 집합(`active_runs`)과 실제 어댑터 생존 슬롯(`in_flight_adapter_runs`)을 분리하고 스트림 델타(유한 큐)와 종료/패닉 알림(무제한 채널 + `JoinHandle` 감독 태스크)을 분리해, 명시적 취소(`dispatch.cancel`)·데드맨 만료·델타 폭주 중 패닉 상황에서도 어댑터 실제 종료 시점에 슬롯을 정확히 1회 해제하고 후속 `dispatch.request`를 겹침 없이 기동한다.
  - **`dispatch_start`:** `DispatchFence.read()` + `WorkerOutboundGate(worker_id)` 구간 안에서 `kill_switch==0` 확인·DB `queued → running` CAS·`cancelled_run_ids` 미포함 확인·`dispatch.request` FIFO 적재를 일괄 완료한다(채널 단절 시 동일 구간에서 `running → failed(ERR_DISPATCH_SEND_FAILED)` 갱신, 자동 재시도 금지).
  - **`kill_switch`:** `DispatchFence.write()` 구간 안에서 DB `kill_switch=1` 및 `queued/running → cancelled` 커밋·대상 `WorkerOutboundGate.cancelled_run_ids` 등록·`running` 대상 `dispatch.cancel` FIFO 적재를 일괄 완료한다(단일 워커 `timeout`/`thread_cancelled`도 `DispatchFence.read() + WorkerOutboundGate(worker_id)` 구간에서 동일 처리).
  - **보장 경계:** ① **취소 선확정**(DB 취소 커밋 직후·게이트 등록 직전 중단점 포함): `DispatchFence.write()`가 해제될 때까지 `dispatch_start` 진입·큐 적재가 차단되며 해제 후 `dispatch.request` 배제 → **워커 기동 0회**, ② **요청 선적재**: `CAS + dispatch.request FIFO 적재`가 먼저 끝난 경우 동일 FIFO 큐에서 `dispatch.request` 뒤에 `dispatch.cancel`이 엄격 순서로 전송되어 취소로 수렴.
- **Client → Server 프레임:**
  - `worker.register`: `{ "worker_id", "display_name", "mode": "daemon"|"mcp_only", "adapter_kind", "model_id", "supports_readonly_plan": bool, "host_name", "os_arch", "worktree_path", "instance_id", "takeover_ticket": string | null, "active_run_ids": [...] }`
    - **재연결 조정 프로토콜 (`REQ-003 R6`, `REQ-047 R2`, `REQ-050 R2`):** 동일 `instance_id`가 `disconnect_grace_sec` 내 재연결 시 데몬은 `worker.registered`를 받기 전까지 결과 보고·신규 실행을 보류한다. 허브는 단일 `BEGIN IMMEDIATE` 트랜잭션에서 `active_run_ids`를 분류해 `running` 실행은 새 `connection_id`로 원자 갱신(`rebound_runs`), 이미 최종 커밋된 `succeeded`/`failed` 실행은 확정 상태와 함께 멱등 확인(`acknowledged_runs: [{ "run_id", "status" }]` 및 하위 호환 `acknowledged_run_ids`), 취소 실행은 `cancelled_run_ids`, 알 수 없는 실행은 `unknown_run_ids`로 반환한다.
    - **미전달 등록·인수 취소 운영 의미 (`REQ-024 R1`):** 허브가 `worker.register` 트랜잭션을 커밋한 뒤 소켓으로 `worker.registered`를 전달하기 전에 연결이 취소되면, 해당 미전달 `connection_id`에 한해 `status='offline'`, `connection_id=NULL`과 메모리 `dnx_c_`를 보정 정리한다(일시적 SQLite 오류 시 오류를 관측 기록하고 보류 정리 큐에 유지해 백그라운드 재시도 및 후속 등록 `BEGIN IMMEDIATE` 트랜잭션 선두에서 동일 `connection_id` 조건으로 자동 수렴하며 새 세대에 영향을 주지 않는다). **인수(`takeover_ticket`) 등록이 커밋된 뒤 결과 전달이 실패한 경우에도, 스플릿 브레인 방지를 위해 커밋 시점의 구 소켓 강제 폐기 및 일회성 `dnx_t_` 티켓 소비는 되돌리지 않는다** — 해당 워커는 `offline`으로 수렴하며 이후 정상 재접속(또는 필요 시 신규 인수 티켓 재발급)으로 복구한다.
    - 응답: `worker.registered` (`{ "connection_id", "conn_epoch", "conn_token": "dnx_c_...", "active_generation", "active_session_handle", "assigned_skills": [...], "pending_handoff": { "handoff_id", "from_generation", "summary_rel_path", "summary_md"? } | null, "rebound_runs": [{ "run_id", "generation" }], "acknowledged_runs": [{ "run_id", "status" }], "acknowledged_run_ids": [...], "cancelled_run_ids": [...], "unknown_run_ids": [...], "kill_switch": { "global": bool, "rooms": [...] } }`) 또는 충돌 시 `error` (`ERR_WORKER_ID_CONFLICT`, `409`, `R2`). 데몬은 `worker.registered.active_session_handle`로 로컬 활성 세션 핸들을 허브 권위 값에 동기화하고(세대 변경 시 로컬 턴·컨텍스트 지표 초기화), `acknowledged_runs`(호환 `acknowledged_run_ids`)의 로컬 버퍼를 중복 재전송 없이 정리하되 `status == "succeeded"`로 확정된 항목만 활성 세대의 세션 핸들·턴 수·컨텍스트 지표에 반영한다(`failed` 확정 항목은 메타데이터 미반영; 구 호환 허브가 `acknowledged_runs` 없이 ID 전용 `acknowledged_run_ids`만으로 활성 세대 완료 버퍼를 정리한 경우 데몬은 성공을 추정하지 않으면서 캐시된 `context_pct`/`context_metric_kind`를 `None`으로 비워 다음 하트비트가 허브의 확정 컨텍스트 지표를 덮어쓰지 않도록 보호하며, 동일 세대 `turn_count_in_gen` 비역행은 현행 허브의 `MAX` 갱신 또는 `acknowledged_runs` 지원 범위에 속한다, `REQ-051 R1`). 또한 `cancelled_run_ids`와 `unknown_run_ids`의 로컬 자식 프로세스를 즉시 종료·폐기(및 `cancelled_run_ids` 툼스톤 등록)하며, `rebound_runs`만 새 `conn_epoch`로 정상 완료 보고를 이어간다.
  - `worker.heartbeat`: `{ "conn_epoch", "generation", "status": "idle"|"busy", "context_pct", "context_metric_kind", "turn_count_in_gen" }`. 구 `conn_epoch`는 거부하고 구 `generation`은 생존 정보만 갱신한다(`R4`). 활성 세대의 응답을 보낸 뒤 `run.acked`를 기다리거나 로컬 세션을 저장하는 동안 데몬은 컨텍스트 지표 두 필드를 `null`로 보낸다. 허브는 `COALESCE`로 커밋한 지표를 보존하고 `MAX`로 턴 수 역행을 막는다(`REQ-051 R1`, `REQ-054 R3`).
  - `run.started` / `run.stream_delta` / `run.completed` / `run.failed`: `{ "run_id", "conn_epoch", "generation", ... }` — 이미 `cancelled`인 `run_id`는 `ERR_RUN_CANCELLED` 거부(`R7`), 구 세대 완료는 이력만 기록하고 활성 세대 핸들·지표 미덮어쓰기(`R4`). 데몬은 어댑터 반환값의 컨텍스트 지표 유한성(`NaN`/`±∞` 거부)과 본문 크기 상한(`256 KiB`)을 버퍼 저장 전 사전 검증해 위반 결과를 `run.failed`로 전환한다(`REQ-050 R1`). 허브도 `run.completed` / `run.failed`의 SQLite 커밋 완료 후 반드시 `run.acked`를 회신하며(동일 연결·세대 중복 프레임도 메시지·멘션 중복 없이 멱등 `run.acked` 회신), 연결·소유권·세대 검증을 통과한 활성 `running` 실행의 직접 `run.completed`가 크기 상한(`256 KiB`)이나 수치 형식 제약을 위반한 경우에는 실행을 `running`으로 방치하지 않고 승인된 실패 경로(`status='failed'` + 실패 요약 게시 + `idle` 복구)로 마감한 뒤 `run.acked(failed)`를 회신하고 후속 대기열을 수거한다(`REQ-049 R1`). 그 외 처리 실패 시 `error.details`에 `{ "run_id", "retryable": bool }`을 첨부해 일시적 저장소 오류(`ERR_INTERNAL`/`ERR_INSUFFICIENT_STORAGE`)와 확정 거절(`ERR_RUN_CANCELLED`/`ERR_NOT_FOUND`/`ERR_VALIDATION`)을 구분한다(`REQ-048 R2`). 데몬은 `run.acked`(또는 재연결 `worker.registered.acknowledged_runs`)를 수신할 때까지 해당 `run_id`와 종료 결과를 로컬에 보존하며, 확정 상태가 `succeeded`인 경우에만 활성 세대의 세션 핸들·턴 수·컨텍스트 지표를 로컬에 반영해 허브에서 `failed`로 마감된 결과의 메타데이터가 후속 실행이나 하트비트로 유출되지 않도록 차단한다(`REQ-047 R2`, `REQ-048 R2`, `REQ-050 R2`). 확정 거절은 즉시 정리하고 일시적 저장 실패·확인 시간 초과는 동일 연결 유한 백오프 재전송 후 상한 초과 시 재연결·재등록으로 수렴한다. 배정 작업 데몬 실행의 `run.completed`는 §2.3 `` ```nexus-task-result `` 규약에 따라 파싱 결과를 서버 **`worker_runs.mission_task_outcome`**(`'done'`/`'in_progress'`/`'blocked'`/`'invalid'`)에 영속 기록하고, 유효한 `outcome == "done"` AND `threads.status == 'executing'` AND `(task_id, task_revision)` 일치 시에만 동일 `BEGIN IMMEDIATE` 트랜잭션에서 `worker_runs.status='succeeded'`, `worker_runs.mission_task_outcome='done'`, `mission_tasks.status='done'`을 원자 커밋한다(`in_progress`/`blocked`/`invalid`/구 개정 지연 완료는 작업을 `done`으로 승격하지 않으며 REST·MCP에서도 `mission_task_outcome != 'done'` 시 `409 ERR_RUN_OUTCOME_NOT_DONE` 거부, `REQ-007 R1, R2`, `REQ-008 R1, R2`, `REQ-009 R1`). `trigger_kind == "ambient"` 실행은 `run.stream_delta`를 `WS /ws/ui`로 중계하지 않고 최종 판정까지 보류하며, `final_text.trim() == "[[NO_REPLY]]"`이면 채팅 메시지·UI 스트림 노출 없이 `worker_runs.suppressed_no_reply = 1`과 `worker_run.updated`만 발행한다(`FR-020`, `REQ-006 R8`).
  - `run.completed`: `{ "run_id", "conn_epoch", "generation", "final_text", "reasoning_text", "session_handle", "usage", "context_pct", "context_metric_kind", "request_handoff"? }` (`request_handoff: true` 지정 시 허브가 동일 `BEGIN IMMEDIATE` 트랜잭션에서 `workers.handoff_requested = 1` 및 `handoff_requested_{id,kind='threshold',room_id}`를 원자 기록해 대기 실행의 구 세대 승격 및 방 메타데이터 경합을 원천 차단, `REQ-073 R2/R6`, `REQ-074 R6`)
  - `handoff.phase1_saved`: `{ "handoff_id", "conn_epoch", "from_generation", "summary_rel_path", "cowork_linked", "trigger_kind"?, "summary_md"?, "room_id"? }` → 데몬은 활성 세대의 `pending_session_commits` 저장이 완료된 뒤에만 Phase 1을 개시(지속 실패 시 `handoff.failed`로 마감, `REQ-074 R2`); 허브는 워커별 Phase 1 직렬화 락 내부에서 사전 검증 후 `summary_md`(제공 시)를 `.nexus/handoffs/<worker_id>/<handoff_id>.md`에 `open_dir_nofollow` 임시 파일→`sync_all`→원자적 `rename`으로 영속 저장(트랜잭션 실패 시 DB 미존재 재확인 후에만 고아 파일 정리, `REQ-073 R3`)하고 SQLite `handoffs(status='pending', room_id)` 등록 후 `handoff.phase1_acked` 회신(기존 `pending` 동일 `handoff_id` 재전송 멱등, **신규 `pending` 생성은 활성 예약 소유권 `workers.handoff_requested != 0 && workers.handoff_requested_id == handoff_id`와 기존 종결 행 미존재 필수 검증**, `REQ-073 R7`, `REQ-075 R1`). Phase 1 확정 거절 시 데몬도 `AwaitingFailedAck`로 전이해 `handoff.failed`를 확인받는다 (`REQ-074 R4`).
  - `handoff.commit`: `{ "handoff_id", "conn_epoch", "from_generation", "new_session_handle" }` → 데몬은 Phase 2 부트스트랩 응답의 **공백 제외 단일 토큰 `HANDOFF_READY` 정확 일치 확인**(`HANDOFF_NOT_READY`·`HANDOFF_READY: <사유>`·멀티라인·자유 텍스트 일괄 거부, `REQ-074 R5`, `REQ-075 R3`), 비공백 신규 `session_handle`(≤ 512B, 직전 핸들 재사용 금지, `REQ-073 R4`), 어댑터의 영속 세션 저장 선언(`persists_sessions_durably()` 기본값 `false` fail-closed; `ClaudeCode`/`Codex`/`Gemini` `true` 및 비영속 플래그 `--no-session-persistence`/`--ephemeral` 초기 설정 거부, `OpenAiCompatible`은 공용 임시 경로 폴백 없이 계정 전용 영속 루트 중 `--worktree`·`.nexus/` 외부 분리 검증과 Unix `0700`/`0600` 권한·소유권 검증을 통과한 경로 시 `true`, `GenericCommand`는 `--generic-durable-sessions` 명시 선언 시에만 `true`, `REQ-074 R1`, `REQ-075 R2/R5`, `REQ-076 R3/R4`) 및 디스크 선영속화를 마친 뒤 전송(`REQ-073 R1`); 재접속 시에는 허브 권위 `active_session_handle`이 로컬 후보와 일치할 때만 로컬 후보를 확정하며 불일치 시 허브 핸들을 유지한다 (`REQ-074 R3`). 허브는 비공백 `new_session_handle`을 필수 검증(`400 ERR_VALIDATION`)하고 단일 `BEGIN IMMEDIATE` 트랜잭션 커밋(`active_generation = N+1`, `active_session_handle`, `context_pct = 0`, `turn_count_in_gen = 0`, `handoff_requested = 0` 및 예약 메타 초기화, `handoffs.room_id` 기준 완료 공지 및 `announced_at` 포함) 후 `handoff.committed` 응답; 이미 `completed`인 `handoff_id` 재전송 시 중복 전환·중복 공지 0건으로 멱등 재응답(`ADR-005`, `R4`, `REQ-073 R7`).
  - `handoff.failed`: `{ "handoff_id", "conn_epoch", "from_generation", "error_message" }` → Phase 1 확정 거절·직전 턴 저장 소진·Phase 2 부트스트랩/로컬 영속화 소진 또는 `handoff.commit` 확정 거절 시 데몬이 `AwaitingFailedAck`로 전이해 `handoff.failed_acked` 수신까지 재전송(진행 중 다른 `handoff_id` 트리거는 `deferred_handoff_trigger`에 보관해 현재 핸드오프 종결 직후 즉시 실행, `REQ-076 R1`); 허브는 송신과 동일한 `DispatchFence.read() -> WorkerOutboundGate(worker_id)` 직렬화 구간에서 `pending -> failed` 전이 또는 SQLite `workers.handoff_requested_id == handoff_id` 일치 시(Phase 1 이전 실패도 `handoffs(status='failed', summary_rel_path='')` 영속 종결 행을 함께 기록, `REQ-075 R1`, `REQ-076 R1/R5`)에만 `workers.handoff_requested = 0`과 예약 메타를 해제(이미 `failed`인 구 ID 재전송은 멱등 ACK만 회신하며 후속 예약을 지우지 않음, `REQ-073 R5`, `REQ-074 R4`). `WorkerSummary`는 활성 예약/진행 식별자 `handoff_requested_id`를 함께 노출해 Web UI 재접속 시 이전 예약의 지연 `202` 응답을 예약 ID 단위로 차단한다 (`REQ-075 R4`).
- **Server → Client 프레임:**
  - `dispatch.request`: `{ "run_id", "generation", "execution_mode": "normal"|"read_only_plan", "room_id", "thread_id", "trigger_kind": "mention"|"parallel_ask"|"debate"|"mission"|"ambient", "mission_phase": "planning"|"executing"|"summarizing" | null, "mission_task_id": string | null, "mission_task_revision": number | null, "prompt_md", "ambient_policy_md": string | null, "recent_context": [...], "assigned_skills": [...], "session_handle", "blind_mode": bool }` (`BlindGuard` 적용 완료본 전달 `R8`; 허브 `DispatchFence.read() + WorkerOutboundGate` 단일 직렬화 구간에서 DB CAS와 함께 FIFO 적재하며 취소 확정 `run_id`는 배제 `REQ-009 R2`, `REQ-010 R1`; `ambient` 시 `[[NO_REPLY]]` 침묵 지침, `mission` 배정 작업 시 `nexus-task-result` 지침 포함)
  - `dispatch.cancel`: `{ "run_id", "reason": "kill_switch"|"timeout"|"thread_cancelled" }` — 허브 `DispatchFence.write()`(또는 단일 실행 `DispatchFence.read() + WorkerOutboundGate`) 구간에서 DB 취소 커밋·게이트 등록과 함께 단일 FIFO 송신 큐 적재; 데몬이 `cancelled_run_ids` 툼스톤 등록 및 실행 중 어댑터의 `CancellationToken` 발동·자식 프로세스 그룹 강제 종료 (`REQ-009 R2`, `REQ-010 R1`)
  - `run.acked`: `{ "run_id", "status": "succeeded"|"failed"|"cancelled" }` — `run.completed` / `run.failed`의 SQLite 커밋 완료를 확인하는 서버 응답 프레임; 데몬은 이 프레임 또는 재연결 `worker.registered.acknowledged_runs`(호환 `acknowledged_run_ids`)를 수신한 뒤에만 로컬 `active_runs`와 버퍼 결과를 제거하며, `status == "succeeded"`인 확인에 한해 활성 세대의 세션 핸들·지표를 반영한다 (`REQ-047 R2`, `REQ-050 R2`).
  - `handoff.trigger`: `{ "handoff_id", "trigger_kind", "from_generation", "note", "recent_context"?, "previous_summary_md"? }` (`DispatchFence.read() -> WorkerOutboundGate(worker_id) -> HubStore` 직렬화 구간에서 예약 ID·세대·연결·실행/종결 부재 및 `pending_unsent_reverts` 보류 롤백 부재를 재검증하고 송신 성공 시에만 발송 기록; 수동 `trigger_handoff` 전체는 HTTP 요청 취소에 영향받지 않는 취소 안전 소유 태스크로 완주하며, 즉시 송신의 읽기 오류/미전송 시 동일 직렬화 구간에서 이미 발송·진행된 동일 ID는 성공 귀결·미발송 ID만 `handoff_requested_id` 조건부 롤백하고 `post_commit` 커밋 순서로 `WorkerPresenceChanged`와 `HandoffUpdated(failed)`를 발행해 `WS /ws/worker` 비동기 대기열 소비를 재개; 롤백 쓰기 일시 오류는 유한 재시도(3회) 중 최종 시도 실패 시 동일 `WorkerOutboundGate`를 놓기 전에 보류 보정 큐(`120ms→1000ms` 백오프)에 원자 등록해 기준비 지연 후보의 후속 송신을 차단하고 후속 수동/지연 경로 선행 정리로 복구; 수동·경계·임계치 공통으로 방 최근 30건 메시지 + 직전 완료 요약 첨부, `REQ-073 R6`, `REQ-075 R1`, `REQ-076 R1/R2`, `REQ-077 R1/R2`, `REQ-078 R1~R3`, `REQ-079 R1`)
  - `handoff.phase1_acked`: `{ "handoff_id", "from_generation", "summary_rel_path" }` (Phase 1 디스크·SQLite 영속 완료 확인)
  - `handoff.committed`: `{ "handoff_id", "active_generation" }` (세대 `#N+1` 커밋 멱등 확인)
  - `handoff.failed_acked`: `{ "handoff_id" }` (`handoff.failed` 처리·예약 정리 멱등 확인, `REQ-073 R5`)
  - `lock.promoted`: `{ "resource_name", "lock": { ..., "lease_id": 43 } }` — FIFO 선두 승격 + 새 `lease_id` 즉시 통지 (`R3`)
  - `skills.synced`: `{ "skills": [{ "slug", "name", "content_md", "sha256" }] }` (SQLite 해시 검증 통과분만 전송 `R1`)

---

## 4. MCP 서버 계약 (`dot-nexus mcp`) — 마일스톤 단계별 등록 (`R10`)

`dot-nexus mcp --hub <URL> --token <dnx_w_...> --worker-id <ID>`는 **JSON-RPC 2.0 over stdio** (MCP `2025-03-26`)로 동작하며, 내부적으로 허브 `WS /ws/worker`에 `mode: "mcp_only"` 세션을 유지하고 발급받은 `conn_token`(`dnx_c_...`)으로 모든 REST 호출을 수행한다(`ADR-002`, `ADR-004`).

> **단계별 노출 규칙 (`R10`):** 미도달 마일스톤의 툴은 MCP `tools/list`에 등록하지 않으며, 직접 호출 시 JSON-RPC `-32601` (`ERR_FEATURE_NOT_ENABLED`)을 반환한다.

| 도입 시점 / 소유 Task | MCP Tool 이름 | 입력 파라미터 | 반환 요약 | 비고 |
|---|---|---|---|---|
| `v0.1` · `MS-3` (`TASK-011`) | `post` | `room_id`, `body_md`, `thread_id?` | `{ message_id, seq_id }` | 방/스레드 메시지 게시 (`R9` 소속 검증) |
| `v0.1` · `MS-3` (`TASK-011`) | `read_inbox` | `room_id`, `after_seq?`, `thread_id?`, `limit?` | `{ messages: [...], latest_seq }` | `BlindGuard` 적용 (`R8`) |
| `v0.1` · `MS-3` (`TASK-011`) | `list_rooms` | *(없음)* | `{ rooms: [...] }` | 방 목록·지휘자 조회 |
| `v0.1` · `MS-3` (`TASK-011`) | `acquire_lock` | `resource`, `reason?`, `ttl_sec?(300)`, `wait_timeout_sec?(30, 0..120)` | `{ status: "acquired"\|"queued", lock?: { ..., lease_id }, position?, owner?, expires_at? }` | Bounded Wait + Fencing Token `lease_id` (`R3`) |
| `v0.1` · `MS-3` (`TASK-011`) | `cancel_lock_wait` | `resource` | `{ cancelled: bool }` | FIFO 대기 자진 취소 |
| `v0.1` · `MS-3` (`TASK-011`) | `renew_lock` | `resource`, `lease_id`, `ttl_sec?(300)` | `{ lock }` | 소유자 + `lease_id` 검증 (`403`/`409`, `R3`) |
| `v0.1` · `MS-3` (`TASK-011`) | `release_lock` | `resource`, `lease_id` | `{ released: bool, promoted_worker_id? }` | 소유자 + `lease_id` 검증 (`403`/`409`, `R3`) |
| `v0.1` · `MS-3` (`TASK-011`) | `list_locks` | *(없음)* | `{ locks: [...], waiters: [...], revision }` | 전체 락·FIFO 큐 상태 및 `hub_state.lock_revision` |
| `v0.1` · `MS-3` (`TASK-011`) | `transfer_leader` | `room_id`, `target_type`, `target_id`, `reason?` | `{ room }` | 현재 지휘자만 허용 (`403`) |
| `v0.1` · `MS-3` (`TASK-011`) | `list_workers` | *(없음)* | `{ workers: [...] }` | 워커 상태·컨텍스트 % 조회 |
| `v0.1` · `MS-4` (`TASK-013`) | `list_threads` | `room_id`, `status?` | `{ threads: [...] }` | 스레드 목록 조회 |
| `v0.1` · `MS-4` (`TASK-013`) | `read_thread` | `thread_id` | `{ thread, root_message, tasks, messages }` | `BlindGuard` 적용 (`R8`) |
| `v0.2` · `MS-5` (`TASK-017`) | `upsert_mission_task` | `thread_id`, `task_id?`, `title`, `description?`, `assignee_worker_id?`, `status?`, `result_message_id?`, `completed_run_id?` | `{ task, plan_version }` | 자율 미션 의장 전용 (`R5` 동결/범위변경 규칙 준수; **`status='done'` 전이 시 데몬·REST와 동일한 단일 규칙 — 동일 방·스레드·`mission_phase='executing'`·불변 `(worker_runs.mission_task_id, worker_runs.mission_task_revision) == (task_id, task_revision)`·`worker_runs.status == 'succeeded'`·`worker_runs.mission_task_outcome == 'done'`이 검증된 `completed_run_id` 필수**, `in_progress`/`blocked`/`invalid`/`NULL` `409 ERR_RUN_OUTCOME_NOT_DONE`, 구 개정 `409 ERR_STALE_TASK_REVISION`, `running` `409 ERR_RUN_NOT_SUCCEEDED`, `REQ-007 R1, R2`, `REQ-008 R1`, `REQ-009 R1`) |
| `v0.2` · `MS-5` (`TASK-017`) | `conclude_thread` | `thread_id`, `summary_md`, `consensus_md?`, `conclusion_md` | `{ thread, conclusion_message_id }` | 토론/미션 의장 전용 (비의장 `403`) |
| `v0.3` · `MS-6` (`TASK-019`) | `list_skills` | *(없음)* | `{ skills: [...] }` | 공용 스킬 목록 읽기 전용 |

> **보안 불변식 (`BR-007`):** `force_release_lock`, `kill_switch`, `resume`, `set_leader`, `approve_mission`, `manage_skills`, `manage_humans`, `manage_ambient`, `rate_worker`, `kick_worker` 등 Human/Admin 전용 툴은 모든 마일스톤의 MCP 툴 목록에 **일체 등록하지 않는다.**

---

## 5. CLI `AgentAdapter` Rust 트레이트 계약 (`nexus-agent`)

```rust
pub enum ExecutionMode {
    Normal,
    ReadOnlyPlan, // R5: mission Planning phase (no destructive shell/file mutations)
}

#[async_trait]
pub trait AgentAdapter: Send + Sync {
    fn kind(&self) -> AdapterKind;
    fn model_id(&self) -> &str;
    /// True only if the adapter enforces read-only plan isolation (CLI/API policy or OS sandbox).
    fn supports_enforced_readonly_plan(&self) -> bool;

    async fn invoke(
        &self,
        req: AdapterInvokeRequest,
        cancel: CancellationToken,
        events: mpsc::Sender<AdapterEvent>,
    ) -> Result<AdapterInvokeResult, AdapterError>;
}

pub struct AdapterInvokeRequest {
    pub run_id: String,
    pub generation: u64,
    pub execution_mode: ExecutionMode,
    pub prompt: String,
    pub system_skills_block: Option<String>, // FR-017 assigned skills (<= 64 KiB, sha256 verified)
    pub session_handle: Option<String>,      // None for fresh session / bootstrap
    pub worktree_path: PathBuf,              // R1: outside .nexus/ hub state dir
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

**어댑터 공통 강제 규칙 (`B1` 실측 · `R1` · `R5` · `REQ-052 R1~R8` · `REQ-053 R1~R7` · `REQ-054 R1~R4` 반영, `ADR-003`):**
1. **stdin EOF 즉시 닫기:** 자식 CLI 프로세스에 프롬프트를 파이프 기록한 직후 stdin 핸들을 `shutdown` + `drop`해 EOF를 닫는다(Claude `2.1.330` 3초 지연 함정 방지).
2. **최소 환경변수(Clean Env) & 정규화 작업 디렉터리 분리 (`R1`, `REQ-052 R3`, `REQ-053 R5`):** 자식 프로세스에 `human_token`이나 허브 내부 비밀 환경변수(`NEXUS_*`, `DOT_NEXUS_*`, `DNX_*`, 토큰 값 접두사)를 절대 상속하지 않으며, 지정 `--worktree`의 입력 경로와 **OS 정규화 물리 경로(`std::fs::canonicalize`, 심볼릭 링크·Windows 정션 해석)** 및 모든 상위 조상 디렉터리에서 `.nexus`와 `nexus.db`를 검사(상위 조상의 `PermissionDenied` 포함 모든 비-`NotFound` 조회 오류는 **fail-closed 거부**)하고 검증된 정규화 물리 경로를 `current_dir`로 실행한다. (동일 OS 사용자 환경 Tier 1에서의 실행 시점 이후 TOCTOU 경로 교체 방어는 OS 권한 격리 경계인 Tier 2 별도 OS 계정에 의존한다.)
3. **강제 읽기 전용 계획 모드 (`R5`, `REQ-003 R1`, `REQ-052 R2`, `REQ-053 R2/R3`, `REQ-054 R1`):** `supports_enforced_readonly_plan()`은 `ClaudeCode`(`--permission-mode plan`), `Codex`(`--sandbox read-only`), `Gemini`(`--approval-mode plan`), `OpenAiCompatible`(도구·셸 미실행)만 기본 `true`를 반환하며, 벤더 CLI 3종은 계획·출력·재개 정책과 충돌하는 `--adapter-arg`를 생성 단계에서 거부한다. `GenericCommandAdapter`는 기본 `false`이며, OS 강제 읽기 전용 샌드박스 래퍼(`--readonly-sandbox-cmd`, 예: `bwrap --ro-bind / / --`)가 설정된 경우 데몬 등록(`worker.register`) 직전에 공통 프로세스 트리 실행기(`run_managed_process`: Job Object / ProcessGroup · 파이프 드레인 · 상한 · 기한 · 후손 정리)로 **실제 정규화 워크트리 루트 및 하위 디렉터리에서 읽기 센티널 성공(`PROBE_READ_OK`) + 6종 변경 차단(루트·하위 각각 새 파일 생성·기존 파일 수정·삭제에 대한 OS 권한 거부 예외/`EACCES`·`EROFS`·`EPERM`, 일반 크래시·경로 오류와 엄격 구분) + 호스트 디스크 불변성 확인 프로브를 통과한 경우에만** `true`를 광고하고 검증된 동일 워크트리에서만 `ReadOnlyPlan` 실행을 허용한다. `supports_readonly_plan == false` 워커는 게이트 미션 `Planning` 디스패치 전에 `400 ERR_READONLY_PLAN_UNSUPPORTED`로 거부한다.
4. **프로세스 그룹 취소·단일 절대 기한·스트림 상한·2단계 세션 커밋 (`R7`, `REQ-052 R1/R4/R5/R6/R8`, `REQ-053 R1/R4/R7`, `REQ-054 R2/R3`):** `cancel` 발동, 타임아웃, 또는 WS 단절 `disconnect_grace_sec` 초과 시 데몬은 호출 시작 전 계산한 **단일 절대 기한(`Instant`)**과 `sleep_until`·원자 상태 전이를 기준으로 기한 초과/취소를 판정하며(`invoke`를 강제 드롭하지 않고 어댑터의 자식 프로세스 트리 정리 — Windows `JobObject` + `KillOnDrop` / Unix `ProcessGroup` `SIGTERM`→`SIGKILL` 및 리더 종료 후 잔여 그룹 `killpg(SIGKILL)` + `stdin`/`stderr` 기한 감시 — 가 끝난 뒤에야 실행 슬롯을 해제), 타이머 태스크 선점 여부와 무관하게 기한을 넘겨 도착하거나 선확정 이후 늦게 도착한 `Ok` 결과는 `TimedOut`/`Cancelled`로 마감한다. CLI stdout(줄당 2 MiB · 실행당 8 MiB)·SSE 스트림(개행/CRLF 경계 독립 `SseLineParser`, 줄당 2 MiB · 실행당 4 MiB, 헤더 누락 SSE 폴백 동일 적용)·어댑터 누적 본문/추론(각 256 KiB)은 추가 전 상한 검사로 초과 시 즉시 중단·정리한다. `OpenAiCompatibleAdapter` SSE는 명시적 `data: [DONE]` 수신 전 EOF를 실패로 마감하며, 새 세션 턴 이력은 `run_id`별 대기(staged) 상태로 보관하다가 허브 `run.acked(Succeeded)`(또는 재연결 `acknowledged_runs(Succeeded)`) 확정 시 `pending_session_commits` 큐를 통해 디스크 선저장→메모리 후반영으로 커밋한다(저장 일시 실패 시 보류 유지·보류 중인 활성 세대의 하트비트에서는 이전 컨텍스트 지표를 생략해 허브 확정값 역행 방지·중복 확인/다음 디스패치 전 자동 재시도·지속 실패 시 불완전 이력 실행 차단; 취소/실패/빈 활성 항목 시 무조건 폐기).
5. **컨텍스트 % 계산 (`REQ-052 R7`, `REQ-053 R6`, `REQ-054 R4`):** Claude Code는 동일 호출(`message.id`/호출 스냅샷) 단위에서 마지막 LLM 호출 근거(`usage.iterations[-1]` 또는 마지막 호출 자체의 `assistant.message.usage`)와 해당 호출 모델의 `contextWindow`(서로 다른 호출의 모델·사용량 혼합 금지; `iterations[-1]`에 `model`이 없고 `message_id`/`id` 일치 연결 근거도 없으면 직전 `assistant` 모델을 임의 결합하지 않고 단일·균일 `modelUsage` 창 또는 명시 `--model`/`context_window_override`만 허용)가 모두 확정될 때만 `Exact`를 반환하며, 증거가 부족하면 `Estimated`로 폴백한다.

---

## 6. CLI 서브커맨드 계약 (`dot-nexus`)

| 명령 | 기본 바인드 / 동작 | 주요 옵션 |
|---|---|---|
| `dot-nexus up` | 올인원(허브 + Web UI + 관리자 웹 LLM 워커), 기본 **`http://127.0.0.1:7700`**, `human_token` 메모리 전용(`R1`) | `--host 0.0.0.0`(자동 HTTPS 전환), `--port`, `--data-dir .nexus`, `--save-tokens`, `--no-auth`, `--allow-insecure-http`, `--no-mdns`. `--worker-config`는 예약 인자이고 LLM은 관리자 웹 화면에서 설정한다. |
| `dot-nexus hub` | 중앙 허브 전용, 기본 **`https://0.0.0.0:7700`** (`.nexus/tls/` 자동 생성 `R11`) | `--host`, `--port`, `--data-dir .nexus`, `--tls-cert`, `--tls-key`, `--allow-insecure-http`, `--no-auth`, `--no-mdns` |
| `dot-nexus agent` | 상시 대기 워커 데몬 (유휴 RSS <= 20 MB, 단절 유예 `30s` `R7`) | `--hub <URL>`, `--token <dnx_w_...>`, `--tls-ca`, `--tls-pin <sha256>`, `--allow-insecure-http`, `--worker-id`, `--adapter`, `--worktree`, `--takeover-ticket <dnx_t_...>`, `--disconnect-grace-sec`, `--model`, `--base-url`, `--adapter-bin`, `--adapter-arg` (반복), `--readonly-sandbox-cmd` (반복, `generic-command` 강제 `ReadOnlyPlan` 샌드박스), `--generic-json-stdin`, `--api-key`, `--context-window`, `--session-store-dir`, `--handoff-context-pct` (기본 `80`), `--handoff-turns` (기본 `20`) |
| `dot-nexus mcp` | MCP stdio 서버 (IDE/CLI AI 호스트 연결) | `--hub <URL>`, `--token <dnx_w_...>`, `--tls-ca`, `--tls-pin <sha256>`, `--allow-insecure-http`, `--worker-id` |
| `dot-nexus admin <cmd>` | `Admin` (및 소유자 미션/평가 명령 시 `Human`) CLI 제어 (`--token <dnx_h_<id>_...>` 또는 로컬 저장 토큰; `tls export-ca`·`user reset-admin-token`은 호스트 로컬 `--data-dir` 전용) | `user create\|list\|role\|rotate\|revoke\|reset-admin-token --data-dir .nexus [--human-id admin\|--create-emergency-admin <id>]`, `room delete`, `ambient set\|remove\|list`, `kill --scope room\|global`, `resume`, `leader set`, `lock force-release`, `mission ready-for-approval\|approve --plan-version N`, `worker token\|kick\|takeover-ticket`, `skill add\|assign\|reload`, `eval add\|delete`, `tls export-ca` |
| `dot-nexus status` | 허브 연결·TLS·방·워커·락·Kill Switch 요약 출력 | `--hub`, `--token`, `--tls-ca`, `--tls-pin` |

---

## 7. 제약 사항

| 항목 | 값 |
|---|---|
| 최대 텍스트 메시지 크기 | `256 KiB` |
| 최대 첨부 파일 크기 | 로컬 디스크 허용 한도 내 스트리밍 (기본 단일 파일 상한 `2 GiB`, 설정 가능; `100 MB+` 검증 필수 `FR-003`) |
| HTTP API 기본 타임아웃 | 일반 JSON `30s`, `acquire_lock` Bounded Wait 최대 `125s`, 의장 결론 요약 슬롯 `60s`, 파일 스트리밍 유휴 소켓 `60s` |
| WebSocket Heartbeat / 단절 판정 / 로컬 취소 유예 | Ping `5s` / 단절 판정 `15s` / 데몬 단절 자발 취소 `disconnect_grace_sec = 30s` (`R7`) |
| 전송 보호 및 인증 방식 | 루프백 평문 허용, 비루프백 기본 HTTPS/WSS(`rcgen`+`rustls`, `Secure` 쿠키, `--tls-pin`/`--tls-ca`, `--allow-insecure-http` 명시 예외); 이중 토큰 `dnx_h_` / `dnx_w_` + 연결 세션 토큰 `dnx_c_` (`ADR-002`, `R11`) |

---

## 8. 가정 및 출처

- **가정:** `ASM-001` (LAN 직접 도달), `ASM-002` (어댑터 비대화형 실행).
- **근거:** `ADR-001`~`ADR-006`, `requirement_spec.md` v0.3, `functional_spec.md` v0.3, `knowledge_base.md` (`B1`).
