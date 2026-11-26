# ADR-002: 이중 토큰(`dnx_h_` / `dnx_w_`) 및 채널 격리 기반 Human/Worker 권한 경계

---

## ADR ID
`ADR-002`

## 제목
개별 Human 계정 토큰(`dnx_h_<human_id>_...`) · 실용 협업형 RBAC(`Admin`/`Member`) · Worker 등록/연결 토큰(`dnx_w_`/`dnx_c_`) · 채널 격리 기반 3계층 권한 경계 강제

## 상태
Accepted *(2026-11-25 Human 확정 `D2`, `BR-007`, `NFR-005`; 2026-11-26 다중 Human 계정 및 `Admin`/`Member` 실용 협업형 RBAC 확장 확정 `FR-019`)*

## 날짜
2026-11-25

---

## ADR 필요성 판단
- [x] 보안: LAN 비인가 접근 차단과 오작동/프롬프트 인젝션 워커의 권한 상승(Kill Switch 해제, 락 강제 해제, 스킬 변조, 미션 승인)을 방어한다.
- [x] 제약: HTTP/WS/MCP/CLI 인증 흐름과 토큰 발급 형식을 전역으로 고정한다.
- [x] 운영 영향: 최초 기동 시 토큰 생성·저장(`.nexus/auth.json`) 및 `--no-auth` 모드의 안전 경계를 규정한다.

---

## Context (맥락)
`BR-007`과 `NFR-005`는 (1) 허브 최초 기동 시 공유 토큰 인증 기본 활성화(`--no-auth` 명시 시에만 해제), (2) 로그인 시작 경로와 UI 구동용 공개 정적 자산을 제외한 모든 보호 API·미디어·WS 미인증 요청 100% 차단, (3) 기본 모드와 `--no-auth` 모드 **모두**에서 워커 채널(`dot-nexus agent`, `dot-nexus mcp`)이 Human 전용 권한(지휘자 강제 교체, 락 강제 해제, Kill Switch/Resume, 스킬 변경·할당, 자율 미션 계획 승인)을 실행할 수 없도록 강제할 것을 요구한다.

## Decision Drivers (결정 요인)
- 방어 심층화(Defense in Depth): AI 워커는 로컬 셸 실행 권한을 갖는 경우가 많아, 워커가 가진 토큰만으로 `/api/v1/admin/*`를 직접 `curl` 호출해도 차단되어야 함.
- `--no-auth` 일관성: 신뢰 LAN에서 인증을 꺼도 워커 채널의 Human 전용 명령 실행은 구조적으로 불가해야 함.
- Web UI 보안: 브라우저 `localStorage` 토큰 노출 및 XSS 탈취 위험 최소화.

## Options Considered (검토한 옵션)

### Option A: 이중 토큰(`dnx_h_` / `dnx_w_`) + Web UI `HttpOnly` 쿠키 + 채널/라우트 이중 격리
- 장점:
  - 워커 프로세스에는 `dnx_w_`(Worker 스코프)만 주입되므로, 프롬프트 인젝션으로 환경변수가 노출되어도 Human 전용 `/api/v1/admin/*` 호출이 `403 Forbidden`으로 차단됨.
  - 워커 WS(`/ws/worker`) 및 MCP 툴 스키마에 Human 전용 명령 자체를 미노출해 기본/`--no-auth` 모드 모두에서 워커 채널 권한 상승 차단.
  - Web UI는 `POST /api/v1/auth/login`으로 `dnx_h_` 검증 후 `HttpOnly; SameSite=Strict` 세션 쿠키를 발급받아 브라우저 스크립트에서 원시 토큰 접근을 차단.
- 단점:
  - 최초 기동 시 출력·관리해야 할 토큰이 2종(Human용 1개, Worker용 1개)으로 늘어남(CLI 안내문으로 UX 보완).

### Option B: 단일 공유 토큰 + 요청 헤더(`X-Role: human|worker`)로 구분
- 장점: 관리 토큰 1개로 단순.
- 단점: 셸 권한이 있는 AI 워커가 공유 토큰을 읽어 `X-Role: human` 헤더를 위조하면 Kill Switch 해제나 락 강제 해제가 가능해 `BR-007`을 실질적으로 만족하지 못함.

## Decision (결정)
**Option A**를 채택하고, `REQ-002` 리뷰(`R1`, `R2`, `R11`) 및 `2026-11-26` 다중 Human 실용 협업형 RBAC(`FR-019`) 확장을 반영해 다음 5개 보안 경계를 확정한다.

1. **개별 Human 계정 토큰(`dnx_h_<human_id>_`) · 단일 권위 저장소(`humans`) · Worker 장기/연결 토큰(`dnx_w_`/`dnx_c_`) 및 권한 분리 (`R2`, `REQ-003 R5`, `FR-019`, `REQ-006 R3`):**
   - **단일 권위 저장소(Single Source of Truth) 및 최초 기동 vs 재기동 규칙 (`REQ-006 R3`):**
     - **SQLite `humans` 테이블이 모든 영속 Human 계정의 활성 상태(`is_active`), 역할(`role`), 토큰 해시(`token_hash`), 폐기 시각(`revoked_at`)의 유일한 권위 저장소**다. `.nexus/auth.json`에는 **클러스터 공용 `worker_token_hash`만** 저장하며 Human 토큰 해시를 중복 저장하지 않는다.
     - **최초 기동 · 재기동 · 모드 전환 규칙 (`REQ-006 R3`, `REQ-007 R4`):**
       - **Case A (빈 DB 최초 기동, `SELECT COUNT(*) FROM humans == 0`):** 기본 관리자 계정 `admin`(`role='admin'`, `is_active=1`)을 시드한다. `up` 기본(무 `--save-tokens`)은 `humans.token_hash = NULL`로 시드하고 프로세스 메모리 전용 에페메럴 토큰(`dnx_h_admin_<secret>`)을 1회 출력한다. `hub`(또는 `up --save-tokens`)는 256-bit CSPRNG 토큰의 SHA-256 해시를 **오직 `humans.token_hash`에만** 저장하고 원문을 1회 출력한다.
       - **Case B (기존 DB `COUNT(*) > 0`를 `up` 무 `--save-tokens`로 재기동):** `admin`이 `is_active = 1 AND token_hash IS NULL`인 경우에 한해 새 에페메럴 메모리 토큰을 발급한다. 그 외(`token_hash IS NOT NULL`이거나 `is_active = 0`)에는 기존 `humans` 상태를 절대 덮어쓰거나 복원하지 않는다.
       - **Case C (기존 DB `COUNT(*) > 0`를 영속 인증 모드 `hub` 또는 `up --save-tokens`로 기동, 무 `--no-auth`):**
         1. 활성 영속 관리자(`role='admin' AND is_active=1 AND token_hash IS NOT NULL`)가 1명 이상이면 기존 `humans` 행을 그대로 사용한다(회전된 토큰 및 `revoked` 계정 불변 보존).
         2. 활성 영속 관리자가 0명이면서 활성 메모리 전용 `admin`(`is_active=1 AND token_hash IS NULL`)이 존재하면(즉, 기본 `up`으로 만든 `.nexus/`를 영속 모드로 전환 기동한 경우), 단일 트랜잭션에서 해당 활성 `admin`에 한해 새 256-bit 영속 토큰의 SHA-256을 `humans.token_hash`에 자동 영속화하고 즉시 `stdout` flush로 원문을 1회 출력(로컬 복구 명령 안내 포함)해 기존 메시지·계정을 보존한 채 관리 접근을 확보한다.
         3. 활성 영속 관리자와 활성 메모리 전용 `admin`이 모두 0명이면 즉시 기동을 거부(`ERR_NO_ACTIVE_ADMIN_CREDENTIAL`)하고 아래 로컬 복구 절차를 안내한다.
       - **원문 전달 중단·분실 시 호스트 로컬 복구 절차 (`REQ-008 R3`):** 해시 커밋 직후 원문 출력·복사 전 프로세스 중단 등으로 영속 `admin` 토큰을 확보하지 못한 경우, 운영자는 **허브 호스트 로컬에서 직접** `dot-nexus admin user reset-admin-token --data-dir .nexus [--human-id admin]`을 실행한다(HTTP/WS/MCP 미노출, Tier 2 워커 `EACCES` 차단). 이 명령은 대상이 `role = 'admin' AND is_active = 1`일 때만 단일 트랜잭션에서 새 256-bit 토큰 해시로 회전하고 기존 세션을 폐기한 뒤 원문을 1회 출력한다(**`revoked`(`is_active=0`) 계정은 절대 재활성화하지 않음** — `ERR_ACCOUNT_REVOKED` 거부; 모든 관리자가 손실된 비상 복구 시에만 `--create-emergency-admin <new_id>`로 신규 활성 `admin`을 생성).
     - `admin`은 Web UI 또는 `dot-nexus admin user create`로 추가 `member`/`admin` 계정의 개별 토큰(`dnx_h_<human_id>_<secret>`)을 발급·회전·폐기할 수 있으며, `rotate-token` 또는 `revoke` 시 해당 사용자의 모든 `human_sessions`와 활성 `WS /ws/ui`를 즉시 무효화한다(상수 시간 비교 `subtle::ConstantTimeEq`). 마지막 활성 `admin`의 폐기·강등은 `409 ERR_LAST_ADMIN_PROTECTED`로 거부한다.
   - **장기 Worker 등록 토큰과 연결 세션 토큰의 엄격한 분리 (`REQ-003 R5`):**
     - 허브는 256-bit 장기 Worker 등록 토큰(`dnx_w_<base64url>`)을 생성하며, `admin`은 `dot-nexus admin worker token <worker_id>`로 워커 전용 장기 토큰(`dnx_w_<worker_id>_<secret>`)을 발급·회전할 수 있다.
     - 장기 `dnx_w_` / `dnx_w_<id>_` 토큰은 **오직 `WS /ws/worker` 핸드셰이크(`worker.register`)**에만 사용하며, 모든 REST 변이(`/locks/*`, `/messages`, `/leader/transfer`, `/threads/*`, `/files`)에서는 **`401 ERR_CONNECTION_TOKEN_REQUIRED`**로 거부한다.
     - `WS /ws/worker` 등록 성공 시 허브는 단조 증가 `conn_epoch += 1`과 함께 현재 연결 `(worker_id, connection_id, conn_epoch)`에 1:1 묶인 **메모리 전용 연결 세션 토큰(`dnx_c_<secret>`)**을 발급한다(`--no-auth` 모드에서도 초기 등록 `dnx_w_` 검증만 생략할 뿐 동일하게 `dnx_c_`를 발급해 모든 워커 REST 요청의 연결 귀속과 구 연결 차단을 100% 동일하게 강제).
     - 모든 워커 REST·WS·MCP 요청은 요청 바디의 `worker_id`를 신뢰하지 않고 서버가 `dnx_c_`/WS 세션에서 검증한 `(authenticated_worker_id, authenticated_connection_id, conn_epoch)`만 사용한다.
   - **인수(`--takeover`) · `kick` · 토큰 회전 시 즉시 무효화:** 활성 워커(`status != offline`)를 다른 `instance_id`로 교체하는 인수는 `Admin`의 사전 `admin worker kick` 또는 `Admin` 발급 1회성 인수 티켓(`dnx_t_...`)이 필요하다(동일 `instance_id` 재접속은 자동 허용). `kick`·인수·워커 토큰 회전 발생 시 단일 트랜잭션에서 `conn_epoch += 1`을 기록하고 구 WS 소켓 및 기존 `dnx_c_`를 즉시 폐기하며, 구 연결에서 도착한 모든 지연 REST/WS 프레임은 `409 ERR_STALE_CONNECTION`으로 거부한다.
2. **2계층 OS 신뢰 모델 및 올인원(`up`) 로컬 경계 (`R1`, `REQ-003 R7`):**
   - **네트워크 전송 보호(TLS)와 OS 격리 등급은 독립된 두 축**이다. `up --host 0.0.0.0`은 LAN 전송을 TLS로 암호화하지만 로컬 워커는 여전히 동일 OS 사용자(Tier 1)이므로, CLI 기동 배너와 Web UI 상단에 Tier 1 전제를 명시적으로 표시한다.
   - **Tier 1 (로컬 개발 올인원 `dot-nexus up`, 신뢰된 로컬 워커 전제):** 10초 즉시 실행(`NFR-001`)을 유지하되 비밀 노출면을 최소화한다. `up` 모드에서 기본 `admin`의 `human_token`은 기본값으로 **허브 프로세스 메모리 전용(에페메럴)**으로만 유지해 터미널에 1회 출력하며(`--save-tokens` 명시 시에만 저장), 자식 CLI는 최소 환경변수(clean env, `human_token` 미주입)와 `.nexus/` 바깥 `--worktree`로 실행한다. `.nexus/skills/`는 SQLite `sha256` 고정으로 무검증 자동 리로드를 금지한다. *(단, 동일 OS 사용자 아래 임의 셸 권한 자식의 `nexus.db` 직접 접근을 OS 커널 수준으로 차단하지는 않으므로, 이를 요구하는 환경은 Tier 2를 사용한다.)*
   - **Tier 2 (강한 OS 격리 — 별도 호스트 또는 전용 OS 서비스 계정 `hub` + 격리 `agent`):** 허브 `.nexus/`(`auth.json`, `tls/key.pem`, `nexus.db`, `skills/`, 평가 저장소)가 워커 프로세스에 OS 권한(`EACCES`)으로 차단되는 공식 보안 격리 경계이다.
3. **비루프백 LAN 보호 전송(내장 자동 TLS), 브라우저 신뢰 절차 및 `Secure` 쿠키 정책 (`R11`, `REQ-003 R9`):**
   - **루프백(`127.0.0.1` / `::1`, `up` 기본):** 평문 `http://` / `ws://` 허용, 쿠키는 `HttpOnly; SameSite=Strict`.
   - **비루프백 LAN(`hub` 기본 `0.0.0.0`, `up --host 0.0.0.0`):** `axum-server` + `rustls` + pure-Rust `rcgen`으로 최초 기동 시 외부 인터넷 없이 `.nexus/tls/`에 로컬 CA + LAN SAN 인증서를 자동 생성(또는 사내 PKI `--tls-cert`/`--tls-key` 지정)해 **기본 HTTPS/WSS**로 바인딩하며, 모든 세션 쿠키에 **`Secure; HttpOnly; SameSite=Strict`**를 강제한다.
   - **최초 LAN 브라우저·클라이언트 신뢰 절차 (`REQ-003 R9`, `REQ-004 R7`):**
     - 권장 운영 경로: 이미 브라우저가 신뢰하는 사내 PKI 인증서(`--tls-cert`/`--tls-key`)를 사용한다.
     - 내장 자동 CA(`rcgen`) 최초 부트스트랩: 신뢰 확보 전에는 원격 HTTPS 호출 없이 **허브 호스트 로컬에서** `dot-nexus admin tls export-ca --data-dir .nexus --out ca.pem`을 실행해 공개 `ca.pem`과 SHA-256 지문을 추출하고, 검증된 경로(USB·사내 공유·MDM)로 원격 단말(OS 루트 저장소 또는 브라우저 CA 관리자)에 1회 등록·지문 대조한다. *(이미 신뢰가 확보된 이후의 추가 단말 배포는 원격 관리 API `GET /api/v1/admin/tls/ca.pem` 사용 가능.)* 원격 `agent`/`mcp`/`admin`은 `--tls-ca <ca.pem>` 또는 `--tls-pin <sha256>`으로 검증하며 비루프백 평문 HTTP/WS로는 자격 증명을 송신하지 않는다.
   - **명시적 평문 예외:** WireGuard/Tailscale 등 암호화 오버레이망이나 격리 스위치에서 평문 HTTP를 사용할 때만 서버·클라이언트 양측에 `--allow-insecure-http`를 명시한다(기동 시 위험 경고 출력).
4. **3계층(`Admin` / `Member` / `Worker`) 라우트·채널 권한 매트릭스 (`REQ-004 R3`, `FR-019`):**
   - **공개(`Public`, 무인증):** `GET /`, 정적 UI 자산(`/assets/*`, `/manifest.webmanifest`, `/sw.js`, `/icons/*`), `GET /api/v1/health`, `POST /api/v1/auth/login`, `GET /api/v1/auth/mode`.
   - **`WS /ws/worker` 핸드셰이크 전용:** 장기 `dnx_w_` 또는 워커 전용 `dnx_w_<id>_` (공용·관리 REST 호출 시 `401 ERR_CONNECTION_TOKEN_REQUIRED` / `403`).
   - **워커+휴먼 공용 REST(`/api/v1/rooms` 조회, `/api/v1/rooms/:id/messages`, `/api/v1/files/*`, `/api/v1/locks/*`, `/api/v1/workers/*`, `/api/v1/threads` 조회·작업 갱신·결론, `/api/v1/skills` 읽기, `/api/v1/leaderboard` 읽기):** **유효 Human 세션/토큰(`dnx_h_`)** 또는 **활성 연결 세션 토큰(`dnx_c_`)만** 허용(`--no-auth`에서도 워커 REST는 `dnx_c_` 필수).
   - **Human 공용(`Admin` + `Member` 허용, `Worker` `403 ERR_HUMAN_PRIVILEGE_REQUIRED`):** `WS /ws/ui`, `GET /api/v1/auth/me`, `GET /api/v1/humans/presence`, 방 생성(`POST /api/v1/rooms`), 스레드 생성(`POST /api/v1/rooms/:id/threads`), **본인 평가 행(`evaluator_human_id == current_human_id`)의 등록·수정**(`POST/PUT /api/v1/evaluations`, 타인 평가 덮어쓰기 불가, `REQ-006 R6`), 수동 핸드오프 요청(`POST /api/v1/workers/:id/handoff` — 워커는 현재 방 지휘자일 때만 허용).
   - **Human 소유자 또는 관리자(`Owner | Admin`, `Worker` `403 ERR_HUMAN_PRIVILEGE_REQUIRED`, 비소유 `Member` `403 ERR_FORBIDDEN_NOT_OWNER_OR_ADMIN`):** `Paused(paused_from='planning')` 미션 수동 계획 보정, `/api/v1/threads/:id/{ready-for-approval,approve,resume,moderator}`, **평가 삭제**(`DELETE /api/v1/evaluations/:eval_id` — `Admin`은 타인 평가 삭제만 가능, `REQ-006 R6`).
   - **`Admin` 전용(`/api/v1/admin/*`, `Member` `403 ERR_ADMIN_PRIVILEGE_REQUIRED`, `Worker` `403 ERR_HUMAN_PRIVILEGE_REQUIRED`):** 사용자 계정·토큰 관리(`/admin/humans/*`), 워커 토큰 발급/퇴출/인수 티켓, 방 삭제·예산 변경·지휘자 강제 교체·상시 청취 배치(`/admin/rooms/:id/ambient-workers`), 락 강제 해제·대기자 강제 취소, 전역/방 Kill Switch·Resume, 스킬 등록·수정·삭제·리로드·할당, TLS CA 재조회.
   - **워커 전용(`WS /ws/worker`, `dot-nexus mcp` 툴셋):** 프로토콜 스키마에 Human/Admin 전용 명령을 미노출하며 수신 시 즉시 `403` 반환.
5. **`--no-auth` 모드 규칙 및 위협 모델 경계:**
   - 기동 시 비인증 원격 위험 경고 로그를 출력한다.
   - 네트워크 토큰 검증은 생략하되, (a) `WS /ws/worker` 및 MCP 툴셋은 동일하게 Human/Admin 전용 명령을 미노출·거부하고, (b) Web UI(`POST /api/v1/auth/no-auth-session`, `Sec-Fetch-Site: same-origin` CSRF 방어, 선택적 `display_name`)에는 기본 `local-admin`(`role='admin'`) 세션을 발급하며 `dnx_w_`·`dnx_c_`·`X-Nexus-Client: worker|mcp` 헤더는 `/api/v1/admin/*` 및 Human 전용 경로에서 `403`으로 거부한다.
   - **위협 모델 명시:** `--no-auth`는 개인 신뢰 LAN 전용 예외이다. 네트워크 인증 자체가 꺼져 있으므로 로컬/LAN 셸 접근 권한을 가진 워커가 임의 HTTP 클라이언트로 `Sec-Fetch-Site` 헤더를 위조해 `/api/v1/admin/*`에 직접 접속하는 공격까지 암호학적으로 차단하려면 **기본 모드(개별 토큰 + TLS + Tier 2 격리)**를 사용해야 한다.

## Consequences (결과)

### 긍정적
- 프롬프트 인젝션·오작동 워커가 셸로 허브 API를 직접 호출하더라도 Kill Switch 해제, 락 강제 해제, 스킬 변조, 미션 승인을 수행할 수 없음.
- 기본 모드와 `--no-auth` 모드에서 동일한 권한 미들웨어 구조를 재사용함.

### 부정적 / Trade-off
- 원격 워커 실행 명령에 `dnx_w_...`, Web UI 로그인에 `dnx_h_...`를 구분 입력해야 하므로 `dot-nexus hub`/`up` 기동 배너에 복사 가능한 명령 예시를 명시해야 함.

## 관련 문서
| 항목 | 참조 |
|------|------|
| 관련 Intent | `INT-001` |
| 관련 Milestone | `MS-1`, `MS-2`, `MS-5`, `MS-6` |
| 관련 Requirement / User Story | `FR-001`, `FR-004`, `FR-005`, `FR-010`, `FR-015`, `FR-017`, `NFR-005`, `BR-007`, `US-001`, `US-003`, `US-004`, `US-008`, `US-009` |
| 관련 ADR | `ADR-001`, `ADR-006` |
