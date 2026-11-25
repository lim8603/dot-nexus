# ADR-002: 이중 토큰(`dnx_h_` / `dnx_w_`) 및 채널 격리 기반 Human/Worker 권한 경계

---

## ADR ID
`ADR-002`

## 제목
이중 토큰(`human_token` / `worker_token`), Web UI `HttpOnly` 세션 쿠키, 채널·라우트 분리를 통한 Human/Worker 권한 경계 강제

## 상태
Accepted *(2026-11-25 Human 확정 `D2`, `BR-007`, `NFR-005`)*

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
**Option A**를 채택한다.
1. 허브 최초 기동 시 `.nexus/auth.json`(Unix `0600` / Windows 소유자 전용 ACL)에 256-bit 무작위 **Human 토큰(`dnx_h_<base64url>`)**과 **Worker 토큰(`dnx_w_<base64url>`)**을 생성·저장한다(상수 시간 비교 `subtle::ConstantTimeEq`).
2. **라우트·채널 권한 매트릭스:**
   - 공개(`Public`): `GET /`, 정적 UI 자산(`/assets/*`, `/manifest.webmanifest`, `/sw.js`, `/icons/*`), `GET /api/v1/health`, `POST /api/v1/auth/login`, `GET /api/v1/auth/mode`.
   - 워커+휴먼 공용(`/api/v1/rooms/*`, `/api/v1/messages/*`, `/api/v1/files/*`, `/api/v1/locks/*`, `/api/v1/workers/*`, `/api/v1/threads/*`, `/api/v1/skills` 읽기): 유효 Human 세션 쿠키, `Authorization: Bearer dnx_h_...`, 또는 `Authorization: Bearer dnx_w_...` 허용.
   - Human 전용(`/api/v1/admin/*`, `WS /ws/ui`): 유효 Human 세션 쿠키 또는 `Bearer dnx_h_...`만 허용. `dnx_w_...` 전달 시 **`403 Forbidden` (`ERR_HUMAN_PRIVILEGE_REQUIRED`)**.
   - 워커 전용(`WS /ws/worker`, `dot-nexus mcp` 툴셋): `dnx_w_...`(또는 로컬 `up` 내부 바인딩)으로 연결하며, 프로토콜 스키마에 Human 전용 명령을 포함하지 않고 수신 시 즉시 `403` 에러 프레임 반환.
3. **`--no-auth` 모드 규칙 및 위협 모델 경계:**
   - 기동 시 비인증 원격 위험 경고 로그를 출력한다.
   - 네트워크 토큰 검증은 생략하되, (a) `WS /ws/worker` 및 MCP 툴셋은 동일하게 Human 전용 명령을 미노출·거부하고, (b) `/api/v1/admin/*`는 `dnx_w_` 또는 `X-Nexus-Client: worker|mcp` 헤더를 거부(`403`)하며 Web UI 자동 발급 Human 세션 쿠키(`POST /api/v1/auth/no-auth-session`, `Sec-Fetch-Site: same-origin` CSRF 방어) 또는 로컬 `dot-nexus admin` CLI만 허용한다.
   - **위협 모델 명시:** `--no-auth`는 개인 신뢰 LAN 전용 예외이다. 네트워크 인증 자체가 꺼져 있으므로 로컬/LAN 셸 접근 권한을 가진 워커가 임의 HTTP 클라이언트로 `Sec-Fetch-Site` 헤더를 위조해 `/api/v1/admin/*`에 직접 접속하는 공격까지 암호학적으로 차단하려면 **기본 모드(이중 토큰 활성화)**를 사용해야 한다(`BR-007` 워커 공식 채널 차단은 두 모드 모두 100% 유지).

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
