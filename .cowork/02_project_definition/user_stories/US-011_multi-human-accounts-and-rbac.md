# US-011: 다중 Human 계정 · 개별 토큰 · 실용 협업형 RBAC 및 접속자 표시

---

## User Story ID
`US-011`

## 관련 Intent
`INT-001`

## 관련 Milestone
`MS-1`

---

## User Story

**As a** 같은 LAN/폐쇄망에서 여러 동료 및 AI 에이전트들과 함께 채팅방에서 협업하려는 개발 팀원(관리자 또는 일반 멤버),
**I want** 각자 발급받은 개별 Human 토큰(`dnx_h_<human_id>_...`)과 표시명으로 로그인해 누가 어떤 메시지를 보내고 승인·평가했는지와 현재 접속 중인 사람을 실시간으로 구분하고, 관리자(`admin`)와 일반 멤버(`member`)의 권한 경계가 안전하게 지켜지게 하고,
**So that** 외부 SSO나 복잡한 사내 계정 시스템 없이도 다수의 사람과 다수의 AI가 한 채팅방에서 책임과 제어권이 명확한 상태로 협업할 수 있다.

---

## Acceptance Criteria

```gherkin
Given 허브에 기본 admin 계정과 추가 발급된 member 계정이 존재할 때
When  다수의 사람이 각자 개별 dnx_h_ 토큰으로 로그인해 같은 채팅방에서 대화·협업하면
Then  모든 메시지·지휘자·미션 승인·평가·접속자 목록이 각 human_id/display_name으로 구분되고 admin/member/worker 3계층 권한 경계가 강제된다.
```

- [ ] AC-1: `admin`이 Web UI 또는 `dot-nexus admin user create`로 `member`/`admin` 계정을 생성·토큰 회전·비활성화(`revoke`)할 수 있으며, `revoke` 또는 `rotate-token` 시 기존 세션과 활성 `WS /ws/ui`가 즉시 무효화된다. SQLite `humans`가 단일 권위 저장소이므로 기본 `admin` 회전·폐기 후 허브를 재기동해도 폐기된 계정이 복원되거나 구 토큰이 다시 허용되지 않는다. 또한 기본 `up`(메모리 전용 `admin`, `token_hash=NULL`) `.nexus/`를 영속 인증 모드(`hub`/`up --save-tokens`)로 전환 기동 시 활성 영속 관리자가 0명이면 해당 활성 `admin`에 한해 영속 토큰을 1회 자동 생성·저장하며, 토큰 해시 커밋과 원문 전달 사이 프로세스가 중단되어도 호스트 로컬 복구 명령(`dot-nexus admin user reset-admin-token --data-dir .nexus`)으로 기존 대화·계정을 보존하고 `revoked` 계정을 재활성화하지 않은 채 관리 접근을 복구할 수 있다(마지막 활성 `admin` 폐기·강등은 `409` 거부, `REQ-006 R3`, `REQ-007 R4`, `REQ-008 R3`).
- [ ] AC-2: 두 명 이상의 사람이 동시 접속해 같은 방에서 채팅하고, `member`가 생성한 미션을 `admin`이 대신 승인하면 메시지 발신자(`sender_id`), 실시간 접속자 목록(`human.presence_updated`), 스레드 생성자(`created_by`) 및 **승인자(`approved_by_human_id`, `approved_by_display_name`, `approved_at`)**가 브로드캐스트와 재접속·재기동 후 조회 모두에서 각 계정별로 정확히 구분 표시된다(`REQ-006 R2`).
- [ ] AC-3: `member`는 방 생성·채팅·파일·스레드 생성·본인 생성 미션의 보정/승인/재개·**본인 평가 행의 등록/수정/삭제**가 가능하고, `admin` 전용 경로(`/api/v1/admin/*` → `403 ERR_ADMIN_PRIVILEGE_REQUIRED`) 및 타인 미션/평가 삭제(`403 ERR_FORBIDDEN_NOT_OWNER_OR_ADMIN`)는 100% 차단되며(`admin`은 타인 평가 삭제만 가능하고 본인 평가만 독립 작성, `REQ-006 R6`), 워커 채널은 모든 Human/Admin 경로에서 `403 ERR_HUMAN_PRIVILEGE_REQUIRED`로 차단된다.

---

## 기술 노트
- 관련 요구사항: `FR-019`, `FR-001`, `FR-002`, `BR-007`, `NFR-005`
- 관련 기능 명세: `FUNC-011`
- 관련 ADR: `ADR-002`

## 우선순위
Must

## 크기 추정
M
