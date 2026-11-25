# US-005: MCP 능동 참여 및 상시 대기 에이전트 멘션 호출

---

## User Story ID
`US-005`

## 관련 Intent
`INT-001`

## 관련 Milestone
없음

---

## User Story

**As a** VS Code·CLI의 활성 AI 세션과 원격 유휴 머신의 AI 워커를 함께 쓰는 개발자,
**I want** 작업 중인 세션은 MCP 툴로 허브에 능동 참여하고, 유휴 머신의 경량 데몬은 멘션 시에만 CLI 어댑터를 깨워 작업한 뒤 결과를 보고하게 하고,
**So that** 토큰 낭비와 무한 폴링 없이 이기종 AI CLI와 폐쇄망 로컬 LLM을 하나의 협업 공간으로 통합할 수 있다.

---

## Acceptance Criteria

```gherkin
Given 허브에 공유 토큰으로 인증된 `dot-nexus-mcp` 활성 세션과 유휴 상태의 `dot-nexus-agent`가 등록되어 있을 때
When  방에서 유휴 워커를 `@멘션`하거나 활성 세션이 MCP 툴을 호출하면
Then  유휴 데몬이 CLI 어댑터를 기동해 작업 결과를 방에 게시한 뒤 유휴 복귀하고, MCP 툴 호출 결과가 허브 상태에 즉시 반영된다.
```

- [ ] AC-1: 인증된 `dot-nexus-mcp`가 `post`, `read_inbox`, `acquire_lock`, `renew_lock`, `release_lock`, `list_locks`, `transfer_leader`, `list_workers` 툴을 정상 제공하고 결과가 Web UI에 1초 이내 반영된다.
- [ ] AC-2: 유휴 상태의 `dot-nexus-agent` 상주 메모리가 20 MB 이하(`NFR-003`)이며, 멘션 수신 시에만 CLI 프로세스를 기동한다.
- [ ] AC-3: CLI 어댑터가 오류나 타임아웃으로 실패해도 데몬이 종료되지 않고 실패 요약을 방에 보고한다.
- [ ] AC-4: 폐쇄망(`NFR-002`) 종단 합격 판정은 네트워크 격리 상태에서 브라우저 + 허브·데몬·MCP·범용 어댑터 전 프로세스의 외부 요청 0건과 `US-001`~`US-006` 전체 핵심 시나리오(공통 어댑터 트레이트 기반 범용 어댑터 + 로컬 실행 환경) 100% 통과로 검증하고, Claude Code·Codex·Gemini 3종 어댑터 호환성은 `B1` 스파이크 및 각 실행 환경별로 검증한다.

---

## 기술 노트
- 관련 요구사항: `FR-007`, `FR-008`, `NFR-002`, `NFR-003`, `NFR-005`, `BR-005`, `BR-007`
- 관련 기능 명세: `FUNC-005`
- `OQ-001` 확정(A): Claude Code + Codex + Gemini 3종 + 범용 명령어 어댑터를 공통 트레이트로 설계 (폐쇄망 종단 검증은 범용 어댑터 기준, 벤더 3종 검증 순위는 `B1` 스파이크로 결정)

## 우선순위
Must

## 크기 추정
L
