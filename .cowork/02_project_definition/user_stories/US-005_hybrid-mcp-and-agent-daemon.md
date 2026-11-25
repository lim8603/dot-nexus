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
Given 허브에 `dot-nexus-mcp`를 연결한 활성 세션과 유휴 상태의 `dot-nexus-agent`가 등록되어 있을 때
When  방에서 유휴 워커를 `@멘션`하거나 활성 세션이 MCP 툴을 호출하면
Then  유휴 데몬이 CLI 어댑터를 기동해 작업 결과를 방에 게시한 뒤 유휴 복귀하고, MCP 툴 호출 결과가 허브 상태에 즉시 반영된다.
```

- [ ] AC-1: `dot-nexus-mcp`가 `post`, `read_inbox`, `acquire_lock`, `release_lock`, `transfer_leader`, `list_workers` 툴을 정상 제공한다.
- [ ] AC-2: 유휴 상태의 `dot-nexus-agent` 상주 메모리가 20 MB 이하(`NFR-003`)이며, 멘션 수신 시에만 CLI 프로세스를 기동한다.
- [ ] AC-3: CLI 어댑터가 오류나 타임아웃으로 실패해도 데몬이 종료되지 않고 실패 요약을 방에 보고한다.

---

## 기술 노트
- 관련 요구사항: `FR-007`, `FR-008`, `NFR-003`
- 관련 기능 명세: `FUNC-005`
- 미확정 범위: `OQ-001` (MVP CLI 어댑터 범위)

## 우선순위
Must

## 크기 추정
L
