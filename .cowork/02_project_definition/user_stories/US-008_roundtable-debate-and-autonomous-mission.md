# US-008: 라운드테이블 토론 및 자율 미션 오케스트레이션

---

## User Story ID
`US-008`

## 관련 Intent
`INT-001`

## 관련 Milestone
`MS-5`

---

## User Story

**As a** 여러 AI 워커에게 설계 토론이나 목표 달성을 자율적으로 위임하려는 개발자,
**I want** 의장(`Moderator`)·참여 워커·종료 조건(시간/라운드/완료 기준)을 지정해 질문 하위 스레드에서 토론과 최종 요약·결론을 보고받거나, 목표·완료 기준·예산·체크포인트 정책을 부여해 AI 팀이 계획·분담·실행·검증·완료 보고까지 자율 수행하게 하고,
**So that** 사람이 매 턴 중계하지 않고도 다중 AI의 집단 지성으로 의사결정과 목표 달성을 안전하게 완료할 수 있다.

---

## Acceptance Criteria

```gherkin
Given 방에 의장 후보와 참여 워커들이 연결되어 있을 때
When  사용자가 `라운드테이블 토론` 또는 `자율 미션` 스레드를 시작하면
Then  지정된 예산·시간·체크포인트 경계 안에서 토론·실행이 진행되고 질문 하위에 요약·결론 또는 목표 달성 보고가 기록된다.
```

- [ ] AC-1: `debate` 스레드에서 의장·최대 라운드·시간 제한·완료 기준 지정 시 질문 하위 스레드에 토론이 누적되고, 정상 종료 시 사전 예약된 결론 슬롯으로 의장의 구조화 요약·합의/이견·결론 카드가 고정된다(의장 실패·파싱 오류 시 허브 폴백 마감; 단, 마지막 라운드 종료와 기한 만료가 겹치면 추가 호출 없이 `TimedOut` 우선).
- [ ] AC-2: `mission` 스레드에서 승인형·완전 자율 모두 `max_turns < 3`(`400`) 및 강제 읽기 전용 경계(`supports_readonly_plan=true`) 미지원 어댑터의 `Planning`(`400`)이 거부되고, `Planning` 중 파싱 실패·의장 이탈 시 `Paused(paused_from='planning')`로 격리되어 `Human(Owner|Admin)`이 수동 계획 보정(`POST/PATCH/DELETE /tasks`, 편집마다 `plan_version += 1`, 타이머 정지 유지, 워커 `409`) → `ready-for-approval(expected_plan_version)` → `AwaitingApproval` 동결 → `approve(expected_plan_version)` 경로를 따른다. 액션별 분기(`REQ-007 R3`): `action='approve'`만 `approved_plan_version`/`approved_by_human_id`/`approved_at`을 갱신하고 `Executing`으로 전이하며, `revise`는 이전 승인 기록을 보존한 채 `Planning`(타이머 재개)으로, `cancel`은 이전 승인 기록을 보존한 채 `Cancelled`(종결)로 전이한다(워커 `403`, 비소유 `member` `403`, 버전 불일치 `409`, `완전 자율` 토글 시 승인 생략, `REQ-005 R1`, `REQ-006 R2, R7`).
- [ ] AC-3: `Planning`과 `Executing`은 `regular_turn_cap = max_turns - 1` (`>= 2`)을 공유해 `Planning`이 결론 예약 턴을 소모할 수 없고(`Planning` 종료 시 잔여 일반 턴 0이면 `BudgetExhausted` 마감), `Executing` 배정 작업의 데몬 호출은 `nexus-task-result` 결과를 서버 `worker_runs.mission_task_outcome`(`done`/`in_progress`/`blocked`/`invalid`)에 영속 저장해 데몬 `run.completed`·REST·MCP 세 경로가 동일한 판정(`status='succeeded' AND mission_task_outcome='done'`, 미완료·형식 오류 인용 시 `409 ERR_RUN_OUTCOME_NOT_DONE` 거부, `REQ-008 R1, R2`, `REQ-009 R1`)을 적용하며, 마지막 일반 턴(`used_turns == regular_turn_cap`)에서 기한 내 완료 기준을 충족하면 `Summarizing → Completed`, 미충족이면 추가 LLM 호출 0회 + 허브 중간 보고 후 `BudgetExhausted`로 상호 배타 마감한다. `Summarizing` 중 `deadline_at` 도달 시 요약 호출을 취소·폐기 후 `TimedOut` 마감하며, `Admin` Kill Switch 발동 시 `Summarizing` 포함 전 활성 토론·미션이 즉시 취소된다(`BR-007`, `BR-008`, `REQ-005 R3`, `REQ-006 R7`).

---

## 기술 노트
- 관련 요구사항: `FR-015`, `FR-004`, `FR-005`, `FR-009`, `FR-010`, `BR-007`, `BR-008`
- 관련 기능 명세: `FUNC-008`

## 우선순위
Must

## 크기 추정
XL
