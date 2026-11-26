# US-010: 참여 AI 워커 평가 누적 및 순위(리더보드) 조회

---

## User Story ID
`US-010`

## 관련 Intent
`INT-001`

## 관련 Milestone
`MS-6`

---

## User Story

**As a** 여러 AI 워커와 모델에게 자율 업무와 토론을 맡겨 운영하는 개발자,
**I want** 완료된 워커 실행이나 스레드·미션 결과에 따라 참여한 AI 워커별로 점수와 한 줄 평을 누적 기록하고, 객관 실행 지표와 결합된 순위(리더보드)를 조회하고,
**So that** 어떤 AI 모델·워커·스킬 조합이 실제 업무에서 가장 높은 성과를 내는지 데이터 기반으로 파악하고 역할 배정에 반영할 수 있다.

---

## Acceptance Criteria

```gherkin
Given 워커가 일반 지시·개별 응답·토론·자율 미션을 수행한 뒤
When  Human이 해당 실행 또는 스레드의 참여 워커에 점수(1~5점)와 코멘트를 기록하면
Then  평가가 누적·갱신되어 객관 실행 지표(완료율·소요시간)와 결합된 리더보드 순위에 즉시 반영된다.
```

- [ ] AC-1: Human(`admin`/`member`)이 `target_kind='run'`(`run_id`) 또는 `target_kind='thread'`(`thread_id`+참여 `worker_id`)의 종결 대상에 **본인(`evaluator_human_id`) 평가 행**으로 1~5점 평가를 등록·수정하고, 작성자 본인 또는 `admin`이 `eval_id`로 삭제(`Admin`은 타인 평가 덮어쓰기 불가, 삭제만 허용, `REQ-006 R6`)하면, 원본 단위별 선집계(CTE)로 계산된 신뢰 가중 평균(Bayesian `m=3.0, C=3`), 단순 평균, 누적 총점, 실행 성공률(`succeeded / terminal`, `handoff` 및 `suppressed_no_reply=1` 제외), 평균 소요시간, 미션 작업 완료 수가 리더보드에 즉시 반영된다.
- [ ] AC-2: 한 미션에서 `model-A`가 작업 X(`task_revision=1`)를, `model-B`가 작업 Y를 실행(`mission_phase='executing'`, 불변 `(mission_task_id, mission_task_revision)` 및 서버 저장 `mission_task_outcome` 기록 — 작업 X를 삭제·재생성하거나 재오픈·범위 변경(`task_revision += 1`)해 v2를 승인해도 구 `task_revision=1`의 성공 실행·지연 완료는 실행 이력에만 남고 새 완료로 승격 불가 `409 ERR_STALE_TASK_REVISION`, 미변경 작업의 기존 실행은 유지, `REQ-007 R1`, `REQ-008 R1`)한 뒤, 작업 `done` 전이(데몬 `run.completed` · REST · MCP 전 경로 동일)는 **오직 `worker_runs.status == 'succeeded' AND worker_runs.mission_task_outcome == 'done'`** AND `(mission_task_id, mission_task_revision) == (task_id, task_revision)`이 일치하는 실행만 허용한다(`blocked`/`in_progress`/`invalid` 실행을 의장이 REST/MCP에서 완료 근거로 제출하면 `409 ERR_RUN_OUTCOME_NOT_DONE` 거부, `running` 조기 완료 `409 ERR_RUN_NOT_SUCCEEDED`, `REQ-008 R2`, `REQ-009 R1`). Human 수동 완료 집계 제외·명시적 재오픈 시 5개 완료 컬럼 초기화+`task_revision += 1`·완료 작업 설명 편집/무실행 스레드 재평가 시 불변 모델 스냅샷 보존·다중 평가자 독립 합산·동일 평가자 재평가 단일 행 수렴·`bayesian` 동률 결정론적 정렬이 정확히 동작한다.
- [ ] AC-3: 진행 중 대상(`409`), 스레드 미참여 워커(`400`), ID 누락/동시 지정(`400`), 타인 평가 삭제(`member` `403`), 워커 채널 평가 조작(`403`, 기본/`--no-auth` 공통)이 차단되며, Tier 2 분리 환경에서는 워커 프로세스의 평가 저장소(`nexus.db`) 직접 OS 파일 접근이 거부된다(`BR-007`, `NFR-005`).

---

## 기술 노트
- 관련 요구사항: `FR-018`, `FR-016`, `FR-011`, `BR-007`
- 관련 기능 명세: `FUNC-010`

## 우선순위
Must

## 크기 추정
M
