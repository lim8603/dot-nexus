# ADR-006: 통합 스레드 오케스트레이터(`Chat`/`Parallel Ask`/`Debate`/`Mission`) 및 이중 루프 가드레일

---

## ADR ID
`ADR-006`

## 제목
단일 스레드 모델 기반 4대 협업 모드 오케스트레이션 및 방·스레드 이중 루프 가드레일 설계

## 상태
Accepted *(2026-11-25 Human 확정 `D6`, `FR-010`, `FR-014`, `FR-015`, `BR-006`, `BR-008`)*

## 날짜
2026-11-25

---

## ADR 필요성 판단
- [x] 확장성: 일반 채팅, 개별 응답(`F1`), 라운드테이블 토론(`F2`), 자율 미션(`F5`)을 단일 데이터·이벤트 모델로 통합해 `v0.1`→`v0.2` 점진 구현 시 스키마 파괴를 방지한다.
- [x] 보안/운영 영향: 에이전트 간 무한 핑퐁과 자율 미션 장기 루프의 토큰 폭주·무단 변경을 구조적으로 차단한다.

---

## Context (맥락)
`dot-nexus`는 일반 채팅방 내 `@멘션` 협업(`FR-002`, `FR-010`)뿐 아니라 동일 질문 병렬 응답(`FR-014`), 의장 기반 라운드테이블 토론 및 목표 기반 자율 미션(`FR-015`)을 지원해야 한다. 각 모드를 별개 테이블·별개 디스패처로 만들면 메시지 타임라인·권한·Kill Switch가 파편화되고, 반대로 일반 채팅 턴 예산(6턴)을 자율 미션에 그대로 쓰면 복잡한 목표 수행이 불가능하거나 반대로 일반 채팅의 안전 상한이 무너진다.

## Decision Drivers (결정 요인)
- 모델 일관성: 모든 협업 모드가 동일한 `threads` + `messages(thread_id)` + `worker_runs` 모델 위에서 동작.
- 이중 예산 격리: 일반 방 자율 연쇄(기본 `6`턴)와 토론·자율 미션 전용 예산(라운드/턴/시간)을 명확히 분리하되 둘 다 강제 상한 보유.
- 안전 기본값: 자율 미션은 기본 `계획 수립 후 1회 Human 승인` 체크포인트로 의도치 않은 실행을 방지하고, Human Kill Switch는 모든 모드를 일괄 즉시 중단.

## Options Considered (검토한 옵션)

### Option A: 통합 `threads` 상태 머신 + 이중 예산 정책(방 턴 예산 vs 스레드 전용 예산) + Per-Dispatch 차감
- 장점:
  - `threads.kind` 4종(`chat`, `parallel_ask`, `debate`, `mission`)이 동일 메시지·권한·Kill Switch 파이프라인을 공유.
  - `v0.1`에서 `threads` 스키마와 `chat`/`parallel_ask`를 구축하고, `v0.2`에서 스키마 변경 없이 `debate`/`mission` 오케스트레이터와 `mission_tasks`를 그대로 적층 가능.
  - 실제 LLM 호출 1회당 예산 1 차감(Per-Dispatch)으로 Fan-out 토큰 폭주를 정확히 통제.
- 단점: 오케스트레이터 상태 전이(`Planning`→`AwaitingApproval`→`Executing`→`Summarizing`→`Completed`)를 엄격히 설계·테스트해야 함.

### Option B: 토론/자율 미션을 별도 룸 타입 및 별도 메시지 테이블로 분리
- 단점: 채팅방 내 질문 하위에 토론·답변을 자연스럽게 접어보는 UX가 깨지고, 메시지/검색/미디어/Kill Switch 코드가 중복됨.

## Decision (결정)
**Option A**를 채택한다.
1. **방(Room) 단위 자율 루프 가드레일 (`D6`, `BR-006`):**
   - 자기 멘션, 마크다운 코드블록(`` ``` `` / `` ` ``) 및 인용문(`>`) 내 `@worker-id`는 AST/파서 단계에서 자동 디스패치 제외.
   - 방 기본 턴 예산: **`6`턴** (방별 커스텀 `0`..=`50`, `0`=에이전트 간 자율 연쇄 차단).
   - **Per-Dispatch 차감 + Fan-out 상한:** 에이전트 발신 메시지 1건의 최대 자동 Fan-out은 **`4`명**으로 제한하며, 실제 디스패치 건수만큼 방 턴 예산을 1:1 차감한다. 잔여 예산이 멘션 수보다 적으면 멘션 순서대로 잔여분만 디스패치하고 초과분은 차단 후 `"턴 예산 도달 — Human 확인 필요"` 시스템 메시지를 게시한다.
   - Human 새 메시지는 방의 `auto_turn_count`를 `0`으로 리셋하되, 이전 소진으로 차단된 구 대기 작업은 자동 재개하지 않는다.
2. **스레드(`threads`) 4대 모드 정책 (`BR-008`, `R5`, `R6`, `R8`):**
   - `parallel_ask` (`F1`): Human 발신 병렬 질의(방 턴 예산 미차감). `blind_mode = true`(기본) + `status = 'open'`인 동안 `BlindGuard`가 **프롬프트·REST·MCP·워커 WS 전 경로**에서 타 워커의 동일 스레드 답변을 차단한다(Human UI에는 실시간 진행률·도착 답변 표시). 모든 참여 워커가 종결(`responded`/`failed`/`cancelled`)되거나 Human이 조기 종료하면 블라인드가 해제된다.
   - `debate` (`F2`): 기본 `max_rounds = 3`(1..=20), `time_limit_sec = 300`(30..=3600). 정상 종료 시 미리 예약된 결론 슬롯(1회, 타임아웃 `60s`)으로 의장 요약·결론을 생성하며, 의장 오프라인·실패·형식 파싱 오류 시 허브가 결정론적 폴백(또는 원문 마크다운 저장)으로 `conclusion_fallback = 1`과 함께 `Completed` 마감한다.
   - `mission` (`F5`): 기본 `max_turns = 20`, `time_limit_sec = 1800`(60..=14400), `require_plan_approval = true`(기본값, 시작 시 `완전 자율` 토글 가능). **`max_turns` 허용 범위 (`REQ-005 R3`, `REQ-006 R7`):** 승인형(`require_plan_approval = 1`)과 완전 자율(`0`) **모든 미션 공통으로 `3..=100`**(`max_turns < 3` 요청은 `400 ERR_VALIDATION`)을 강제하여, 계획 최소 1턴 + 실행 최소 1턴 + 예약 결론 1턴 구조를 항상 보장한다(`regular_turn_cap = max_turns - 1 >= 2`).
     - **`Planning` 강제 읽기 전용 경계 · 계획 버전 CAS · `Paused` 수동 보정 · 승인자 기록 · 불변 작업 개정(`task_revision`) 귀속 · `mission_task_outcome` 통일 판정 (`R5`, `REQ-003 R1`, `REQ-005 R1, R2`, `REQ-006 R1, R2`, `REQ-007 R1, R2, R3`, `REQ-008 R1, R2`, `REQ-009 R1`):** `Planning` 중 어댑터는 `execution_mode = ReadOnlyPlan`, `worker_runs.mission_phase = 'planning'`(`mission_task_id = NULL`, `mission_task_revision = NULL`, `mission_task_outcome = NULL`)으로 실행되며 허브는 해당 미션 워커의 `acquire_lock`을 차단한다. `supports_readonly_plan == true` 워커만 게이트 `Planning` 디스패치를 허용하며, 비샌드박스 `GenericCommandAdapter` 등 미지원 워커는 디스패치 전 `400 ERR_READONLY_PLAN_UNSUPPORTED`로 거부한다. `mission_tasks` 변경마다 `plan_version += 1` 증가하며, 작업 명시적 재오픈(`done → 비완료`) 또는 비완료 작업의 실행 범위(`title`/`description`/`assignee_worker_id`) 수정 시 해당 작업의 **`task_revision += 1`**을 증가한다(미변경 작업의 `task_revision` 및 완료 상태 작업의 오타 편집은 증가하지 않음). `nexus-plan` 파싱 실패 시 `Completed`가 아닌 **`Paused`(`paused_from_status='planning'`, `ERR_PLAN_PARSE_FAILED`, 타이머 정지)**로 격리한다. `Paused(paused_from='planning')` 중에는 **`Human (Owner | Admin)`만** `POST/PATCH/DELETE /api/v1/threads/:id/tasks`로 하위 작업을 수동 보정(편집마다 `plan_version += 1`, 타이머 정지 유지, 워커 호출 `409 ERR_PLAN_LOCKED`)할 수 있으며, `POST /api/v1/threads/:id/ready-for-approval { "expected_plan_version": N }`으로 해당 버전을 동결해 `AwaitingApproval`로 전환한다. `POST /api/v1/threads/:id/approve`는 `expected_plan_version` CAS 검증 후 액션별로 분기한다(`approve`: 승인자·시각 기록 + `Executing` 타이머 재개; `revise`: 이전 승인 보존 + `Planning` 타이머 재개; `cancel`: 이전 승인 보존 + `Cancelled`). `Executing` 중 배정 작업 실행은 `worker_runs.mission_phase = 'executing'`과 **불변 감사 쌍 `(mission_task_id, mission_task_revision)`**을 기록한다. 데몬 배정 작업 실행의 `run.completed`는 펜스드 `` ```nexus-task-result `` (`{ task_id, task_revision, outcome: "done"|"in_progress"|"blocked", summary_md }`)를 파싱해 서버 **`worker_runs.mission_task_outcome`**(`'done'`/`'in_progress'`/`'blocked'`/`'invalid'`)에 영속 기록한다. **데몬 `run.completed` · REST `PATCH /tasks` · MCP `upsert_mission_task` 세 경로 모두 동일한 단일 완료 판정(`mission_phase='executing'`, `mission_task_id == task_id`, `mission_task_revision == task_revision`, `status == 'succeeded'`, `mission_task_outcome == 'done'`)을 강제**하며, `in_progress`/`blocked`/`invalid`/`NULL` 실행을 REST·MCP에서 완료 근거로 제출하면 **`409 ERR_RUN_OUTCOME_NOT_DONE`**으로 거부한다(구 개정 `409 ERR_STALE_TASK_REVISION`, `running` `409 ERR_RUN_NOT_SUCCEEDED`; 유효 `done`은 `run.completed` 단일 트랜잭션에서 `succeeded`·`mission_task_outcome='done'`·`mission_tasks.status='done'`을 원자 커밋).
   - **상호 배타 종료 판정 · 예약 슬롯 · 동시 만료 우선순위 (`R6`, `REQ-003 R8`, `REQ-004 R2, R5`, `REQ-005 R3`, `REQ-006 R7`):**
     - **공유 일반 턴 상한(`regular_turn_cap`):** 모든 미션(`max_turns >= 3`)에서 `regular_turn_cap = max_turns - 1` (`>= 2`)이며 마지막 1턴을 `Summarizing` 정상 결론 호출용으로 엄격 예약한다. **`Planning`과 `Executing`은 `regular_turn_cap`을 공유하므로 `Planning`이 결론 예약 턴을 소모할 수 없다.**
     - **`Planning` 턴 종료 평가 순서(상호 배타):** ① Kill Switch → `Cancelled` ② `now >= deadline_at` → `TimedOut` ③ `nexus-plan` 파싱 실패/의장 Offline → `Paused(paused_from='planning')` ④ `used_turns >= regular_turn_cap` (계획 완료 여부와 무관하게 실행 가능한 일반 턴 0) → 추가 LLM 호출 0회 + 허브 중간 보고 후 **`BudgetExhausted`** ⑤ 계획 수립 완료 AND `used_turns < regular_turn_cap` → `AwaitingApproval`(`require_plan_approval=1`) 또는 `Executing`(`0`) ⑥ 계획 미완료 AND `used_turns < regular_turn_cap` → 다음 `Planning` 턴.
     - **`Executing` 일반 턴 종료 평가 순서(상호 배타):** ① Kill Switch → `Cancelled` ② `now >= deadline_at` → 추가 호출 0회 + 허브 중간 보고 후 **`TimedOut`** ③ 기한 잔여(`now < deadline_at`) AND 정상 완료 기준 충족(또는 `debate` 마지막 정규 라운드 정상 종료) — **`used_turns == regular_turn_cap` 마지막 일반 턴에서 충족된 경우 포함!** → `Summarizing` 전이(사전 예약 결론 1회 호출, 유효 타임아웃 `min(60s, max(0, deadline_at - now))`, 정상/기한 내 폴백 시 `Completed`) ④ 기한 잔여 AND 정상 완료 미충족 AND `used_turns >= regular_turn_cap` → 추가 LLM 호출 0회 + 허브 중간 보고 후 **`BudgetExhausted`** ⑤ 기한 잔여 AND 정상 완료 미충족 AND `used_turns < regular_turn_cap` → 다음 `Executing` 턴.
     - **`Summarizing` 기한 최우선:** `Summarizing` 진행 중 `now >= deadline_at`에 도달하면 요약 호출을 즉시 취소하고 늦은 응답을 폐기(`ERR_RUN_CANCELLED`, 미저장)한 뒤 허브 중간 보고로 **`TimedOut`** 마감한다.
     - **일시정지 복귀 및 승인 불변식 (`REQ-004 R2`):** `Paused` 진입 시 직전 단계(`paused_from_status: 'planning'|'executing'`)를 기록하고, 재개(`resume`·의장 교체)는 반드시 `paused_from_status`로만 복귀한다. `require_plan_approval = 1` 미션에서 **`Executing`으로 진입하는 모든 경로는 `approved_plan_version IS NOT NULL AND approved_plan_version == plan_version`**을 강제 검증한다. `AwaitingApproval`과 `Paused` 상태에서는 전용 타이머가 정지(`remaining_time_sec` 보존)되며 재개 시 `deadline_at`을 재계산한다.
3. **Kill Switch 최우선 규칙 · `DispatchFence` 송신/취소 단일 직렬화 · 단절 데드맨 타이머 · 재연결 실행 재귀속 (`BR-007`, `R7`, `REQ-003 R6`, `REQ-009 R2`, `REQ-010 R1`):**
   - `Admin` Kill Switch(방 또는 전체 허브) 발동 시 실행 중인 일반·상시 청취 워커 호출과 `Summarizing`을 포함한 해당 범위의 모든 활성 `parallel_ask`/`debate`/`mission` 스레드 실행을 즉시 취소(`Cancelled`)하고 대기 큐 및 디바운스 타이머를 비우며, `Admin` 전용 `Resume` 전까지 일반 메시지로 해제되지 않는다. 모든 워커 실행 시작(`dispatch_start`)과 취소(`kill_switch` / 단일 실행 `timeout`·`thread_cancelled`)는 허브 **`DispatchFence (RwLock)` + 워커별 `WorkerOutboundGate`(단일 FIFO WS 송신 큐)** 단일 직렬화 구간 안에서 DB 상태 전이와 메모리 내 논블로킹 FIFO 적재를 원자적으로 묶어 실행하며, 데몬 측 `cancelled_run_ids` 툼스톤을 이중 방어선으로 유지한다(상세 §4).
   - **단절 중 실행 취소 시한 및 재연결 원자 재귀속 (`R7`, `REQ-003 R6`):** `dot-nexus agent`가 `Busy` 상태로 어댑터를 실행 중일 때 허브 WS가 단절되어 **`disconnect_grace_sec`(기본 `30s`, 설정 `5..=120s`)** 내에 재연결되지 않으면, 데몬이 스스로 `CancellationToken`을 발동해 자식 프로세스 그룹을 강제 종료한다. 유예 시간 내 동일 `instance_id`로 재연결 시 데몬은 `worker.register(active_run_ids)`를 전송하고 조정 완료 전까지 결과 보고·후속 실행을 보류한다. 허브는 단일 `BEGIN IMMEDIATE` 트랜잭션에서 `active_run_ids`를 **`rebound_runs`(새 `connection_id`로 원자 재귀속)** / **`cancelled_run_ids`(즉시 종료 지시)** / **`unknown_run_ids`(즉시 폐기 지시)** 3분류로 응답하며, 이미 `cancelled`로 확정된 `run_id`의 뒤늦은 `run.completed`는 `409 ERR_RUN_CANCELLED`로 거부한다.
4. **방별 상시 청취 · 자율 개입 모드 (`Ambient Listener`, `FR-020`, `MS-5`, `REQ-006 R4, R8`, `REQ-007 R5`, `REQ-008 R4`, `REQ-009 R2`, `REQ-010 R1`):**
   - `Admin`이 방별로 최대 `3`명의 워커를 상시 청취 워커(`room_ambient_workers`)로 배치한다(`enabled`, `listen_worker_messages` 기본 `false`, `debounce_ms` 기본 `1500`, `cooldown_sec` 기본 `15`, `interjection_policy_md`).
   - 방 메인 타임라인(`thread_id IS NULL`)의 메시지만 대상이며, `parallel_ask` 블라인드 등 스레드 내부 메시지는 원천 제외한다.
   - **혼합 디바운스 묶음 분류 · 공용 팬아웃(`messages.auto_fanout_used`) · `worker_runs(queued)` 동시 원자 예약 (`REQ-006 R4`, `REQ-007 R5`, `REQ-008 R4`):**
     - 메시지 게시 시 직접 `@멘션`이 먼저 단일 `BEGIN IMMEDIATE` 트랜잭션에서 예약(워커 발신 시 `k = min(mentions.len(), 4, remaining_budget)`, `messages.auto_fanout_used = k`, `rooms.auto_turn_count += k`, 각 `worker_runs(status='queued')` 동시 생성)되며, 직접 멘션된 워커는 해당 메시지의 상시 청취 후보에서 제외된다.
     - 디바운스 창 중 **Human 메시지**가 도착하면 방 `auto_turn_count = 0`으로 즉시 리셋하고 묶음의 `origin`을 `'human'`으로 갱신한다. 최신 Human 메시지 이후에 **Worker 메시지**가 도착하면 묶음 `origin = 'worker'`와 해당 트리거 메시지 ID `trigger_message_id`를 추적한다.
     - 서로 다른 워커별 `debounce_ms` 타이머가 각각 만료될 때마다 단일 `BEGIN IMMEDIATE` 트랜잭션에서 `enabled=1`·Kill Switch·워커 `idle`·`cooldown_sec` 및 중복 방지(`uq_worker_runs_ambient_dedup` on `(trigger_message_id, worker_id)`)를 검증한다. `origin == 'worker'`이면 `listen_worker_messages = 1` 적격 후보 `eligible`에 대해 `allowed = min(eligible.len(), max(0, 4 - messages.auto_fanout_used), max(0, rooms.turn_budget - rooms.auto_turn_count))`만큼 `worker_id ASC` 순으로 `selected`를 선정하고, **같은 트랜잭션 안에서 선택된 워커별 `worker_runs(trigger_kind='ambient', trigger_message_id=M, status='queued')` 행을 생성함과 동시에 `messages.auto_fanout_used += selected.len()`과 `rooms.auto_turn_count += selected.len()`을 원자 갱신**한다(`origin == 'human'`도 동일하게 `worker_runs(queued)` 행을 생성하되 `auto_turn_count` 미차감).
     - **바쁠 때 온 Human 메시지 (`DEC-022`):** 청취 워커가 다른 실행이나 핸드오프로 바쁜 동안 온 Human 메시지는 버리지 않고 방마다 가장 최근 것 하나를 기억한다. 워커가 한가해지면(방금 개입했다면 쿨다운이 끝나면) 같은 예약 트랜잭션으로 한 번 더 부른다. 그 사이의 워커 메시지는 이 트리거를 대체하지 않으며 `origin='human'`이라 방 예산을 쓰지 않는다. 새 Human 메시지·Kill Switch·청취 해제·워커 단절이면 버린다. 워커 메시지와, 한가하지만 쿨다운 중이던 워커의 메시지는 기존대로 넘긴다.
     - **예약 커밋 후 DB 전이·송신·취소 단일 직렬화 경계 및 실패·재기동 처리 (`REQ-008 R4`, `REQ-009 R2`, `REQ-010 R1`):**
       - **단일 직렬화 펜스(`DispatchFence`, `RwLock`) + 워커별 `WorkerOutboundGate`(단일 FIFO WS 송신 큐) — 데드락 없는 단방향 락 계층(`DispatchFence → WorkerOutboundGate → HubStore`):**
         - `WorkerOutboundGate`의 FIFO 송신 큐 적재는 메모리 내 논블로킹 채널 푸시이며 실제 소켓 I/O는 락 외부의 전용 WS 송신 태스크가 비동기 처리한다. `HubStore`(단일 쓰기 직렬화)는 리프 락으로서 상위 락을 역획득하지 않는다.
         - **`dispatch_start(worker_id, run_id)` 임계 구역:** `DispatchFence.read()` 획득 → `WorkerOutboundGate(worker_id)` 획득 → SQLite `BEGIN IMMEDIATE`에서 `kill_switch == 0` 확인 및 `queued → running` CAS 커밋 → **동일 락을 유지한 채** `WorkerOutboundGate`의 `cancelled_run_ids` 미포함 확인 후 단일 FIFO WS 송신 큐에 `dispatch.request` 적재(채널 닫힘 시 동일 구간에서 `running → failed(ERR_DISPATCH_SEND_FAILED)` 갱신, 자동 재시도 금지) → 락 해제.
         - **`kill_switch(scope)` 임계 구역:** `DispatchFence.write()` 획득(진행 중인 모든 `dispatch_start`의 `CAS + FIFO 적재` 완료 대기 및 신규 `dispatch_start` 진입 차단) → SQLite `BEGIN IMMEDIATE`에서 `kill_switch = 1` 및 범위 내 `queued`/`running` → `cancelled` 커밋 → **동일 `DispatchFence.write()`를 유지한 채** 대상 워커별 `WorkerOutboundGate`에 `cancelled_run_ids` 등록 및 `running` 대상의 `dispatch.cancel`을 동일 단일 FIFO WS 송신 큐에 적재 → 락 해제. *(단일 워커 `timeout`/`thread_cancelled` 취소도 `DispatchFence.read()` + `WorkerOutboundGate(worker_id)` 구간에서 DB 취소 커밋·게이트 등록·`dispatch.cancel` FIFO 적재를 일괄 완료한다.)*
         - **도달 가능한 선형화 2경계 (DB 취소 커밋과 게이트 등록 사이 틈 0건):**
           1. **경계 A (취소 선확정):** `kill_switch`가 `DispatchFence.write()`를 먼저 획득하면 DB 취소 커밋과 `WorkerOutboundGate` 등록이 끝날 때까지 `dispatch_start`의 진입·큐 적재가 원천 차단된다(DB 취소 커밋 직후·게이트 등록 직전에 정지해도 동일). 락 해제 후 `dispatch_start`가 진입하면 DB CAS 실패(`status='cancelled'`) 및 게이트 취소 등록 확인으로 `dispatch.request`를 배제 → **워커 기동 0회, 예약(`worker_runs`)·예산(`auto_fanout_used`/`auto_turn_count`) 각 1건 유지**.
           2. **경계 B (요청 선적재):** `dispatch_start`가 `DispatchFence.read()` + `WorkerOutboundGate`를 먼저 획득하면 `queued → running` CAS와 `dispatch.request` 단일 FIFO 적재가 함께 끝난 뒤 락이 해제된다. 이어서 `kill_switch`가 `DispatchFence.write()`를 획득해 DB `running → cancelled` 커밋과 `dispatch.cancel`을 동일 FIFO 큐에서 `dispatch.request` 뒤에 엄격 순서로 적재 → **워커가 FIFO 순서로 취소(`CancellationToken` + 프로세스 그룹 강제 종료) 수렴, 예약·예산 각 1건 유지**.
       - **데몬 측 이중 방어선 (`cancelled_run_ids` 툼스톤):** `dot-nexus agent`는 연결 단위의 제한 크기 `cancelled_run_ids` 툼스톤 집합(최근 1,024건 / 10분 TTL; 미시작 `dispatch.cancel` 및 `worker.registered.cancelled_run_ids` 적재)을 유지한다. 툼스톤에 등록된 `run_id`의 뒤늦은 `dispatch.request`가 도착하면 자식 프로세스를 기동하지 않고 즉시 폐기(`run.started` 미전송)한다.
       - **전송 실패 · 허브 재기동 · 보수적 단조 예산:** WS 채널 단절 시 해당 `worker_runs`를 `failed`(`ERR_DISPATCH_SEND_FAILED`)로 마감하고 자동 재시도하지 않는다. 커밋 후 허브 크래시·재기동 시 부팅 복구 트랜잭션이 모든 미종결 `worker_runs(status IN ('queued','running'))`를 `cancelled`(`ERR_HUB_RESTARTED`)로 일괄 정리하며 `uq_worker_runs_ambient_dedup`로 중복 호출·중복 차감을 원천 차단한다. 미전송 취소·실패·재기동 시에도 이미 차감된 `auto_fanout_used`/`auto_turn_count`는 보수적 단조 안전 정책에 따라 환불하지 않는다(다음 Human 메시지가 `auto_turn_count = 0`으로 리셋).
   - **실시간 스트림 보류 및 침묵 판정 (`REQ-006 R8`):** `trigger_kind == 'ambient'` 실행은 최종 판정 전까지 `WS /ws/ui`에 `message.stream_delta`를 발행하지 않는다. `run.completed`의 `final_text.trim() == "[[NO_REPLY]]"`이면 채팅 메시지·UI 스트림 노출 0건으로 `worker_runs(trigger_kind='ambient', status='succeeded', suppressed_no_reply=1)` 및 `worker_run.updated`만 기록한다(리더보드 실행 성공률 분모 제외). 그 외 응답은 `message.created`로 원자 게시한다.

## Consequences (결과)

### 긍정적
- 채팅방 타임라인을 어지럽히지 않으면서 4가지 협업 패턴을 단일 UX·단일 데이터 모델로 제공.
- 일반 채팅과 장기 자율 미션 각각의 특성에 맞는 예산·승인·중단 안전망을 확보.

### 부정적 / Trade-off
- `v0.2`(`MS-5`)에서 토론·미션 오케스트레이터의 의장 프로토콜(구조화 출력 파싱 및 폴백) 검증 케이스를 충실히 작성해야 함.

## 관련 문서
| 항목 | 참조 |
|------|------|
| 관련 Intent | `INT-001` |
| 관련 Milestone | `MS-2`, `MS-4`, `MS-5` |
| 관련 Requirement / User Story | `FR-004`, `FR-010`, `FR-014`, `FR-015`, `BR-006`, `BR-007`, `BR-008`, `RSK-002`, `RSK-007`, `US-004`, `US-007`, `US-008` |
| 관련 ADR | `ADR-002`, `ADR-004`, `ADR-005` |
