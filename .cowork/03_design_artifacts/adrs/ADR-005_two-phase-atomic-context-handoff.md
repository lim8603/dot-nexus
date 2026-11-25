# ADR-005: 정체성-세션 분리 및 2단계 원자적 컨텍스트 핸드오프 프로토콜

---

## ADR ID
`ADR-005`

## 제목
SQLite 활성 세대 권위 기준 기반 2단계 원자적 컨텍스트 핸드오프 및 `.nexus/` 독립 + `.cowork/` 선택 연계

## 상태
Accepted *(2026-11-25 `FR-009`, `OQ-004`, `BR-002`, `DEC-008` 근거)*

## 날짜
2026-11-25

---

## ADR 필요성 판단
- [x] 운영 영향: 핸드오프 도중 새 세션 초기화 실패 또는 데몬 크래시 시 작업 맥락 유실과 이중 활성 세션(split-brain)을 방지한다.
- [x] 제약: 워커 정체성(`@worker-id`)과 배후 CLI 세션 ID의 생명주기를 분리하고, 로컬 파일(`.nexus/handoffs/`)과 SQLite 상태 간 단일 권위 기준을 고정한다.
- [x] 확장성: `.cowork/` 미사용 일반 프로젝트와 `.cowork/` 프로젝트 모두를 지원한다.

---

## Context (맥락)
장시간 병렬 작업 시 AI CLI 컨텍스트가 포화되면 세션 교체가 필수적이다. 만약 기존 세션 핸들을 먼저 폐기하거나 완료 이벤트를 성급히 게시하면, 새 세션 초기화 실패 시 맥락이 소실되거나 데몬 재기동 시 중복 세대가 생성될 수 있다(`RSK-005`). `FR-009`와 `FUNC-006`은 SQLite 활성 세대를 단일 권위 기준으로 삼아 초기화 성공 확인 후 원자적 세대 전환을 완료할 것을 요구한다.

## Decision Drivers (결정 요인)
- 크래시 일관성: 5단계 커밋 전·후 어느 지점에서 데몬/허브가 죽어도 재시도·재기동 시 단일 활성 세대와 단일 완료 이벤트로 수렴.
- 요약 품질 및 폴백: 필수 5개 섹션 구조화 요약 보장, 기존 세션 초과/오류 시 방 최근 대화 기반 폴백.
- 락·진행 중 턴 보호: `Busy` 상태에서 현재 턴 파손 금지 및 보유 공유 자원 락 유지.

## Options Considered (검토한 옵션)

### Option A: 2단계 상태 머신(`Pending` → 새 세션 부트스트랩 검증 → 단일 트랜잭션 `#N+1 / Completed` 커밋 → 구 핸들 폐기·멱등 게시)
- 장점:
  - 커밋 전 실패 시 SQLite 권위 상태가 `#N (Pending)`으로 남아 저장된 `.nexus/handoffs/<handoff_id>.md`로 안전 재시도 가능.
  - 커밋 후 중단 시 SQLite 권위 상태가 이미 `#N+1 (Completed)`이므로 새 세션 중복 생성 없이 구 핸들 정리 및 `announce_sent` 플래그 기반 멱등 완료 게시만 수행.
  - 고유 `handoff_id`와 `expected_generation` 낙관적 잠금(CAS)으로 중복 `/handoff` 요청을 직렬화.
- 단점: 전환 시점에 허브와 데몬 간 2회 상태 동기화(시작 `Pending` 등록, 완료 `Commit`)가 필요.

### Option B: 데몬 로컬 파일만 보고 즉시 세션 교체 후 완료 통보
- 단점: 데몬 재기동·중복 트리거 시 허브와 데몬 간 세대 불일치 및 이중 완료 메시지 발생 위험.

## Decision (결정)
**Option A**를 채택한다.
1. **트리거 3종:** (a) 작업 경계 리셋(경량 요약 생략 가능), (b) 컨텍스트 임계치 자동 트리거(기본 `80%` 또는 `Exact` 미제공 시 기본 `20`턴), (c) 수동 `/handoff @worker-id` 또는 Web UI 원클릭 버튼.
2. **`Busy` 처리:** 워커가 현재 턴 실행 중이면 `handoff_requested = true`로 예약하고 현재 턴 완료 직후 실행한다(보유 락은 정체성 유지로 그대로 유지되며, 핸드오프 도중 데몬이 보유 락 TTL 하트비트를 자동 연장).
3. **2단계 실행 시퀀스 및 세대 귀속 규칙 (`R4`):**
   - **실행·하트비트 세대 귀속:** 모든 `worker_runs` 행은 디스패치 생성 시점의 `workers.active_generation`을 서버가 `generation` 컬럼에 고정 기록한다. 일반 `run.completed`와 `worker.heartbeat`는 반드시 `(connection_id, conn_epoch, generation)`을 검증하며, **`workers.active_generation == generation AND workers.connection_id == conn_id`**일 때만 활성 `active_session_handle`·`context_pct`·`turn_count_in_gen`을 갱신한다. 구 세대의 지연 `run.completed`는 `worker_runs` 이력 행만 갱신하고 활성 워커 세대 상태는 덮어쓰지 않는다.
   - **Phase 1 (`Pending`):** 기존 세션에 필수 5개 섹션(`Goal`, `Confirmed Decisions`, `Changed Files & State`, `Open Tasks`, `Next Action`) 요약 요청(실패 시 방 최근 30건 메시지 + 직전 스냅샷으로 폴백). 워크트리에 `.cowork/` 디렉터리 존재 시 `.cowork/` 상태 동기화 힌트를 선택 추가(`OQ-004`). 요약문을 `.nexus/handoffs/<worker_id>/<handoff_id>.md`에 atomic write(임시 파일 → rename) 후 허브 SQLite에 `handoffs(status='pending', from_generation=N)` 등록.
   - **Phase 2 (`Bootstrap & Atomic Commit`):** 새 LLM 세션(이전 `session_id` 미전달)에 요약문 + 할당 스킬(`FR-017`) + 최근 방 맥락을 주입해 준비 응답(ACK) 확인 → 성공 시 허브 SQLite 단일 `BEGIN IMMEDIATE` 트랜잭션으로 `workers.active_generation = N+1`, `workers.active_session_handle = new_handle`, `workers.context_pct = 0`, **`workers.turn_count_in_gen = 0`**, **`workers.handoff_requested = 0`**, `handoffs.status = 'completed'`를 원자 커밋(`WHERE worker_id=? AND active_generation=N AND connection_id=?`)하고, **동일 트랜잭션 내에서 `"핸드오프 완료 (세대 #N → #N+1)"` 시스템 메시지 생성 및 `handoffs.announced_at` 기록까지 함께 확정**한다.
   - **Phase 3 (`Cleanup, Idempotent ACK & Recovery`):** 커밋 확인 후 허브가 완료 이벤트를 브로드캐스트하고 데몬은 구 세션 핸들 참조를 폐기한다. 커밋 ACK 유실로 데몬이 동일 `handoff_id`로 `handoff.commit`을 재전송하면 허브가 이미 `status='completed'`임을 확인하고 **멱등하게 `handoff.committed`를 재응답**(중복 전환·중복 공지 0건)한다. 커밋 전 데몬 중단 시 재접속 `worker.registered` 응답에 `pending_handoff` 정보를 반환해 저장된 `.nexus/handoffs/` 요약으로 안전 재시도할 수 있게 하며, 허브 재기동 시 `status='completed' AND announced_at IS NULL` 잔여 레코드가 있으면 1회 멱등 보정한다.
4. **MCP 단독 세션 예외:** 데몬이 관리하지 않는 `mode = 'mcp_only'` 워커에 `/handoff` 호출 시 `409` 안내와 수동 요약 프롬프트 힌트를 반환한다.

## Consequences (결과)

### 긍정적
- 크래시·네트워크 단절·중복 클릭이 겹쳐도 단일 활성 세대와 단일 논리적 완료 메시지로 수렴.
- `.cowork/` 유무에 관계없이 일반 프로젝트와 `.cowork/` 프로젝트 모두 매끄럽게 동작.

### 부정적 / Trade-off
- 핸드오프 1회당 요약 호출 1회 + 새 세션 부트스트랩 1회(총 2턴의 LLM 호출)가 소요됨(작업 경계 리셋은 1회).

## 관련 문서
| 항목 | 참조 |
|------|------|
| 관련 Intent | `INT-001` |
| 관련 Milestone | `MS-3` |
| 관련 Requirement / User Story | `FR-006`, `FR-009`, `FR-017`, `BR-002`, `OQ-004`, `RSK-005`, `US-006` |
| 관련 ADR | `ADR-003` |
