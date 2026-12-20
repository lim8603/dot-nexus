# Domain Model

> 도메인 모델링 — `dot-nexus`의 바운디드 컨텍스트, 애그리거트, 불변식, 상태 전이 및 서비스 책임 정의

---

## 문서 정보

| 항목 | 내용 |
|---|---|
| 관련 Intent | `INT-001` |
| Bounded Context | Collaboration & Messaging · Thread Orchestration · Worker & Session Lifecycle · Shared Resource Coordination · Access Control & Safety |
| 버전 | v1.9 (Approved — 2026-11-27 Human Design Gate 3 승인; `REQ-010` R1 해소: 허브 `DispatchFence (RwLock)` + `WorkerOutboundGate` 단일 직렬화 구간으로 DB 취소 커밋·게이트 등록·요청 FIFO 적재 순서 보장) |
| 관련 ADR | `ADR-001`~`ADR-006` |

---

## 1. 시스템 아키텍처 개요 및 모듈 의존 경계 (`ADR-001`, `REQ-006 R5`)

`dot-nexus` 허브(`nexus-core`)는 **실용적 헥사고날 모듈러 모놀리스(Pragmatic Hexagonal Modular Monolith)**를 따른다.
- **허용 의존 방향 및 조립 지점 (`AppState`):**
  - `transport`(`http/`, `ws/`) → `service`, `domain`
  - `service`(유스케이스 조율) → `domain`, `ports`(`Clock`, `EventPublisher`), **`infra::store::HubStore`** (SQLite 불변 제약 `CON-001`에 따른 단일 구체 Unit-of-Work 저장소 의존)
  - `infra`(`store/`, `fs/`, `tls/`, `mdns/`) → `domain`, `ports`
  - `domain`(순수 상태 머신·파서·불변식) → *(없음 — 바깥 계층 역참조 및 I/O 의존 금지)*
  - `AppState`가 `HubStore`, `Clock`, `EventPublisher`를 생성·주입해 `service`와 `transport`를 조립한다.
- **`transport` 핸들러에 SQL·도메인 규칙 금지**, SQLite는 유스케이스 단위 원자 `BEGIN IMMEDIATE` 저장소(`HubStore`) + 인메모리 SQLite(`:memory:`) 검증으로 정합성과 간결함을 함께 유지한다.

```mermaid
flowchart LR
    subgraph Clients["클라이언트 & 참여 계층"]
        UI["내장 Web UI / PWA<br/>(다중 Human · Preact)"]
        CLI["Human CLI<br/>(dot-nexus admin)"]
        MCP["MCP Bridge<br/>(dot-nexus mcp / stdio)"]
        AGENT["Agent Daemon<br/>(dot-nexus agent)"]
    end

    subgraph Hub["중앙 허브 (nexus-core / Pragmatic Hexagonal Modular Monolith)"]
        AUTH["Auth & 3-Tier RBAC<br/>(Admin / Member / Worker dnx_c_)"]
        ROOM["Room & Messaging<br/>+ Turn Budget + Ambient"]
        ORCH["Thread Orchestrator<br/>(Parallel / Debate / Mission)"]
        LOCK["Lock & FIFO Coordinator"]
        WREG["Worker Registry<br/>+ Run History + Skills + Eval"]
        STORE[("SQLite WAL (20 Tables)<br/>+ .nexus/ Files")]
    end

    subgraph Adapters["AgentAdapter 5종"]
        A1["ClaudeCodeAdapter"]
        A2["CodexAdapter"]
        A3["GeminiAdapter"]
        A4["OpenAiCompatibleAdapter"]
        A5["GenericCommandAdapter"]
    end

    UI <-->|"HTTP + WS /ws/ui (Admin|Member)"| AUTH
    CLI -->|"HTTP /api/v1/* (Admin|Member)"| AUTH
    MCP <-->|"HTTP + WS /ws/worker (Worker)"| AUTH
    AGENT <-->|"WS /ws/worker + HTTP Files (Worker)"| AUTH

    AUTH --> ROOM & ORCH & LOCK & WREG
    ROOM & ORCH & LOCK & WREG --> STORE
    AGENT --> A1 & A2 & A3 & A4 & A5
```

---

## 2. Ubiquitous Language (공통 어휘)

공통 도메인 용어 22종과 비즈니스 규칙 `BR-001`~`BR-008`의 단일 기준은 [domain_glossary.md](../02_project_definition/domain_glossary.md)를 따른다. 설계 모델에서 직접 매핑되는 핵심 엔티티 어휘는 다음과 같다.

| 용어 | 정의 | 영문 |
|---|---|---|
| 방 | 대화·지휘자·턴 예산·Kill Switch의 기본 협업 단위 | `Room` |
| 스레드 | 질문 루트 메시지 하위에 계층화된 대화·병렬 응답·토론·자율 미션 컨테이너 | `Thread` |
| 미션 하위 작업 | 자율 미션(`mission`) 스레드에서 리드가 분배하고 추적하는 체크리스트 항목 | `MissionTask` |
| 워커 | 고정 정체성(`@worker-id`)으로 식별되는 데몬 또는 MCP 참여 주체 | `Worker` |
| 워커 실행 이력 | 워커의 단일 호출 1회(지시·상태·소요시간·토큰·결과)를 기록하는 단위 | `WorkerRun` |
| 핸드오프 | 워커 정체성을 유지한 채 배후 LLM 세션 세대를 `#N → #N+1`로 원자 교체하는 절차 | `Handoff` |
| 공유 자원 락 / 대기자 | 이름 기반 상호 배제 락과 서버 측 FIFO 대기 큐 항목 | `ResourceLock` / `LockWaiter` |
| 스킬 | `.nexus/skills/<slug>/SKILL.md`에 저장(SQLite SHA-256 고정)되어 워커 프롬프트에 자동 주입되는 지침 | `Skill` |
| 워커 평가 / 리더보드 | Human이 실행·스레드에 부여한 누적 점수(1~5)와 `worker_runs` 객관 지표를 결합한 워커 순위 | `WorkerEvaluation` |
| 락 점유 세대 | 락 획득·승격마다 발급되는 단조 증가 Fencing Token (`lease_id`) | `LockLease` |
| 실행 주체 권한 | `Human`(관리·승인·평가·중단 가능)과 `Worker`(연결 바인딩 협업·실행 전용)의 보안 스코프 | `ActorScope` |

---

## 3. Aggregate 정의

### Aggregate 1: `Room` (Collaboration & Messaging)

**Root Entity:** `Room` (`room_id`)

**구성 요소:**
| 타입 | 이름 | 설명 |
|---|---|---|
| Entity | `Room` | 방 메타데이터, 현재 동적 지휘자(`leader_type`, `leader_id`), 방 턴 예산(`turn_budget`, `auto_turn_count`), 방 Kill Switch 플래그 |
| Entity | `Message` | 단조 증가 `seq_id`, 발신자(`human`/`worker`/`system`, `sender_id = human_id | @worker-id | system`), 선택적 `thread_id`, 마크다운 본문, 파싱된 유효 멘션 목록 |
| Entity | `Attachment` | `.nexus/files/` 로컬 파일 메타데이터(UUID 저장 경로, MIME, 크기, SHA-256, `is_inline_safe`) |
| Entity | `AmbientWorkerBinding` | 방별 상시 청취 워커 설정(`room_id`, `worker_id`, `enabled`, `listen_worker_messages`, `debounce_ms`, `cooldown_sec`, `interjection_policy_md`, 방당 활성 최대 3명, `FR-020`) |
| Value Object | `DynamicLeader` | `(actor_type: Human|Worker|None, actor_id: Option<String>)` |
| Value Object | `RoomTurnGuard` | `(budget: u32, used: u32, max_fanout: u32)` |

**불변식 (Invariants):**
- `BR-001`: 같은 방의 모든 참여자(다중 Human, 연결 워커, MCP)는 동일 `seq_id` 순서의 메시지를 조회한다.
- `BR-003`: 방당 활성 지휘자는 시점당 최대 1명이다. 비지휘자 워커의 `transfer_leader`는 거부된다(`403`). `Admin`은 언제든 강제 지정·교체할 수 있고, 현재 지휘자인 `Member`는 지휘권을 위임할 수 있다.
- `BR-006`: 자기 멘션 및 코드블록/인용문 내 멘션은 자동 디스패치하지 않는다. 방별 상시 청취 워커(`AmbientWorkerBinding`, 방당 활성 최대 `3`명)는 메인 타임라인(`thread_id IS NULL`)만 청취하며, 디바운스·쿨다운·침묵 마커(`[[NO_REPLY]]`, 최종 판정 전 UI 스트림 비노출)·`listen_worker_messages` 기본 OFF를 따른다. 워커 유발 메시지에서는 직접 `@멘션`이 먼저 예약되고 복수 워커의 상시 청취 타이머가 각각 만료될 때마다 단일 `BEGIN IMMEDIATE` 트랜잭션에서 **`worker_runs(queued)` 생성(`uq_worker_runs_ambient_dedup` 중복 방지)**과 `messages.auto_fanout_used`(공용 팬아웃 상한 `4`명)·방 `auto_turn_count`/`turn_budget`(Per-Dispatch, `selected.len()` 차감, `NO_REPLY` 포함)을 동시 커밋한다. 허브는 **`DispatchFence (RwLock)` + 워커별 `WorkerOutboundGate`(단일 FIFO WS 송신 큐)** 단일 직렬화 구간에서 DB 전이와 송신/취소 큐 적재를 원자적으로 묶고 데몬 측 `cancelled_run_ids` 툼스톤을 이중 방어선으로 유지해, 취소 선확정 시 워커 기동 0회·요청 선적재 시 FIFO 순서 취소 수렴을 보장하며 전송 실패·허브 재기동 시 정확히 1건으로 `cancelled`/`failed` 정리하고 보수적 단조 예산을 유지한다(`REQ-006 R4, R8`, `REQ-007 R5`, `REQ-008 R4`, `REQ-009 R2`, `REQ-010 R1`). 디바운스 창 중 Human 도착 시 `auto_turn_count=0` 리셋 및 최신 비시스템 발신자 기준 분류를 적용한다. `auto_turn_count >= turn_budget` 도달 시 진행 중 턴은 완료하되 추가 자율 디스패치 및 해당 방의 미실행 자율 대기 작업을 차단한다. Human 새 메시지는 `auto_turn_count`를 `0`으로 초기화하되 차단된 구 대기 작업은 자동 재개하지 않으며, Kill Switch 활성 중에는 일반 메시지로 해제되지 않는다.
- `NFR-005`: 첨부 파일은 UUID 경로로만 디스크에 저장되어 경로 이탈이 불가능하며, `.html`/`.svg` 등 스크립트 위험 MIME은 `is_inline_safe = false`(`Content-Disposition: attachment`)로 강제한다.

**도메인 이벤트:**
| 이벤트 | 트리거 조건 | 설명 |
|---|---|---|
| `RoomCreated` | 새 방 생성 | 방 목록 갱신 브로드캐스트 |
| `MessagePosted` | 메시지 SQLite 커밋 완료 | 동일 `seq_id`로 Web UI 및 참여 워커 브로드캐스트 (메인 타임라인이면 `AmbientCoordinator` 전달) |
| `LeaderChanged` | `Admin` 강제 지정 또는 현재 지휘자 위임 | 시스템 메시지 게시 및 헤더/워커 카드 왕관 갱신 |
| `TurnBudgetExhausted` | 방 `auto_turn_count >= turn_budget` | 해당 방 추가 자율 디스패치 차단 및 Human 확인 알림 게시 |
| `AmbientConfigUpdated` | `Admin`이 방 상시 청취 워커 설정 변경 | 방별 상시 청취 배지·디바운스 대상 즉시 갱신 |

---

### Aggregate 2: `Thread` (Thread Orchestration)

**Root Entity:** `Thread` (`thread_id`)

**구성 요소:**
| 타입 | 이름 | 설명 |
|---|---|---|
| Entity | `Thread` | `kind`(`chat`/`parallel_ask`/`debate`/`mission`), 상태 머신, 의장(`moderator_id`), 생성자(`created_by = human_id`), **승인자(`approved_by_human_id`, `approved_at`, `REQ-006 R2`)**, 블라인드 옵션, 라운드/턴/시간 상한, 완료 기준, 결론 메시지 링크 |
| Entity | `ThreadParticipant` | 참여 워커 목록, 역할(`participant`/`moderator`), 응답 상태 |
| Entity | `MissionTask` | 자율 미션 하위 작업(`seq`, 제목, 설명, 담당 워커, 상태 `todo`/`in_progress`/`done`/`blocked`/`cancelled`, 결과 메시지 링크, `mission_phase='executing'`·작업 일치가 검증된 `completed_run_id` 기반 불변 완료 스냅샷, `REQ-006 R1`) |
| Value Object | `OrchestrationBudget` | `(max_rounds, current_round, max_turns, used_turns, time_limit_sec, deadline_at)` |

**상태 전이 (`debate` / `mission`):**

```mermaid
stateDiagram-v2
    [*] --> Open: chat / parallel_ask 시작
    [*] --> Planning: debate / mission 시작

    Open --> Completed: parallel_ask 전원 종결 또는 Human(Owner|Admin) 조기 종료
    Open --> Cancelled: Admin Kill Switch

    Planning --> Executing: debate 즉시 진입 / mission 완전 자율 (잔여 일반 턴 > 0)
    Planning --> AwaitingApproval: mission 계획 수립 완료 (기본, 잔여 일반 턴 > 0, 타이머 정지)
    Planning --> Paused: nexus-plan 파싱 실패 / 의장 Offline (타이머 일시정지)
    Planning --> BudgetExhausted: used_turns >= regular_turn_cap (추가 호출 없이 허브 보고)
    Planning --> TimedOut: now >= deadline_at (추가 호출 없이 허브 보고)
    Planning --> Cancelled: Admin Kill Switch

    AwaitingApproval --> Executing: Human(Owner|Admin) plan_version CAS 승인 + approved_by 기록 (타이머 재개)
    AwaitingApproval --> Planning: Human(Owner|Admin) 수정 요청
    AwaitingApproval --> Cancelled: Human(Owner|Admin) 거절 / Admin Kill Switch

    Executing --> Summarizing: 기한 내 정상 완료 / 최종 라운드 (마지막 일반 턴 포함, 예약 슬롯 1회)
    Executing --> AwaitingApproval: 승인 후 범위 변경 요청 (require_plan_approval=1, 이전 승인 기록 보존)
    Executing --> Paused: 의장 Offline / Human(Owner|Admin) 일시정지 (타이머 일시정지)
    Executing --> BudgetExhausted: 기한 내 미완료 AND used_turns >= regular_turn_cap (추가 호출 0회)
    Executing --> TimedOut: now >= deadline_at (동시 만료 시 정상 완료·요약보다 최우선)
    Executing --> Cancelled: Admin Kill Switch

    Paused --> Planning: paused_from=planning 재개 (의장 교체·재시도)
    Paused --> AwaitingApproval: Human(Owner|Admin) 수동 계획 보정 후 ready-for-approval(expected_plan_version)
    Paused --> Executing: paused_from=executing 재개 (approved_plan_version==plan_version 검증)
    Paused --> Cancelled: Human(Owner|Admin) 종료 / Admin Kill Switch

    Summarizing --> Completed: 기한 내 의장 결론 게시 또는 실패·파싱오류 시 허브 폴백 마감
    Summarizing --> TimedOut: 요약 중 deadline_at 도달 (호출 취소·늦은 응답 폐기·허브 보고)
    Summarizing --> Cancelled: Admin Kill Switch
```

**상호 배타 상태 전이 · 예산 예약 · 동시 만료 우선순위 (`R5`, `R6`, `R7`, `REQ-003 R8`, `REQ-004 R2, R5`, `REQ-005 R1, R3`, `REQ-006 R1, R2, R7`):**

> **공유 일반 턴 상한 & 최소 예산 (`REQ-006 R7`):** 모든 미션(`require_plan_approval=0/1` 공통)은 **`max_turns >= 3`** (`3..=100`, 미만 시 `400 ERR_VALIDATION`)을 강제하며, `regular_turn_cap = max_turns - 1` (`>= 2`; 마지막 1턴을 `Summarizing` 정상 결론 슬롯으로 엄격 예약, `Planning`과 `Executing` 공유).
> **종료 판정 우선순위 (상호 배타):** **① Kill Switch(`Cancelled`) > ② 절대 기한(`now >= deadline_at` → `TimedOut`) > ③ 기한 내 정상 완료 조건 충족(`used_turns == regular_turn_cap` 마지막 일반 턴 포함 → `Summarizing → Completed`) > ④ 기한 내 미완료 AND `used_turns >= regular_turn_cap`(`BudgetExhausted`, 추가 LLM 호출 0회)**.
> **승인 불변식 (`REQ-004 R2`, `REQ-005 R1`, `REQ-006 R2`):** `require_plan_approval = 1` 미션에서 `Executing`에 진입하는 모든 경로(`approve`, `Paused` 재개, 의장 교체)는 **`approved_plan_version IS NOT NULL AND approved_plan_version == plan_version`**을 단일 트랜잭션에서 강제하며, 승인 시 **`approved_by_human_id`, `approved_at`**을 함께 영속 기록한다.

| 현재 상태 | 트리거 (상호 배타 조건) | 다음 상태 | 타이머 / 추가 LLM 호출 규칙 |
|---|---|---|---|
| `Planning` | `now >= deadline_at` | `TimedOut` | 추가 LLM 호출 0회, 허브 중간 보고 마감 |
| `Planning` | 기한 내 `nexus-plan` 파싱 실패 / 의장 Offline | `Paused` (`paused_from='planning'`) | 절대 `Completed` 금지; 원문 보존 + `ERR_PLAN_PARSE_FAILED` 경고, 타이머 정지(`remaining_time_sec`) |
| `Planning` | 기한 내 `used_turns >= regular_turn_cap` (계획 완료 여부 무관, 실행 가능 일반 턴 0) | `BudgetExhausted` | `Planning`이 예약 결론 턴을 소모할 수 없음; 추가 LLM 호출 0회, 허브 중간 보고 마감 |
| `Planning` | 기한 내 계획 수립 완료 AND `used_turns < regular_turn_cap` (`require_plan_approval=1`) | `AwaitingApproval` | 전용 타이머 정지(`remaining_time_sec` 저장), 계획 동결(`409 ERR_PLAN_LOCKED`) |
| `Planning` | 기한 내 계획 수립 완료 AND `used_turns < regular_turn_cap` (`require_plan_approval=0`) | `Executing` | 타이머 유지, 승인 생략 즉시 실행 진입 |
| `AwaitingApproval` | `Human(Owner\|Admin)` `approve(expected_plan_version, action='approve')` 일치 | `Executing` | `approved_plan_version = plan_version`, `approved_by_human_id`, `approved_at` 기록, `deadline_at = now + remaining_time_sec` 재개 (`REQ-007 R3`) |
| `AwaitingApproval` | `Human(Owner\|Admin)` `approve(expected_plan_version, action='revise')` 일치 | `Planning` | 이전 `approved_plan_version`/`approved_by_human_id`/`approved_at` 보존, 선택 `note` 게시, `deadline_at = now + remaining_time_sec` 재개 (`REQ-007 R3`) |
| `AwaitingApproval` | `Human(Owner\|Admin)` `approve(expected_plan_version, action='cancel')` 일치 | `Cancelled` | 이전 `approved_plan_version`/`approved_by_human_id`/`approved_at` 보존, 타이머 정지 유지(`deadline_at = NULL`) 종결 (`REQ-007 R3`) |
| `Paused` | `Human(Owner\|Admin)` 수동 계획 보정 (`paused_from='planning'`, `POST/PATCH/DELETE /tasks`) | `Paused` (유지) | 허용 필드(`title`, `description`, `assignee_worker_id`, `seq`, 추가/삭제), 편집마다 `plan_version += 1`, 타이머 정지 유지, 워커 `409 ERR_PLAN_LOCKED` (`REQ-005 R1`) |
| `Paused` | `Human(Owner\|Admin)` `ready-for-approval(expected_plan_version)` (`paused_from='planning'`) | `AwaitingApproval` | `expected_plan_version == plan_version` CAS 검증(`409 ERR_PLAN_VERSION_MISMATCH`), 타이머 정지 유지, 해당 버전 동결 후 표준 `approve` 경로 진입 (`REQ-005 R1`) |
| `Paused` | `Human(Owner\|Admin)` 재개 / 의장 교체 (`paused_from='planning'`) | `Planning` | `Executing` 직행 금지; `deadline_at = now + remaining_time_sec` 재개 |
| `Paused` | `Human(Owner\|Admin)` 재개 / 의장 교체 (`paused_from='executing'`) | `Executing` | `require_plan_approval=1`이면 `approved_plan_version == plan_version` 검증 필수, 타이머 재개 |
| `Executing` | `now >= deadline_at` (완료 기준 충족·최종 라운드와 동시 발생 포함) | `TimedOut` | **시간 상한 최우선** — 예약 요약 호출 없이 진행 중 턴 1건만 완료 후 허브 중간 보고 마감 |
| `Executing` | 기한 내 (`now < deadline_at`) 정상 완료 기준 충족 / `debate` 마지막 정규 라운드 종료 (`used_turns == regular_turn_cap` 마지막 일반 턴 포함) | `Summarizing` | 사전 예약 결론 슬롯 1회 호출, 유효 타임아웃 **`min(60s, max(0, deadline_at - now))`** (`REQ-005 R3`, `REQ-006 R7`) |
| `Executing` | 기한 내 정상 완료 미충족 AND `used_turns >= regular_turn_cap` | `BudgetExhausted` | 추가 LLM 호출 0회, 허브 결정론적 중간 보고 즉시 생성 (`REQ-005 R3`) |
| `Summarizing` | 요약 진행 중 `now >= deadline_at` 도달 | `TimedOut` | 진행 중 요약 호출 즉시 취소, 늦은 응답 폐기(`ERR_RUN_CANCELLED`, 미저장), 허브 중간 보고 마감 |
| `Summarizing` | 기한 내 의장 결론 정상 수신 | `Completed` | `conclusion_message_id` 고정 (`conclusion_fallback=0`) |
| `Summarizing` | 기한 내 예약된 결론 호출의 의장 이탈 · 호출 실패 · `60s` 슬롯 타임아웃 · `nexus-conclude` 파싱 오류 (미션 진입 시 의장이 미접속·MCP 전용이면 호출 없이 슬롯 끝까지 REST·MCP 결론과 데몬 의장 재접속을 기다린 뒤 폴백) | `Completed` | 허브 결정론적 폴백 보고(또는 원문 마크다운 저장) + `conclusion_fallback=1` + 경고 게시 |
| `Open`/`Planning`/`AwaitingApproval`/`Executing`/`Paused`/`Summarizing` | `Admin` Kill Switch | `Cancelled` | 실행 중 호출 취소(단절 시 데몬 최대 `disconnect_grace_sec=30s` 내 자발 종료), 늦은 완료 거부(`ERR_RUN_CANCELLED`) |

**불변식 (Invariants):**
- `FR-014` (`R8`): `parallel_ask` + `blind_mode = 1` + `status = 'open'`인 동안 `BlindGuard`가 프롬프트·REST·MCP·워커 WS 전 경로에서 타 워커의 동일 스레드 답변을 차단한다(Human UI에는 실시간 진행률·도착 답변 표시). 전원 종결 또는 `Human(Owner|Admin)` 조기 종료 시 블라인드 해제.
- `BR-008` (`R5`, `R6`, `REQ-003 R1`, `REQ-005 R1, R2, R3`, `REQ-006 R1, R7`, `REQ-007 R1, R2`, `REQ-008 R1, R2`, `REQ-009 R1`): 게이트 `Planning`은 `supports_readonly_plan == true` 어댑터만 허용하며 미션 락 획득을 차단한다. 작업 재오픈(`done → 비완료`) 또는 비완료 작업의 실행 범위 수정 시 `mission_tasks.task_revision += 1`을 증가한다. 데몬 배정 작업 `run.completed`는 `` ```nexus-task-result `` 파싱 결과를 서버 **`worker_runs.mission_task_outcome`**(`'done'`/`'in_progress'`/`'blocked'`/`'invalid'`)에 영속 기록하며, **데몬 `run.completed` · REST `PATCH /tasks` · MCP `upsert_mission_task` 세 경로 모두 동일한 단일 완료 판정(`mission_phase='executing'`·불변 `(worker_runs.mission_task_id, worker_runs.mission_task_revision) == (task_id, task_revision)`·`worker_runs.status == 'succeeded'`·`worker_runs.mission_task_outcome == 'done'`)을 강제**한다(`in_progress`/`blocked`/`invalid`/`NULL` 제출 시 **`409 ERR_RUN_OUTCOME_NOT_DONE`**, 구 개정 `409 ERR_STALE_TASK_REVISION`, `running` `409 ERR_RUN_NOT_SUCCEEDED` 거부; 유효 `done`은 `run.completed` 단일 트랜잭션에서 원자 커밋; 완료 스냅샷은 오직 해당 `worker_runs`에서만 파생, Human 수동 완료는 워커/모델 집계 제외).
- `BR-007` (`R7`, `R9`, `REQ-006 R2`, `REQ-007 R3`): `AwaitingApproval` 3액션(`approve`/`revise`/`cancel`)·`Paused` 수동 보정·`ready-for-approval`은 `Human(Owner|Admin)`만 가능하며 `action='approve'`만 `approved_by_human_id`/`approved_at`을 갱신한다. 모든 스레드·메시지·결론·실행 참조는 동일 `room_id` 소속을 강제한다.

**도메인 이벤트:**
| 이벤트 | 트리거 조건 | 설명 |
|---|---|---|
| `ThreadCreated` | `parallel_ask`/`debate`/`mission` 시작 | 루트 카드 및 참여 워커 초기 상태 브로드캐스트 |
| `ThreadStateChanged` | 상태 머신 전이(`AwaitingApproval`, `Executing`, `Paused`, `Completed` 등) | UI 배지·승인 배너 갱신 및 시스템 알림 |
| `MissionTasksUpdated` | 리드가 하위 작업 생성/상태 갱신 | 미션 체크리스트 보드 실시간 갱신 |
| `ThreadConcluded` | 의장이 결론 메시지 게시 | `conclusion_message_id` 고정 및 메인 타임라인 카드 요약 표시 |

---

### Aggregate 3: `Worker` (Worker & Session Lifecycle)

**Root Entity:** `Worker` (`worker_id`, 예: `claude-desk`)

**구성 요소:**
| 타입 | 이름 | 설명 |
|---|---|---|
| Entity | `Worker` | 고정 정체성, 모드(`daemon`/`mcp_only`), 어댑터, 현재 `model_id`, `supports_readonly_plan`, 호스트/OS, 워크트리, 연결 상태(`idle`/`busy`/`offline`), `instance_id`, `connection_id`, `conn_epoch`, 선택적 전용 토큰 해시, 권위 활성 세대(`active_generation`, `active_session_handle`), `context_pct`, `context_metric_kind` |
| Entity | `WorkerRun` | 개별 실행 이력(`run_id`, 귀속 `generation`, `connection_id`, 실행 당시 불변 스냅샷 `adapter_kind`·`model_id`, 트리거 종류, 미션 `mission_phase`·`mission_task_id`·`mission_task_revision`·**`mission_task_outcome`**, `suppressed_no_reply`, 발신 주체, 방/스레드/지시/결과 메시지 링크, 상태, 소요시간, 토큰, 오류) |
| Entity | `Handoff` | 2단계 핸드오프 상태(`handoff_id`, `from_generation`, `to_generation`, `status: pending|completed|failed`, 요약 파일 경로, `cowork_linked`, `announced_at`) |
| Entity | `Skill` & `WorkerSkill` | `.nexus/skills/<slug>/SKILL.md` SQLite SHA-256 고정 메타데이터와 워커별 할당 매핑(우선순위 포함) |
| Entity | `WorkerEvaluation` | Human(`admin`/`member`)이 종결 실행(`target_kind='run'`) 또는 종결 스레드 참여 워커(`target_kind='thread'`)에 평가자 본인(`evaluator_human_id`) 행으로 기록한 평가(`score 1..5`, 불변 `adapter_kind`·`model_id` 스냅샷, `dimensions_json`, `comment`) (`FR-018`, `FR-019`, `REQ-006 R6`) |

**불변식 (Invariants):**
- `D7` / `R2` / `REQ-003 R5, R6`: 이미 활성 연결(`status != offline`) 중인 `@worker-id`에 다른 `instance_id`가 등록을 시도하면 기본 `409 Conflict`로 거부한다. 동일 `instance_id` 유예 시간(`30s`) 내 재접속 시 허브는 단일 트랜잭션에서 `active_run_ids`를 `rebound_runs`(새 `connection_id` 원자 재귀속) / `cancelled_run_ids` / `unknown_run_ids`로 분류·동기화하며, 데몬은 조정 완료 전까지 결과 보고·후속 실행을 보류한다. 타 프로세스 인수는 `Admin`의 사전 `kick` 또는 1회성 인수 티켓(`dnx_t_`)이 있을 때만 허용하며 교체 시 `conn_epoch += 1`·기존 `dnx_c_` 폐기로 구 연결 지연 프레임을 즉시 거부한다(`ERR_STALE_CONNECTION`).
- `BR-002` / `ADR-005` / `R4`: 워커의 활성 세션 권위 기준은 SQLite의 `(active_generation, active_session_handle)`이다. `run.completed`와 `worker.heartbeat`는 `generation == active_generation AND connection_id` 일치 시에만 활성 세대 상태를 갱신한다. 핸드오프 커밋은 `turn_count_in_gen = 0`, `handoff_requested = 0`, 완료 공지를 단일 트랜잭션으로 원자 처리한다.
- `FR-017` / `R1` / `RSK-008` / `REQ-006 R6`: 스킬 단건 최대 `32 KiB`, 워커당 합산 최대 `64 KiB`이며 SQLite `sha256`과 불일치하는 변조 파일은 로드를 거부한다. 스킬 변경·할당은 `Admin` 전용이며 평가 등록·수정은 작성자 본인 행(`evaluator_human_id`), 삭제는 작성자 본인 또는 `Admin`만 가능하다(`BR-007`).

**도메인 이벤트:**
| 이벤트 | 트리거 조건 | 설명 |
|---|---|---|
| `WorkerPresenceChanged` | 등록·하트비트·상태 전환·단절 | 3초 이내 Web UI 워커 패널 반영 |
| `WorkerRunUpdated` | 실행 큐 적재·시작·스트리밍·완료·실패·취소 | 업무 이력 드로어 및 스레드 카드 실시간 갱신 |
| `HandoffCompleted` | SQLite `#N → #N+1` 커밋 후 1회 멱등 게시 | 컨텍스트 % 초기화 및 방 시스템 메시지 |
| `WorkerSkillsUpdated` | `Admin`이 워커 스킬 할당 변경 | 대상 데몬에 최신 스킬 페이로드 즉시 동기화 |

---

### Aggregate 4: `ResourceLock` (Shared Resource Coordination)

**Root Entity:** `ResourceLock` (`resource_name`, 예: `docker`)

**구성 요소:**
| 타입 | 이름 | 설명 |
|---|---|---|
| Entity | `ResourceLock` | 자원명, 소유자 워커 ID, `owner_connection_id`, 단조 증가 Fencing Token(`lease_id`), 사유, TTL(`10`~`3600s`), 획득·만료 시각 |
| Entity | `LockWaiter` | 단조 증가 `seq`, 대기자 워커 ID, `connection_id`, 요청 TTL, 대기 만료 시각 |

**불변식 (Invariants):**
- `BR-004` / `ADR-004` / `R3`: 자원당 활성 소유자는 최대 1명이며 모든 즉시 획득·FIFO 승격마다 단조 증가 `lease_id`를 발급한다. `renew`/`release`는 서버 인증 `authenticated_worker_id`와 `lease_id` 일치를 단일 트랜잭션에서 검증하여 만료된 구 점유의 지연 요청을 차단한다(`409 ERR_STALE_LEASE`).
- 활성 선두 대기자가 존재할 때 신규 `acquire_lock` 요청은 승격을 추월할 수 없고 반드시 큐 말미에 등록된다.
- 해제·TTL 만료·`Admin` 강제 해제 시 단일 `BEGIN IMMEDIATE` 트랜잭션 안에서 선두 활성 대기자를 즉시 다음 소유자로 승격시킨다.
- 동일 소유자의 중복 `acquire`는 TTL 멱등 갱신, 동일 대기자의 중복 `acquire`는 기존 순번을 유지한다.
- 비소유자의 `release`/`renew`, `Member`·워커 채널의 `force_release`는 `403`으로 거부한다.
- 연결 단절(`connection_id` 종료/하트비트 15초 타임아웃) 또는 허브 재기동 시 만료 락과 고아 대기자는 즉시 정리한다(`NFR-006`).

**도메인 이벤트:**
| 이벤트 | 트리거 조건 | 설명 |
|---|---|---|
| `LockAcquired` | 즉시 획득 또는 FIFO 자동 승격 | 소유자 및 만료 시각 브로드캐스트, 승격 대상 워커/MCP에 `lock.promoted` 통지 |
| `LockQueued` | 경합으로 FIFO 대기열 등록 | 대기 순번·현재 소유자 정보 브로드캐스트 |
| `LockReleased` | 정상 반납 · TTL 만료 · `Admin` 강제 해제 | 락 패널 및 시스템 이벤트 갱신 |

---

### Aggregate 5: `AccessControl` (Access Control & Safety)

**Root Entity:** `HubSafetyState` (싱글톤)

**구성 요소:**
| 타입 | 이름 | 설명 |
|---|---|---|
| Entity | `HumanAccount` | 개별 사람 계정(`human_id`, `display_name`, `role: Admin|Member`, `token_hash`, `is_active`, `revoked_at`, `FR-019`) |
| Entity | `HumanSession` | `HttpOnly` 세션 쿠키 ID, 소유 `human_id`, 만료 시각, `--no-auth` 자동 발급 여부 |
| Value Object | `HumanPresence` | 활성 `WS /ws/ui` 접속자 `(human_id, display_name, role, active_room_id)` |
| Value Object | `AuthConfig` | `auth_enabled: bool`, `worker_token_hash`, `ephemeral_admin_token_hash?` |
| Entity | `KillSwitchState` | 허브 전역 Kill Switch 및 방별 Kill Switch 플래그 |

**불변식 (Invariants):**
- `BR-007` / `ADR-002` / `FR-019`: 기본 모드에서 공개 화이트리스트 외 미인증 요청은 100% 차단(`401`/WS 거부). 3계층 권한 경계(`Admin` / `Member` / `Worker`)를 강제하며 기본/`--no-auth` 모드 모두에서 워커 채널은 Human/Admin 제어 명령을 실행할 수 없다(`403`). 마지막 활성 `admin` 계정의 폐기·강등은 거부한다(`409 ERR_LAST_ADMIN_PROTECTED`). `revoke`/`rotate-token` 시 해당 계정의 기존 세션 및 활성 `WS /ws/ui`를 즉시 종료한다.
- `BR-006`: Kill Switch 활성 중에는 일반 채팅 메시지로 해제되지 않으며, 오직 `Admin` 스코프의 명시적 `Resume`으로만 해제된다.

---

## 4. 컨텍스트 간 관계

| 관계 | Upstream | Downstream | 패턴 |
|---|---|---|---|
| 권한 게이트 | `AccessControl` | 모든 컨텍스트 | Gatekeeper / Middleware (인증·3계층 RBAC 검증 후 진입) |
| 메시지 → 디스패치 | `Collaboration & Messaging` | `Thread Orchestration`, `Worker & Session Lifecycle` | Domain Event (`MessagePosted` → 멘션·상시 청취·스레드 디스패치) |
| 스레드 → 워커 실행 | `Thread Orchestration` | `Worker & Session Lifecycle` | Published Language (`DispatchJob` 생성 → `WorkerRun` 추적) |
| 연결 단절 → 락/스레드 정리 | `Worker & Session Lifecycle` | `Shared Resource Coordination`, `Thread Orchestration` | Event-Driven (`WorkerDisconnected` → 고아 큐 제거, 의장 이탈 시 `Paused`) |
| Kill Switch → 전역 취소 | `AccessControl` | `Collaboration`, `Thread Orchestration`, `Worker` | Command Broadcast (실행 중 일반·상시·스레드 어댑터 취소 + 대기/디바운스 큐 비움) |

---

## 5. 도메인 서비스

| 서비스 | 책임 | 입력 | 출력 |
|---|---|---|---|
| `MentionParser` | 마크다운 AST/스캐너로 코드블록(`` ``` ``/`` ` ``)·인용문(`>`)을 제외한 유효 `@worker-id` 추출 및 자기 멘션 필터링 | `body_md`, `sender_id`, 등록 워커 목록 | `Vec<WorkerId>` |
| `TurnBudgetGuard` | 방 단위 `auto_turn_count` 검증·Per-Dispatch 차감·Fan-out 상한(`4`) 적용 및 Human 메시지 리셋 | `room_id`, `sender_type`, 대상 워커 목록 | `Allowed(Vec<WorkerId>)` + `Blocked(Vec<WorkerId>)` |
| `AmbientCoordinator` | 방별 상시 청취 워커(`room_ambient_workers`, 방당 최대 3명) 대상 선별, 혼합 디바운스 분류·만료 시점 단일 트랜잭션 `worker_runs(queued)` 동시 생성(`uq_worker_runs_ambient_dedup`), 직접 멘션 공용 팬아웃(`messages.auto_fanout_used` 상한 `4`)·실선택(`selected.len()`) 차감, 허브 **`DispatchFence (RwLock)` + `WorkerOutboundGate` 단일 직렬화 구간**·데몬 `cancelled_run_ids` 툼스톤 기반 취소 선확정/요청 선적재/실패/재기동 정리, 실시간 스트림 보류 및 `[[NO_REPLY]]` 침묵 억제·`BlindGuard` 스레드 제외 (`FR-020`, `REQ-006 R4, R8`, `REQ-007 R5`, `REQ-008 R4`, `REQ-009 R2`, `REQ-010 R1`) | `MessagePosted`, `Clock` | `Vec<AmbientDispatchCommand>` / `SuppressedRun` |
| `LockCoordinator` | 단일 `BEGIN IMMEDIATE` 트랜잭션으로 락 획득·갱신·해제·강제 해제·만료 스윕·FIFO 승격·부팅 복구 수행 | `LockCommand` | `LockOutcome` + `Notify` 트리거 |
| `ThreadOrchestrator` | `parallel_ask`(블라인드 컨텍스트 필터), `debate`(라운드·타이머·의장 결론), `mission`(계획→`Paused` 보정→승인 게이트→실행→`worker_runs.mission_task_outcome == 'done'` 3경로 완료 판정 단일화→상호 배타 종료 판정) 상태 머신 구동 | `ThreadEvent`, `TimerTick`, `HumanApproval` | `Vec<DispatchCommand>` + `ThreadStateChanged` |
| `HandoffCoordinator` | 2단계 핸드오프 상태 검증(CAS), `.nexus/` 요약 저장 및 `.cowork/` 감지 힌트 조합, 재기동 미게시 완료 보정 | `HandoffTrigger`, `Worker` | `HandoffCommand` / `AtomicCommitResult` |
| `SkillInjector` | `.nexus/skills/` SQLite `sha256` 무결성 검증, 크기 상한(`32 KiB`/`64 KiB`) 검증, 워커별 우선순위 순 스킬 프롬프트 블록 조합 | `worker_id` | `CompiledSkillPrompt` |
| `BlindGuard` | `parallel_ask` 블라인드(`open`) 스레드에 대해 프롬프트·REST·MCP·워커 WS 전 경로에서 타 워커 답변 필터링 (`R8`) | `ActorScope`, `thread_id`, `Vec<Message>` | `Vec<Message>` |
| `EvaluationService` | 다중 평가자(`evaluator_human_id`) 평가 `UPSERT`, `mission_task_outcome == 'done'`·`task_revision` 검증된 `completed_run_id` 미션 완료 귀속 및 신뢰 가중 평균(Bayesian average) + `worker_runs` 객관 지표(`handoff`/`NO_REPLY` 제외) 결합 리더보드 집계 (`FR-018`, `REQ-009 R1`) | `EvaluationCommand` / `LeaderboardQuery` | `Evaluation` / `Vec<WorkerRank>` |

---

## 6. 가정 (Assumptions)

| ID | 가정 | 영향 |
|---|---|---|
| `ASM-001` | 모든 참여 머신은 동일 LAN/Tailscale 망에서 허브 HTTP/WS 포트에 직접 도달 가능하다. | 중앙 허브 토폴로지 전제 |
| `ASM-002` | 어댑터 대상 CLI 또는 로컬 LLM 엔드포인트는 비대화형 단발 실행 및 `resume` 또는 히스토리 주입을 지원한다. | `AgentAdapter` 공통 추상화 전제 |
| `ASM-003` | 컨텍스트 %를 정량 제공하지 않는 CLI는 누적 바이트·턴 기반 추정치(`Estimated`)로 자동 핸드오프를 트리거할 수 있다. | 벤더 비종속 핸드오프 보장 |

---

## 7. 미확정 사항 (Open Questions)

| ID | 항목 | 질문 | 상태 |
|---|---|---|---|
| 없음 | 모든 핵심 도메인 결정 확정 완료 | `D1`~`D7` 및 `F1`~`F5` 확정 반영 (`T1` 미설치 CLI 실측은 이월 백로그 관리) | Resolved |

---

## 8. 관련 근거 / 출처 (Evidence & Sources)

| ID | 근거 | 출처 문서/대화 | 비고 |
|---|---|---|---|
| `SRC-001` | `requirement_spec.md` v0.3, `domain_glossary.md` v0.3, `functional_spec.md` v0.3 | `.cowork/02_project_definition/` | `FR-001`~`FR-017`, `BR-001`~`BR-008` |
| `SRC-002` | `ADR-001`~`ADR-006` 및 `B1` CLI 실측 결과 | `.cowork/03_design_artifacts/adrs/`, `knowledge_base.md` | 2026-11-25 확정 |
