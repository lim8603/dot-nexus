# Data Model

> 데이터 구조 및 저장소 설계 — 내장 SQLite(WAL) 스키마, `.nexus/` 파일 레이아웃 및 마이그레이션 전략

---

## 문서 정보

| 항목 | 내용 |
|---|---|
| 관련 Intent | `INT-001` |
| 저장소 유형 | RDBMS (Embedded SQLite WAL) + 로컬 파일시스템 (`.nexus/`) |
| 기술 스택 | `rusqlite` (`bundled`), SQLite 3.x |
| 버전 | v1.8 (Approved — 2026-11-27 Human Design Gate 3 승인; `REQ-009` R1~R2 보완: `worker_runs.mission_task_outcome` 컬럼·CHECK 추가 및 완료 판정 3경로 단일화) |
| 관련 ADR | `ADR-001`, `ADR-002`, `ADR-004`, `ADR-005`, `ADR-006` |

---

## 0. SQLite 런타임 구성 및 동시성 모델

- **필수 PRAGMA (커넥션 초기화 시 적용):**
  - `PRAGMA journal_mode = WAL;` — 읽기·쓰기 병행 및 크래시 복구 보장(`NFR-006`).
  - `PRAGMA synchronous = FULL;` — 전원 차단/OS 크래시 시 커밋 데이터 무손실 보장(`NFR-006`).
  - `PRAGMA foreign_keys = ON;` — 참조 무결성 강제.
  - `PRAGMA busy_timeout = 5000;` — 단기 잠금 경합 완화.
- **단일 쓰기 직렬화(Single-Writer Channel):**
  - 모든 쓰기 트랜잭션(특히 락/FIFO 승격 `ADR-004`, 핸드오프 세대 전환 `ADR-005`, 메시지 `seq_id` 할당)은 전용 쓰기 커넥션의 `BEGIN IMMEDIATE` 트랜잭션으로 직렬 실행하여 `SQLITE_BUSY` 실패와 레이스 컨디션을 원천 차단한다.
  - 조회 쿼리는 별도 읽기 커넥션 풀(WAL 동시 읽기)로 처리해 Web UI와 워커 읽기가 쓰기를 지연시키지 않도록 한다.

---

## 1. 엔티티 스키마 (SQLite)

### 1.1 `schema_migrations`
| 필드 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `version` | `INTEGER` | `PK` | 스키마 마이그레이션 버전 번호 |
| `name` | `TEXT` | `NOT NULL` | 마이그레이션 이름 |
| `applied_at` | `TEXT` | `NOT NULL` | 적용 시각 (ISO-8601 UTC) |

### 1.2 `hub_state` (싱글톤)
| 필드 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `id` | `INTEGER` | `PK CHECK (id = 1)` | 싱글톤 보장 키 |
| `global_kill_switch` | `INTEGER` | `NOT NULL DEFAULT 0 CHECK (global_kill_switch IN (0,1))` | 허브 전역 Kill Switch 활성 여부 |
| `kill_reason` | `TEXT` | `NULL` | 전역 중단 사유 |
| `next_lease_id` | `INTEGER` | `NOT NULL DEFAULT 1 CHECK (next_lease_id >= 1)` | 락 점유 세대(Fencing Token) 단조 증가 카운터 (`R3`) |
| `kill_switch_revision` | `INTEGER` | `NOT NULL DEFAULT 0 CHECK (kill_switch_revision >= 0)` | Kill Switch(전역/방별 중단·재개) 커밋 단조 리비전 — REST·WS `kill_switch.updated`·`snapshot.init` 양방향 순서 보장 (`v6`, `REQ-044 R2`) |
| `lock_revision` | `INTEGER` | `NOT NULL DEFAULT 0 CHECK (lock_revision >= 0)` | 공유 자원 락·FIFO 대기열 변경 커밋 단조 리비전 — REST `GET /locks`·WS `lock.updated`·`snapshot.init` 양방향 순서 보장 (`v7`, `REQ-045 R2`) |
| `updated_at` | `TEXT` | `NOT NULL` | 마지막 갱신 시각 |

### 1.3 `rooms`
| 필드 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `room_id` | `TEXT` | `PK` | 방 ID (UUID v7 또는 `#general`용 고정 ID `general`) |
| `name` | `TEXT` | `NOT NULL UNIQUE` | 방 이름 (소문자 슬러그, 예: `general`, `dot-probe`) |
| `description` | `TEXT` | `NOT NULL DEFAULT ''` | 방 설명 |
| `leader_type` | `TEXT` | `NOT NULL DEFAULT 'none' CHECK (leader_type IN ('none','human','worker'))` | 현재 지휘자 유형 (`BR-003`) |
| `leader_id` | `TEXT` | `NULL` | 지휘자 ID (`humans.human_id` 또는 `@worker-id`) |
| `turn_budget` | `INTEGER` | `NOT NULL DEFAULT 6 CHECK (turn_budget BETWEEN 0 AND 50)` | 방 단위 자율 턴 예산 상한 (`D6`, `BR-006`) |
| `auto_turn_count` | `INTEGER` | `NOT NULL DEFAULT 0 CHECK (auto_turn_count >= 0)` | Human 개입 이후 누적 자율 디스패치 횟수 |
| `kill_switch` | `INTEGER` | `NOT NULL DEFAULT 0 CHECK (kill_switch IN (0,1))` | 방 단위 Kill Switch 활성 여부 |
| `created_at` | `TEXT` | `NOT NULL` | 생성 시각 |
| `updated_at` | `TEXT` | `NOT NULL` | 갱신 시각 |

**인덱스:** `UNIQUE(name)` (B-Tree)

### 1.4 `threads`
| 필드 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `thread_id` | `TEXT` | `PK` | 스레드 UUID v7 |
| `room_id` | `TEXT` | `NOT NULL FK -> rooms(room_id) ON DELETE CASCADE` | 소속 방 |
| `root_message_id` | `TEXT` | `NULL UNIQUE FK -> messages(message_id) ON DELETE SET NULL` | 질문/주제 루트 메시지 ID (메인 타임라인 표시용, 단일 트랜잭션 2단계 연결) |
| `kind` | `TEXT` | `NOT NULL CHECK (kind IN ('chat','parallel_ask','debate','mission'))` | 4대 협업 모드 (`ADR-006`) |
| `title` | `TEXT` | `NOT NULL DEFAULT ''` | 스레드 제목/목표 요약 |
| `status` | `TEXT` | `NOT NULL CHECK (status IN ('open','planning','awaiting_approval','executing','summarizing','paused','completed','budget_exhausted','timed_out','cancelled'))` | 스레드 상태 머신 |
| `paused_from_status` | `TEXT` | `NULL CHECK (paused_from_status IS NULL OR paused_from_status IN ('planning','executing'))` | `Paused` 진입 직전 단계 보존 — 재개 시 복귀 대상 강제 (`REQ-004 R2`) |
| `pause_reason` | `TEXT` | `NULL` | 일시정지 사유 (`ERR_PLAN_PARSE_FAILED`, `MODERATOR_OFFLINE`, `HUMAN_PAUSE`) |
| `moderator_type` | `TEXT` | `NOT NULL DEFAULT 'none' CHECK (moderator_type IN ('none','human','worker'))` | 의장/리드 유형 |
| `moderator_id` | `TEXT` | `NULL` | 의장/리드 ID (`humans.human_id` 또는 `@worker-id`) |
| `blind_mode` | `INTEGER` | `NOT NULL DEFAULT 0 CHECK (blind_mode IN (0,1))` | `parallel_ask` 블라인드 응답 여부 (`FR-014`) |
| `max_rounds` | `INTEGER` | `NULL CHECK (max_rounds IS NULL OR max_rounds BETWEEN 1 AND 20)` | `debate` 최대 라운드 (기본 `3`) |
| `current_round` | `INTEGER` | `NOT NULL DEFAULT 0` | 현재 진행 라운드 |
| `max_turns` | `INTEGER` | `NULL` | `mission` 전용 최대 턴 (기본 `20`; 모든 미션 `3..=100`, `REQ-006 R7`) |
| `used_turns` | `INTEGER` | `NOT NULL DEFAULT 0` | 스레드 누적 자율 턴 |
| `time_limit_sec` | `INTEGER` | `NULL CHECK (time_limit_sec IS NULL OR time_limit_sec BETWEEN 30 AND 14400)` | 전용 제한 시간(초: `debate` 30~3600, `mission` 60~14400) |
| `remaining_time_sec` | `INTEGER` | `NULL CHECK (remaining_time_sec IS NULL OR remaining_time_sec >= 0)` | `AwaitingApproval`/`Paused` 일시정지 시 잔여 시간 보존 (`R6`) |
| `deadline_at` | `TEXT` | `NULL` | 활성 실행 구간의 절대 만료 시각(UTC; 일시정지 시 `NULL`) |
| `completion_criteria` | `TEXT` | `NULL` | 완료 기준(토론/미션) |
| `require_plan_approval` | `INTEGER` | `NOT NULL DEFAULT 1 CHECK (require_plan_approval IN (0,1))` | `mission` 기본 `1`(Human 1회 계획 승인) |
| `plan_version` | `INTEGER` | `NOT NULL DEFAULT 0 CHECK (plan_version >= 0)` | `mission_tasks` 계획 변경 시마다 증가 (`R5`, `REQ-005 R1`) |
| `approved_plan_version` | `INTEGER` | `NULL` | `Human(Owner|Admin)`이 최종 승인한 계획 버전 (`R5`; 재승인 대기 중에는 이전 승인 버전 보존) |
| `approved_by_human_id` | `TEXT` | `NULL FK -> humans(human_id) ON DELETE RESTRICT` | 해당 `approved_plan_version`을 승인한 `human_id` (`REQ-006 R2`) |
| `approved_at` | `TEXT` | `NULL` | 해당 `approved_plan_version` 승인 시각 (ISO-8601 UTC, `REQ-006 R2`) |
| `conclusion_message_id` | `TEXT` | `NULL FK -> messages(message_id) ON DELETE SET NULL` | 의장 또는 허브 폴백 결론 메시지 ID (동일 `room_id`·`thread_id`, `kind='conclusion'`) |
| `conclusion_fallback` | `INTEGER` | `NOT NULL DEFAULT 0 CHECK (conclusion_fallback IN (0,1))` | 의장 실패/파싱 오류 시 허브 폴백 마감 여부 (`R6`) |
| `created_by` | `TEXT` | `NOT NULL FK -> humans(human_id) ON DELETE RESTRICT` | 스레드 생성자 `human_id` (본인 미션 승인/보정 소유권 검증 키, `FR-019`) |
| `created_at` | `TEXT` | `NOT NULL` | 생성 시각 |
| `updated_at` | `TEXT` | `NOT NULL` | 갱신 시각 |

**테이블 수준 제약 (`REQ-006 R2, R7`, `REQ-007 R6`):**
- `CHECK ((kind != 'mission' AND max_turns IS NULL) OR (kind = 'mission' AND max_turns IS NOT NULL AND max_turns BETWEEN 3 AND 100))`
- `CHECK ((approved_plan_version IS NULL AND approved_by_human_id IS NULL AND approved_at IS NULL) OR (approved_plan_version IS NOT NULL AND approved_by_human_id IS NOT NULL AND approved_at IS NOT NULL))`

**복합 고유 제약·인덱스 및 소속 일치 트리거 (`R9`):**
| 이름 | 컬럼 / 규칙 | 유형 |
|---|---|---|
| `uq_threads_room_thread` | `(room_id, thread_id)` | Unique B-Tree (타 테이블 복합 FK 타깃) |
| `idx_threads_room_status` | `(room_id, status, updated_at DESC)` | B-Tree |
| `idx_threads_active_deadline` | `(deadline_at) WHERE status IN ('planning','executing','summarizing')` | Partial B-Tree |
| `trg_threads_root_same_room` | `root_message_id IS NOT NULL`이면 해당 메시지가 `messages.room_id = NEW.room_id AND messages.thread_id IS NULL`임을 검증 (`RAISE(ABORT, 'ERR_CROSS_ROOM_REFERENCE')`) | SQLite `BEFORE INSERT/UPDATE` Trigger |
| `trg_threads_conclusion_same_thread` | `conclusion_message_id IS NOT NULL`이면 해당 메시지가 `messages.room_id = NEW.room_id AND messages.thread_id = NEW.thread_id AND messages.kind = 'conclusion'`임을 검증 | SQLite `BEFORE INSERT/UPDATE` Trigger |
| `trg_messages_root_integrity_update` | 이미 `threads.root_message_id`로 참조 중인 메시지의 `message_id`/`room_id`/`thread_id` 변경 시 동일 방·`thread_id IS NULL` 불변식 위반 차단 (`RAISE(ABORT, 'ERR_CROSS_ROOM_REFERENCE')`, `REQ-014 R3`) | SQLite `BEFORE UPDATE` Trigger |
| `trg_messages_conclusion_integrity_update` | 이미 `threads.conclusion_message_id`로 참조 중인 메시지의 `message_id`/`room_id`/`thread_id`/`kind` 변경 시 동일 방·동일 스레드·`kind='conclusion'` 불변식 위반 차단 (`REQ-014 R3`) | SQLite `BEFORE UPDATE` Trigger |

### 1.5 `thread_participants`
| 필드 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `thread_id` | `TEXT` | `PK, FK -> threads(thread_id) ON DELETE CASCADE` | 스레드 ID |
| `worker_id` | `TEXT` | `PK, FK -> workers(worker_id) ON DELETE CASCADE` | 참여 워커 ID |
| `role` | `TEXT` | `NOT NULL CHECK (role IN ('participant','moderator'))` | 참여 역할 |
| `response_status` | `TEXT` | `NOT NULL DEFAULT 'pending' CHECK (response_status IN ('pending','responded','failed','cancelled'))` | `parallel_ask` 응답 추적 상태 |
| `joined_at` | `TEXT` | `NOT NULL` | 참여 시각 |

### 1.6 `mission_tasks`
| 필드 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `task_id` | `TEXT` | `PK` | 하위 작업 UUID v7 |
| `thread_id` | `TEXT` | `NOT NULL FK -> threads(thread_id) ON DELETE CASCADE` | 소속 미션 스레드 |
| `seq` | `INTEGER` | `NOT NULL` | 표시·실행 순번 |
| `task_revision` | `INTEGER` | `NOT NULL DEFAULT 1 CHECK (task_revision >= 1)` | 작업 수행 개정 번호 — 명시적 재오픈(`done → 비완료`) 또는 비완료 작업의 실행 범위(`title`/`description`/`assignee_worker_id`) 수정 시 `+= 1` 증가(미변경 작업·`done` 상태 유지 중 오타 편집은 불변, `REQ-008 R1`) |
| `title` | `TEXT` | `NOT NULL` | 작업 제목 |
| `description` | `TEXT` | `NOT NULL DEFAULT ''` | 상세 지시 |
| `assignee_worker_id` | `TEXT` | `NULL FK -> workers(worker_id) ON DELETE SET NULL` | 담당 워커 |
| `status` | `TEXT` | `NOT NULL DEFAULT 'todo' CHECK (status IN ('todo','in_progress','done','blocked','cancelled'))` | 진행 상태 |
| `result_message_id` | `TEXT` | `NULL` | 완료 근거 메시지 ID |
| `completed_run_id` | `TEXT` | `NULL FK -> worker_runs(run_id) ON DELETE RESTRICT` | 워커 완료 시 필수 검증 실행 ID (`worker_runs` 동일 방·스레드·`trigger_kind='mission'`·`mission_phase='executing'`·불변 `(worker_runs.mission_task_id, worker_runs.mission_task_revision) == (task_id, task_revision)`·`worker_runs.status == 'succeeded'`·**`worker_runs.mission_task_outcome == 'done'`**만 허용; `in_progress`/`blocked`/`invalid`/`NULL` 시 **`409 ERR_RUN_OUTCOME_NOT_DONE`**, 구 개정 `409 ERR_STALE_TASK_REVISION`, `running` `409 ERR_RUN_NOT_SUCCEEDED` 거부; 데몬 `nexus-task-result` 유효 `outcome='done'`은 `run.completed` 단일 트랜잭션 원자 커밋; Human 수동 완료 또는 워커 삭제 후 `NULL`, `REQ-005 R2`, `REQ-007 R1, R2`, `REQ-008 R1, R2`, `REQ-009 R1`) |
| `completed_by_worker_id` | `TEXT` | `NULL` | 불변 완료 주체 워커 ID — **오직 검증된 `completed_run_id`의 `worker_runs.worker_id`에서만 파생** (Human 수동 완료 시 `NULL`) |
| `completed_adapter_kind` | `TEXT` | `NULL` | 불변 완료 어댑터 스냅샷 — **오직 `worker_runs.adapter_kind`에서만 파생** (완료 시점 워커 폴백 금지, `REQ-005 R2`) |
| `completed_model_id` | `TEXT` | `NULL` | 불변 완료 모델 스냅샷 — **오직 `worker_runs.model_id`에서만 파생** (`group_by=model` 귀속 키; Human 수동 완료 시 `NULL`로 집계 제외, `REQ-005 R2`) |
| `completed_at` | `TEXT` | `NULL` | 최초 `done` 전환 시각 (`done` 유지 중 제목/설명 편집 시 보존; `done` → 비완료 명시적 재오픈 시 5개 완료 컬럼 전체 `NULL` 초기화, `REQ-005 R2`) |
| `created_at` | `TEXT` | `NOT NULL` | 생성 시각 |
| `updated_at` | `TEXT` | `NOT NULL` | 갱신 시각 |

**테이블 수준 제약 및 인덱스 (`REQ-005 R2`):**
- `CHECK ((status != 'done' AND completed_run_id IS NULL AND completed_by_worker_id IS NULL AND completed_adapter_kind IS NULL AND completed_model_id IS NULL AND completed_at IS NULL) OR (status = 'done' AND completed_at IS NOT NULL AND ((completed_by_worker_id IS NOT NULL AND completed_adapter_kind IS NOT NULL AND completed_model_id IS NOT NULL) OR (completed_run_id IS NULL AND completed_by_worker_id IS NULL AND completed_adapter_kind IS NULL AND completed_model_id IS NULL))))` — 비완료 상태의 잔여 스냅샷 및 부분 스냅샷 튜플을 DB 수준에서 차단(단, 워커 삭제 시 `completed_run_id = NULL` 분리와 호환).
- **인덱스:** `idx_mission_tasks_thread_seq` on `(thread_id, seq)` · `idx_mission_tasks_completed` on `(completed_by_worker_id, completed_model_id, completed_at) WHERE status = 'done' AND completed_by_worker_id IS NOT NULL` (B-Tree)

### 1.7 `messages`
| 필드 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `seq_id` | `INTEGER` | `PK AUTOINCREMENT` | 전역 단조 증가 시퀀스 ID (`BR-001`) |
| `message_id` | `TEXT` | `NOT NULL UNIQUE` | 외부 참조용 UUID v7 |
| `room_id` | `TEXT` | `NOT NULL FK -> rooms(room_id) ON DELETE CASCADE` | 소속 방 |
| `thread_id` | `TEXT` | `NULL, COMPOSITE FK (room_id, thread_id) -> threads(room_id, thread_id) ON DELETE CASCADE` | 소속 스레드 (`NULL`이면 메인 타임라인 일반/루트 카드; `R9` 타방 스레드 참조 원천 차단) |
| `sender_type` | `TEXT` | `NOT NULL CHECK (sender_type IN ('human','worker','system'))` | 발신 주체 유형 |
| `sender_id` | `TEXT` | `NOT NULL` | 발신자 ID (`humans.human_id`, `@worker-id`, `system`) |
| `kind` | `TEXT` | `NOT NULL DEFAULT 'text' CHECK (kind IN ('text','parallel_ask_root','debate_root','mission_root','conclusion','system_event'))` | 메시지 유형 |
| `body_md` | `TEXT` | `NOT NULL` | 마크다운 본문 |
| `mentions_json` | `TEXT` | `NOT NULL DEFAULT '[]'` | 파싱된 유효 `@worker-id` JSON 배열 |
| `auto_fanout_used` | `INTEGER` | `NOT NULL DEFAULT 0 CHECK (auto_fanout_used BETWEEN 0 AND 4)` | 워커 발신 메시지 1건의 누적 자동 디스패치 수(직접 `@멘션` + 복수 워커 타이머의 상시 청취 예약 공용 상한 `4`명 직렬화 키, `REQ-007 R5`) |
| `created_at` | `TEXT` | `NOT NULL` | 생성 시각 (UTC) |

**인덱스 및 복합 고유 제약 (`R9`):**
| 이름 | 컬럼 | 유형 |
|---|---|---|
| `uq_messages_room_msg` | `(room_id, message_id)` | Unique B-Tree (`attachments` 복합 FK 타깃) |
| `idx_messages_room_seq` | `(room_id, seq_id)` | B-Tree |
| `idx_messages_thread_seq` | `(thread_id, seq_id) WHERE thread_id IS NOT NULL` | Partial B-Tree |

### 1.8 `attachments`
| 필드 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `attachment_id` | `TEXT` | `PK` | 첨부 UUID v7 |
| `message_id` | `TEXT` | `NULL, COMPOSITE FK (room_id, message_id) -> messages(room_id, message_id) ON DELETE RESTRICT` | 연결 메시지 (`R9` 타방 참조 차단; SQLite 복합 `SET NULL` 충돌 방지를 위해 `RESTRICT` 적용, §1.16 분리 삭제 트랜잭션 사용) |
| `room_id` | `TEXT` | `NOT NULL FK -> rooms(room_id) ON DELETE CASCADE` | 소속 방 |
| `original_filename` | `TEXT` | `NOT NULL` | 표시용 원본 파일명 (디스크 경로로 사용 금지) |
| `stored_rel_path` | `TEXT` | `NOT NULL UNIQUE CHECK (stored_rel_path = 'files/' \|\| room_id \|\| '/' \|\| attachment_id)` | `.nexus/files/<room_id>/<attachment_id>` 상대 경로 (방·첨부 ID 귀속 DB 강제, `REQ-014 R1`) |
| `mime_type` | `TEXT` | `NOT NULL` | 감지/검증된 MIME 타입 |
| `byte_size` | `INTEGER` | `NOT NULL CHECK (byte_size >= 0)` | 파일 바이트 크기 |
| `sha256` | `TEXT` | `NOT NULL` | 무결성 SHA-256 hex |
| `is_inline_safe` | `INTEGER` | `NOT NULL CHECK (is_inline_safe IN (0,1))` | `image/*`(SVG 제외), `video/*`, `audio/*`, `text/plain`만 `1`; `.html`/`.svg` 등 스크립트 위험 형식은 `0` |
| `created_at` | `TEXT` | `NOT NULL` | 업로드 완료 시각 |

**인덱스:** `idx_attachments_message` on `(message_id)` (B-Tree)

### 1.9 `workers`
| 필드 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `worker_id` | `TEXT` | `PK` | 정규화 워커 ID (예: `claude-desk`, 소문자 영숫자·`-`·`_`) |
| `display_name` | `TEXT` | `NOT NULL` | UI 표시명 |
| `mode` | `TEXT` | `NOT NULL CHECK (mode IN ('daemon','mcp_only'))` | 연동 계층 구분 |
| `adapter_kind` | `TEXT` | `NOT NULL` | `claude_code`/`codex`/`gemini`/`openai_compatible`/`generic_command`/`mcp` |
| `model_id` | `TEXT` | `NOT NULL DEFAULT 'default'` | 현재 구성된 모델 식별자 (예: `claude-sonnet-4-6`, `qwen3-32b`, `REQ-003 R4`) |
| `supports_readonly_plan` | `INTEGER` | `NOT NULL DEFAULT 0 CHECK (supports_readonly_plan IN (0,1))` | 강제 읽기 전용 계획 실행 경계 지원 여부 (`REQ-003 R1`) |
| `host_name` | `TEXT` | `NOT NULL` | 호스트명 |
| `os_arch` | `TEXT` | `NOT NULL` | 예: `windows/x86_64`, `linux/aarch64` |
| `worktree_path` | `TEXT` | `NOT NULL DEFAULT ''` | 연결된 git worktree 경로 |
| `status` | `TEXT` | `NOT NULL CHECK (status IN ('idle','busy','offline'))` | 현재 실행 상태 |
| `instance_id` | `TEXT` | `NULL` | 데몬 프로세스 UUID (동일 프로세스 재연결 식별, `D7`) |
| `connection_id` | `TEXT` | `NULL` | 현재 활성 WS 연결 UUID |
| `conn_epoch` | `INTEGER` | `NOT NULL DEFAULT 0 CHECK (conn_epoch >= 0)` | 연결 교체 시마다 증가 — 구 연결 지연 프레임 무효화 (`R2`) |
| `worker_token_hash` | `TEXT` | `NULL` | 선택적 워커 전용 토큰(`dnx_w_<id>_...`) SHA-256 해시 (`R2`) |
| `active_generation` | `INTEGER` | `NOT NULL DEFAULT 1 CHECK (active_generation >= 1)` | 권위 활성 LLM 세션 세대 (`ADR-005`) |
| `active_session_handle` | `TEXT` | `NULL` | 현재 CLI/로컬 세션 ID (`resume` 키) |
| `context_pct` | `INTEGER` | `NOT NULL DEFAULT 0 CHECK (context_pct BETWEEN 0 AND 100)` | 현재 컨텍스트 점유율(%) |
| `context_metric_kind` | `TEXT` | `NOT NULL DEFAULT 'estimated' CHECK (context_metric_kind IN ('exact','estimated'))` | 정량/추정 지표 구분 (`ADR-003`) |
| `turn_count_in_gen` | `INTEGER` | `NOT NULL DEFAULT 0` | 현재 세대 누적 턴 수 |
| `handoff_requested` | `INTEGER` | `NOT NULL DEFAULT 0 CHECK (handoff_requested IN (0,1))` | `Busy` 중 예약된 핸드오프 플래그 |
| `last_heartbeat_at` | `TEXT` | `NOT NULL` | 마지막 하트비트 시각 |
| `updated_at` | `TEXT` | `NOT NULL` | 갱신 시각 |

### 1.10 `worker_runs`
| 필드 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `run_id` | `TEXT` | `PK` | 실행 이력 UUID v7 (`FR-016`) |
| `worker_id` | `TEXT` | `NOT NULL FK -> workers(worker_id) ON DELETE CASCADE` | 실행 워커 |
| `generation` | `INTEGER` | `NOT NULL CHECK (generation >= 1)` | 디스패치 생성 시점의 서버 권위 `workers.active_generation` 고정값 (`R4`) |
| `connection_id` | `TEXT` | `NULL` | 실행이 배정된 워커 연결 UUID (동일 인스턴스 재연결 시 `rebound_runs`로 원자 갱신, `REQ-003 R6`) |
| `adapter_kind` | `TEXT` | `NOT NULL` | 실행 당시 불변 어댑터 스냅샷 (`REQ-003 R4`) |
| `model_id` | `TEXT` | `NOT NULL` | 실행 당시 불변 모델 스냅샷 (`REQ-003 R4`) |
| `room_id` | `TEXT` | `NOT NULL FK -> rooms(room_id) ON DELETE RESTRICT` | 소속 방 (§1.19 방 삭제 트랜잭션에서 자식 우선 정리) |
| `thread_id` | `TEXT` | `NULL, COMPOSITE FK (room_id, thread_id) -> threads(room_id, thread_id) ON DELETE RESTRICT` | 소속 스레드 (`R9`, `REQ-003 R2` §1.19 분리 삭제 트랜잭션 사용) |
| `trigger_message_id` | `TEXT` | `NULL` | 지시 원문 메시지 ID |
| `result_message_id` | `TEXT` | `NULL` | 결과 응답 메시지 ID (`suppressed_no_reply=1` 시 `NULL`) |
| `trigger_kind` | `TEXT` | `NOT NULL CHECK (trigger_kind IN ('mention','parallel_ask','debate','mission','handoff','ambient'))` | 호출 종류 (`ambient` = 방별 상시 청취, `FR-020`) |
| `mission_phase` | `TEXT` | `NULL CHECK (mission_phase IS NULL OR mission_phase IN ('planning','executing','summarizing'))` | `trigger_kind='mission'` 전용 단계 구분 — `completed_run_id` 검증 시 `'executing'`만 허용 (`REQ-006 R1`) |
| `mission_task_id` | `TEXT` | `NULL` | `mission_phase='executing'`에서 배정 실행된 하위 작업 ID (**불변 감사 키 — `ON DELETE SET NULL` 미사용**: 작업 삭제·재생성 후에도 원래 작업 ID를 영구 보존, `REQ-007 R1`) |
| `mission_task_revision` | `INTEGER` | `NULL CHECK (mission_task_revision IS NULL OR mission_task_revision >= 1)` | 디스패치 시점의 불변 `mission_tasks.task_revision` 스냅샷 — 재오픈·범위 변경 후 구 개정의 성공·지연 완료가 새 완료로 승격되는 것을 차단 (`REQ-008 R1`) |
| `mission_task_outcome` | `TEXT` | `NULL CHECK (mission_task_outcome IS NULL OR mission_task_outcome IN ('done','in_progress','blocked','invalid'))` | 배정 작업 데몬 `run.completed`의 `` ```nexus-task-result `` 파싱 결과 영속 판정 — 데몬·REST·MCP 세 경로 모두 `mission_task_outcome == 'done'`일 때만 `mission_tasks.status='done'` 승격을 허용(`in_progress`/`blocked`/`invalid`/`NULL` 시 `409 ERR_RUN_OUTCOME_NOT_DONE`, `REQ-009 R1`) |
| `origin_actor_type` | `TEXT` | `NOT NULL CHECK (origin_actor_type IN ('human','worker','orchestrator'))` | 발신 주체 (방 턴 예산/차단 판별 근거) |
| `status` | `TEXT` | `NOT NULL CHECK (status IN ('queued','running','succeeded','failed','cancelled','blocked_budget'))` | 실행 상태 (`ambient` 예약 시 카운터 갱신과 동일 트랜잭션에서 `queued` 생성, 부팅 복구 시 미종결 `queued`/`running` 일괄 `cancelled` 정리, `REQ-008 R4`) |
| `suppressed_no_reply` | `INTEGER` | `NOT NULL DEFAULT 0 CHECK (suppressed_no_reply IN (0,1))` | `ambient` 실행이 `[[NO_REPLY]]` 침묵 마커로 메시지 미게시 종료된 여부 (리더보드 실행 성공률 분모 제외, `FR-020`) |
| `prompt_preview` | `TEXT` | `NOT NULL DEFAULT ''` | 지시 요약(최대 240자, 업무 이력 리스트용) |
| `started_at` | `TEXT` | `NULL` | 실행 시작 시각 |
| `finished_at` | `TEXT` | `NULL` | 종료 시각 |
| `duration_ms` | `INTEGER` | `NULL` | 소요 시간(ms) |
| `input_tokens` | `INTEGER` | `NULL` | 입력 토큰 수 |
| `output_tokens` | `INTEGER` | `NULL` | 출력 토큰 수 |
| `error_message` | `TEXT` | `NULL` | 실패/취소 사유 |
| `created_at` | `TEXT` | `NOT NULL` | 큐 적재 시각 |

**테이블 수준 제약 (`REQ-006 R1`, `REQ-008 R1`, `REQ-009 R1`):**
- `CHECK ((status = 'succeeded' OR mission_task_outcome IS NULL) AND ((trigger_kind = 'mission' AND mission_phase IS NOT NULL AND ((mission_task_id IS NULL AND mission_task_revision IS NULL AND mission_task_outcome IS NULL) OR (mission_phase = 'executing' AND mission_task_id IS NOT NULL AND mission_task_revision IS NOT NULL))) OR (trigger_kind != 'mission' AND mission_phase IS NULL AND mission_task_id IS NULL AND mission_task_revision IS NULL AND mission_task_outcome IS NULL)))`

**인덱스:**
| 이름 | 컬럼 | 유형 |
|---|---|---|
| `idx_worker_runs_worker_created` | `(worker_id, created_at DESC)` | B-Tree |
| `uq_worker_runs_room_worker_run` | `(room_id, worker_id, run_id)` | Unique B-Tree (`worker_evaluations` 복합 FK 타깃, `R9`) |
| `uq_worker_runs_ambient_dedup` | `(trigger_message_id, worker_id) WHERE trigger_kind = 'ambient' AND trigger_message_id IS NOT NULL` | Partial Unique B-Tree (상시 청취 동일 트리거·워커 중복 예약·중복 차감 원천 차단, `REQ-008 R4`) |
| `idx_worker_runs_room_status` | `(room_id, status)` | B-Tree |
| `idx_worker_runs_thread` | `(thread_id, created_at ASC) WHERE thread_id IS NOT NULL` | Partial B-Tree |

### 1.11 `handoffs`
| 필드 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `handoff_id` | `TEXT` | `PK` | 핸드오프 UUID v7 (`ADR-005`) |
| `worker_id` | `TEXT` | `NOT NULL FK -> workers(worker_id) ON DELETE CASCADE` | 대상 워커 |
| `from_generation` | `INTEGER` | `NOT NULL` | 교체 전 세대 `#N` |
| `to_generation` | `INTEGER` | `NOT NULL` | 교체 후 세대 `#N+1` |
| `trigger_kind` | `TEXT` | `NOT NULL CHECK (trigger_kind IN ('boundary','threshold','manual'))` | 트리거 유형 |
| `status` | `TEXT` | `NOT NULL CHECK (status IN ('pending','completed','failed'))` | 2단계 상태 |
| `summary_rel_path` | `TEXT` | `NOT NULL` | Phase 1 완료(`pending`/`completed`/Phase 1 이후 `failed`) 행은 `.nexus/handoffs/<worker_id>/<handoff_id>.md`; Phase 1 이전 실패(`status = 'failed'`) 영속 툼스톤 행에 한해 빈 문자열(`''`)을 허용하며 이 경우 요약 파일이 없으므로 소비처는 파일을 읽지 않는다 (`REQ-075 R1`, `REQ-076 R5`) |
| `cowork_linked` | `INTEGER` | `NOT NULL DEFAULT 0 CHECK (cowork_linked IN (0,1))` | `.cowork/` 감지 연계 여부 (`OQ-004`) |
| `room_id` | `TEXT` | `NOT NULL DEFAULT 'general'` | 핸드오프 요청/임계치 발생 원래 방 ID (`v13`, 허브 재기동·부팅 복구 시에도 원래 방 공지 유지, 삭제 시 `#general` 폴백, `REQ-073 R7`) |
| `announced_at` | `TEXT` | `NULL` | 방 완료 메시지 멱등 게시 시각 |
| `error_message` | `TEXT` | `NULL` | 실패 사유 |
| `created_at` | `TEXT` | `NOT NULL` | 생성 시각 |
| `updated_at` | `TEXT` | `NOT NULL` | 갱신 시각 |

**인덱스 (동시성/멱등성 보장):**
| 이름 | 컬럼 | 유형 |
|---|---|---|
| `uq_handoffs_one_pending` | `(worker_id) WHERE status = 'pending'` | Partial Unique B-Tree |
| `uq_handoffs_one_completed_gen` | `(worker_id, from_generation) WHERE status = 'completed'` | Partial Unique B-Tree |

### 1.12 `locks` & `lock_waiters`
**`locks`:**
| 필드 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `resource_name` | `TEXT` | `PK` | 정규화 자원명 (예: `docker`, `robot-rig`) |
| `lease_id` | `INTEGER` | `NOT NULL` | 점유 건별 단조 증가 Fencing Token (`hub_state.next_lease_id` 할당, `R3`) |
| `owner_worker_id` | `TEXT` | `NOT NULL` | 현재 락 소유자 ID |
| `owner_connection_id` | `TEXT` | `NULL` | 소유자 활성 연결 ID (단기 재접속/핸드오프 중에도 락 소유권은 TTL 만료·반납 전까지 유지됨; 반면 `lock_waiters.connection_id`는 단절 즉시 큐 제거에 사용) |
| `reason` | `TEXT` | `NOT NULL DEFAULT ''` | 점유 사유 |
| `ttl_sec` | `INTEGER` | `NOT NULL CHECK (ttl_sec BETWEEN 10 AND 3600)` | 락 TTL(초) (`D5`) |
| `acquired_at` | `TEXT` | `NOT NULL` | 획득 시각 |
| `expires_at` | `TEXT` | `NOT NULL` | 만료 시각(UTC) |
| `updated_at` | `TEXT` | `NOT NULL` | 마지막 갱신 시각 |

**`lock_waiters`:**
| 필드 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `seq` | `INTEGER` | `PK AUTOINCREMENT` | 엄격한 FIFO 순번 (`BR-004`) |
| `resource_name` | `TEXT` | `NOT NULL` | 대기 대상 자원명 |
| `worker_id` | `TEXT` | `NOT NULL` | 대기자 워커 ID |
| `connection_id` | `TEXT` | `NOT NULL` | 대기자 활성 WS 연결 ID (단절 시 자동 삭제 키) |
| `reason` | `TEXT` | `NOT NULL DEFAULT ''` | 요청 사유 |
| `requested_ttl_sec` | `INTEGER` | `NOT NULL CHECK (requested_ttl_sec BETWEEN 10 AND 3600)` | 승격 시 적용할 TTL(초) |
| `enqueued_at` | `TEXT` | `NOT NULL` | 큐 진입 시각 |
| `expires_at` | `TEXT` | `NOT NULL` | 대기 타임아웃 시각(기본 +600s) |

**인덱스:**
| 이름 | 컬럼 | 유형 |
|---|---|---|
| `uq_lock_waiters_resource_worker` | `(resource_name, worker_id)` | Unique B-Tree (중복 큐 등록 방지) |
| `idx_lock_waiters_fifo` | `(resource_name, seq ASC)` | B-Tree |
| `idx_lock_waiters_conn` | `(connection_id)` | B-Tree (단절 대기자 O(1) 제거) |
| `idx_locks_expires` | `(expires_at)` | B-Tree |

**`lock_leases` (영속 Fencing Token 이력, `v5` · `REQ-034 R2`):**
| 필드 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `lease_id` | `INTEGER` | `PK NOT NULL CHECK (lease_id >= 1)` | 단조 증가 Fencing Token (`hub_state.next_lease_id` 발급) |
| `resource_name` | `TEXT` | `NOT NULL` | 대상 공유 자원명 |
| `owner_worker_id` | `TEXT` | `NOT NULL` | 해당 `lease_id`의 점유 주체 워커 ID |
| `status` | `TEXT` | `NOT NULL CHECK (status IN ('active','released','expired','force_released'))` | 리스 생애 상태 (허브 재기동·대량 종료 후에도 구 소유자 `409 ERR_STALE_LEASE` vs 비소유자 `403 ERR_NOT_LOCK_OWNER` 결정론적 판정) |
| `acquired_at` | `TEXT` | `NOT NULL` | 발급 시각 (UTC) |
| `ended_at` | `TEXT` | `NULL` | 종료 시각 (UTC; `active` 시 `NULL`) |

**인덱스:** `idx_lock_leases_res_owner_lease` on `(resource_name, owner_worker_id, lease_id)` (B-Tree)

### 1.13 `skills` & `worker_skills`
**`skills`:**
| 필드 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `slug` | `TEXT` | `PK` | 안전한 슬러그 (`^[a-z0-9][a-z0-9_-]{0,63}$`) |
| `name` | `TEXT` | `NOT NULL` | 스킬 표시명 |
| `description` | `TEXT` | `NOT NULL DEFAULT ''` | 요약 설명 |
| `file_rel_path` | `TEXT` | `NOT NULL UNIQUE` | `.nexus/skills/<slug>/SKILL.md` |
| `byte_size` | `INTEGER` | `NOT NULL CHECK (byte_size <= 32768)` | 단건 최대 `32 KiB` (`RSK-008`) |
| `sha256` | `TEXT` | `NOT NULL` | SQLite 고정 무결성 해시 — 디스크 읽기 시 불일치하면 로드 거부 (`R1`) |
| `updated_at` | `TEXT` | `NOT NULL` | 갱신 시각 |

**`worker_skills`:**
| 필드 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `worker_id` | `TEXT` | `PK, FK -> workers(worker_id) ON DELETE CASCADE` | 대상 워커 |
| `skill_slug` | `TEXT` | `PK, FK -> skills(slug) ON DELETE CASCADE` | 할당 스킬 |
| `priority` | `INTEGER` | `NOT NULL DEFAULT 100` | 주입 정렬 우선순위 (오름차순) |
| `assigned_at` | `TEXT` | `NOT NULL` | 할당 시각 |

### 1.14 `humans` (다중 Human 계정 · RBAC · **단일 권위 저장소**, `FR-019`, `REQ-006 R3`)
| 필드 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `human_id` | `TEXT` | `PK` | 정규화 사용자 ID 슬러그 (`^[a-z0-9][a-z0-9_-]{0,31}$`, 빈 DB 최초 기동 `COUNT(*)=0` 시에만 기본 `admin` 시드; 재기동 시 기존 회전·폐기 상태 불변 보존) |
| `display_name` | `TEXT` | `NOT NULL` | UI 표시 이름 |
| `role` | `TEXT` | `NOT NULL DEFAULT 'member' CHECK (role IN ('admin','member'))` | 실용 협업형 RBAC 역할 (`ADR-002`, `BR-007`) |
| `token_hash` | `TEXT` | `NULL UNIQUE` | 개별 토큰 `dnx_h_<human_id>_<secret>` SHA-256 해시의 **유일한 영속 저장 위치** (`auth.json` 중복 저장 금지; `up` 메모리 전용 `admin` 또는 `--no-auth` 시 `NULL` 허용, `REQ-006 R3`) |
| `is_active` | `INTEGER` | `NOT NULL DEFAULT 1 CHECK (is_active IN (0,1))` | 계정 활성 여부 (`revoke` 시 `0`, 과거 이력 보존) |
| `created_by_human_id` | `TEXT` | `NULL FK -> humans(human_id) ON DELETE SET NULL` | 계정을 발급한 `admin` ID |
| `created_at` | `TEXT` | `NOT NULL` | 생성 시각 |
| `revoked_at` | `TEXT` | `NULL` | 폐기 시각 |
| `updated_at` | `TEXT` | `NOT NULL` | 갱신 시각 |

### 1.15 `human_sessions`
| 필드 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `session_id` | `TEXT` | `PK` | 세션 쿠키 식별자 (256-bit random) |
| `human_id` | `TEXT` | `NOT NULL FK -> humans(human_id) ON DELETE CASCADE` | 소유 Human 계정 (`revoke`/`rotate-token` 시 일괄 삭제) |
| `display_name_override` | `TEXT` | `NULL` | `--no-auth` 모드에서 브라우저가 지정한 표시명 |
| `is_no_auth` | `INTEGER` | `NOT NULL DEFAULT 0 CHECK (is_no_auth IN (0,1))` | `--no-auth` 자동 발급 세션 여부 |
| `created_at` | `TEXT` | `NOT NULL` | 발급 시각 |
| `expires_at` | `TEXT` | `NOT NULL` | 만료 시각 (기본 7일 슬라이딩) |
| `last_seen_at` | `TEXT` | `NOT NULL` | 마지막 활동 시각 |

**인덱스:** `idx_human_sessions_human` on `(human_id)` (B-Tree — `revoke`/`rotate-token` 즉시 일괄 폐기)

### 1.16 `worker_evaluations` (`FR-018`, `FR-019`, `REQ-003 R2, R3, R4`)
| 필드 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `eval_id` | `TEXT` | `PK` | 평가 UUID v7 (`DELETE /api/v1/evaluations/:eval_id` 고유 키) |
| `target_kind` | `TEXT` | `NOT NULL CHECK (target_kind IN ('run','thread'))` | 정규 평가 대상 구분자 (`run`과 `thread` 상호 배타) |
| `worker_id` | `TEXT` | `NOT NULL FK -> workers(worker_id) ON DELETE RESTRICT` | 평가 대상 워커 |
| `room_id` | `TEXT` | `NOT NULL FK -> rooms(room_id) ON DELETE RESTRICT` | 소속 방 (서버 파생) |
| `thread_id` | `TEXT` | `NULL, COMPOSITE FK (room_id, thread_id) -> threads(room_id, thread_id) ON DELETE RESTRICT` | `target_kind='thread'` 전용 대상 스레드 (`run` 평가 시 `NULL`) |
| `run_id` | `TEXT` | `NULL, COMPOSITE FK (room_id, worker_id, run_id) -> worker_runs(room_id, worker_id, run_id) ON DELETE RESTRICT` | `target_kind='run'` 전용 대상 실행 (`thread` 평가 시 `NULL`) |
| `adapter_kind` | `TEXT` | `NOT NULL` | 실행/평가 시점 불변 어댑터 스냅샷 (`REQ-003 R4`) |
| `model_id` | `TEXT` | `NOT NULL` | 실행/평가 시점 불변 모델 스냅샷 (`REQ-003 R4`) |
| `score` | `INTEGER` | `NOT NULL CHECK (score BETWEEN 1 AND 5)` | Human 부여 점수 (`1`~`5`) |
| `dimensions_json` | `TEXT` | `NULL` | 선택적 세부 기준 JSON (`accuracy`, `speed`, `autonomy`) |
| `comment` | `TEXT` | `NOT NULL DEFAULT ''` | 한 줄 평 |
| `evaluator_human_id` | `TEXT` | `NOT NULL FK -> humans(human_id) ON DELETE RESTRICT` | 평가 작성자 `human_id` (`FR-019`, 다중 평가자 독립 합산·본인/Admin 삭제 검증) |
| `created_at` | `TEXT` | `NOT NULL` | 최초 기록 시각 |
| `updated_at` | `TEXT` | `NOT NULL` | 마지막 수정 시각 |

**테이블 수준 제약 및 인덱스:**
- `CHECK ((target_kind = 'run' AND run_id IS NOT NULL AND thread_id IS NULL) OR (target_kind = 'thread' AND thread_id IS NOT NULL AND run_id IS NULL))` — 두 ID 동시 지정·둘 다 누락 원천 금지 (`REQ-003 R3`).

| 이름 | 컬럼 | 유형 |
|---|---|---|
| `uq_eval_evaluator_run` | `(evaluator_human_id, run_id) WHERE target_kind = 'run'` | Partial Unique B-Tree (동일 평가자 실행 재평가 단일 행 수렴, 다중 평가자 독립 합산) |
| `uq_eval_evaluator_thread_worker` | `(evaluator_human_id, thread_id, worker_id) WHERE target_kind = 'thread'` | Partial Unique B-Tree (동일 평가자 스레드 재평가 단일 행 수렴) |
| `idx_eval_worker_room` | `(worker_id, room_id, updated_at DESC)` | B-Tree |
| `idx_eval_model_room` | `(adapter_kind, model_id, room_id, updated_at DESC)` | B-Tree (모델별 리더보드 집계) |

### 1.17 `room_ambient_workers` (방별 상시 청취 · 자율 개입 워커, `FR-020`, `MS-5`)
| 필드 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `room_id` | `TEXT` | `PK (room_id, worker_id), FK -> rooms(room_id) ON DELETE CASCADE` | 대상 방 |
| `worker_id` | `TEXT` | `PK (room_id, worker_id), FK -> workers(worker_id) ON DELETE CASCADE` | 상시 청취 워커 |
| `enabled` | `INTEGER` | `NOT NULL DEFAULT 1 CHECK (enabled IN (0,1))` | 활성 여부 (방당 `enabled = 1` 최대 `3`명 애플리케이션·트랜잭션 강제) |
| `listen_worker_messages` | `INTEGER` | `NOT NULL DEFAULT 0 CHECK (listen_worker_messages IN (0,1))` | 타 워커 메시지 청취 여부 (기본 `0` OFF; `1` 시 `auto_turn_count` Per-Dispatch 차감) |
| `debounce_ms` | `INTEGER` | `NOT NULL DEFAULT 1500 CHECK (debounce_ms BETWEEN 500 AND 10000)` | 연속 메시지 묶음 디바운스(ms) |
| `cooldown_sec` | `INTEGER` | `NOT NULL DEFAULT 15 CHECK (cooldown_sec BETWEEN 5 AND 300)` | 워커별 최소 개입 간격(초) |
| `interjection_policy_md` | `TEXT` | `NOT NULL DEFAULT ''` | 개입 기준 지침 프롬프트 (최대 `8 KiB`) |
| `last_triggered_at` | `TEXT` | `NULL` | 마지막 개입 응답 게시 시각 |
| `updated_by_human_id` | `TEXT` | `NOT NULL FK -> humans(human_id) ON DELETE RESTRICT` | 최종 변경 `admin` ID |
| `updated_at` | `TEXT` | `NOT NULL` | 갱신 시각 |

**인덱스:** `idx_room_ambient_enabled` on `(room_id) WHERE enabled = 1` (Partial B-Tree)

**예약 후 미전송 정리:** 워커가 `offline`으로 바뀌거나 연결 ID가 교체되면 허브 쓰기 연결의 TEMP 트리거가 그 워커의 `ambient` `queued` 실행을 같은 트랜잭션에서 `failed(ERR_DISPATCH_SEND_FAILED)`로 닫는다. 직접 멘션의 `queued`는 기존대로 재접속 때 수거한다.

### 1.18 `pending_file_deletions` (방 삭제 파일 정리 아웃박스, `REQ-004 R6`, `REQ-014 R1/R2`, `REQ-015 R1~R4`)
| 필드 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `path_rel` | `TEXT` | `PK NOT NULL` | `.nexus/files/...` 삭제 대기 상대 경로 (격리 행은 `quarantined:...`) |
| `job_id` | `TEXT` | `NOT NULL UNIQUE` | 재사용되지 않는 UUID v7 작업 식별자 — 동시 스윕의 `rowid` 재사용 충돌 방지 (`REQ-015 R3`) |
| `target_kind` | `TEXT` | `NOT NULL CHECK (target_kind IN ('attachment_file','room_dir','quarantined'))` | 삭제 대상 종류 — 첨부 단일 파일 삭제와 방 디렉터리 삭제·손상 행 격리를 엄격 분리 |
| `room_id` | `TEXT` | `NOT NULL` | 삭제 대상 소속 방 ID (스윕 경계 및 활성 방 생존 대조 키) |
| `attachment_id` | `TEXT` | `NULL` | `target_kind='attachment_file'` 전용 첨부 ID |
| `created_at` | `TEXT` | `NOT NULL` | 아웃박스 등록 시각 |
| `attempts` | `INTEGER` | `NOT NULL DEFAULT 0` | 정리 재시도 횟수 |
| `claim_token` | `TEXT` | `NULL` | 현재 스윕 실행의 배타 선점 토큰 (`job_id + claim_token` 조건부 결과 반영, `REQ-015 R3`) |
| `lease_expires_at` | `TEXT` | `NULL` | 선점 만료 시각 (파일 I/O 중 크래시 시 자동 재시도 경계, `REQ-015 R3`) |
| `last_error` | `TEXT` | `NULL` | 격리 또는 일시 실패 사유 (운영자 확인용) |

- **테이블 수준 제약:** 모든 필수 텍스트·정수 열에 `typeof(...)` 저장 타입 제약(`REQ-015 R4`), `(claim_token, lease_expires_at)` 쌍 일치 제약, `CHECK ((target_kind = 'attachment_file' AND attachment_id IS NOT NULL AND path_rel = 'files/' || room_id || '/' || attachment_id) OR (target_kind = 'room_dir' AND attachment_id IS NULL AND path_rel = 'files/' || room_id) OR (target_kind = 'quarantined' AND last_error IS NOT NULL))`
- **참고 (SQLite `TEXT PRIMARY KEY NOT NULL`, `REQ-014 R2`):** 모든 비정수 `TEXT PRIMARY KEY` 컬럼 13종은 SQLite rowid 테이블의 `NULL` 허용 함정을 차단하기 위해 명시적 `NOT NULL`을 선언한다.

### 1.19 삭제 및 이력 보존 정책 (`REQ-003 R2`, `REQ-004 R1, R6`, `FR-019` — SQLite 복합 FK·디스크 복구 규약)

SQLite의 복합 FK `ON DELETE SET NULL`은 복합 키 전체 컬럼(`NOT NULL`인 `room_id`·`worker_id` 포함)을 `NULL`로 덮어쓰려다 제약 오류를 일으킨다. 따라서 모든 보존형 복합 FK는 **`ON DELETE RESTRICT`**로 선언하고, 허브의 단일 `BEGIN IMMEDIATE` 트랜잭션에서 아래 순서로 nullable 컬럼만 선택 분리한 뒤 부모를 삭제한다. **디스크 파일 삭제는 절대 DB 커밋 전에 수행하지 않고 `pending_file_deletions` 아웃박스 커밋 후 멱등 처리한다(`NFR-006`).**

| 삭제 작업 | 단일 트랜잭션 실행 순서 (`BEGIN IMMEDIATE` → `COMMIT`) | 보존 / 삭제 및 장애 복구 결과 |
|---|---|---|
| **메시지 단독 삭제** | ① `UPDATE attachments SET message_id = NULL WHERE message_id = ?` → ② `UPDATE threads SET root_message_id = NULL / conclusion_message_id = NULL` → ③ `DELETE FROM messages WHERE message_id = ?` | `attachments`는 `room_id`를 유지한 채 미연결 고아 GC 대상으로 보존 |
| **스레드 단독 삭제** (`REQ-004 R1`) | ① **`UPDATE attachments SET message_id = NULL WHERE message_id IN (SELECT message_id FROM messages WHERE thread_id = ?)`** → ② `UPDATE worker_runs SET thread_id = NULL WHERE thread_id = ?` → ③ `DELETE FROM worker_evaluations WHERE target_kind = 'thread' AND thread_id = ?` → ④ `UPDATE threads SET root_message_id = NULL, conclusion_message_id = NULL WHERE thread_id = ?` → ⑤ `DELETE FROM threads WHERE thread_id = ?` (하위 `messages`·`thread_participants`·`mission_tasks` 연쇄 삭제) | 하위 메시지 첨부는 `room_id` 유지하며 분리 보존, `worker_runs`·`run` 평가 보존, `thread` 평가 삭제, `RESTRICT` 위반 0건 |
| **`worker_runs` 단독 삭제** | **기본 금지 (`ON DELETE RESTRICT`, Append-only 감사 이력)** — 방 삭제 또는 워커 삭제 경로에서만 정리 | 실행 이력·평가·`mission_tasks.completed_run_id` 무결성 보존 |
| **Human 계정 폐기(`revoke`)** (`FR-019`) | **물리 삭제 금지 (`ON DELETE RESTRICT`)** — ① 마지막 활성 `admin` 검증(`409 ERR_LAST_ADMIN_PROTECTED`) → ② `UPDATE humans SET is_active = 0, token_hash = NULL, revoked_at = now WHERE human_id = ?` → ③ `DELETE FROM human_sessions WHERE human_id = ?` → 커밋 후 해당 `human_id`의 활성 `WS /ws/ui` 즉시 종료 | 과거 메시지·스레드 소유·평가·감사 이력 100% 보존 + 즉시 접속 차단 |
| **방(`rooms`) 전체 삭제** (`REQ-004 R6`) | ① `INSERT OR IGNORE INTO pending_file_deletions(path_rel, created_at)`로 해당 방의 모든 `attachments.stored_rel_path`와 `.nexus/files/<room_id>` 등록 → ② `DELETE FROM worker_evaluations WHERE room_id = ?` → ③ `DELETE FROM attachments WHERE room_id = ?` → ④ `UPDATE threads SET root_message_id = NULL, conclusion_message_id = NULL WHERE room_id = ?` → ⑤ `DELETE FROM messages WHERE room_id = ?` → ⑥ `DELETE FROM mission_tasks WHERE thread_id IN (SELECT thread_id FROM threads WHERE room_id = ?)` (`completed_run_id` `RESTRICT` 참조 해소) → ⑦ `DELETE FROM worker_runs WHERE room_id = ?` (`(room_id, thread_id)` `RESTRICT` 참조 해소) → ⑧ `DELETE FROM threads WHERE room_id = ?` (`thread_participants` 연쇄 삭제) → ⑨ `DELETE FROM rooms WHERE room_id = ?` (`room_ambient_workers` 연쇄 삭제) → **`COMMIT`** → **커밋 이후** 멱등 워커가 `pending_file_deletions` 파일/디렉터리 삭제(`ENOENT` 성공 간주) 및 행 제거 | 커밋 전 장애·롤백 시 디스크 파일 100% 보존(`NFR-006`); 커밋 후 장애·파일 잠금 시 재기동 스윕이 멱등 재시도로 완전 정리 |
| **워커(`workers`) 삭제** | ① `UPDATE mission_tasks SET completed_run_id = NULL WHERE completed_run_id IN (SELECT run_id FROM worker_runs WHERE worker_id = ?)` → ② `DELETE FROM worker_evaluations WHERE worker_id = ?` → ③ `DELETE FROM worker_runs WHERE worker_id = ?` → ④ `DELETE FROM workers WHERE worker_id = ?` (`room_ambient_workers`·`worker_skills` 연쇄 삭제) | 완료 스냅샷(`completed_by_worker_id`/`completed_adapter_kind`/`completed_model_id`/`completed_at`)은 보존하면서 워커 이력 무오류 정리 |

- **파일/디렉터리 삭제 플랫폼 보장 경계 (`REQ-016 R1`, `REQ-017 R1~R3`, `REQ-018 R1~R2`, `REQ-019 R1~R3`, `REQ-020 R1`):**
  - **OS 수준 배타적 소유권·DB 비추적 오픈·스윕 루트 고정:** `HubStore::open_file`은 `<canonical_root>/.nexus.lock`의 비링크 정규 파일 검증 및 OS 배타적 락(`fs4::FileExt::try_lock`)과 프로세스 내 소유 레지스트리를 선점한 뒤, DB 파일 및 `-wal`/`-shm`/`-journal` 사이드카의 심볼릭 링크·Windows 재분석 지점·POSIX 및 Windows NTFS 다중 하드 링크(`nlink != 1`, Windows는 `FILE_FLAG_OPEN_REPARSE_POINT` 열린 핸들 + `cap_fs_ext::MetadataExt::nlink`)를 거부하고 `SQLITE_OPEN_NOFOLLOW`로 SQLite를 연다. 배타 락 핸들은 SQLite 전용 쓰기 스레드 스택이 직접 소유해 `Connection` 종료 이후에만 해제되므로 쓰기 콜백 내 마지막 핸들 해제 시에도 자기 대기 없이 안전하게 소유권이 인계된다. 파일 백엔드 아웃박스 스윕은 전용 OS 스레드(`nexus-file-sweep`)에서 호출 인자가 저장소 소유 정규 루트와 일치함을 선점 전에 검증(불일치·미존재 시 `ERR_VALIDATION` 거부)한 뒤 동일 열린 루트 `Dir` 핸들로 I/O와 동기 `finish_claimed_deletions` 커밋을 완결한다.
  - **자식 파일 정리 (POSIX & Windows 공통):** `open_dir_nofollow`로 연 `files/`·`<room_id>` 디렉터리 핸들에 엄격히 결합해 심볼릭 링크·NTFS 정션/재분석 지점을 원자 차단하고 핸들 상대 삭제만 수행한다(`remove_dir_all` 금지).
  - **최종 빈 방 디렉터리 제거 (`remove_open_dir`):** POSIX에서는 디렉터리 객체 식별을 검증해 언링크한다. Windows(`unsafe_code = "forbid"` 전제)에서는 `cap-primitives 3.4.6`이 핸들 경로 조회 후 핸들을 닫고 `std::fs::remove_dir(path)`를 호출하므로, `dot-nexus`는 최종 제거 완료(`finish_claimed_deletions` 커밋) 전까지 DB `BEFORE INSERT`/`BEFORE UPDATE` 재사용 차단 트리거(`ERR_ROOM_DELETION_PENDING`), OS 배타적 소유권(`.nexus.lock`), OS 스레드 스윕 직렬화로 이름 재사용과 마지막 제거를 조율한다. `NotFound` 이외의 실패는 성공으로 집계하지 않는다.

---

### 관리 LLM 프로필 `llm_profiles` (마이그레이션 0016)

`worker_id`로 식별하는 인증된 루프백 `up`의 워커 설정이다. `display_name`, `base_url`, `model_id`, `context_window_tokens`, `requires_api_key`, `verified_at`, `revision`, `created_by`, `updated_by`, `deleted`를 저장한다. 키 원문과 모델 인증서는 저장하지 않는다. `deleted`는 목록에서 제외된 프로필의 워커 ID 소유권과 기존 `worker_runs` 이력을 유지한다. 실제 채팅 요청 경로를 기준으로 `base_url`을 정규화한다. 주소 또는 모델 변경 시와 삭제된 ID를 다시 만들 때 `revision`을 증가시키고 해당 워커의 실행 세션을 새 세대로 분리한다. 워커 자격 해시는 기존 `workers.worker_token_hash`에서 관리하며 허브 재기동 시 교체한다.

## 2. 관계도 (ERD)

```mermaid
erDiagram
    humans ||--o{ human_sessions : owns
    humans ||--o{ threads : creates
    humans ||--o{ worker_evaluations : writes
    humans ||--o{ room_ambient_workers : configures
    rooms ||--o{ messages : contains
    rooms ||--o{ threads : hosts
    rooms ||--o{ attachments : stores
    rooms ||--o{ worker_runs : logs
    rooms ||--o{ worker_evaluations : scopes
    rooms ||--o{ room_ambient_workers : listens_via
    threads ||--o{ messages : groups
    threads ||--o{ thread_participants : involves
    threads ||--o{ mission_tasks : tracks
    threads ||--o{ worker_runs : executes
    threads ||--o{ worker_evaluations : evaluated_in
    messages ||--o{ attachments : links
    workers ||--o{ worker_runs : runs
    workers ||--o{ worker_evaluations : rated_by
    workers ||--o{ handoffs : rotates
    workers ||--o{ thread_participants : participates
    workers ||--o{ worker_skills : assigned
    workers ||--o{ room_ambient_workers : ambient_in
    skills ||--o{ worker_skills : bound_to
    locks ||--o{ lock_waiters : queues_by_resource
```

---

## 3. `.nexus/` 로컬 파일시스템 레이아웃

```text
.nexus/
├── config.toml                          # 허브/에이전트 선택 설정 (바인드, 포트, 기본 예산/TTL, 어댑터 정의)
├── auth.json                            # 클러스터 worker 등록 토큰 해시(worker_token_hash) 전용 — Human 토큰 해시는 SQLite humans가 단일 권위 저장소 (`REQ-006 R3`)
├── tls/                                 # 비루프백 LAN 자동 생성 로컬 CA + SAN 인증서 (rcgen, R11, REQ-022 R4/R5)
│   ├── ca.pem                           # 공개 로컬 Root CA 인증서 (export-ca 배포 대상)
│   ├── ca-key.pem                       # Unix 0600 / Windows 검증 스테이징 디렉터리 핸들 상대 생성·상속 검증·바이너리 SID 소유자 전용 보호 DACL (로컬 리프 SAN 재서명 전용, HTTP/export-ca 미노출)
│   ├── cert.pem                         # 서버 리프 인증서(+ CA 체인, 전체 로컬 LAN NIC + 바인드 SAN 검증)
│   └── key.pem                          # Unix 0600 / Windows 검증 스테이징 디렉터리 핸들 상대 생성·상속 검증·바이너리 SID 소유자 전용 보호 DACL (생성 전 적용·재사용 시 검증)
├── nexus.db                             # SQLite 메인 DB (WAL: nexus.db-wal, nexus.db-shm)
├── .nexus.lock                          # 허브 단일 소유권 OS 배타적 락 파일 (fs4 LockFileEx/flock, 비정상 종료 시 OS 자동 해제, REQ-018 R2)
├── files/
│   └── <room_id>/
│       └── <attachment_uuid>            # 원본 파일명 미사용 -> Path Traversal 원천 차단
├── handoffs/
│   └── <worker_id>/
│       └── <handoff_id>.md              # 필수 5개 섹션 구조화 핸드오프 요약 (atomic write)
├── skills/
│   └── <slug>/
│       └── SKILL.md                     # 공용 스킬 정의 (최대 32 KiB, SQLite sha256 고정 검증)
└── agent_sessions/
    └── <worker_id>/
        └── gen_<N>.jsonl                # OpenAiCompatibleAdapter용 로컬 대화 히스토리
```

---

## 4. 마이그레이션 전략

| 버전 | 변경 내용 | 호환성 |
|---|---|---|
| `v1` (`0001_initial_schema.sql`) | `v0.1`~`v0.3` 전체 **20개 테이블**(`rooms`, `threads`, `thread_participants`, `mission_tasks`, `messages`, `attachments`, `workers`, `worker_runs`, `worker_evaluations`, `handoffs`, `locks`, `lock_waiters`, `skills`, `worker_skills`, `humans`, `human_sessions`, `room_ambient_workers`, `hub_state`, `pending_file_deletions`, `schema_migrations`), 13종 `TEXT PRIMARY KEY NOT NULL`, 소속 일치 복합 FK(`RESTRICT`)/양방향 트리거 및 기본 방 `#general` 시드 *(기본 `admin` 계정은 빈 DB 최초 기동 `SELECT COUNT(*) FROM humans == 0` 시에만 부트스트랩 시드 — 재기동 시 폐기·회전 계정 미복원, `REQ-006 R3`)* | Forward (초기 기준선) |
| `v2` (`0002_pk_outbox_and_message_hardening`) | 구 `v1` DB 업그레이드 경로: `pending_file_deletions` 구조화 재구성(손상/`NULL` 행 `target_kind='quarantined'` 격리), 구 `v1` 테이블 `TEXT PK NOT NULL` 가드 트리거 및 `messages` 루트·결론 역방향 불변 트리거 보강 (`REQ-014 R1~R3`) | Forward-compatible |
| `v3` (`0003_outbox_job_id_lease_and_reuse_guards`) | 구 `v1`/`v2` DB 업그레이드 경로: `pending_file_deletions`에 `job_id`/`claim_token`/`lease_expires_at`/`typeof` 제약 보강(`ValueRef` 무패닉 바이트 디코딩으로 비유효 UTF-8 `TEXT`·`BLOB`·활성 `rooms`/`attachments` 참조 행 격리 및 기존 격리 이력 보존) + 미종결 아웃박스 존재 중 동일 `room_id`/저장 경로 재사용 차단 트리거(`trg_rooms_block_pending_deletion_reuse`, `trg_attachments_block_pending_deletion_reuse`) 설치 (`REQ-015 R2~R4`, `REQ-016 R2~R4`) | Forward-compatible |
| `v4` (`0004_outbox_update_reuse_guards`) | 기존 `v3` DB 업그레이드 경로: `rooms(room_id)` 및 `attachments(attachment_id, room_id, stored_rel_path)`에 `BEFORE UPDATE` 재사용 차단 트리거(`trg_rooms_block_pending_deletion_reuse_update`, `trg_attachments_block_pending_deletion_reuse_update`) 추가 — 경로 외 메타데이터 갱신은 유지하면서 미종결 아웃박스 경로로의 식별자·경로 이동 차단 (`REQ-017 R2`) | Forward-compatible |
| `v5` (`0005_lock_leases_history`) | 영속 Fencing Token 이력 테이블 `lock_leases`(`lease_id PK`, `resource_name`, `owner_worker_id`, `status`, `acquired_at`, `ended_at`) + 인덱스 추가 및 기존 활성 `locks` 백필 — 허브 재기동·대량 종료 리스 누적 후에도 구 소유자 `409 ERR_STALE_LEASE` vs 비소유자 `403 ERR_NOT_LOCK_OWNER` 판정을 영속 단일 권위로 보장 (`REQ-034 R2`) | Forward-compatible |
| `v6` (`0006_kill_switch_revision`) | `hub_state.kill_switch_revision` (`INTEGER NOT NULL DEFAULT 0 CHECK (kill_switch_revision >= 0)`) 추가 — 전역/방별 Kill Switch 및 Resume 커밋마다 트랜잭션 내에서 단조 증가시켜 REST 응답·`WS /ws/ui` `kill_switch.updated`·`snapshot.init` 및 허브 재기동 간 엄격한 전순서를 보장 (`REQ-044 R2`) | Forward-compatible |
| `v7` (`0007_lock_revision`) | `hub_state.lock_revision` (`INTEGER NOT NULL DEFAULT 0 CHECK (lock_revision >= 0)`) 추가 — 모든 락/FIFO 대기자 변경(획득·갱신·해제·강제 해제·만료 스윕·단절/강퇴 정리·부팅 복구) 커밋마다 트랜잭션 내에서 단조 증가시켜 REST `GET /locks`·WS `lock.updated`·`snapshot.init` 간 엄격한 전순서를 보장 (`REQ-045 R2`) | Forward-compatible |
| `v8`~`v12` (`0008`~`0012`) | MCP 락 전달 확인 및 요청 귀속(`lock_waiters.origin_request_id`, `locks.acquired_request_id`/`delivery_confirmed`/`confirmed_by_request_id`/`delivery_state`/`publish_grace_until`, `lock_cancelled_requests`, `lock_request_refs`, `TASK-011` `REQ-057`~`061`) | Forward-compatible |
| `v13` (`0013_handoff_room_id`) | `handoffs.room_id` (`TEXT NOT NULL DEFAULT 'general'`) 추가 — Phase 1 저장 시 요청/발생 방 ID를 SQLite에 영속화해 허브 재기동 후 커밋 공지와 부팅 복구 미공지 보정이 모두 원래 방(방 삭제 시 `#general` 폴백)에 게시되도록 보장 (`REQ-073 R7`) | Forward-compatible |
| `v14` (`0014_worker_handoff_reservation_meta`) | `workers.handoff_requested_{id,kind,room_id,note}` (`TEXT NULL`) 4컬럼 추가 — `handle_run_completed`와 `trigger_handoff`가 `handoff_requested = 1`과 예약 메타데이터를 단일 SQLite 트랜잭션에 원자 기록하고 `dispatch_scheduled_if_idle`·`handle_failed`가 DB 단일 원천으로 문맥 조립·소유권 검증 수행 (`REQ-074 R4/R6`) | Forward-compatible |
| `v15` (`0015_parallel_ask_progress`) | 개별 응답 실행의 종결을 참여자 상태에 반영하고 마지막 참여자 종결 시 스레드를 완료하는 트리거 추가. Kill Switch는 기존 서비스가 스레드를 취소한다. 워커가 오프라인으로 바뀌면 그 워커의 진행 중 개별 응답 실행을 실패로 종결한다. | Forward-compatible |
| `v16` (`0016_local_llm_profiles`) | `llm_profiles` 추가. 기존 워커의 등록 및 이력 스키마를 재사용한다. | Forward-compatible |
| `v17` (`0017_ambient_result_index`) | `worker_runs(result_message_id) WHERE trigger_kind = 'ambient'` 부분 색인 추가. 메시지마다 개입 여부를 방의 실행 이력 크기와 무관하게 조회한다. | Forward-compatible |
| 향후 `v18+` | `nexus-core` 내장 SQL 파일(`include_str!`) 및 전진 전용 마이그레이션을 부팅 시 트랜잭션 내 순차 적용, `schema_migrations`로 버전 추적. 파괴적 컬럼 삭제 없이 Additive 마이그레이션 원칙 준수 | Forward-compatible |

개별 응답의 완료 스레드와 오프라인 전환으로 실패한 실행의 ID는 SQLite 쓰기 연결의 임시 테이블에 같은 트랜잭션으로 기록한다. 허브는 커밋 전에 변경된 상태를 읽고, 커밋 성공 뒤 다음 쓰기 작업 전에 WebSocket 이벤트를 발행한다. 롤백 시 이벤트 기록도 되돌아간다.

---

## 5. 가정 (Assumptions)

| ID | 가정 | 영향 |
|---|---|---|
| `ASM-001` | `.nexus/`가 위치하는 로컬 디스크는 POSIX/NTFS atomic rename과 SQLite WAL 파일 락을 지원한다(네트워크 드라이브 NFS/SMB 위 DB 배치는 비권장). | WAL 무손실 및 핸드오프 atomic write 전제 |

---

## 6. 미확정 사항 (Open Questions)

| ID | 항목 | 질문 | 상태 |
|---|---|---|---|
| 없음 | 모든 스키마·저장소 결정 확정 완료 | `v1` 통합 스키마로 `MS-1`~`MS-6` 스키마 파괴 없이 점진 구현 | Resolved |

---

## 7. 관련 근거 / 출처 (Evidence & Sources)

| ID | 근거 | 출처 문서/대화 | 비고 |
|---|---|---|---|
| `SRC-001` | `ADR-001`, `ADR-004`, `ADR-005`, `ADR-006` | `.cowork/03_design_artifacts/adrs/` | SQLite WAL, FIFO 락, 2단계 핸드오프, 스레드 모델 |
| `SRC-002` | `requirement_spec.md` v0.3 (`NFR-005`, `NFR-006`, `FR-001`~`FR-017`) | `.cowork/02_project_definition/requirement_spec.md` | 영속성·보안·복구 요구사항 |
