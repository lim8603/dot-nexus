# Task Registry

> Task 인덱스 및 경량 WBS — `MS-1`~`MS-6` 실행 단위와 의존 관계 관리

---

## 목적

- 현재 진행 중인 Task와 의존 관계를 빠르게 파악한다
- WBS의 기본 인덱스로 사용한다 (`deliverable_plan.md` #5 WBS 기준 문서)
- 상세 실행 계획이 필요한 Task는 `tasks/TASK-*.md`로 확장한다

---

## 기록 규칙

- registry에는 `TASK-000` 같은 더미 ID를 남기지 않는다.
- `담당`, `상태`, `의존`은 실제 운영 상태만 기록한다.

---

## Task 목록

| Task ID | 제목 | 관련 Milestone | 관련 Intent | 관련 User Story | 담당 | 상태 | 마지막 갱신일 | 다음 액션 | 의존 | 문서 경로 | 비고 |
|---|---|---|---|---|---|---|---|---|---|---|---|
| `TASK-001` | Cargo 워크스페이스(5개 크레이트 · 실용적 헥사고날 모듈 구조 · `AppState` 조립 · `HubStore`/Port 3종) & `nexus-protocol` 공통 DTO·에러 계약 초기화 | `MS-1` | `INT-001` | `US-001` | AI | Done | 2026-11-27 | `REQ-013` 사인오프(0/0/1 → R1 즉시 반영, 19/19 테스트 통과) — `TASK-002` 착수 | 없음 | 없음 | `ADR-001` |
| `TASK-002` | SQLite WAL 저장소(`HubStore`, 단일 쓰기 직렬화, 복합 FK `RESTRICT`·삭제 트랜잭션·`pending_file_deletions` 아웃박스·트리거) & `0001_initial_schema.sql`(20개 테이블) 구현 | `MS-1` | `INT-001` | `US-001`, `US-002`, `US-011` | AI | Done | 2026-11-28 | `REQ-021` 최종 사인오프(0/0/0, 47/47 테스트 통과) — `TASK-003` 착수 | `TASK-001` | 없음 | `data_model.md` |
| `TASK-003` | 다중 Human 개별 토큰(`dnx_h_<id>_`, SQLite `humans` 단일 권위 저장소) · 실용 협업형 RBAC(`Admin`/`Member`/`Worker`) · 연결 전용 `dnx_c_` · `up` 메모리 토큰 · 로컬 복구 CLI · 자동 TLS 구현 | `MS-1` | `INT-001` | `US-001`, `US-011` | AI | Done | 2026-11-29 | `REQ-025` 최종 사인오프(0/0/0, 67/67 테스트 통과, `clippy --locked` MSRV 1.85 경고 0건) — `TASK-004` 착수 | `TASK-002` | 없음 | `ADR-002`, `BR-007`, `FR-019` |
| `TASK-004` | 허브 HTTP/WS(`axum`) 방·메시지·스트리밍 파일 업/다운로드(Range, XSS/경로이탈 차단)·Human Presence·mDNS 구현 | `MS-1` | `INT-001` | `US-001`, `US-002`, `US-011` | AI | Done | 2026-11-29 | `REQ-029` 최종 사인오프(0/0/0, **82/82 테스트 통과**, `clippy --locked` MSRV 1.85 경고 0건) — `TASK-005` 착수 대기(`T2` `embedded-ui` feature 적용 예정) | `TASK-003` | 없음 | `FR-001`~`FR-003`, `FR-012`, `FR-019` |
| `TASK-005` | 내장 Web UI(Preact + Signals + Vite → `rust-embed`, `embedded-ui` Cargo feature 분리) 개별 토큰 로그인 · 다중 Human Presence/사용자 관리 모달 · 3단 기본 워크스페이스 구현 | `MS-1` | `INT-001` | `US-001`, `US-002`, `US-011` | AI | Done | 2026-11-29 | `REQ-030`~`033` 전수 해소·사인오프(`inFlightRoomLoads` 공유 Promise 대기 + 역전 재접속 자동 `after_seq` 재생·재실패/로그아웃 취소 방어, Vitest **15/15** · 47.3 KB gzip · Rust **83/83** · 오프라인 기본/`--no-default-features` 양쪽 빌드·`clippy --locked` 경고 0건) → `REQ-033` 0/0/0 사인오프 | `TASK-004` | 없음 | `ui_spec.md` `SCR-001`~`002`, `T2` 해소 |
| `TASK-006` | 공유 자원 락 · Fencing Token(`lease_id`) · 서버 FIFO 대기 큐 원자 승격 · TTL 만료/단절/재기동 복구 엔진 구현 | `MS-2` | `INT-001` | `US-003` | AI | Done | 2026-12-03 | `REQ-037` 통과 권고(0/0/2 → R1·R2 즉시 보완 및 통합 테스트 도메인 리네임 `199d15c`, 기준점 `3932c69` 전진, `fmt`/`clippy --locked` 양 feature 경고 0건 · Rust **98/98** · `locks_and_fifo` **14/14** 양 feature 통과) — `TASK-007` 착수 대기 | `TASK-004` | 없음 | `ADR-004`, `BR-004` |
| `TASK-007` | 동적 지휘자 · 마크다운 멘션 파서(자기/코드블록 차단) · 방 턴 예산(Per-Dispatch) · Kill Switch/Resume · `DispatchFence (RwLock)` + 워커별 `WorkerOutboundGate` 구현 | `MS-2` | `INT-001` | `US-004` | AI | Done | 2026-12-04 | `REQ-043` 통과 권고(0/0/1 · 기준점 `1a6cd8c` 전진) 수락 + Minor 1 즉시 보완(`41ee246`, `fmt`/`clippy --locked` 양 feature 경고 0건 · Rust **120/120** · `leader_budget_killswitch` **15/15** · CLI **7/7** 양 feature 통과) — `TASK-008` 착수 | `TASK-004` | 없음 | `ADR-006`, `BR-003`, `BR-006` |
| `TASK-008` | Web UI 좌측 락/FIFO 패널 · 상단 지휘자/턴예산/Kill Switch 바 · 우측 워커 기본 패널 연동 | `MS-2` | `INT-001` | `US-003`, `US-004` | AI | Done | 2026-12-04 | `REQ-046` 통과 권고(0/0/1 · 기준점 `d458d51` 전진) 수락 + Minor 1 즉시 반영(`interface_contract.md` 리비전 계약 보강; `HubStore::read` `BEGIN DEFERRED` 단일 WAL 스냅샷, SQLite `v6`/`v7` `kill_switch_revision`/`lock_revision` 양방향 REST/WS/`snapshot.init` 순서 보장, `web/dist/` **52.40 kB gzip** · 외부 URL 0건 · Vitest **27/27** · 양 feature Rust **121/121** · `fmt`/`clippy --locked` 경고 0건) — **`MS-2` 완료**, `MS-3` `TASK-009` 착수 대기 | `TASK-005`, `TASK-006`, `TASK-007` | 없음 | `ui_spec.md` |
| `TASK-009` | `dot-nexus agent` 상시 대기 데몬 (`WS /ws/worker`, `conn_epoch`/`dnx_c_`, 재연결 `rebound_runs` 조정, 단절 `30s` 데드맨 취소, `cancelled_run_ids` 툼스톤) | `MS-3` | `INT-001` | `US-001`, `US-005` | AI | Done | 2026-12-05 | `REQ-051` 통과 권고(0/0/1 · 기준점 `858bb02` 전진) 수락 + Minor 1 즉시 보완(`ee22e49`: 구 허브 ID 전용 재등록 확인 시 `context_pct` 초기화 · 허브 `turn_count_in_gen = MAX(...)` 비역행 · `interface_contract.md` §3.2 호환 제약 명시 · 회귀 추가; 양 feature `fmt`/`clippy --locked` 경고 0건 · Rust **150/150** · 최신 릴리즈 유휴 RSS **10.20 MB**[Private 2.03 MB `<= 20 MB`]) — `TASK-010`(`AgentAdapter` 5종) 착수 대기 | `TASK-007` | 없음 | `D7`, `NFR-003` |
| `TASK-010` | `AgentAdapter` 트레이트(`supports_enforced_readonly_plan` + `model_id` 포함) 및 5종 어댑터 구현 | `MS-3` | `INT-001` | `US-005` | AI | Done | 2026-12-05 | `REQ-055` 통과 권고(0/0/1 · 기준점 `a86442b` 전진) 수락 + Minor 1 즉시 보완(`fb6bc9a`: 범용 읽기 전용 프로브 정상 종료 코드 `outcome.status.success()` 검사·모듈 주석 동기화·종료 오류 회귀; 5종 어댑터·프로세스 트리 격리·실제 워크트리 루트/하위 6종 OS 읽기 전용 프로브·호출 전 단일 절대 기한·2단계 대기 세션 커밋/하트비트 지표 보존·Claude 호출 단위 컨텍스트 %; 양 feature `fmt`/`clippy --locked` 경고 0건 · Rust **189/189** 통과) — `TASK-011`(`dot-nexus mcp`) 착수 대기 | `TASK-009` | 없음 | `ADR-003`, `B1` |
| `TASK-011` | `dot-nexus mcp` stdio JSON-RPC 2.0 서버 + 내부 WS 하트비트 + `v0.1` 기본 10종 MCP 툴(Bounded Wait + `lease_id`) 구현 | `MS-3` | `INT-001` | `US-003`, `US-005` | AI | Review | 2026-12-06 | `0312f45` 구현 + `REQ-056`~`058`(`31e4661`, `b3fa6a6`, `b84fe99`) + `REQ-059` R1~R4 전수 해소(`1792284`: SQLite v10 `lock_request_refs` 다중 요청 귀속, `stdout` 출력 전 Pre-Publish Confirm 및 `confirmed: true` 엄격 검증, 개행 공개 vs `flush()` 분리 판정, 부팅 복구 미확정 락 삭제 `lock_revision` 증가; 양 feature `fmt`/`clippy --locked` 경고 0건 · Rust **215/215** 통과) → `REQ-060` 재검증 대기 | `TASK-006`, `TASK-007` | 없음 | `ADR-004`, `BR-007` |
| `TASK-012` | 2단계 원자적 컨텍스트 핸드오프(`generation` 귀속 · `turn_count_in_gen` 초기화 · ACK 멱등 재응답 · `.cowork/` 연계) 구현 | `MS-3` | `INT-001` | `US-006` | AI | Planned | 2026-11-25 | 구 세대 지연 완료 격리(`R4`), 커밋 전/후 크래시 복구, Web UI 원클릭 버튼 연동 | `TASK-010` | 없음 | `ADR-005`, `FR-009` |
| `TASK-013` | 스레드 기반 `개별 응답(Parallel Ask)` · 전 경로 `BlindGuard`(프롬프트/REST/MCP/WS) · MCP 스레드 2종 툴(`list_threads`/`read_thread`) 구현 | `MS-4` | `INT-001` | `US-007` | AI | Planned | 2026-11-25 | 전 경로 블라인드 격리·Human 진행 표시(`R8`), MCP 12종 확장(`R10`) 및 `SCR-003` UI 검증 | `TASK-010`, `TASK-011`, `TASK-008` | 없음 | `FR-014` |
| `TASK-014` | 워커 업무 이력(`worker_runs`) 조회 API 및 Web UI 워커 이력 드로어(`SCR-004`) · 모바일 반응형(`SCR-005`) 구현 | `MS-4` | `INT-001` | `US-007`, `US-002` | AI | Planned | 2026-11-25 | 워커별 실행 타임라인·원문 점프 및 `< 1024px` 하단 탭/PWA 검증 | `TASK-013` | 없음 | `FR-016`, `FR-011` |
| `TASK-015` | `v0.1` 폐쇄망 종단 검증(외부 요청 0건, LAN 원격 브라우저 CA 신뢰 HTTPS/WSS 로그인, Tier 2 OS 접근 거부) · Win/Linux(`x64`/`arm64`)/macOS(`macos-latest`: `aarch64-apple-darwin` 테스트 · `x86_64-apple-darwin` 교차 빌드) CI·릴리즈 검증 | `MS-4` | `INT-001` | `US-001`~`US-007` | Joint | Planned | 2026-11-28 | `test_strategy.md` 수립, GitHub Actions `windows-latest`/`ubuntu-latest`/`macos-latest`(`aarch64-apple-darwin`·`x86_64-apple-darwin`) 빌드·테스트(`T3`), 브라우저 CA 신뢰(`REQ-003 R9`)·Tier 2 `EACCES`(`R7`)·`NFR-001`~`006` 증적 수집 | `TASK-012`, `TASK-014` | 없음 | `v0.1` 릴리즈 게이트, `T3` |
| `TASK-016` | `ThreadOrchestrator` 엔진 — 라운드테이블 토론(`Debate`: 사전 예약 결론 슬롯·시간 최우선 만료·폴백 마감) 구현 | `MS-5` | `INT-001` | `US-008` | AI | Planned | 2026-11-26 | 마지막 라운드 vs 기한 동시 만료(`REQ-003 R8`), `Summarizing→Cancelled`, 의장 실패 폴백 검증 | `TASK-015` | 없음 | `ADR-006`, `FR-015` |
| `TASK-017` | `ThreadOrchestrator` 엔진 — 자율 미션(`Mission`: 강제 `ReadOnlyPlan`·`Paused` 수동 보정/CAS 동결·승인 3액션 분기·`task_revision` 불변 귀속·`nexus-task-result` & `worker_runs.mission_task_outcome` 3경로 완료 판정 단일화·모든 미션 `max_turns>=3`) + MCP 의장 2종 툴 구현 | `MS-5` | `INT-001` | `US-008` | AI | Planned | 2026-11-26 | `approve`/`revise`/`cancel`(`REQ-007 R3`), 구 개정 `409 ERR_STALE_TASK_REVISION`(`REQ-008 R1`), 동일 실행의 데몬·REST·MCP 교차 경로 대조(`blocked`/`in_progress`/`invalid`→`409 ERR_RUN_OUTCOME_NOT_DONE`, 유효 `done`→원자 완료 `REQ-009 R1`) 검증 | `TASK-016` | 없음 | `BR-008`, `RSK-007` |
| `TASK-018` | Web UI 토론·자율 미션 입력창 옵션 바 · `Paused` 수동 계획 보정 인라인 편집기 · 승인자 배지 · 체크리스트(`SCR-003`) 구현 | `MS-5` | `INT-001` | `US-008` | AI | Planned | 2026-11-26 | 실시간 `mission_tasks.updated`, `Paused` 편집→`ready-for-approval` CAS, 승인 3액션·승인자 표시(`REQ-006 R2`, `REQ-007 R3`), `max_turns 3..100` E2E | `TASK-017` | 없음 | `v0.2` 스레드 UI |
| `TASK-022` | 방별 상시 청취 · 자율 개입 엔진(`AmbientCoordinator`: 혼합 디바운스·`worker_runs(queued)` 동시 원자 예약·`uq_worker_runs_ambient_dedup`·`auto_fanout_used` 4·`selected.len()` 차감·`DispatchFence`+`WorkerOutboundGate` 단일 직렬화·스트림 보류) & Admin UI 설정 패널 구현 | `MS-5` | `INT-001` | `US-012` | AI | Planned | 2026-11-26 | 스트리밍 `[[NO_REPLY]]` 비노출(`REQ-006 R8`), 적격 0·1명·상이 `debounce_ms`(`REQ-007 R5`), **Kill Switch 단일 직렬화 검증** — ① 취소 선확정(**DB 취소 커밋 직후·게이트 등록 직전 중단점**에서 `dispatch_start` 차단 → `dispatch.request` 배제·워커 기동 0회·예약/예산 각 1건), ② 요청 선적재(`CAS + FIFO 적재` 후 Kill Switch → FIFO 순서 취소 수렴), ③ 전송 실패·재기동 정확히 1건 정리 및 중복 차감 0건(`REQ-008 R4`, `REQ-009 R2`, `REQ-010 R1`) 검증 | `TASK-015` | 없음 | `FR-020`, `RSK-009`, `v0.2` 완료 |
| `TASK-019` | 스킬 공유 저장소(`.nexus/skills/` SQLite `sha256` 고정·리로드) · 데몬 자동 주입 + MCP `list_skills` 툴(15종 완성) 구현 | `MS-6` | `INT-001` | `US-009` | AI | Planned | 2026-11-26 | 해시 변조 로드 거부(`R1`), 크기/경로/`Member`·`Worker` `403` 차단, MCP 15종 완성(`R10`) 및 핸드오프 주입 테스트 | `TASK-015` | 없음 | `FR-017`, `RSK-008` |
| `TASK-020` | 다중 평가자 워커 평가(본인 행 `UPSERT`·본인/`Admin` 삭제·불변 모델 스냅샷) · CTE 리더보드(`NO_REPLY` 제외·`succeeded`+`mission_task_outcome='done'`+`task_revision` 일치 완료 귀속) · Web UI(`SCR-004`) 구현 | `MS-6` | `INT-001` | `US-009`, `US-010` | AI | Planned | 2026-11-26 | 구 개정 승격 차단(`REQ-008 R1`), `blocked`/`in_progress`/`invalid` 실행의 REST/MCP 교차 완료 시도 `409 ERR_RUN_OUTCOME_NOT_DONE` 및 리더보드 미집계(`REQ-009 R1`), `running` 미노출(`REQ-007 R2`), 본인 수정/`Admin` 삭제 전용(`REQ-006 R6`) 검증 | `TASK-018`, `TASK-019`, `TASK-022` | 없음 | `FR-018`, `F6` |
| `TASK-021` | `v0.3` 전체 통합 검증 및 영문 공식 산출물(`docs/`, `README.md`, `deliverable_plan.md` 14종) 생성 | `MS-6` | `INT-001` | `US-001`~`US-012` | Joint | Planned | 2026-11-26 | `deliverable_plan.md` 14종 영문 산출물 생성 및 Gate 5 점검 | `TASK-020` | 없음 | `v0.3` 릴리즈 |

- `상태`: `Planned` / `In Progress` / `Review` / `Done`
- `마지막 갱신일`: `YYYY-MM-DD`
