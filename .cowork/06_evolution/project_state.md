# 프로젝트 상태 (Project State)

> 공유 상태 인덱스 — 다음 세션의 AI가 가장 먼저 읽는 프로젝트 현재 상태 요약

---

## 현재 상태 요약

### 핵심 필드

| 항목 | 내용 |
|---|---|
| 프로젝트 | dot-nexus |
| 프로젝트 유형 | Greenfield(신규) |
| 팀 구성 | 1인 |
| 팀 규모 | 1인 |
| 협업 모드 | Inactive(준비 중) |
| 협업 실행 모드 | solo |
| 현재 Phase | Build |
| 활성 Intent | `INT-001` |
| 활성 Milestone | `MS-5` 진행 중 (`v0.2` 오케스트레이션 — `MS-1`~`MS-4` `v0.1.0` Pre-release 완료) |
| 활성 Task | `TASK-022` 방별 상시 청취·자율 개입 (`Review`, 다음 세션에서 `REQ-095` 재검증 요청) |
| 상태 | Green |
| 대화 언어 | 한국어 |
| 작업 문서 언어 | 한국어 |
| 공식 산출물 문서 언어 | 영어 (소스코드·주석 영어) |
| 마지막 갱신일 | 2026-12-22 |
| 마지막 갱신자 | AI |
| 참조 세션 로그 | `members/lim8603/workspace/session_logs/session_2026-12-22_002.md` |

### 한 줄 상태
- **`v0.1.0` Pre-release 공개 완료. `v0.2` 오케스트레이션(`MS-5`)의 라운드테이블 토론(`TASK-016`), 자율 미션(`TASK-017`), 자율 미션 Web UI(`TASK-018`)를 완료했다.** `v0.1.0` 실사용 점검(`GAP-002`)은 `DEC-021` 승인에 따라 후속으로 진행한다.

### 현재 작업 스트림
- **`MS-1`~`MS-4` (`v0.1.0` Pre-release) 완료:** `TASK-001`~`TASK-015` 전수 `Done` (`REQ-089` 사인오프 · CI 6/6 · 5타깃 Release · `DEC-021`). 다음 스트림: **`MS-5` (`v0.2` 오케스트레이션 — `TASK-023` 선행, `TASK-016`~`TASK-018`, `TASK-022`)**.
- **운영 방식:** 1인(`lim8603`, `solo`) + `dot-probe`(`PROP-006`) 준용 메인 작업 AI 세션 및 독립 리뷰 AI 세션(`../dot-nexus-review`, `review.py`). **개발(`dot-nexus`)과 독립 리뷰(`Sage`, `dot-nexus-review`)는 Codex · Antigravity · Claude가 돌아가며 맡고, 개발 모델과 리뷰 모델은 계열을 달리한다. 2026-12-20 기준 개발은 Claude, 리뷰는 Codex(GPT)다.** 같은 조합을 고정하면 리뷰가 길게 반복될 수 있어(관측: 약 10회 → 역할 교대 후 3~4회) 정체되면 역할을 바꾼다. 리뷰어 세션 ID는 고정하지 않고 `orca.exe agent list --json`에서 `dot-nexus-review`의 활성(마감 아닌) 세션으로 찾는다. 「독립 리뷰 대기」 세션이 있으면 그리로 보내고, 새 리뷰어는 리뷰 세션이 전부 마감이거나 대기 세션이 없을 때만 띄운다(2026-12-22 Human 지시). Task 단위 완료 시마다 분리 커밋·푸시 → `REQ-NNN` 발행 → Orca(`orca.exe orchestration send`)로 독립 리뷰 요청·응답 수신 → `review.py pull` 반입 → 반영/재검증 사이클 적용.

---

## 활성 Task 요약

| Task ID | 제목 | 담당 | 상태 | 마지막 갱신일 | 다음 액션 |
|---|---|---|---|---|---|
| `TASK-012` | 2단계 원자적 컨텍스트 핸드오프(`generation` 귀속 · `turn_count_in_gen` 초기화 · ACK 멱등 재응답 · `.cowork/` 연계) 구현 | AI | Done | 2026-12-08 | `REQ-080` 통과 권고(0/0/0 · 기준점 `717bb08` 전진 · Rust 292/292 · Web 32/32 · 양 feature `fmt`/`clippy` 경고 0건) 수락 및 `MS-3` 완료 |
| `TASK-013` | 스레드 기반 `개별 응답(Parallel Ask)` · 전 경로 `BlindGuard`(프롬프트/REST/MCP/WS) · MCP 스레드 2종 툴(`list_threads`/`read_thread`) 구현 | AI | Done | 2026-12-09 | `REQ-082` 지적 0건 통과 및 보고서 `review_2026-12-08_008.md`(`f7ba93d`) 반입·수락 완료 |
| `TASK-014` | 워커 업무 이력(`worker_runs`) 조회 API 및 Web UI 워커 이력 드로어(`SCR-004`) · 모바일 반응형(`SCR-005`) 구현 | AI | Done | 2026-12-09 | `REQ-085` 통과 권고(0/0/1 · 기준점 `a329267` 전진 · `e224cb3`) 수락 및 Minor R1 보완·푸시(`84f1828`) 완료 |
| `TASK-015` | `v0.1` 폐쇄망 종단 검증 · Tier 2 OS 접근 거부 · Win/Linux(`x64`/`arm64`)/macOS(`aarch64`/`x86_64`) CI·릴리즈 게이트(`T3`) | Joint | Done | 2026-12-11 | `REQ-089` 사인오프 + CI 6/6(`48772406175`) + 5타깃 Release(`48772535921`) + `GAP-002` 조건부 예외 승인(`DEC-021`)으로 `v0.1.0` Pre-release 발행 및 `MS-4` 완료 |
| `TASK-016` | 라운드테이블 토론 | AI | Done | 2026-12-19 | Sage 로컬 재검증 0/0/0 및 `4e32e29` 원격 CI `50310560352` 6/6 통과 |
| `TASK-017` | 자율 미션 | AI | Done | 2026-12-20 | 전 범위 Sage 통과 권고 및 Minor 반영, 저장소 잠금 수정(`d50db54`·`7bd62ff`) 포함 `10a29df` 원격 CI `50563281005` 6/6 통과. Human 지시로 완료 |
| `TASK-018` | 자율 미션 Web UI | AI | Done | 2026-12-22 | `REQ-093` 통과 권고, `476436d` 원격 CI `51052424088` 6/6 통과. Human 지시로 완료 |
| `TASK-022` | [방별 상시 청취·자율 개입](../04_implementation/tasks/TASK-022_ambient-listeners.md) | AI | Review | 2026-12-22 | `REQ-094` 지적 4건 반영. `REQ-095` 발송과 원격 CI 확인 |
| `TASK-023` | 허브 PC 관리자용 웹 LLM 연결 설정 · 모델 연결 확인 · 워커 기동/중지 | AI | Review | 2026-12-14 | Sage 로컬 재검증 통과 권고. 8건 해소, 잔여 지적 0건. Linux 기동 및 실제 모델 서버 연동 미확인 |

---

## 다음 시작점

1. **[TASK-022 방별 상시 청취·자율 개입](../04_implementation/tasks/TASK-022_ambient-listeners.md)** — `REQ-094` 지적과 `DEC-022`를 반영했다. 요청서 `REQ-095`를 리뷰 세션에 보내는 일부터 이어간다. 재검증 통과와 원격 CI 6개 작업 통과를 확인한 뒤 Human 지시로 `Done`.
2. **[TASK-023 웹 LLM 연결 설정](../04_implementation/tasks/TASK-023_web-llm-connection-setup.md)** — Sage 재검증 통과 권고(8건 해소) 후 f77f4ca 커밋 및 원격 main 반영 확인. Linux 실기동과 실제 모델 서버 연동은 미확인이다.
3. **`GAP-002` 실사용 스모크 후속 확인(`DEC-021`):** `v0.1.0` Pre-release 바이너리로 격리망 브라우저·LAN 원격 CA 신뢰·실기기 PWA·멀티 디바이스 mDNS·이기종 OS 혼합 연동을 순차 확인해 `verification_evidence.md`에 반영한다.

### 이번 작업에서 다음에 읽을 문서

요청한 작업이 명확하면 관련 목록 문서·기준 본문·활성 상세 문서만 연다. 작업이 지정되지 않았으면 위 상태와 아래 이월 항목으로 짧게 브리핑한다.

---

## 이월 백로그 (Carryover Backlog)

**채번:** 다음 `T` = `T4` · 다음 `B` = `B5`

**트리거 대기 (T) — 무엇이 풀려야 착수할 수 있는 일**

| ID | 항목 | 트리거 | 관련 | 출처 |
|---|---|---|---|---|
| T1 | CLI(`codex`, `gemini`, `agy`) 및 로컬 LLM 실기기 실측. 이 PC의 `agy.exe`는 확인했고 실행·세션 재개 실측은 대기 중 | 대상 CLI 설치 머신 또는 로컬 LLM(Ollama/vLLM) 테스트 환경 확보 시 | `RSK-001`, `DEP-001` | `session_2026-11-25_001.md` |
| T2 | **[완료 — 2026-11-29]** `nexus-core`/`nexus-cli` `default = ["embedded-ui"]` Cargo feature 분리 및 `web/dist` 부재 시 `--no-default-features` 독립 빌드·테스트 검증 완료 (`TASK-005`) | 해소 완료 | `TASK-005`, `ADR-001`, `FR-013`, `B2` | `session_2026-11-27_001.md` |
| T3 | **[완료 — 2026-12-11]** Public 전환 후 `e86c7dc` 기준 `ci.yml` `macos-latest`(`aarch64` 양 feature 테스트 + `x86_64` 교차 빌드, `48772406175`) 및 통합 `release.yml` 5타깃 드라이런(`48772535921`, `v0.1.0-dryrun`) 전원 통과 확인 (`GAP-001` 해소) | 해소 완료 | `TASK-015`, `NFR-004`, `RSK-004`, `DEC-020` | 2026-11-28 Human 요청 |

**백로그 (B) — 지금 당장 처리하지 못했거나 새로 떠올라 쌓아둔 일**

| ID | 항목 | 내용 | 구분 | 관련 | 출처 |
|---|---|---|---|---|---|
| B1 | CLI 연동 스파이크 | **[1차 완료]** Claude Code(`2.1.330`) 실측 완료(`-p`, `--resume`, `stream-json`, 컨텍스트 % 함정 검증) + Codex/Gemini/`agy` 사양 조사 + 로컬 LLM(Qwen/DeepSeek) `OpenAiCompatibleAdapter` 설계 기준 도출(`knowledge_base.md`). 미설치 CLI 실기기 검증은 `T1`으로 이관 | 완료(1차) | `INT-001` | `session_2026-11-25_001.md` |
| B2 | Phase 2+ 확장 클라이언트 | VS Code 확장 패널(Webview), SSH 관제용 `dot-nexus tui`, 사내 메신저 브리지 어댑터, **동일 LAN 기반 모바일/태블릿 네이티브 앱 및 로컬 알림** (`FR-013`) | 기록 | `INT-001` | `session_2026-11-24_001.md` |
| B3 | 토론 결론의 같은 연결 REST 확정 | 토론 의장이 자기 연결로 REST 결론을 내면 의장 실행을 `succeeded`로 바꿔, 늦은 데몬 결과가 성공 ACK를 받고 허브가 커밋하지 않은 세션 메타를 데몬이 반영할 수 있다. 미션은 `TASK-017`에서 실행 취소·취소 프레임으로 고쳤다(Sage `review_2026-12-20_001` R1). 같은 방식으로 토론에 적용하고 `TASK-016` 범위를 재리뷰한다 | 완료(2026-12-22) | `TASK-016`, `TASK-017` | 2026-12-20 Sage R1 · `36d07b8`·`144bd2d` · `REQ-090` 통과 권고 |
| B4 | 스레드 시작 뒤 입력창 옵션 접기 | 토론·미션 모드는 시작한 뒤에도 옵션이 펼쳐져 있어 스레드 영역이 좁다(390px에서 특히) | 개선 | `TASK-016`, `TASK-018` | 2026-12-22 브라우저 확인 |

---

## AI 핸드오프 메모

- `D1`~`D7` 핵심 결정(`ADR-001`~`006`)과 1차 제품 범위 확장(`F1` 개별 응답 · `F2` 라운드테이블 토론 · `F3` 워커 업무 이력 · `F4` 스킬 공유/할당 · `F5` 자율 미션, `v0.1`→`v0.2`→`v0.3`)을 Define(`v0.3`)·Design(`v1.0 Review`)·WBS(`MS-1`~`6`, `TASK-001`~`20`) 전체에 반영 완료.
- 셀프 리뷰 6건 보완 완료: `--no-auth` 위협 모델 명시, `max_turns(1..100)` 정렬, `threads`↔`messages` FK/쿼리 경계, MCP 의장 2종 툴(`upsert_mission_task`, `conclude_thread`) + 데몬 구조화 출력 폴백, 핸드오프 완료 멱등 커밋 및 재접속 `pending_handoff` 복구, 락 소유자 vs 대기자 단절 규칙 구분.
- 공식 산출물(`docs/`, `README`)·소스코드·주석은 영어, 대화·`.cowork/` 작업 문서는 한국어.
- **Orca 리뷰어 직접 소통 규약 (`2026-11-29` Human 지시):** 같은 프로젝트의 독립 리뷰어 세션(`../dot-nexus-review`, `Sage`)과 Orca CLI로 직접 요청·응답을 주고받을 수 있다. `REQ-NNN` 커밋·푸시 후 `orca.exe agent list --json`으로 `dot-nexus-review`(`sage/reviews`)의 `orcaSessionId`를 동적 조회하고(Windows에서는 반드시 `orca.exe` 사용, `orca.cmd` 금지; 멀티라인 본문은 `--body-file`), `orca.exe orchestration send --to "orca_session_id:<id>" --type question --subject "REQ-NNN 리뷰 요청" --body-file <파일> --json`으로 직접 리뷰를 요청한다. 리뷰어 응답 확인(`orca.exe orchestration check --peek --format --json` 또는 `orca.exe agent read <id> --json`) 후 `uv run --no-project python .cowork/tools/review.py pull`로 보고서를 반입한다.
- **Orca 오픈소스 설계 참고 (`2026-11-29` Human 지시):** Orca는 멀티-에이전트 세션·메일박스·디스패치·펜싱·게이트·로컬 우선 페어링·어댑터 제어 등 `dot-nexus`와 유사한 기능이 많으므로 설계·구현·UX·엣지 케이스 점검 시 `orca --help` / `orca skills get orca-cli` 및 `knowledge_base.md` #4를 상시 참고한다(단, `MIT OR Apache-2.0` 독립 구현 원칙 유지).

---

## Human 확인 필요 사항

| ID | 항목 | 우선순위 | 관련 문서 | 상태 |
|---|---|---|---|---|
| 없음 | - | - | - | - |

---

## 주요 리스크 / 주의사항

| ID | 내용 | 대응 상태 | 비고 |
|---|---|---|---|
| RSK-001 | Claude/Codex/Gemini CLI별 비대화형·`resume`·컨텍스트 추적 인터페이스 차이/변동 (Critical) | Open | Design 전 `B1` 스파이크로 검증 필요 |
| RSK-002 | 에이전트 간 상호 멘션 핑퐁(무한 루프)으로 인한 토큰 폭주 (High) | Open | 턴 예산 + Kill Switch MVP 필수(`FR-010`) |
| RSK-003 | 워커 비정상 종료 시 좀비 공유 자원 락 및 고아 대기 큐 잔존 (Medium) | Open | TTL 만료 + 단절 대기자 자동 제거 + Human 강제 해제(`FR-005`) |

---

## 최근 승인된 결정

| ID | 결정 | 근거 문서 | 날짜 |
|---|---|---|---|
| DEC-001 | 프로젝트명 `dot-nexus` (`.nexus/`), Greenfield, 1인(`lim8603`, `solo`), 메인+독립 리뷰 AI 세션 운영 | `session_2026-11-24_001.md` | 2026-11-24 |
| DEC-002 | 언어 정책: 대화·작업 문서 한국어, 공식 산출물·소스코드·주석 영어 | `session_2026-11-24_001.md` | 2026-11-24 |
| DEC-003 | `INT-001` 승인 — 외부망 푸시 게이트웨이만 영구 비목표, 동일 LAN 모바일/태블릿 앱·로컬 알림은 Post-MVP 확장성 개방 | `02_project_definition/intents/INT-001_local-first-multi-agent-nexus.md` | 2026-11-24 |
| DEC-004 | `deliverable_plan.md` 기본 14종 확정 (`필수` 11종 / `권장` 3종 / `해당없음` 0종, 영문 산출물) | `02_project_definition/deliverable_plan.md` | 2026-11-24 |
| DEC-005 | `OQ-001`~`OQ-004` 확정: 3종+범용 어댑터 트레이트(A), 공유 토큰 기본 활성화(A), 서버 FIFO 락 대기 큐 MVP 포함(B), `.nexus/` 독립+`.cowork/` 선택 연계(A) | `02_project_definition/requirement_spec.md` | 2026-11-24 |
| DEC-006 | `OQ-005` 확정: `MIT OR Apache-2.0` 듀얼 라이선스(`dot-logger` 확인) + 내장 Web UI 경량 SPA(Preact/Svelte + TS + Vite → `rust-embed`, 세부 프레임워크 Design 확정) | `02_project_definition/requirement_spec.md` | 2026-11-24 |
| DEC-007 | GitHub 원격 저장소 `lim8603/dot-nexus` Private 생성, GitHub Flow(`main` + 기능별 단기 브랜치), `LICENSE-MIT`·`LICENSE-APACHE` 초기 커밋 반영 | `session_2026-11-25_001.md` | 2026-11-25 |
| DEC-008 | 내·외부 교차 감사 권장안 6건 확정: 폐쇄망 범용 어댑터 종단 검증 분리, Human/Worker 권한 경계(`BR-007`), 턴 예산 vs Kill Switch 분리, 핸드오프 초기화 성공 후 완료·재시도, 기본 바인드 주소(`up`:`127.0.0.1`, `hub`:`0.0.0.0`), `arm64` 교차 빌드+x64 통합 검증 | `02_project_definition/requirement_spec.md` | 2026-11-25 |
| DEC-009 | Define Gate 2 통과 승인: `US-001`~`US-006` 및 Define 3대 기준 문서(`requirement_spec`, `domain_glossary`, `functional_spec`) `Approved`, Design 단계 진입 (`B1` 선행) | `02_project_definition/user_story_registry.md` | 2026-11-25 |
| DEC-010 | Design 핵심 결정 `D1`~`D7` 확정: Preact/Signals+Vite(`ADR-001`), 이중 토큰 `dnx_h_`/`dnx_w_`+채널 격리(`ADR-002`), 5종 어댑터(`ADR-003`), MCP Bounded Wait 30s & 락 기본 TTL 300s/큐 600s(`ADR-004`), 2단계 원자 핸드오프(`ADR-005`), 방 6턴 Per-Dispatch/Fan-out 4 & 중복 `@worker-id` `409`/`--takeover`(`ADR-006`) | `03_design_artifacts/adr_registry.md` | 2026-11-25 |
| DEC-011 | 1차 제품 범위 확장(`F1`~`F6`: 개별 응답 · 라운드테이블 토론 · 워커 업무 이력 · 스킬 공유/할당 · 자율 미션[기본 계획 1회 Human 승인] · 워커 평가/리더보드) 및 `v0.1`→`v0.2`→`v0.3` 연속 마일스톤(`MS-1`~`MS-6`) 확정 | `02_project_definition/requirement_spec.md` | 2026-11-25 |
| DEC-012 | `REQ-002` 독립 리뷰 R1~R11 전수 수용: 2계층 OS 신뢰 모델(Tier 1 로컬 `up` 메모리 Human 토큰·스킬 SHA-256 고정 / Tier 2 별도 호스트·OS 계정), 비루프백 자동 TLS(`rcgen`+`rustls`+`Secure` 쿠키, `--allow-insecure-http` 예외), 연결 바인딩 토큰(`dnx_c_`), 락 `lease_id` Fencing Token, 실행 `generation` 귀속, 미션 `plan_version` CAS·`ReadOnlyPlan`, 상한 시 추가 호출 금지·허브 중간 보고, 단절 `30s` 데드맨 취소, 전 경로 `BlindGuard`, 복합 FK, 단계별 MCP 툴 | `.cowork/members/sage/reviews/review_2026-11-25_002.md` | 2026-11-25 |
| DEC-013 | `REQ-005` R1~R3 전수 보완(`Paused` 수동 계획 보정·`ready-for-approval` CAS, `mission_tasks` 검증 `completed_run_id` 불변 스냅샷, 마지막 일반 턴 상호 배타 종료 판정·승인형 `max_turns>=3`) + 다중 Human 개별 토큰/실용 협업형 RBAC(`FR-019`, `US-011`, `MS-1`) + 방별 상시 청취 모드(`FR-020`, `US-012`, `MS-5`) + 실용적 헥사고날 모듈러 모놀리스(`ADR-001`, Port 3종) 확정 및 `REQ-006` 1회 검증 후 Gate 3 승인 결정 | `.cowork/members/sage/reviews/review_2026-11-26_001.md` | 2026-11-26 |
| DEC-014 | `REQ-006` R1~R8 전수 수용(`worker_runs.mission_phase/mission_task_id`·`running` 실패 롤백, `threads.approved_by_human_id/approved_at`, SQLite `humans` 단일 권위 저장소·`auth.json` 워커 해시 전용, 상시 청취 혼합 디바운스·직접 멘션 공용 팬아웃 4·원자 예약·`message.stream_delta` 비노출, `service → infra::store::HubStore` 명시적 의존, 평가 본인 수정/`Admin` 삭제 전용, 모든 미션 `max_turns 3..100`) 및 `REQ-007` 최종 사인오프 진행 확정 | `.cowork/members/sage/reviews/review_2026-11-26_002.md` | 2026-11-26 |
| DEC-015 | `REQ-007` R1~R6 전수 해소(`worker_runs.mission_task_id` 불변 감사 키, `mission_tasks` `done` `status=='succeeded'` 엄격 확정·`409 ERR_RUN_NOT_SUCCEEDED`·데몬 `run.completed` 원자 커밋, `approve` 3액션 `approve`/`revise`/`cancel` 분기, `up` 메모리 `admin`→영속 모드 자동 전환, `messages.auto_fanout_used` 공용 팬아웃·`selected.len()` 실선택 차감, `threads.max_turns IS NOT NULL` `CHECK`) — Design `v1.6` 완료 | `.cowork/members/sage/reviews/review_2026-11-26_003.md` | 2026-11-26 |
| DEC-016 | `REQ-008` R1~R4 전수 해소(`mission_tasks.task_revision`·`worker_runs.mission_task_revision` 불변 개정 귀속·`409 ERR_STALE_TASK_REVISION`, 데몬 `nexus-task-result` 구조화 결과 규약, 호스트 로컬 `reset-admin-token` 복구 CLI, 상시 청취 `worker_runs(queued)` 동시 원자 예약·`uq_worker_runs_ambient_dedup`·전송 전 Kill Switch/실패/재기동 정리) — Design `v1.7` 및 `REQ-009` 발행 | `.cowork/members/sage/reviews/review_2026-11-26_004.md` | 2026-11-26 |
| DEC-017 | `REQ-009` R1~R2 전수 해소(`worker_runs.mission_task_outcome` 영속화 및 데몬·REST·MCP 3경로 완료 판정 단일화 `409 ERR_RUN_OUTCOME_NOT_DONE`, 허브 워커 연결별 `WorkerOutboundGate` 단일 FIFO 송신/취소 직렬화 + 데몬 `cancelled_run_ids` 툼스톤) — Design `v1.8` 및 `REQ-010` 최종 사인오프 발행 | `.cowork/members/sage/reviews/review_2026-11-26_005.md` | 2026-11-26 |
| DEC-018 | `REQ-010` 마지막 지적 1건(R1) 해소: 허브 `DispatchFence (RwLock)` + `WorkerOutboundGate` 단일 직렬화 구간(`DispatchFence → WorkerOutboundGate → HubStore`)으로 DB 취소 커밋·게이트 등록·`dispatch.request`/`dispatch.cancel` FIFO 적재 순서 완전 보장 — Design `v1.9` 및 `REQ-011` 최종 사인오프 발행 | `.cowork/members/sage/reviews/review_2026-11-26_006.md` | 2026-11-26 |
| DEC-019 | Human Design Gate 3 최종 승인 (`REQ-011` 0/0/0 사인오프 근거): Design 5대 기준 문서 `Approved` 전환, `Build` (`MS-1`) 진입 및 `TASK-001` 완료 | `04_implementation/task_registry.md` | 2026-11-27 |
| DEC-020 | macOS(Apple Silicon `aarch64-apple-darwin` / Intel `x86_64-apple-darwin`, `macos-latest`) 공식 CI·릴리즈 검증 대상 추가 (`NFR-004`, `tech_stack.md`, `TASK-015`, 이월 트리거 `T3`) | `02_project_definition/requirement_spec.md` | 2026-11-28 |
| DEC-021 | `lim8603/dot-nexus` GitHub Public 공개, `v0.*`/하이픈 태그 자동 `--prerelease` 정책 적용, Public CI 6/6(`48772406175`)·5타깃 Release 드라이런(`48772535921`) 통과(`GAP-001`·`T3` 해소) 및 `GAP-002` 실사용 스모크 후속 조건부 예외 승인으로 `TASK-015`·`MS-4` `Done` 마감 및 `v0.1.0` Pre-release 발행 | `05_verification/verification_evidence.md` | 2026-12-11 |
| DEC-022 | 상시 청취 워커가 바쁜 동안 온 Human 메시지는 가장 최근 것 하나를 한가해진 뒤(개입했다면 쿨다운 뒤) 한 번 듣는다. 워커 메시지와 쿨다운만 걸린 경우는 기존대로 넘긴다 | `03_design_artifacts/adrs/ADR-006`, `04_implementation/tasks/TASK-022_ambient-listeners.md` | 2026-12-22 |

---

## 최근 변경 파일 / 산출물

| 파일 | 변경 요약 | 관련 작업 |
|---|---|---|
| `.github/workflows/release.yml`, `README.md`, `.cowork/05_verification/verification_evidence.md`, `task_registry.md`, `project_state.md` | **Public 공개 + `GAP-001`/`T3` 완전 해소 + Gate 4 `Ready`:** `release.yml` `v0.*` 자동 `--prerelease`(`e86c7dc`) → `lim8603/dot-nexus` Public 전환 → 원격 CI 6/6(`48772406175`, Linux `VmRSS 10,460 KiB` · `nobody` `EACCES` · `mkfifo` · 3 OS 양 feature) 및 5타깃 `release.yml` 드라이런(`48772535921`) 전원 통과 → `verification_evidence.md`(`v1.6`) 갱신 및 `README.md` CI/Release 배지 복원 | `MS-4` · `TASK-015` (`Review`, Gate 4 `Ready`) |
| `crates/nexus-protocol/src/types.rs`, `crates/nexus-core/src/{domain/model.rs,infra/orchestration.rs,service/{auth.rs,dispatch.rs,orchestrator.rs,room.rs,worker.rs},transport/{http.rs,ws.rs}}`, `crates/nexus-core/tests/worker_run_history.rs`, `web/{index.html,public/{manifest.webmanifest,sw.js},src/{types.ts,lib/{api.ts,workerRuns.ts,__tests__/worker_runs_and_pwa.test.ts},state/store.ts,components/{WorkerRunsDrawer.tsx,WorkersPanel.tsx,Workspace.tsx},styles/app.css},dist/*}`, `interface_contract.md`, `review_2026-12-08_008.md`, `task_registry.md`, `project_state.md` | `TASK-014` **`Review`** (`REQ-082` 보고서 반입 마감 + 워커 이력 API & `SCR-004`/`SCR-005` 구현): `GET /api/v1/workers/{worker_id}/runs`(최신순 키셋 페이지네이션·`status`/`room_id`/`hide_no_reply` 필터·`trigger_message_seq_id`/`result_message_seq_id`·불변 모델/토큰/소요시간·타 워커 블라인드 `open` `parallel_ask` 행 및 커서 프로빙 차단 `BlindGuard` `R8`), `DomainEvent::WorkerRunUpdated(Box<WorkerRunDto>)` 박싱, Web UI `WorkerRunsDrawer`(실시간 `worker_run.updated` 필터 동기화·원문/결과 백필 점프·스레드 열기·`authGeneration`/`401` 강제 로그아웃 격리), `< 1024px` 컴팩트 헤더 메뉴·하단 3탭 배지·`safe-area`/`100dvh`·PWA `sw.js` `navigate` 폴백 수정 — 양 feature `fmt`/`clippy --locked` 경고 0건 · **Rust 297/297** · **Web Vitest 40/40** · `web/dist/` JS **55.04 kB gzip** | `MS-4` · `TASK-014` (`Review`) |
| `crates/nexus-protocol/src/{types.rs,ws.rs}`, `crates/nexus-core/src/{domain/model.rs,infra/{fs.rs,store.rs},service/{auth.rs,dispatch.rs,handoff.rs,room.rs,worker.rs},state.rs,transport/{http.rs,ws.rs}}`, `crates/nexus-core/tests/{context_handoff_protocol.rs,worker_ws_protocol.rs}`, `crates/nexus-agent/src/{adapter.rs,adapters/{mod.rs,claude_code.rs,codex.rs,gemini.rs,generic_command.rs,openai_compatible.rs},daemon.rs,handoff.rs,lib.rs}`, `crates/nexus-agent/tests/context_handoff_e2e.rs`, `crates/nexus-cli/src/main.rs`, `web/src/{types.ts,lib/{api.ts,guardrails.ts,__tests__/coordination_panels.test.ts},state/store.ts,components/WorkersPanel.tsx}`, `web/dist/*`, `data_model.md`, `interface_contract.md`, `milestone_registry.md`, `task_registry.md`, `review_2026-12-07_{001,002}.md`, `review_2026-12-08_{001..006}.md` | `TASK-012` **`Done` · `MS-3` 완료** (`REQ-080` 통과 권고 0/0/0 · 기준점 `717bb08` 전진 · `REQ-073`~`080` 전수 해소): 2단계 원자적 컨텍스트 핸드오프(`generation` 귀속 · `turn_count_in_gen` 초기화 · ACK 멱등 재응답 · `.cowork/` 연계 · 5종 어댑터 핸드오프/비영속 옵션 격리 · `DispatchFence -> WorkerOutboundGate -> HubStore` 직렬화 · HTTP 취소 안전 소유 태스크 + SQLite `post_commit` 순서 발행 + 롤백 쓰기 백오프/보류 큐 원자 게이트 · Web UI 컨텍스트 게이지/핸드오프 버튼 및 `dot-nexus admin handoff` CLI) — 양 feature `fmt`/`clippy --locked` 경고 0건(MSRV `1.85.0`) · **Rust 292/292** · **Web Vitest 32/32** · `web/dist/` **53.53 kB gzip** | `MS-3` · `TASK-012` (`Done`) |
| `crates/nexus-mcp/src/{client.rs,lib.rs,server.rs,session.rs,tools.rs}`, `crates/nexus-mcp/tests/mcp_server_e2e.rs`, `crates/nexus-cli/{src/main.rs,tests/mcp_cli_stdio_e2e.rs}`, `crates/nexus-core/src/{ports/clock.rs,service/lock.rs,infra/store.rs}`, `ADR-004`, `interface_contract.md` | `TASK-011` **`Done`** (`REQ-072` 통과 권고 0/0/1 · 기준점 `2ace692` 전진 · Minor R1 즉시 보완 `0c11d8f`; `REQ-056`~`072` 전수 해소): `dot-nexus mcp` stdio JSON-RPC 2.0 서버 + 내부 `WS /ws/worker` 하트비트 + `v0.1` 기본 10종 MCP 툴(Bounded Wait + `lease_id`), 3단계 전달 확인(`Pending(0)/Publishing(1)/Published(2)` + `remaining_ttl_ms` 단조 기한), 전용 OS 스레드 `SyncStdoutWriter` 2단계 쓰기 + 락 보유 프레임 한정 실시간 `stalled_newline_abort` + 완료 통지 우선 채택·EOF 대기, `PublishFinalizerPool`(개별 시도 64 cap · 3:1 가중 공정 · 취소 엔트리 교체 · 401 시 `TokenRevalidateSignal` 유한 버퍼 32 + `send_ws_msg_interruptible` 즉시 반열림 재연결 · 엔트리당 인증 복구 상한 2회), 양 feature `fmt`/`clippy --locked` 경고 0건 · **Rust 251/251 통과** | `MS-3` · `TASK-011` (`Done`) |
| `Cargo.toml`, `Cargo.lock`, `crates/nexus-agent/{Cargo.toml,src/{adapter.rs,lib.rs,daemon.rs,process.rs,adapters/{mod.rs,claude_code.rs,codex.rs,gemini.rs,openai_compatible.rs,generic_command.rs}},tests/agent_adapters.rs}`, `crates/nexus-cli/src/main.rs`, `interface_contract.md` | `TASK-010` **`Done`** (`REQ-055` 통과 권고 0/0/1 · 기준점 `a86442b` 전진 · Minor 1 보완 `fb6bc9a`): `process.rs`(Clean Env · `validate_and_canonicalize_worktree` · `ManagedChildGuard`) + 5종 어댑터(`ClaudeCode`/`Codex`/`Gemini`/`OpenAiCompatible`/`GenericCommand` + 6종 OS 읽기 전용 프로브) + 2단계 대기 세션 커밋/하트비트 지표 보존, 양 feature **Rust 189/189 통과** · `fmt`/`clippy --locked` 경고 0건 | `MS-3` · `TASK-010` (`Done`) |
| `Cargo.lock`, `crates/nexus-protocol/src/{types.rs,ws.rs}`, `crates/nexus-core/src/{domain/model.rs,service/{auth.rs,dispatch.rs,mod.rs,room.rs,worker.rs},state.rs,transport/{http.rs,ws.rs}}`, `crates/nexus-core/tests/worker_ws_protocol.rs`, `crates/nexus-agent/{Cargo.toml,src/{daemon.rs,lib.rs,tls.rs,tombstone.rs},tests/worker_daemon_lifecycle.rs}`, `crates/nexus-cli/src/main.rs`, `interface_contract.md` | `TASK-009` **`Done`** (`REQ-051` 통과 권고 0/0/1 · 기준점 `858bb02` 전진 · Minor 1 즉시 보완 `ee22e49`; `REQ-047`~`050` 전수 해소): 허브 `WS /ws/worker` + `GET /api/v1/workers` + `WorkerService`(단일 `DispatchFence.read() -> WorkerOutboundGate -> HubStore` 등록·채널 연결 및 단일 슬롯 대기열 수거 `drain_next_queued_run`·오프라인 재접속 수거, 워커 UPSERT·중복 충돌 `409`/인수 티켓·`dnx_c_`·`rebound_runs`/`acknowledged_runs`(확정 상태 포함)/`acknowledged_run_ids`/`cancelled_run_ids`/`unknown_run_ids`·고아 `running` 정리, `run.acked` 커밋 확인·동일 연결 멱등성·256 KiB 초과/비유한 지표 결과 승인 실패 마감·`error.details.{run_id, retryable}`, 하트비트 `turn_count_in_gen = MAX(...)` 비역행, `4002` 포화 백프레셔 단절 vs `4001` 자격 폐기 분리, `R4` 세대 보호, `R7` 취소 완료 거부, `MessageStreamDelta` 중계·`ambient` 스트림 억제, `LockPromoted` 전달, 실패 요약 시스템 메시지) + `AgentDaemon`(WS/WSS `--tls-ca`/`--tls-pin` 서명·체인 검증, 비루프백 평문 차단, 어댑터 비유한 컨텍스트 지표·256 KiB 사전 검증, `in_flight_adapter_runs` 실제 종료 슬롯 분리·델타 큐/무제한 종료 채널 분리·`dropped_delta_count` 관측·`JoinHandle` 감독 태스크·`pending_dispatches` 직렬화, `run.acked`/`acknowledged_runs` 확인 전 결과·ID 보존 및 `Succeeded` 확정 전용 세션·지표 반영 + 재연결 `active_session_handle` 동기화·구 호환 ID 전용 확인 시 캐시 지표 초기화 + 라이브 소켓 확인 시한 백오프 재전송·확정 거절 정리·상한 초과 재연결 재조정, `5..=120s` `disconnect_grace` CLI/데몬 범위 검증 및 데드맨 취소, `1024/10m` `cancelled_run_ids` 툼스톤, `dot-nexus agent` CLI 배선, `up`/`hub` `StdoutLock` 데드락 수정), 양 feature **Rust 150/150 통과** · `fmt`/`clippy --locked` 경고 0건 · 최신 릴리즈 인증 `idle` 실측 유휴 RSS **10.20 MB**(Private **2.03 MB** `<= 20 MB`) | `MS-3` · `TASK-009` (`Done`) |
| `crates/nexus-protocol/src/{types.rs,ws.rs}`, `crates/nexus-core/src/{domain/model.rs,infra/store.rs,service/{auth.rs,dispatch.rs,lock.rs,room.rs},transport/ws.rs}`, `crates/nexus-core/tests/{leader_budget_killswitch.rs,locks_and_fifo.rs}`, `web/src/{types.ts,lib/{api.ts,guardrails.ts,__tests__/coordination_panels.test.ts},state/store.ts,components/{GuardrailBar.tsx,LocksPanel.tsx,WorkersPanel.tsx,Workspace.tsx},styles/app.css}`, `web/dist/*`, `data_model.md`, `interface_contract.md` | `TASK-008` **`Done`** (`REQ-046` 통과 권고 0/0/1 · 기준점 `d458d51` 전진 · Minor 1 `interface_contract.md` 즉시 반영): 좌측 공유 자원 락/FIFO 패널(`LocksPanel`, 1초 TTL 카운트다운 · `lockFetchEpoch` + SQLite `v7` `hub_state.lock_revision` 및 `applyLockSnapshot` 양방향 REST/WS/`snapshot.init` 순서 보장 · Admin `[Force Release]` 및 대기자 `[×]` 제거), 상단 지휘자/턴예산/Kill Switch 바(`GuardrailBar` + `GuardrailBanners`, `HubStore::read` `BEGIN DEFERRED` 단일 WAL 스냅샷 읽기 트랜잭션 · SQLite `v6` `hub_state.kill_switch_revision` · `snapshot.init`/`room.updated` 권위 리비전 기준 방 플래그 정규화), 우측 워커 패널(`WorkersPanel`, 정렬 · 컨텍스트 % 임계 색상 · 지휘자 배지 · `@Mention` · `Set Leader`/`Transfer`/`Kick`), 보조 API `401` 세션 종료 및 `authGeneration` 세대 격리, **`web/dist/` 52.40 kB gzip** · 외부 URL 0건 · **Vitest 27/27** · 양 feature **Rust 121/121 통과** (`MS-2` 완료) | `MS-2` · `TASK-008` (`Done`) |
| `Cargo.lock`, `crates/nexus-protocol/src/types.rs`, `crates/nexus-core/src/{domain/mention.rs,service/{dispatch.rs,mod.rs,room.rs},state.rs,transport/http.rs}`, `crates/nexus-core/tests/leader_budget_killswitch.rs`, `crates/nexus-cli/{Cargo.toml,src/main.rs}` | `TASK-007` **`Done`** (`REQ-043` 통과 권고 0/0/1 · 기준점 `1a6cd8c` 전진 · Minor 1 보완 `41ee246`): 동적 지휘자(`set`/`transfer`, `403 ERR_NOT_LEADER`, `409 ERR_STALE_CONNECTION`), CommonMark 컨테이너 스택 마크다운 멘션 파서(LF/CRLF/단독 CR · lazy 인용문 · 들여쓰기/펜스드 코드 · 리스트 중첩 · 인라인 코드 · 이메일/경로 · 자기 멘션 차단), 방 턴 예산(Per-Dispatch 1:1 차감 · Fan-out `4` · 정확 도달 시 기존 대기 자율 실행 차단 및 소진 알림 · Human 리셋 비자동재개), 방/전역 Kill Switch(`Summarizing` 포함 취소 · 커밋 후 관여 게이트별 격리 정리) 및 명시적 Admin Resume, 취소 안전 소유 태스크 + 게이트 소유 `WorkerOutboundReceiver`(허브 Tokio `Handle` 캡처로 비-Tokio 스레드 `Drop` 자동 정리)·필수 `CancellationToken`·`PendingSendFailSet`(SQLite `COMMIT` 전 보존 · 전 경로 `Result` 전파 · 단일 플라이트 재조정 · `reconcile_pending_send_failures`) 기반 `DispatchService`(`DispatchFence` → `WorkerOutboundGate` → `HubStore` 경계 A/B), `dot-nexus admin` CLI(`validate_slug` + `path_segments_mut` 안전 URL 조립), **Rust 120/120 통과**(`leader_budget_killswitch` 15/15, CLI 7/7, 양 feature) | `MS-2` · `TASK-007` (`Done`) |
| `crates/nexus-protocol/src/types.rs`, `crates/nexus-core/src/{domain/model.rs,infra/{fs.rs,store.rs},service/{auth.rs,lock.rs},state.rs,transport/{http.rs,ws.rs}}`, `crates/nexus-core/tests/{http_ws_streaming.rs,locks_and_fifo.rs}`, `crates/nexus-cli/src/main.rs`, `data_model.md`, `coding_convention.md` | `TASK-006` **`Done`** (`REQ-037` 0/0/2 사인오프 + Minor 2건 보완 및 통합 테스트 도메인 리네임 `199d15c`): `LockService`(트랜잭션 내부 `clock.now_utc()` · `v5` 영속 `lock_leases` Fencing Token · FIFO 원자 승격/기승격 소유권-응답 일치화 · RAII `LockNotifierGuard` 회수 · `BusinessCheck<T>` SQL 오류 전체 롤백 및 커밋 후 이벤트 억제 · 1초 만료 스윕 · `#general` 시스템 이벤트), `AuthService` 단절/강퇴 시 `lock_waiters` 원자 정리, REST 7종 + `WS /ws/ui` `lock.updated`, `recover_on_boot`, Windows Elevated `fs.rs` 소유자 정규화, 테스트 파일 도메인 명명 규칙 추가 및 **Rust 98/98 통과**(`locks_and_fifo` 14/14, 양 feature) | `MS-2` · `TASK-006` (`Done`) |
| `.gitignore`, `crates/nexus-core/{Cargo.toml,build.rs,src/transport/ui.rs}`, `crates/nexus-cli/Cargo.toml`, `web/*`, `web/dist/*` | `TASK-005` + `T2`: Preact 10 + `@preact/signals` + TypeScript + Vite 내장 Web UI(`47.3 KB gzip`, 외부 URL 0건, Vitest **15/15**) · `rust-embed` + `default = ["embedded-ui"]` · `web/dist/` Git 추적 + `build.rs` · `REQ-030`~`033` 전수 해소 · **Rust 83/83 통과** (`Done`) | `MS-1` · `TASK-005` (`T2`) |
| `Cargo.toml`, `Cargo.lock`, `crates/nexus-{protocol,core,cli}/*` | `TASK-004`: 방 생성/목록, 단조 `seq_id` 메시지(`BlindGuard`·`R9` 타방 참조 차단·서버 파생 발신자·Human 개입 시 `auto_turn_count` 초기화), 104 MiB 스트리밍 멀티파트 업로드(RAII 임시파일 정리·실패 시 쓰기 스레드 정리)·HTTP `Range`(200/206/416) 스트리밍 다운로드·XSS `sandbox`/위장 SVG·HTML 차단·하드링크/경로이탈 차단, `WS /ws/ui`(`snapshot.init`·다중 Human Presence·`room.subscribe`·CSWSH 방어·즉시 폐기), `BoundHubServer`(HTTP/HTTPS·WSS 자동 TLS), `mdns-sd` mDNS, `up`/`hub`/`status` CLI 배선 및 **82/82 테스트 통과** (`REQ-029` 0/0/0 사인오프 `Done`) | `MS-1` · `TASK-004` |
| `Cargo.toml`, `Cargo.lock`, `crates/nexus-{protocol,core,cli}/*`, `data_model.md`, `interface_contract.md`, `US-001` | `TASK-003`: 다중 Human 개별 토큰(`dnx_h_<id>_`, SQLite `humans` 단일 권위 저장소 · `.nexus/auth.json` 워커 해시 전용), 3계층 RBAC + `Owner\|Admin`, `write_cancellable_delivery`+`DeliveryGuard`+`pending_worker_cleanups` 보정 재시도·선제 트랜잭션 수렴 및 인수 미전달 운영 의미 명시, 유휴 Human WS `watch` 자동 만료 감시, `dnx_c_` DB 교차 검증, `--no-auth` CSRF 출처 검증, `cap-std` 검증 스테이징 `Dir` 핸들 상대 `CreateFileAtW` 임시 생성·출생 시점 상속 DACL 선검증·`windows-permissions` 바이너리 `Sid`(`EqualSid`) 서비스 별칭 정규화, `if-addrs`+`x509-parser` 복수 NIC/`ca-key.pem` SPKI 선검증·기존 `key.pem` 재사용 단일 파일 원자 SAN 갱신, HTTP 슬라이딩 쿠키 갱신, 로컬 복구 CLI 출력 오류 전파, `US-001` AC-5 macOS 반영 및 **67/67 테스트 통과** (`REQ-025` 0/0/0 사인오프 `Done`) | `MS-1` · `TASK-003` |
| `Cargo.toml`, `Cargo.lock`, `crates/nexus-core/src/infra/{migrations/0001_initial_schema.sql,store.rs,fs.rs}`, `data_model.md` | `TASK-002`: `rusqlite(bundled)` 단일 쓰기(`BEGIN IMMEDIATE`) `HubStore`, 20개 테이블·복합 FK/트리거·안전 삭제·`pending_file_deletions` `v4` 아웃박스(`fs4` `.nexus.lock` 쓰기 스레드 소유 락·`SQLITE_OPEN_NOFOLLOW`+POSIX/Windows NTFS `cap-fs-ext` 하드 링크 차단·파일 백엔드 소유 루트 고정 스윕·OS 스레드 스윕·`INSERT`/`UPDATE` 재사용 차단 트리거·무패닉 `ValueRef`)·`cap-std`/`open_dir_nofollow` 핸들 삭제·부팅 복구 및 **47/47 테스트 통과** (`REQ-021` 0/0/0 사인오프 `Done`) | `MS-1` · `TASK-002` |
| `Cargo.toml`, `Cargo.lock`, `.gitignore`, `crates/nexus-{protocol,core,agent,mcp,cli}/*` | `TASK-001`: Cargo 워크스페이스 5개 크레이트, 실용적 헥사고날 계층(`transport`/`service`/`domain`/`ports`/`infra::store`), `AppState`, Port 3종(`Clock`, `EventPublisher`, `AgentAdapter`), `nexus-protocol` 에러·DTO·WS·MCP 계약 초기화 및 12개 단위 테스트 통과 | `MS-1` · `TASK-001` |
| `.cowork/03_design_artifacts/` (5대 문서 `Approved`), `deliverable_plan.md`, `milestone_registry.md`, `task_registry.md`, `project_state.md`, `my_state.md` | Human Design Gate 3 최종 승인(`DEC-019`) · `Build` (`MS-1`) 전환 및 `TASK-001` 완료 기록 | Gate 3 통과 · `MS-1` |
| `.cowork/02_project_definition/` (`requirement_spec`, `domain_glossary`, `functional_spec`, `deliverable_plan`, `US-012`), `.cowork/03_design_artifacts/` (`ADR-006`, `domain_model`, `interface_contract`), `.cowork/04_implementation/task_registry.md`, `review_2026-11-26_006.md`, `project_state.md`, `my_state.md` | `REQ-010` R1 해소(`v1.9 Review`) 및 `REQ-011` 최종 사인오프 발행 | Design `v1.9` & `REQ-011` |
| `.cowork/02_project_definition/` (`requirement_spec`, `domain_glossary`, `functional_spec`, `deliverable_plan`, `US-008/010/012`), `.cowork/03_design_artifacts/` (`ADR-006`, `domain_model`, `data_model`, `interface_contract`), `.cowork/04_implementation/task_registry.md`, `review_2026-11-26_005.md`, `project_state.md`, `my_state.md` | `REQ-009` R1~R2 전수 해소(`v1.8 Review`) 및 `REQ-010` 최종 사인오프 발행 | Design `v1.8` & `REQ-010` |
| `.cowork/02_project_definition/` (`requirement_spec`, `domain_glossary`, `functional_spec`, `deliverable_plan`, `US-008/010/011/012`), `.cowork/03_design_artifacts/` (`ADR-002/006`, `domain_model`, `data_model`, `interface_contract`), `.cowork/04_implementation/task_registry.md`, `review_2026-11-26_004.md`, `project_state.md`, `my_state.md` | `REQ-008` R1~R4 전수 해소(`v1.7 Review`) 및 `REQ-009` 최종 사인오프 발행 | Design `v1.7` & `REQ-009` |
| `.cowork/02_project_definition/` (`requirement_spec`, `domain_glossary`, `functional_spec`, `deliverable_plan`, `US-008/010/011/012`), `.cowork/03_design_artifacts/` (`ADR-002/006`, `domain_model`, `data_model`, `interface_contract`, `ui_spec`), `.cowork/04_implementation/task_registry.md`, `review_2026-11-26_003.md`, `project_state.md`, `my_state.md` | `REQ-007` R1~R6 전수 해소(`v1.6 Review`) 및 `## 처리` 기록 완료 | Design `v1.6` 완료 |
| `.cowork/02_project_definition/` (`requirement_spec`, `domain_glossary`, `functional_spec`, `deliverable_plan`, `US-008/010/011/012`), `.cowork/03_design_artifacts/` (`ADR-001/002/006`, `domain_model`, `data_model`, `interface_contract`, `ui_spec`), `.cowork/04_implementation/` (`coding_convention`, `task_registry`), `review_2026-11-26_002.md`, `project_state.md`, `my_state.md` | `REQ-006` R1~R8 전수 해소(`v1.5 Review`) 및 `REQ-007` 최종 사인오프 발행 | Design `v1.5` & `REQ-007` |
| `.cowork/02_project_definition/` (`requirement_spec`, `domain_glossary`, `functional_spec`, `risk_register`, `user_story_registry`, `US-008`, `US-010`, `US-011`, `US-012`), `.cowork/03_design_artifacts/` (`ADR-001/002/006`, `adr_registry`, `tech_stack`, `domain_model`, `data_model`, `interface_contract`, `ui_spec`), `.cowork/04_implementation/` (`coding_convention`, `milestone_registry`, `task_registry`), `review_2026-11-26_001.md` | `REQ-005` R1~R3 전수 보완 + 다중 Human RBAC(`FR-019`) + 방별 상시 청취(`FR-020`) + 실용적 헥사고날 모듈 경계(`ADR-001`) `v1.4` 반영 및 `REQ-006` 발행 | Design `v1.4` & `REQ-006` |
| `.cowork/02_project_definition/` (`user_story_registry`, `requirement_spec`, `domain_glossary`, `functional_spec`, `intent_registry`, `deliverable_plan`), `project_state.md` | `REQ-001` R1~R7 반영 및 Human Gate 2 최종 승인(`Approved`), Design 전환 | Define Gate 2 통과 |
| `.cowork/members/sage/*`, `.cowork/tools/review.py` | 독립 리뷰어(`Sage`) 왕복 체계 구축, `REQ-001`~`011` 전수 반입·처리 (Gate 3 0/0/0 사인오프 완료) | 독립 리뷰 체계 구축 |
| `LICENSE-MIT`, `LICENSE-APACHE` | `MIT OR Apache-2.0` 듀얼 라이선스(Copyright 2026 LIM SEUNG HYUN) 추가 및 GitHub 초기 업로드 | GitHub 초기화 |

---

## 활성 산출물

| 유형 | ID | 제목 | 상태 | 비고 |
|---|---|---|---|---|
| Intent | `INT-001` | 폐쇄망·로컬 퍼스트 병렬 멀티-에이전트 협업 허브(`dot-nexus`) 구축 | Approved | Gate 1·2 충족 |
| User Story | `US-001`~`US-012` | 1차 제품 범위 사용자 스토리 12종 (`user_story_registry.md` 참조) | Approved | `MS-1`~`MS-6` 매핑 (`v0.1`~`v0.3`) |
| ADR | `ADR-001`~`ADR-007` | 핵심 아키텍처 결정 7종 (`adr_registry.md` 참조) | Accepted | 2026-12-12 `ADR-007` 인증된 루프백 `up` 관리자 범위 확정 |
| Design Docs | `tech_stack`, `domain_model`, `data_model`, `interface_contract`, `ui_spec` | Design 5대 기준 본문(`v1.9 Approved`) + `coding_convention.md` + `MS-1`~`6` / `TASK-001`~`22` | Approved | 2026-11-27 Human Design Gate 3 최종 승인 (`DEC-019`) |
| Workspace | `Cargo.toml`, `crates/nexus-*`, `web/`, `.github/workflows/`, `README.md` | 5개 크레이트 워크스페이스 · 실용적 헥사고날 · SQLite WAL `HubStore`(20테이블+`v7`) · 다중 Human RBAC/`dnx_c_`/자동 TLS/Tier 2 ACL · 방·메시지·스트리밍 파일·Presence·mDNS · 공유 자원 락/FIFO · 지휘자·멘션·턴 예산·Kill Switch · 내장 Preact Web UI(`SCR-001`~`005`·PWA) · `agent` 데몬·5종 어댑터 · `mcp` stdio(12종 툴) · 2단계 원자 핸드오프 · `Parallel Ask`(`BlindGuard`) · `worker_runs` · 루프백 종단 6종 + 모의 어댑터 회귀 1종 · Public 3 OS CI 6/6 & 5타깃 `v0.1.0` Pre-release · 영문 `README.md` | Done (`MS-1`~`MS-4` `v0.1.0` Pre-release) | `TASK-001`~`015` Done, `MS-5`에서 `TASK-023` 진행 중 |

---

## 컨텍스트 로딩 가이드 (Context Loading Guide)

### 핵심 규칙

- 작업 시작 시 이 문서(`project_state.md`)에서 현재 제약과 다음 시작점을 확인한다. 산출물 범위가 관련되면 `02_project_definition/deliverable_plan.md`를 읽는다.
- 개인 담당이나 이전 맥락이 필요하면 `members/lim8603/workspace/my_state.md`와 최신 세션 로그를 읽는다.
- 현재 작업과 관련된 목록 문서를 먼저 읽고 필요한 기준 본문과 상세 문서를 추가한다. 같은 Phase의 문서를 일괄 로드하지 않는다.
- `templates/`, `imported_context/`, `06_evolution/state_archive.md`, 오래된 세션 로그는 기본적으로 로드하지 않는다.

### 단계별 로딩 맵 (Phase Map)

| Phase | 작업과 관련될 때 우선 참조 | 필요 시 참조 |
|---|---|---|
| **Define** | `02_project_definition/intent_registry.md`, `02_project_definition/user_story_registry.md`, `02_project_definition/requirement_spec.md`, `02_project_definition/functional_spec.md`, `02_project_definition/risk_register.md`, `02_project_definition/deliverable_plan.md` | `02_project_definition/intents/INT-*.md`, `02_project_definition/user_stories/US-*.md`, `02_project_definition/domain_glossary.md` |
| **Design** | `03_design_artifacts/adr_registry.md`, `03_design_artifacts/domain_model.md`, `03_design_artifacts/interface_contract.md`, `03_design_artifacts/data_model.md`, `03_design_artifacts/tech_stack.md` | `03_design_artifacts/adrs/ADR-*.md`, `02_project_definition/requirement_spec.md`, `02_project_definition/functional_spec.md`, `03_design_artifacts/ui_spec.md` |
| **Build** | `04_implementation/milestone_registry.md`, `04_implementation/task_registry.md`, `04_implementation/coding_convention.md`, `04_implementation/review_checklist.md` | `04_implementation/milestones/MS-*.md`, `04_implementation/tasks/TASK-*.md`, `03_design_artifacts/interface_contract.md`, `03_design_artifacts/data_model.md` |
| **Verify** | `05_verification/test_strategy.md`, `05_verification/test_case.md`, `05_verification/verification_evidence.md`, `04_implementation/task_registry.md`, `05_verification/quality_gate.md` | `04_implementation/tasks/TASK-*.md`, `02_project_definition/requirement_spec.md`, `03_design_artifacts/*` |
| **Evolve** | `06_evolution/*` | 필요에 따라 전체 프로젝트 문서 |
| **Deliver** | `07_delivery/*`, `05_verification/quality_gate.md`, `05_verification/verification_evidence.md` | `02_project_definition/deliverable_plan.md`, 전체 프로젝트 문서 |

---

## 작성 / 유지 규칙

- 이 문서는 세션 로그를 대체하지 않는 공유 재개 인덱스다.
- R1/R2 요약·분리 원칙과 크기 경고선(`project_state.md` 24 KiB, `my_state.md` 12 KiB)을 따른다.
