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
| `TASK-001` | Cargo 워크스페이스(5개 크레이트) & `nexus-protocol` 공통 DTO·에러 계약 초기화 | `MS-1` | `INT-001` | `US-001` | AI | Planned | 2026-11-25 | Gate 3 통과 후 `Cargo.toml` 및 크레이트 스캐폴드 생성 | 없음 | 없음 | `ADR-001` |
| `TASK-002` | SQLite WAL 저장소(`rusqlite bundled`, 단일 쓰기 직렬화) & `0001_initial_schema.sql` 구현 | `MS-1` | `INT-001` | `US-001`, `US-002` | AI | Planned | 2026-11-25 | 통합 스키마 마이그레이션 및 CRUD·부팅 복구 단위 테스트 작성 | `TASK-001` | 없음 | `data_model.md` |
| `TASK-003` | 이중 토큰(`dnx_h_`/`dnx_w_`) 인증 · `HttpOnly` 세션 쿠키 · `--no-auth` 권한 미들웨어 구현 | `MS-1` | `INT-001` | `US-001` | AI | Planned | 2026-11-25 | `.nexus/auth.json` 생성, 공개/공용/Admin 스코프 차단 테스트 작성 | `TASK-002` | 없음 | `ADR-002`, `BR-007` |
| `TASK-004` | 허브 HTTP/WS(`axum`) 방·메시지·스트리밍 파일 업/다운로드(Range, XSS/경로이탈 차단)·mDNS 구현 | `MS-1` | `INT-001` | `US-001`, `US-002` | AI | Planned | 2026-11-25 | `up`(127.0.0.1)/`hub`(0.0.0.0) 기동, 100MB+ 스트리밍·보안 헤더 테스트 | `TASK-003` | 없음 | `FR-001`~`FR-003`, `FR-012` |
| `TASK-005` | 내장 Web UI(Preact + Signals + Vite → `rust-embed`) 로그인 & 3단 기본 워크스페이스 구현 | `MS-1` | `INT-001` | `US-001`, `US-002` | AI | Planned | 2026-11-25 | Node/pnpm 확인 후 `web/` 초기화, `marked`+`DOMPurify` 안전 렌더링·PWA 구축 | `TASK-004` | 없음 | `ui_spec.md` `SCR-001`~`002` |
| `TASK-006` | 공유 자원 락 · 서버 FIFO 대기 큐 원자 승격 · TTL 만료/단절/재기동 복구 엔진 구현 | `MS-2` | `INT-001` | `US-003` | AI | Planned | 2026-11-25 | `BEGIN IMMEDIATE` 동시 경합·새치기 방지·재기동 고아 큐 정리 테스트 | `TASK-004` | 없음 | `ADR-004`, `BR-004` |
| `TASK-007` | 동적 지휘자 · 마크다운 멘션 파서(자기/코드블록 차단) · 방 턴 예산(Per-Dispatch) · Kill Switch/Resume 구현 | `MS-2` | `INT-001` | `US-004` | AI | Planned | 2026-11-25 | 비지휘자 `403`, Fan-out `4`, Kill Switch + `dot-nexus admin` CLI 검증 | `TASK-004` | 없음 | `ADR-006`, `BR-003`, `BR-006` |
| `TASK-008` | Web UI 좌측 락/FIFO 패널 · 상단 지휘자/턴예산/Kill Switch 바 · 우측 워커 기본 패널 연동 | `MS-2` | `INT-001` | `US-003`, `US-004` | AI | Planned | 2026-11-25 | 실시간 `lock.updated`/`kill_switch.updated` UI 및 강제 해제·재개 연동 | `TASK-005`, `TASK-006`, `TASK-007` | 없음 | `ui_spec.md` |
| `TASK-009` | `dot-nexus agent` 상시 대기 데몬 (`WS /ws/worker`, 지수 백오프 재연결, `409`/`--takeover`, 취소·큐 관리) | `MS-3` | `INT-001` | `US-001`, `US-005` | AI | Planned | 2026-11-25 | 유휴 RSS <= 20 MB 측정 및 프로세스 그룹 취소 구현 | `TASK-007` | 없음 | `D7`, `NFR-003` |
| `TASK-010` | `AgentAdapter` 트레이트 및 5종 어댑터(`ClaudeCode`, `Codex`, `Gemini`, `OpenAiCompatible`, `GenericCommand`) 구현 | `MS-3` | `INT-001` | `US-005` | AI | Planned | 2026-11-25 | stdin EOF 닫기, `iterations[-1]` 컨텍스트 %, `wiremock` & Claude 실측 검증 | `TASK-009` | 없음 | `ADR-003`, `B1` |
| `TASK-011` | `dot-nexus mcp` stdio JSON-RPC 2.0 서버 + 내부 WS 하트비트 + Bounded Wait(`acquire_lock`) 구현 | `MS-3` | `INT-001` | `US-003`, `US-005` | AI | Planned | 2026-11-25 | 15종 MCP 툴 구현 및 Admin 툴 미노출·단절 시 고아 큐 제거 검증 | `TASK-006`, `TASK-007` | 없음 | `ADR-004`, `BR-007` |
| `TASK-012` | 2단계 원자적 컨텍스트 핸드오프(`.nexus/handoffs/` + `.cowork/` 감지 연계 + CAS 커밋·재시도·폴백) 구현 | `MS-3` | `INT-001` | `US-006` | AI | Planned | 2026-11-25 | 커밋 전/후 크래시 복구, 중복 요청 직렬화, Web UI 원클릭 버튼 연동 | `TASK-010` | 없음 | `ADR-005`, `FR-009` |
| `TASK-013` | 스레드 기반 `개별 응답(Parallel Ask, 블라인드 필터)` 백엔드 및 Web UI 비교 카드 구현 | `MS-4` | `INT-001` | `US-007` | AI | Planned | 2026-11-25 | `threads(parallel_ask)` 병렬 디스패치, 블라인드 필터 및 `SCR-003` UI 검증 | `TASK-010`, `TASK-008` | 없음 | `FR-014` |
| `TASK-014` | 워커 업무 이력(`worker_runs`) 조회 API 및 Web UI 워커 이력 드로어(`SCR-004`) · 모바일 반응형(`SCR-005`) 구현 | `MS-4` | `INT-001` | `US-007`, `US-002` | AI | Planned | 2026-11-25 | 워커별 실행 타임라인·원문 점프 및 `< 1024px` 하단 탭/PWA 검증 | `TASK-013` | 없음 | `FR-016`, `FR-011` |
| `TASK-015` | `v0.1` 폐쇄망 종단 검증(외부 요청 0건, 범용/OpenAI-Compat) · Windows/Linux `x64`/`arm64` CI 교차 빌드 검증 | `MS-4` | `INT-001` | `US-001`~`US-007` | Joint | Planned | 2026-11-25 | `test_strategy.md` 수립 및 `NFR-001`~`NFR-006` 증적 수집 | `TASK-011`, `TASK-012`, `TASK-014` | 없음 | `v0.1` 릴리즈 게이트 |
| `TASK-016` | `ThreadOrchestrator` 엔진 — 라운드테이블 토론(`Debate`: 의장·라운드/시간 제한·결론 고정) 구현 | `MS-5` | `INT-001` | `US-008` | AI | Planned | 2026-11-25 | 토론 상태 머신, 타이머 만료 중간 요약, 의장 이탈 `Paused` 처리 구현 | `TASK-015` | 없음 | `ADR-006`, `FR-015` |
| `TASK-017` | `ThreadOrchestrator` 엔진 — 자율 미션(`Mission`: 계획→Human 1회 승인 게이트→`mission_tasks` 실행→검증·보고) 구현 | `MS-5` | `INT-001` | `US-008` | AI | Planned | 2026-11-25 | `AwaitingApproval` Human 전용 승인(`403` 차단), 전용 턴/시간 예산·Kill Switch 검증 | `TASK-016` | 없음 | `BR-008`, `RSK-007` |
| `TASK-018` | Web UI 토론·자율 미션 입력창 옵션 바 · 미션 체크리스트 보드 · `[계획 승인]` 배너(`SCR-003`) 구현 | `MS-5` | `INT-001` | `US-008` | AI | Planned | 2026-11-25 | 실시간 `mission_tasks.updated` 및 의장 결론 고정 카드 E2E 테스트 | `TASK-017` | 없음 | `v0.2` 완료 |
| `TASK-019` | 스킬 공유 저장소(`.nexus/skills/<slug>/SKILL.md`) · Human 전용 CRUD/할당 API · 데몬 프롬프트 자동 주입 구현 | `MS-6` | `INT-001` | `US-009` | AI | Planned | 2026-11-25 | 단건 `32 KiB`/합산 `64 KiB` 검증, 경로 이탈·워커 `403` 차단, 핸드오프 주입 테스트 | `TASK-015` | 없음 | `FR-017`, `RSK-008` |
| `TASK-020` | Web UI 스킬 관리·할당 모달(`SCR-004`) · `v0.3` 전체 통합 검증 및 영문 공식 산출물(`docs/`, `README.md`) 생성 | `MS-6` | `INT-001` | `US-009` | Joint | Planned | 2026-11-25 | `deliverable_plan.md` 14종 영문 산출물 생성 및 Gate 5 점검 | `TASK-018`, `TASK-019` | 없음 | `v0.3` 릴리즈 |

- `상태`: `Planned` / `In Progress` / `Review` / `Done`
- `마지막 갱신일`: `YYYY-MM-DD`
