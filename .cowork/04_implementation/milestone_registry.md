# Milestone Registry

> 마일스톤 인덱스 — `INT-001`의 1차 제품 범위(`v0.1` → `v0.2` → `v0.3`) 점진 구현 마일스톤

---

## 목적

- 어떤 묶음이 "의미 있게 끝났다"고 볼 수 있는지 정의한다
- Task를 묶는 중간 계층으로 사용한다
- 1인 개발(`solo`) 특성상 상세 파일 없이 이 문서와 `task_registry.md`로 경량 운영한다

---

## 기록 규칙

- registry에는 `MS-000` 같은 더미 ID를 남기지 않는다.
- `관련 Task`에는 해당 마일스톤에 속하는 `TASK-*` 범위를 적는다.

---

## Milestone 목록

| Milestone ID | 제목 | 관련 Intent | 주 Phase | 상태 | 관련 Task | 문서 경로 | 비고 |
|---|---|---|---|---|---|---|---|
| `MS-1` | `v0.1` 기반: Rust 워크스페이스(실용적 헥사고날) · SQLite WAL(20테이블) · 다중 Human RBAC & TLS · 방/메시지/미디어 · 내장 Web UI 뼈대 | `INT-001` | Build | Done | `TASK-001`~`TASK-005` | 없음 | `US-001`, `US-002`, `US-011`, `ADR-001`, `ADR-002` |
| `MS-2` | `v0.1` 조율: 공유 자원 락(FIFO 원자 승격) · 동적 지휘자 · 방 턴 예산 & Human Kill Switch | `INT-001` | Build | Done | `TASK-006`~`TASK-008` | 없음 | `US-003`, `US-004`, `ADR-004`, `ADR-006` (`REQ-046` 사인오프 완료, 2026-12-04) |
| `MS-3` | `v0.1` 에이전트: `dot-nexus agent`(5종 어댑터) · `dot-nexus mcp`(Bounded Wait) · 2단계 원자 핸드오프 | `INT-001` | Build | Done | `TASK-009`~`TASK-012` | 없음 | `US-005`, `US-006`, `ADR-003`, `ADR-005` (`REQ-080` 0/0/0 사인오프 완료, 2026-12-08) |
| `MS-4` | `v0.1` 완성: 스레드 기반 `개별 응답(Parallel Ask)` · 워커 업무 이력 · PWA/반응형 · 폐쇄망/크로스 OS 검증 | `INT-001` | Build / Verify | Done | `TASK-013`~`TASK-015` | 없음 | `US-007`, `NFR-001`~`NFR-006` `v0.1.0` Pre-release 발행 완료 (`DEC-021`, 2026-12-11) |
| `MS-5` | `v0.2` 오케스트레이션: 웹 LLM 연결 설정 · 라운드테이블 토론(`Debate`) · 자율 미션(`Autonomous Mission`) · 방별 상시 청취(`Ambient Listener`) | `INT-001` | Build / Verify | In Progress | `TASK-023`, `TASK-016`~`TASK-018`, `TASK-022` | 없음 | `US-005`, `US-008`, `US-012`, `FR-015`, `FR-020`, `BR-008`, `ADR-006`, `ADR-007` |
| `MS-6` | `v0.3` 스킬·평가 확장: 스킬 공유(`.nexus/skills/` SHA-256 고정) · 다중 평가자 워커 평가/리더보드 · 영문 공식 산출물 | `INT-001` | Build / Deliver | Planned | `TASK-019`~`TASK-021` | 없음 | `US-009`, `US-010`, `FR-017`, `FR-018`, `deliverable_plan.md` 영문 산출물 |

- `주 Phase`: `Define` / `Design` / `Build` / `Verify` / `Evolve` / `Deliver`
- `상태`: `Planned` / `In Progress` / `Review` / `Done` / `Deferred`

---

## 운영 규칙

- 초안은 Gate 3(`REQ-002` 독립 리뷰 + Human 승인)을 통해 확정한다.
- 마일스톤 착수 시 `project_state.md`의 활성 Milestone·Task를 동기화한다.
