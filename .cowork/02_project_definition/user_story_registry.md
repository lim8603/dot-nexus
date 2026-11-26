# User Story Registry

> User Story 인덱스 — 요구사항 흐름과 구현 추적의 연결 지점을 관리한다

---

## 목적

- User Story의 상태와 우선순위를 짧게 관리한다
- Story 상세는 `user_stories/US-*.md`에서 관리한다
- Intent, Milestone, Task를 연결하는 추적 인덱스로 사용한다

---

## 기록 규칙

- registry에는 더미 ID를 남기지 않는다.
- 항목이 없을 때는 표에 예시 행을 넣지 않고 `현재 등록 User Story 없음`만 남긴다.
- `관련 Intent`, `관련 Milestone`은 실제 연결된 ID만 기록하고, 미연결 항목은 `없음`으로 적는다.
- `문서 경로`는 상세 Story 문서를 만들었을 때만 채운다.

---

## User Story 목록

| User Story ID | 제목 | 관련 Intent | 관련 Milestone | 우선순위 | 상태 | 문서 경로 | 비고 |
|---|---|---|---|---|---|---|---|
| US-001 | 단일 바이너리 즉시 실행 및 멀티 디바이스 연결 | `INT-001` | `MS-1` | Must | Approved | `02_project_definition/user_stories/US-001_single-binary-and-multi-device-connect.md` | `FUNC-001` (2026-11-25 Human 승인) |
| US-002 | 방 기반 멀티 에이전트 대화 및 로컬 파일·미디어 공유 | `INT-001` | `MS-1` | Must | Approved | `02_project_definition/user_stories/US-002_room-messaging-and-media-sharing.md` | `FUNC-002` (2026-11-25 Human 승인) |
| US-003 | 공유 자원 락 조율 및 FIFO 대기 큐 관리 | `INT-001` | `MS-2` | Must | Approved | `02_project_definition/user_stories/US-003_shared-resource-locks.md` | `FUNC-003` (2026-11-25 Human 승인) |
| US-004 | 동적 지휘자 지정·위임 및 에이전트 무한 루프 방지 | `INT-001` | `MS-2` | Must | Approved | `02_project_definition/user_stories/US-004_dynamic-leader-and-loop-guardrails.md` | `FUNC-004` (2026-11-25 Human 승인) |
| US-005 | MCP 능동 참여 및 상시 대기 에이전트 멘션 호출 | `INT-001` | `MS-3` | Must | Approved | `02_project_definition/user_stories/US-005_hybrid-mcp-and-agent-daemon.md` | `FUNC-005` (2026-11-25 Human 승인) |
| US-006 | 에이전트 정체성 유지 컨텍스트 자동 로테이션 및 수동 핸드오프 | `INT-001` | `MS-3` | Must | Approved | `02_project_definition/user_stories/US-006_context-auto-rotation-and-handoff.md` | `FUNC-006` (2026-11-25 Human 승인) |
| US-007 | 스레드 기반 개별 응답(`Parallel Ask`) 및 워커 업무 이력 조회 | `INT-001` | `MS-4` | Must | Approved | `02_project_definition/user_stories/US-007_parallel-ask-and-worker-run-history.md` | `FUNC-007` (2026-11-25 F1/F3 확장 확정) |
| US-008 | 라운드테이블 토론 및 자율 미션 오케스트레이션 | `INT-001` | `MS-5` | Must | Approved | `02_project_definition/user_stories/US-008_roundtable-debate-and-autonomous-mission.md` | `FUNC-008` (2026-11-25 F2/F5 확장 확정) |
| US-009 | 스킬 공유 저장소 및 워커별 스킬 할당·자동 주입 | `INT-001` | `MS-6` | Must | Approved | `02_project_definition/user_stories/US-009_skill-hub-and-worker-assignment.md` | `FUNC-009` (2026-11-25 F4 확장 확정) |
| US-010 | 참여 AI 워커 평가 누적 및 순위(리더보드) 조회 | `INT-001` | `MS-6` | Must | Approved | `02_project_definition/user_stories/US-010_worker-evaluation-and-leaderboard.md` | `FUNC-010` (2026-11-25 F6 확장 확정) |
| US-011 | 다중 Human 계정·개별 토큰·실용 협업형 RBAC 및 접속자 표시 | `INT-001` | `MS-1` | Must | Approved | `02_project_definition/user_stories/US-011_multi-human-accounts-and-rbac.md` | `FUNC-011` (2026-11-26 Human 확장 확정) |
| US-012 | 방별 상시 청취·자율 개입 워커(`Ambient Listener`) 운영 | `INT-001` | `MS-5` | Must | Approved | `02_project_definition/user_stories/US-012_ambient-room-listener-workers.md` | `FUNC-012` (2026-11-26 Human 확장 확정) |

- `우선순위`: `Must` / `Should` / `Could` / `Won't`
- `상태`: `Draft` / `Approved` / `Implemented` / `Deferred`

---

## 운영 규칙

- Story가 생기면 `user_stories/US-*.md`를 생성하고 여기에 등록한다.
- Story 상태는 구현 진행과 함께 갱신한다.
- 상세 Acceptance Criteria는 개별 Story 문서에 기록한다.
