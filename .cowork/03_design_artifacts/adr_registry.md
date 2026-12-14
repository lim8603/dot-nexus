# ADR Registry

> 아키텍처 의사결정 인덱스 — 승인된 결정과 검토 중 결정을 짧게 추적한다

---

## 목적

- ADR의 상태와 제목, 날짜를 빠르게 확인한다
- 상세 결정 내용은 `adrs/ADR-*.md`에서 관리한다
- 기술스택, 설계 변경, 주요 예외 판단의 추적 기준으로 사용한다

---

## 기록 규칙

- registry에는 더미 ID를 남기지 않는다.
- `관련 Intent`, `관련 Milestone`에는 실제 연결된 ID만 적고, 관계가 없으면 `없음`으로 적는다.
- 대체되거나 폐기된 ADR도 삭제하지 않되, 상태를 실제 값으로 갱신하고 대체 ADR이 있으면 `비고`에 남긴다.

---

## ADR 목록

| ADR ID | 제목 | 상태 | 날짜 | 관련 Intent | 관련 Milestone | 문서 경로 | 비고 |
|--------|------|------|------|-------------|----------------|----------|------|
| ADR-001 | 단일 Rust 워크스페이스 바이너리 · 실용적 헥사고날 모듈러 모놀리스 · 내장 SQLite(WAL) · Preact/Vite(`rust-embed`) | Accepted | 2026-11-26 | `INT-001` | `MS-1` | `03_design_artifacts/adrs/ADR-001_rust-single-binary-and-embedded-preact-ui.md` | `D1`, `CON-001`, `OQ-005` |
| ADR-002 | 개별 Human 토큰(`dnx_h_<id>_`) · 실용 협업형 RBAC(`Admin`/`Member`) · `dnx_w_`/`dnx_c_` 3계층 권한 경계 | Accepted | 2026-11-26 | `INT-001` | `MS-1`, `MS-2`, `MS-5`, `MS-6` | `03_design_artifacts/adrs/ADR-002_dual-token-and-channel-privilege-boundary.md` | `D2`, `FR-019`, `BR-007`, `NFR-005` |
| ADR-003 | 공통 `AgentAdapter` 트레이트 및 MVP 5종 어댑터 구성 | Accepted | 2026-11-25 | `INT-001` | `MS-3` | `03_design_artifacts/adrs/ADR-003_agent-adapter-trait-and-five-adapters.md` | `D4`, `OQ-001`, `B1` |
| ADR-004 | SQLite 단일 원자 트랜잭션 공유 자원 락 · FIFO 대기 큐 및 MCP Bounded Wait 프로토콜 | Accepted | 2026-11-25 | `INT-001` | `MS-2`, `MS-3` | `03_design_artifacts/adrs/ADR-004_atomic-fifo-lock-and-mcp-bounded-wait.md` | `D3`, `D5`, `BR-004`, `OQ-003` |
| ADR-005 | 정체성-세션 분리 및 2단계 원자적 컨텍스트 핸드오프 프로토콜 | Accepted | 2026-11-25 | `INT-001` | `MS-3` | `03_design_artifacts/adrs/ADR-005_two-phase-atomic-context-handoff.md` | `FR-009`, `OQ-004`, `BR-002` |
| ADR-006 | 통합 스레드 오케스트레이터(`Chat`/`Parallel Ask`/`Debate`/`Mission`) · 상시 청취(`Ambient`) 및 이중 루프 가드레일 | Accepted | 2026-11-26 | `INT-001` | `MS-2`, `MS-4`, `MS-5` | `03_design_artifacts/adrs/ADR-006_unified-thread-orchestrator-and-dual-loop-guardrails.md` | `D6`, `BR-006`, `BR-008`, `FR-014`, `FR-015`, `FR-020` |
| ADR-007 | 인증된 루프백 `up`의 관리자용 웹 LLM 워커 기동 | Accepted | 2026-12-12 | `INT-001` | `MS-5` | `03_design_artifacts/adrs/ADR-007_loopback-managed-llm-workers.md` | `US-005`, `TASK-023` |

- `상태`: `Proposed` / `Accepted` / `Deprecated` / `Superseded`
- `날짜`: `YYYY-MM-DD`

---

## 운영 규칙

- `제약`, `비용`, `확장성`, `보안`, `운영 영향` 중 하나라도 장기적이고 되돌리기 어렵거나 두 축 이상이 함께 얽힌 결정만 ADR로 승격한다.
- 소규모 결정(예: 동일 `@worker-id` 중복 접속 `409 Conflict` + `instance_id` 재접속 + `--takeover`)은 `interface_contract.md`와 `domain_model.md`에 기록한다.
- `tech_stack.md`, `domain_model.md`, `interface_contract.md`의 주요 결정은 관련 ADR과 연결한다.
