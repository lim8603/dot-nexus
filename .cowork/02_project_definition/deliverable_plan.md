# 산출물 계획 (Deliverable Plan)

> 프로젝트별 공식 산출물 범위 확정과 미수집 데이터 관리 문서 (공식 산출물 언어: 영어)

---

## 목적

모든 프로젝트에 기본 추천 14종 전체가 필요한 것은 아니다.
이 문서는 프로젝트 성격에 따라 **실제 생성할 산출물 범위**를 확정하고,
각 산출물에 필요한 데이터를 **의도적으로 수집**하기 위한 계획을 관리한다.

- Define 단계 초반에 AI가 프로젝트를 프로파일링하여 산출물 필요 여부를 제안한다.
- Human이 승인하면 확정되며, 이후 AI의 질문과 데이터 수집이 이 계획을 기반으로 진행된다.
- Intent가 Pivot / Split으로 크게 변경되었을 때 재검토한다.

---

## 운영 경계

- 이 문서는 **무엇을 생성할지**와 **무엇이 아직 부족한지**를 관리한다.
- `핵심 기준 문서` 열은 프로젝트 계획용 메모이며, 실제 기준 문서 해석 우선순위와 생성 방식은 `07_delivery/export_spec.md`를 기준으로 한다.
- 기본 추천 14종과 승인된 확장 산출물(15+)의 활성 여부, 승인 시점, 재검토 트리거는 여기서 확정한다.
- 공식 산출물(`docs/`, `README` 등)은 2026-11-24 온보딩 결정에 따라 **영어(English)**로 생성한다.

---

## 프로젝트 프로파일

| 항목 | 내용 |
|---|---|
| 프로젝트 유형 | 서비스 / CLI / 로컬 웹앱 (Rust 단일 바이너리 허브·에이전트·MCP) |
| UI 존재 여부 | 있음 (내장 초경량 Web UI / PWA) |
| DB 사용 여부 | 있음 (내장 SQLite + 로컬 파일 스토리지) |
| 외부 배포 여부 | 공개 제품 (오픈소스 공개 + 폐쇄망 자립 배포) |
| 팀 규모 | 1인 (`lim8603`, `solo` 모드 + 메인/독립 리뷰 AI 세션 병행) |
| 운영 환경 | 로컬 / 온프레미스 (폐쇄망 LAN · 멀티 디바이스 Windows/Linux) |

---

## 기본 추천 14종 확정 테이블

> 2026-11-24 Human 승인 완료 (`필수` 11종, `권장` 3종, `해당없음` 0종).

| # | 산출물 | 필요 여부 | 확정 시점 | 마지막 승인 | 재검토 트리거 | 핵심 기준 문서 | 수집 상태 | 비고 |
|---|---|---|---|---|---|---|---|---|
| 1 | 요구사항 명세서 | 필수 | Define | 2026-11-26 / Human | `INT-001` 범위 변경 시 | `requirement_spec.md` | 완료 | `v1.0 Approved` — Gate 2 + F1~F6 + `FR-019`~`020` + `REQ-002`~`010` 반영 |
| 2 | 도메인 정의서 | 필수 | Define | 2026-11-26 / Human | 핵심 개념/규칙 변경 시 | `domain_glossary.md` | 완료 | `v1.0 Approved` — 용어 26종·약어 8종·`BR-001`~`BR-008` (`REQ-010` 정합) |
| 3 | 기능 명세서 | 필수 | Define | 2026-11-26 / Human | 주요 기능 흐름 변경 시 | `functional_spec.md` | 완료 | `v1.0 Approved` — `FUNC-001`~`012` (`REQ-002`~`010` 반영) |
| 4 | 화면설계서 | 권장 | Design | 2026-11-27 / Human | UI 범위/클라이언트 추가 시 | `ui_spec.md` | 완료 | `v1.6 Approved` — 3단 Web UI + 다중 Human Presence/승인자/사용자 관리 + `Paused` 보정 + 방별 상시 청취 |
| 5 | WBS | 권장 | Design | 2026-11-27 / Human | 마일스톤 구조 변경 시 | `milestone_registry.md` + `task_registry.md` + `tasks/TASK-*.md` | 완료 | `MS-1`~`MS-6` (`v0.1`→`v0.2`→`v0.3`), `TASK-001`~`022` (Gate 3 Approved) |
| 6 | 시스템 아키텍처 설계서 | 필수 | Design | 2026-11-27 / Human | 핵심 컴포넌트/통신 변경 시 | `domain_model.md` + `tech_stack.md` + `adr_registry.md` + 관련 ADR | 완료 | `v1.9 Approved` — `ADR-001`~`006` (실용적 헥사고날 + `HubStore`, `REQ-002`~`010` 보완), 5개 Bounded Context |
| 7 | API 명세서 | 필수 | Design | 2026-11-27 / Human | HTTP/WS/MCP 계약 변경 시 | `interface_contract.md` | 완료 | `v1.9 Approved` — HTTPS/WSS·3계층 RBAC·`mission_task_outcome` 통일 판정·`DispatchFence`+`WorkerOutboundGate`·MCP 15툴 |
| 8 | DB 설계서 | 필수 | Design | 2026-11-27 / Human | SQLite 스키마 변경 시 | `data_model.md` | 완료 | `v1.8 Approved` — SQLite WAL 20개 테이블(`mission_task_outcome`·`task_revision`·`uq_worker_runs_ambient_dedup`) |
| 9 | 테스트 시나리오 | 필수 | Verify | 2026-11-24 / Human | 핵심 품질 요구 변경 시 | `test_strategy.md` | 완료 | `v1.0` 수립(`TS-001`~`010`, `FR`/`NFR` 추적 표, `TASK-015`) |
| 10 | 테스트 케이스 | 권장 | Verify | 2026-11-24 / Human | 검증 범위 변경 시 | `test_case.md` | 완료 | `v1.0` 수립(`TC-001`~`010`, `EV-001`~`005` 연결, `TASK-015`) |
| 11 | 릴리즈 노트 | 필수 | Deliver | 2026-11-24 / Human | 릴리즈 시마다 | `release_note.md` | 미수집 | 오픈소스 공개 릴리즈 필수 |
| 12 | 운영서 | 필수 | Deliver | 2026-11-24 / Human | 배포/보안/네트워크 정책 변경 시 | `operation_guide.md` | 미수집 | 폐쇄망 설치, 토큰/권한/방화벽, `.nexus/` 백업·복구 |
| 13 | 사용자 메뉴얼 | 필수 | Deliver | 2026-11-24 / Human | CLI/Web UI/어댑터 사용법 변경 시 | `user_manual.md` | 미수집 | 10초 시작 가이드, MCP·에이전트·어댑터 설정 |
| 14 | README | 필수 | Deliver | 2026-11-24 / Human | 공개 포지셔닝/기능 변경 시 | 전체 컨텍스트 합성 (`export_spec.md` 참조) | 미수집 | 영문 오픈소스 최상위 진입 문서 |

### 필요 여부 기준

- `필수` — 프로젝트 완료 시 반드시 생성한다.
- `권장` — 프로젝트 품질을 위해 권장하지만 생략 가능하다.
- `해당없음` — 이 프로젝트에 해당하지 않는다.

---

## 확장 산출물 등록 (15+)

현재 등록된 확장 산출물 없음. *(추후 CLI 어댑터 작성 가이드 등을 별도 영문 문서로 분리할 필요가 생기면 Human 승인 후 등록한다.)*

---

## 미수집 데이터 목록

| 산출물 | 필요 데이터 | 수집 방법 | 담당 | 우선순위 | 상태 |
|---|---|---|---|---|---|
| 요구사항 명세서 / 도메인 정의서 / 기능 명세서 | `OQ-001`~`OQ-005` 확정 및 내·외부 독립 교차 감사 보완 완료 | 질문 + 교차 감사 | Joint | High | 완료 |
| API 명세서 / 시스템 아키텍처 설계서 | Claude/Codex/Gemini/`agy` CLI 비대화형 실행·세션 `resume`·컨텍스트 추적 및 로컬 LLM(Qwen/DeepSeek) 연동 기준 | 분석 (CLI 스파이크 `B1`) | AI | High | 완료 *(1차 완료: Claude 실측, Codex/Gemini/`agy` 사양 조사, OpenAI-Compat 설계 반영; 미설치 CLI 실측은 `T1` 이관)* |
| 시스템 아키텍처 설계서 / API 명세서 | Hub-Agent-MCP 프로토콜 계약(추후 LAN 모바일/태블릿 확장 고려), Human/Worker 자격 증명 분리, CLI 어댑터 트레이트, 동적 지휘자·FIFO 락·스레드 오케스트레이터 | 분석 + 설계 | Joint | High | 완료 (`ADR-001`~`006`, `domain_model.md`, `interface_contract.md`) |
| DB 설계서 | SQLite 테이블 스키마(방, 스레드, 미션, 메시지, 첨부, 워커, 실행 이력, 락+FIFO 큐, 핸드오프, 스킬) 및 WAL/마이그레이션 전략 | 분석 + 설계 | AI | Medium | 완료 (`data_model.md`) |
| 화면설계서 | 내장 초경량 Web UI 3단 레이아웃, 4모드 입력창, 스레드/이력/스킬 뷰, 토큰 로그인 진입 및 PWA | 분석 + 질문 | Joint | Medium | 완료 (`ui_spec.md`) |
| 테스트 시나리오 | 폐쇄망(외부 요청 0건, 범용 어댑터 종단), 크로스 OS(Win/Linux/macOS), 토큰/Human 권한 분리, FIFO 락 승격·재기동 정리, 턴 예산/Kill Switch, 핸드오프 재시도 검증 기준 | 분석 | AI | Medium | 완료 (`test_strategy.md`, `test_case.md`, `verification_evidence.md` v1.0) |
| 운영서 / 사용자 메뉴얼 / README | 설치 바이너리 배포 포맷, OS 서비스(systemd/Windows) 등록법 *(라이선스 `MIT OR Apache-2.0` 파일 생성 완료)* | 질문 + 분석 | Joint | Low | 미수집 |

### 수집 상태 판단 기준

- `미수집` — 핵심 기준 문서가 아직 비어 있거나 근거가 없다.
- `수집중` — 일부 데이터는 확보했지만 공식 산출물 생성 기준으로는 부족하다.
- `완료` — 현재 산출물을 생성하기에 필요한 최소 기준 문서가 갖춰졌다.
