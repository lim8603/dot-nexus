# Domain Glossary

> 도메인 용어집 — 프로젝트의 공통 언어를 정의한다

---

## 문서 정보

| 항목 | 내용 |
| --- | --- |
| 관련 Intent | `INT-001` |
| 버전 | v1.0 |
| 상태 | Approved *(2026-11-26 Gate 2 통과 + F1~F6 · `FR-019`~`020` 및 `REQ-002`~`010` 정합 반영)* |

---

## 목적

이해관계자 전원(Human, AI, 오픈소스 기여자)이 **동일한 용어를 동일한 의미로** 사용하기 위한 기준 문서.
모든 산출물(요구사항, 기능 명세, 코드, 테스트, 영문 공식 문서)에서 이 용어집의 정의를 따른다.

---

## 작성 기준

- 이 문서에서는 실제 등록값만 유지한다.
- 용어, 약어, 규칙이 늘어나면 실제 항목만 추가한다.

---

## 용어 정의

| 용어(영문) | 용어(한글) | 정의 | 비고 |
| --- | --- | --- | --- |
| Hub (`dot-nexus-core`) | 허브 | 방·메시지 라우팅, 내장 SQLite 영속화, 로컬 파일/미디어 스토리지, 동적 지휘자 상태, 공유 자원 락 및 FIFO 대기 큐, 워커 레지스트리, 접근 인증, 내장 Web UI를 호스팅하는 중앙 프로세스 | `dot-nexus hub` 또는 `dot-nexus up`으로 실행 |
| Agent Daemon (`dot-nexus-agent`) | 에이전트 데몬 | 각 호스트(PC·미니PC·로봇)에서 경량 상시 대기하며, 멘션 이벤트를 수신하면 로컬 CLI 어댑터를 깨워 작업시키고 결과를 방에 보고하는 로컬 워커 관리 프로세스 | `dot-nexus agent`로 실행 |
| MCP Bridge (`dot-nexus-mcp`) | MCP 브리지 | 이미 실행 중인 VS Code/CLI AI 세션이 표준 MCP 툴 호출(`post`, `read_inbox`, `acquire_lock`, `renew_lock`, `release_lock`, `list_locks`, `transfer_leader`, `list_workers` 등)로 허브에 능동 참여하게 하는 인터페이스 | 능동 참여형 연결 계층 |
| Worker / Agent Identity | 워커 / 에이전트 정체성 | 채팅방에서 멘션·지휘·락 소유 주체로 식별되는 고정 논리 정체성(예: `@claude-desk`, `@codex-linux`, `@gemini-win`) | 배후 LLM 세션과 분리됨 |
| CLI Adapter | CLI 어댑터 | 에이전트 데몬이 Claude Code, Codex, Gemini CLI, 사내/로컬 LLM CLI 또는 진단 스크립트를 비대화형 실행·세션 `resume`·컨텍스트 추적할 수 있게 추상화한 교체 가능 드라이버 | 공통 어댑터 트레이트 기반 (`OQ-001`) |
| Room | 방 | 특정 프로젝트, 워크트리 그룹 또는 현장 작업을 중심으로 사람과 에이전트가 대화를 나누고 지휘자·락 맥락을 공유하는 채널 단위(예: `#general`, `#dot-probe`, `#robot-field-01`) | 전 멤버 100% 대화 공유 |
| Dynamic Leader | 동적 지휘자 | 특정 방에서 현재 작업 분배와 순서 조율을 맡는 주체. 사람과 AI 에이전트 중 누구든 맡을 수 있으며 실행 중 위임/인수 가능 | Leader-Agnostic 구조 (`BR-003`) |
| Shared Resource Lock | 공유 자원 락 | Docker, DB, 빌드 슬롯, 포트, 로봇 장비 등 병렬 세션 간 충돌을 막기 위해 이름 기반으로 획득·갱신·해제하는 상호 배제 락. 경합 시 서버 측 FIFO 대기 큐에 등록되어 반납·만료·강제 해제 시 순차 자동 승격되며, 연결 단절 대기자는 자동 제거된다 | FIFO 대기 큐·TTL 만료·Human 강제 해제 포함 (`OQ-003`, `BR-004`) |
| Context Rotation / Handoff | 컨텍스트 로테이션 / 핸드오프 | 워커 정체성을 유지한 채 기존 LLM 세션의 핵심 상태를 `.nexus/`에 요약 저장하고 새 LLM 세션으로 초기화·주입한 뒤 이전 핸들을 폐기해 컨텍스트 한계를 끊김 없이 넘기는 메커니즘 | 작업 경계·임계치·수동 트리거(`/handoff`, UI 버튼) |
| Turn Budget | 턴 예산 | 사람의 개입 없이 에이전트끼리 연속 주고받을 수 있는 최대 자동 호출 횟수(또는 체인 깊이) 상한. 소진 시 진행 중인 현재 턴의 완료는 허용하되 추가 자동 디스패치와 대기 큐 실행을 차단한다 | Kill Switch와 함께 동작 (`BR-006`) |
| Kill Switch | 긴급 중단 | 특정 방 또는 전체 허브에서 진행 중인 에이전트 자율 호출을 즉시 취소하고 대기 중인 디스패치 큐를 비우는 Human 전용 제어 장치 | Web UI / CLI 제공, Human 전용 권한 (`BR-006`, `BR-007`) |
| Shared Token | 공유 토큰 | 허브 최초 기동 시 기본 생성·활성화되어 LAN 내 비인가 접속을 차단하는 접근 인증 토큰. 개인 신뢰 LAN에서만 명시적 `--no-auth` 플래그로 비활성화할 수 있다 | `OQ-002`, `NFR-005` |
| Human-Only Privilege | Human 전용 권한 | 지휘자 강제 교체, 공유 자원 락 강제 해제, 긴급 중단(Kill Switch) 및 재개(Resume)처럼 기본 모드와 `--no-auth` 모드 모두에서 워커 채널로는 실행할 수 없고 Human 주체에게만 허용되는 최상위 제어 권한 | 구체 자격 증명 분리는 Design 확정 (`BR-007`) |
| Local State Directory (`.nexus/`) | 로컬 상태 폴더 | `dot-nexus`의 설정, SQLite DB, 로컬 파일/미디어 스토리지, 핸드오프 스냅샷 등 런타임 상태를 보관하는 프로젝트/호스트 로컬 디렉터리 | `.cowork/`, `.logger/`와 일관된 네이밍 |
| Air-Gapped / Local-First | 폐쇄망 / 로컬 퍼스트 | 외부 인터넷, 외부 클라우드, 외부 계정, 외부 인프라(Docker/DB) 없이 로컬 머신 또는 사내/현장 LAN만으로 100% 자립 동작하는 설계 원칙 | 핵심 불변 제약 (`BR-005`) |
| Thread | 스레드 | 특정 질문·토론·미션 루트 메시지 하위에 계층적으로 묶이는 대화·실행 컨테이너(`chat` / `parallel_ask` / `debate` / `mission`) | 메인 타임라인 가독성 유지 (`FR-014`, `FR-015`) |
| Parallel Ask | 개별 응답 | 동일 질문을 선택한 여러 워커에 병렬 발송하고 질문 하위 스레드에 개별 답변을 수집하는 모드. 블라인드 옵션으로 응답 중 상호 참조 차단 가능 | `FR-014`, `US-007` |
| Roundtable Debate | 라운드테이블 토론 | 의장(`Moderator`), 참여 워커, 종료 조건(최대 라운드/제한 시간/완료 기준)을 지정해 질문 하위 스레드에서 토론 후 요약·결론을 도출하는 모드 | `FR-015`, `US-008` |
| Moderator | 의장 | 토론 또는 자율 미션 스레드에서 발언 조율, 종료 판정, 최종 요약·결론 보고를 총괄하는 지정 주체(Human 또는 특정 워커) | 방 단위 `Dynamic Leader`와 구분되는 스레드 스코프 역할 |
| Autonomous Mission | 자율 미션 | 목표, 완료 기준, 리드, 전용 턴/시간 상한, 체크포인트 정책을 부여받아 AI 팀이 계획 토론→작업 분담·실행→검증→완료 보고까지 자율 루프로 수행하는 스레드 모드 | `FR-015`, `BR-008` |
| Worker Run | 워커 실행 이력 | 일반 멘션·개별 응답·토론·미션·핸드오프 등 개별 워커 호출 1회의 지시, 상태, 소요시간, 토큰, 결과를 영속 추적하는 단위 | `FR-016`, `US-007` |
| Skill | 스킬 | `.nexus/skills/<slug>/SKILL.md`에 저장(SQLite SHA-256 고정)되어 허브 내 공유되고 워커별로 할당되어 어댑터 프롬프트/부트스트랩에 자동 주입되는 재사용 지침 단위 | `FR-017`, `US-009` |
| Worker Evaluation / Leaderboard | 워커 평가 / 리더보드 | Human이 워커 실행·토론·자율 미션의 결과와 진척에 부여한 누적 평가 점수(1~5점)와 `worker_runs` 객관 지표(완료율·소요시간)를 결합해 산출하는 워커/모델 순위 체계 | `FR-018`, `US-010` |
| Lock Lease (`lease_id`) | 락 점유 세대 (Fencing Token) | 락 획득 또는 FIFO 자동 승격 시마다 단조 증가 발급되는 고유 점유 식별자. 만료된 이전 점유의 지연 반납·갱신이 동일 워커의 새 점유를 훼손하지 못하도록 방지 | `BR-004`, `ADR-004` |
| Human Account & Role (`admin` / `member`) | Human 계정 및 역할 | LAN 다중 사용자 협업을 위해 개별 토큰(`dnx_h_<human_id>_...`)과 표시명으로 식별되는 사람 계정. `admin`(시스템·보안·방 삭제·Kill Switch·락 강제 해제·스킬·상시 청취 관리)과 `member`(방 생성·채팅·파일·스레드·본인 미션 승인·평가)로 역할을 구분한다 | `FR-019`, `BR-007`, `ADR-002` |
| Ambient Listener | 상시 청취 워커 | `admin`이 특정 방에 배치해 명시적 `@멘션` 없이도 메인 타임라인 대화를 디바운스 청취하다가, 개입이 필요할 때만 자율 응답하고 불필요 시 `[[NO_REPLY]]` 침묵 마커를 반환하는 상주 워커 모드 | `FR-020`, `BR-006`, `ADR-006` |

---

## 약어 정의

| 약어 | 풀네임 | 설명 |
| --- | --- | --- |
| MCP | Model Context Protocol | AI 호스트(VS Code, Claude, Codex, Gemini 등)와 외부 도구/허브를 연결하는 표준 프로토콜 |
| PWA | Progressive Web App | 브라우저의 "앱으로 설치" 기능으로 내장 Web UI를 독립 데스크톱 창처럼 실행하는 웹 표준 |
| LAN | Local Area Network | 개인 개발망, 사내 폐쇄망, 로봇 현장 로컬 네트워크 |
| mDNS | Multicast DNS | 별도 DNS 서버 없이 LAN 내 허브 주소를 자동 발견하기 위한 로컬 서비스 탐색 프로토콜 |
| WS | WebSocket | 허브-Web UI 및 허브-에이전트 데몬 간 실시간 양방향 이벤트 전송 프로토콜 |
| TTL | Time To Live | 공유 자원 락이 갱신 없이 유지될 수 있는 최대 유효 시간 |
| CLI | Command-Line Interface | 터미널 기반 실행 인터페이스 |
| TUI | Terminal User Interface | SSH/터미널 환경에서 동작하는 텍스트 기반 대시보드 인터페이스 (Post-MVP) |

---

## 도메인 규칙 (Business Rules)

| ID | 규칙 | 근거 |
| --- | --- | --- |
| BR-001 | **전 멤버 100% 대화 맥락 공유:** 같은 방에 참여한 사람과 모든 에이전트는 에이전트 간 메시지를 포함한 전체 대화 스트림을 동일하게 열람할 수 있어야 한다. | 대화 흐름 자체가 작업 맥락이며 벤더 간 정보 단절을 해소해야 함 (`INT-001`) |
| BR-002 | **정체성-세션 분리:** 방의 워커 정체성(`@worker-id`)은 고정 유지되며, 배후 LLM 세션은 작업 경계·임계치·수동 핸드오프 시 안전하게 요약·초기화·교체될 수 있다. | 컨텍스트 한계와 수동 세션 스위칭 피로 해소 (`INT-001`) |
| BR-003 | **동적 단일 지휘자:** 각 방의 활성 지휘자는 시점당 최대 1명(사람 또는 에이전트)이다. 현재 지휘자는 다른 멤버에게 지휘권을 위임할 수 있으며 비지휘자 에이전트의 무단 위임은 거부된다. Human은 Human 전용 권한으로 언제든 지휘자를 강제 지정·교체할 수 있다. | 특정 모델 고정 회피 및 작업 조율 주체 명확화 (`INT-001`, `BR-007`) |
| BR-004 | **락 단일 소유·FIFO 대기 큐·만료·강제 해제:** 공유 자원 락은 단일 소유자만 점유하며 반드시 TTL을 가진다. 경합 시 후속 요청은 서버 측 FIFO 대기 큐에 등록되며, 반납·TTL 만료·Human 강제 해제 시 단일 원자적 트랜잭션으로 최선두 활성 대기자가 자동 승격된다. 활성 선두 대기자가 존재할 때 신규 획득 요청은 승격을 앞설 수 없고 반드시 큐 뒤에 등록되며, 연결 단절 대기자는 자동 제거된다. 비소유자의 해제/갱신은 거부되며 Human만 강제 해제할 수 있다. | 좀비 락·기아(starvation)·새치기·무단 해제 방지 (`OQ-003`, `BR-007`) |
| BR-005 | **폐쇄망 100% 자립:** 핵심 실행 경로(허브, Web UI, SQLite, 미디어, MCP, 에이전트 데몬, 범용 어댑터)는 외부 인터넷·외부 CDN·외부 DB·외부 계정에 의존해서는 안 된다. 폐쇄망 종단 합격 검증은 브라우저뿐 아니라 허브·데몬·MCP·범용 어댑터 프로세스 전체의 외부 요청 0건과 `US-001`~`US-006` 핵심 종단 시나리오(범용 어댑터·로컬 실행 환경 기준) 전체 통과로 판정한다. | 로봇 현장 로컬망 및 사내 폐쇄망 즉시 배포 보장 |
| BR-006 | **자율 루프 상한, 상시 청취 제어 및 즉시 중단:** 자기 멘션과 코드블록/인용문 내 멘션은 자동 디스패치에서 차단된다. 방별 상시 청취 워커(`Ambient Listener`, 방당 최대 3명)는 메인 타임라인(`thread_id IS NULL`)만 청취하며, 디바운스·쿨다운·침묵 마커(`[[NO_REPLY]]`, 최종 판정 전 UI 스트림 비노출)·`listen_worker_messages` 기본 OFF를 따른다. 워커 유발 메시지에서는 직접 `@멘션`이 먼저 예약되고 복수 워커의 상시 청취 타이머가 각각 만료될 때마다 단일 `BEGIN IMMEDIATE` 트랜잭션 안에서 **`worker_runs(queued)` 생성(`uq_worker_runs_ambient_dedup` 중복 방지)**과 `messages.auto_fanout_used`(공용 상한 `4`명)·방 `turn_budget`(Per-Dispatch, `selected.len()` 차감, `NO_REPLY` 포함)을 동시 커밋한다. 허브는 **`DispatchFence (RwLock)` + 워커별 `WorkerOutboundGate`(단일 FIFO WS 송신 큐)** 단일 직렬화 구간에서 DB 전이와 송신/취소 큐 적재를 원자적으로 묶고 데몬 측 `cancelled_run_ids` 툼스톤을 이중 방어선으로 유지해, 취소 선확정 시 워커 기동 0회·요청 선적재 시 FIFO 순서 취소 수렴을 보장하며 전송 실패·허브 재기동 시에도 정확히 1건으로 `cancelled`/`failed` 정리하고 보수적 단조 예산을 유지한다. 디바운스 창 중 Human 메시지 도착 시 `auto_turn_count=0` 리셋 및 최신 비시스템 발신자 기준 분류. `Admin` 전용 Kill Switch는 진행 중·`queued` 자율 호출을 즉시 취소하고 `Resume` 후에만 복구된다. | 멀티 에이전트 핑퐁·상시 청취 무한 루프 및 예약/DB전이/전송·취소 순서 경계 보호 (`REQ-006 R4, R8`, `REQ-007 R5`, `REQ-008 R4`, `REQ-009 R2`, `REQ-010 R1`) |
| BR-007 | **기본 인증·전송 보호·OS 격리 등급 및 3계층(`Admin` / `Member` / `Worker`) 권한 경계:** 허브는 SQLite `humans`를 Human 계정·역할·토큰의 단일 권위 저장소로 삼아 개별 Human 토큰(`dnx_h_<human_id>_...`) 및 Worker 등록 토큰(`dnx_w_...`) 인증을 기본 활성화(`--no-auth`로만 명시적 해제)하고 비루프백 LAN 바인딩에서는 내장 자동 HTTPS/WSS + `Secure` 쿠키를 기본 강제한다(`--allow-insecure-http` 명시 예외). 권한은 3계층으로 강제한다: (1) **`Admin` 전용** — 사용자·워커 토큰 발급/회전/퇴출, 지휘자 강제 교체, 락 강제 해제, Kill Switch/Resume, 스킬 등록·할당·리로드, 방 삭제·예산·상시 청취 배치, 타인 미션 강제 관리, 타인 평가 **삭제**(`Member` `403`, `Worker` `403`); (2) **`Human` 공용(`Admin`+`Member`)** — 방 생성·채팅·파일·스레드 생성, 본인 생성 미션의 계획 보정·승인·재개·의장 교체, **본인 평가 행(`evaluator_human_id`)의 등록·수정·삭제**(`Worker` `403`, 비소유 `Member` `403`); (3) **`Worker`** — 연결 바인딩(`dnx_c_`) 협업·실행 전용. 기본/`--no-auth` 모드 모두에서 워커 채널(`agent`/`mcp`)에는 어떠한 Human/Admin 권한도 노출·허용되지 않는다. | LAN 다중 사용자 보안, 단일 권위 저장소, 평가 무결성 및 제어권 보호 (`OQ-002`, `FR-019`, `NFR-005`, `ADR-002`, `REQ-006 R3, R6`) |
| BR-008 | **스레드 오케스트레이션 예산·체크포인트·상호 배타 종료 경계 및 완료 판정 단일화:** 라운드테이블 토론과 자율 미션은 일반 방 턴 예산(`BR-006`)과 분리된 스레드 전용 라운드/턴/시간 상한을 반드시 가진다(**모든 미션(`require_plan_approval=0/1` 공통)은 최소 `max_turns >= 3`(`3..=100`)**을 강제해 `regular_turn_cap = max_turns - 1 >= 2`로 계획 최소 1턴·실행 최소 1턴·예약 결론 1턴을 보장한다). 종료 평가 우선순위는 **Kill Switch > 절대 기한(`now >= deadline_at`) > 기한 내 정상 완료 조건 충족(`used_turns == regular_turn_cap` 마지막 일반 턴 포함 → `Summarizing → Completed`) > 미완료 상태의 예산 소진(`used_turns >= regular_turn_cap` → 추가 LLM 호출 0회, 허브 중간 보고 후 `BudgetExhausted`)**으로 상호 배타 적용한다. 자율 미션의 `Planning`은 `supports_readonly_plan=true` 어댑터만 허용하고 락 획득을 차단하며, 계획 파싱 실패는 `Paused(paused_from='planning')`로 격리한다(`Human(Owner|Admin)` 수동 계획 보정 시 `plan_version += 1`·타이머 정지 유지, `ready-for-approval(expected_plan_version)`으로 동결 후 `AwaitingApproval` 진입). `AwaitingApproval`에서 `expected_plan_version` 승인(`approved_by_human_id`·`approved_at` 영속 기록) 후에만 `Executing` 진입한다. `Executing` 배정 작업의 워커 완료 판정은 **데몬 `run.completed` · REST `PATCH /tasks` · MCP `upsert_mission_task` 세 경로 모두 서버가 영속 기록한 `worker_runs.mission_task_outcome == 'done'` 및 불변 `(mission_task_id, mission_task_revision)`·`status == 'succeeded'` 단일 규칙을 공통 적용**한다(`in_progress`/`blocked`/`invalid` 거부 `409 ERR_RUN_OUTCOME_NOT_DONE`). `Admin` Kill Switch(`BR-007`)는 요약 단계를 포함한 모든 활성 토론·미션을 즉시 중단한다. | 자율 목표 수행의 예측 가능성 확보, 완료 판정 경로 일관성 보장 및 무단 변경·비용 폭주 제거 (`FR-015`, `RSK-007`, `ADR-006`, `REQ-005 R1, R3`, `REQ-006 R2, R7`, `REQ-009 R1`) |
