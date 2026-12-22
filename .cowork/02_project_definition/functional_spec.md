# Functional Specification

> 기능 명세서 — 각 기능이 실제로 어떻게 동작하는지 상세히 정의한다

---

## 문서 정보

| 항목 | 내용 |
| --- | --- |
| 관련 Intent | `INT-001` |
| 버전 | v1.0 |
| 상태 | Approved *(2026-11-26 Gate 2 통과 + F1~F6 · `FR-019`~`020` 및 `REQ-002`~`010` 정합 반영)* |

---

## 목적

요구사항 명세(WHAT)를 **구체적인 동작 흐름(HOW)**으로 풀어내어,
메인 구현 세션과 독립 리뷰 세션, QA가 동일한 기대 동작을 공유하는 기준선을 제공한다.

---

## 기능 명세 목록

### FUNC-001: 단일 바이너리 실행, 기본 인증 및 멀티 디바이스 연결

| 항목 | 내용 |
| --- | --- |
| 관련 User Story | `US-001` |
| 관련 Milestone | 없음 |
| 관련 요구사항 | `FR-001`, `FR-006`, `FR-011`, `FR-012`, `NFR-001`, `NFR-002`, `NFR-003`, `NFR-004`, `NFR-005`, `BR-005`, `BR-007` |
| 우선순위 | P1 |
| 상태 | Approved |

#### 설명

- 단일 `dot-nexus` 바이너리를 `up`(단일 PC 올인원), `hub`(중앙 허브), `agent`(원격/로컬 워커 데몬) 모드로 실행하고, 공유 토큰 기반 기본 인증 하에 워커와 Web UI가 허브에 연결되어 실시간 상태를 유지한다.

#### 선행 조건 (Precondition)

- 대상 머신(Windows/Linux)에 `dot-nexus` 바이너리가 존재하고 지정 포트(기본 예: `7700`)를 바인딩할 수 있다.

#### 기본 흐름 (Main Flow)

1. 사용자가 `dot-nexus up`을 실행하면 허브가 `.nexus/` 로컬 상태 폴더·SQLite DB·기본 방(`#general`)을 자동 초기화하고, 기본 바인드 주소 `127.0.0.1`(`--host 0.0.0.0` 옵션으로 LAN 개방 가능)에 HTTP/WebSocket 서버 및 내장 Web UI를 기동한다. 최초 기동 시 공유 토큰을 자동 생성·활성화(`--no-auth` 지정 시에만 비활성화)하며, Human/Worker 권한 경계를 분리 적용한다(`BR-007`).
2. 동일 프로세스(또는 로컬 서브태스크)의 로컬 에이전트가 유효 토큰으로 허브에 자동 연결되어 설정된 워커 정체성(`@worker-id`), 호스트 OS, git worktree, 어댑터 정보를 등록한다.
3. 멀티 디바이스 모드에서는 메인 머신에서 `dot-nexus hub`(기본 바인드 주소 `0.0.0.0`, `--host`/`--bind`로 재지정 가능)를 실행하고, 다른 PC에서 `dot-nexus agent --hub http://<IP>:<port> --token <TOKEN>`(또는 mDNS 자동 발견)로 접속해 워커를 등록한다.
4. 사용자가 최초 방문 브라우저로 Web UI 주소에 접속하면 공개 허용된 정적 SPA 자산(HTML/JS/CSS/manifest/아이콘)과 로그인 시작 경로만 인증 전 서빙되며, 인증 활성 모드에서는 토큰 입력·인증 성공 후 대시보드에 진입한다(`--no-auth` 시 인증 단계 생략).
5. 허브는 워커 목록과 상태를 Web UI 및 참여 멤버에게 브로드캐스트(3초 이내 반영)하고 주기적 하트비트로 생존 여부를 갱신한다.

#### 대안 흐름 (Alternative Flow)

- `--hub` 인자를 생략하고 mDNS가 활성화된 LAN이면 에이전트가 mDNS 서비스를 탐색해 허브에 자동 연결한다(`FR-012`).
- 개인 신뢰 LAN에서만 명시적 `--no-auth` 플래그로 공유 토큰 인증을 비활성화할 수 있다. 이 모드에서는 기동 시 비인증 원격 위험 경고를 출력하며, 네트워크 인증은 생략하되 워커 채널(`dot-nexus-agent`, `dot-nexus-mcp`)에는 여전히 Human 전용 제어 명령을 노출·허용하지 않고 로컬 CLI 또는 Web UI 운영자 세션에서만 허용한다(`BR-007`).

#### 예외 흐름 (Exception Flow)

- 포트 충돌 시 명확한 오류 메시지와 대안 포트(`--port`) 안내 후 비정상 잔여 상태 없이 종료한다.
- 인증 활성 모드에서 공개 로그인 시작 경로 및 UI 구동용 정적 자산을 제외한 보호 데이터·조작 API, 미디어 업/다운로드에 토큰 미포함 또는 잘못된 토큰이 전달되면 `401 Unauthorized`로, 미인증 WebSocket 연결은 즉시 거부로 100% 차단한다(`NFR-005`).
- 이미 활성 연결 중인 동일 `@worker-id`로 중복 등록을 시도하면 충돌 오류를 반환하거나 명시적 교체 정책(Design 확정)에 따라 일관 처리하여 정체성 혼선을 방지한다.
- 네트워크 단절 시 에이전트는 지수 백오프로 자동 재연결(LAN 복구 후 10초 이내)을 시도하며, 허브는 하트비트 타임아웃 초과 워커를 `Offline` 상태로 전환한다.

#### 후행 조건 (Postcondition)

- 브라우저에서 내장 Web UI가 인증을 거쳐 열리고 기본 방(`#general`) 및 활성 워커 목록이 실시간 표시된다.

#### 입력/출력

| 구분 | 항목 | 타입 | 설명 |
| --- | --- | --- | --- |
| Input | 실행 서브커맨드 및 옵션 | CLI Args / Config | `up` / `hub` / `agent`, `--host`/`--bind`, `--port`, `--no-auth`, `--token`, 데이터 경로(`.nexus/`), 허브 URL, 워커 정의 |
| Output | 허브 HTTP/WS 엔드포인트, 공유 토큰 및 워커 레지스트리 상태 | HTTP/WS Event | Web UI 주소, 공유 토큰(기본 자동 생성, `--no-auth` 시 비활성), 등록된 워커 목록 |

#### 검증 기준 (Acceptance Criteria)

- [ ] 외부 인터넷·Docker·DB 없이 `dot-nexus up`은 기본 `127.0.0.1`(`--host 0.0.0.0` 명시 변경 확인), `dot-nexus hub`는 기본 `0.0.0.0` 바인딩으로 10초 이내 기동되며, 브라우저·허브·데몬 전 프로세스의 외부 요청 0건·기본 방(`#general`) 생성·로컬 워커 등록 확인
- [ ] 기본 기동 시 최초 방문 브라우저에 공개 정적 UI 로그인 화면이 표시되고 유효 토큰 인증 후 대시보드 진입이 가능하며, 공개 로그인 경로·정적 UI 자산을 제외한 미인증 보호 API·미디어·WS 요청은 100% 차단(`401`/거부)됨. `--no-auth` 명시 시 인증은 해제되되 워커 채널의 Human 전용 명령 거부는 유지됨(`BR-007`)
- [ ] Windows·Linux·macOS 간 `hub` + `agent --hub <URL> --token <TOKEN>` 연결, 3초 이내 워커 패널 반영, 단절 복구 후 10초 이내 자동 재연결 및 Windows(`x64`)·Linux(`x64`/`arm64`)·macOS(`aarch64-apple-darwin`/`x86_64-apple-darwin`) 빌드·테스트 산출물 생성 확인(`NFR-004`, `Linux arm64`·`macOS x86_64` 실기기 스모크 선택)
- [ ] mDNS 차단 환경에서 `--hub http://<IP>:<port> --token <TOKEN>` 명시 폴백 연결 및 허브 동시 워커 20대 이상 안정 처리(`NFR-003`) 확인

#### 가정 (Assumptions)

- `ASM-001` (LAN/Tailscale 내 직접 도달 가능)

#### 미확정 사항 (Open Questions)

- 없음 (`OQ-002` 확정: 공유 토큰 기본 활성화, `--no-auth` 예외. Human/Worker 구체 자격 증명 분리 및 동일 `@worker-id` 충돌 에러 코드는 Design `interface_contract.md`에서 확정)

#### 관련 근거 / 출처 (Evidence & Sources)

| ID | 근거 | 출처 문서/대화 | 비고 |
| --- | --- | --- | --- |
| SRC-001 | 실행/배포 모드(`up`, `hub`, `agent`) 및 mDNS 선택 지원 | `dot-nexus-idea-sketch.md` §4.4 | |
| SRC-006 | 기본 바인드 주소(`up`: `127.0.0.1`, `hub`: `0.0.0.0`), 인증 예외·동시 워커 검증 보강 | 2026-11-25 교차 감사 및 Human 확정 | |

---

### FUNC-002: 방 기반 실시간 대화 및 로컬 파일·미디어 공유

| 항목 | 내용 |
| --- | --- |
| 관련 User Story | `US-002` |
| 관련 Milestone | 없음 |
| 관련 요구사항 | `FR-002`, `FR-003`, `FR-011`, `NFR-002`, `NFR-005`, `NFR-006`, `BR-001`, `BR-005` |
| 우선순위 | P1 |
| 상태 | Approved |

#### 설명

- 프로젝트/작업별 방(Room)을 생성·전환하고, 방 안에서 사람과 모든 에이전트가 텍스트·마크다운·코드블록·`@멘션`과 대용량 파일·이미지·영상을 실시간으로 공유한다.

#### 선행 조건 (Precondition)

- 허브가 실행 중이며 기본 방(`#general`)을 포함해 최소 1개 이상의 방이 존재하고 클라이언트가 인증을 통과했다.

#### 기본 흐름 (Main Flow)

1. 사용자가 새 방을 생성하거나 좌측 방 목록에서 기존 방으로 전환한다.
2. 사용자 또는 에이전트가 특정 방에 메시지(텍스트/마크다운/멘션)를 전송한다.
3. 허브는 메시지를 SQLite에 영속 저장하고 단조 증가 시퀀스 ID와 타임스탬프를 부여한다.
4. 허브는 해당 방을 구독 중인 모든 Web UI 클라이언트와 연결된 에이전트(MCP/데몬)에게 메시지를 LAN 기준 1초 이내 동일 시퀀스로 실시간 브로드캐스트한다.
5. 파일/미디어 첨부 시 클라이언트가 허브 HTTP 엔드포인트로 스트리밍 업로드하면 허브는 `.nexus/files/`에 저장하고 메타데이터(MIME, 크기, 해시/ID)를 메시지에 연결한다.
6. Web UI는 마크다운·코드블록을 XSS 안전 렌더링(sanitize)하고, 이미지는 인라인 미리보기, 영상은 HTTP Range 스트리밍 기반 HTML5 플레이어로 재생한다.

#### 대안 흐름 (Alternative Flow)

- PC 브라우저에서 PWA로 설치해 독립 데스크톱 창으로 실행할 수 있다.
- LAN 내 모바일/태블릿 브라우저로 접속 시 3단 레이아웃이 반응형 단일/탭 뷰로 전환되어 동일한 방 전환·대화 열람·미디어 확인·지시가 가능하다.

#### 예외 흐름 (Exception Flow)

- 업로드 중 연결이 끊기거나 로컬 디스크 여유 공간 부족(`ENOSPC`)이 발생하면 임시 파일을 정리하고 명확한 오류 응답을 반환하여 불완전 첨부가 메시지에 노출되지 않도록 한다.
- 파일 ID 조회 시 허용된 스토리지 외부 경로 접근 시도(Path Traversal)는 `400`/`403`으로 100% 차단한다.
- 실행 가능 스크립트 위험이 있는 첨부 파일(`.html`, `.svg` 등)은 인라인 실행을 금지(`Content-Disposition: attachment` 및 보안 헤더)하고, 마크다운 본문은 sanitize하여 XSS를 차단한다(`NFR-005`).

#### 후행 조건 (Postcondition)

- 방 내 모든 참가자가 동일한 순서의 메시지와 첨부 파일에 접근 가능하며, 허브 재시작 후에도 이력이 유지된다.

#### 입력/출력

| 구분 | 항목 | 타입 | 설명 |
| --- | --- | --- | --- |
| Input | 방 생성/전환 요청, 메시지 본문, 방 ID, 발신자 ID, 첨부 파일 스트림 | JSON / Multipart | 방 메타, 마크다운 텍스트, `@멘션` 목록, 바이너리 파일 |
| Output | 영속화된 메시지 이벤트 및 미디어 스트림 | WS Event / HTTP Binary | 시퀀스 ID, 타임스탬프, 첨부 URL, Range 응답 |

#### 검증 기준 (Acceptance Criteria)

- [ ] 방 생성·전환 후 에이전트 A가 보낸 메시지를 사람(Web UI)과 에이전트 B 모두 LAN 기준 1초 이내 동일 시퀀스로 수신 확인(`BR-001`)
- [ ] 100 MB 이상 영상/로그 파일 업로드, 이미지 인라인 미리보기, 영상 탐색(seek) Range 재생 확인
- [ ] 허브 재시작 후 SQLite 대화 이력 및 `.nexus/files/` 첨부 파일 링크 복원, Path Traversal·마크다운/첨부(`.html`/`.svg`) XSS 100% 차단 및 디스크 부족 시 불완전 첨부 미노출 확인
- [ ] PC 브라우저 PWA 독립 창 실행 및 모바일/태블릿 반응형 뷰포트에서 핵심 대화·미디어 동작 확인(`FR-011`)

#### 가정 (Assumptions)

- 로컬 디스크에 첨부 파일을 저장할 충분한 여유 공간이 존재한다.

#### 미확정 사항 (Open Questions)

- 없음 (`OQ-005` 확정: 경량 SPA + TypeScript + Vite 정적 번들 `rust-embed`, 세부 프레임워크는 Design에서 확정)

#### 관련 근거 / 출처 (Evidence & Sources)

| ID | 근거 | 출처 문서/대화 | 비고 |
| --- | --- | --- | --- |
| SRC-001 | 100% 대화 맥락 공유, LAN 무제한 미디어 | `dot-nexus-idea-sketch.md` §2~§3 | |
| SRC-002 | 3단 레이아웃 및 이미지/영상 카드 시안 | `dot-nexus-ui-comparison.html` | |
| SRC-006 | XSS·`ENOSPC` 예외, PWA/태블릿 AC, LAN 전달 상한 보강 | 2026-11-25 교차 감사 | |

---

### FUNC-003: 공유 자원 락 조율 및 FIFO 대기 큐 관리

| 항목 | 내용 |
| --- | --- |
| 관련 User Story | `US-003` |
| 관련 Milestone | 없음 |
| 관련 요구사항 | `FR-005`, `FR-007`, `FR-011`, `NFR-005`, `NFR-006`, `BR-004`, `BR-007` |
| 우선순위 | P1 |
| 상태 | Approved |

#### 설명

- 병렬 AI 세션이 Docker, DB, 포트, 빌드 슬롯, 로봇 장비 같은 공유 자원을 안전하게 순차 사용하도록 이름 기반 상호 배제 락과 **서버 측 FIFO 대기 큐**를 제공한다.

#### 선행 조건 (Precondition)

- 허브가 실행 중이며 요청자(워커 또는 Human)가 유효한 인증과 식별자를 가진다.

#### 기본 흐름 (Main Flow)

1. 워커(MCP 또는 데몬)가 자원명(예: `docker`), 요청 사유, TTL을 지정해 락 획득(`acquire_lock`)을 요청한다.
2. 허브는 SQLite 단일 원자적 트랜잭션으로 해당 자원의 활성 락과 활성 FIFO 대기 큐 상태를 함께 확인한다. **활성 소유자가 없고 활성 대기 큐도 비어 있을 때만** 요청자를 즉시 소유자로 기록해 획득 성공을 반환한다.
3. 이미 다른 소유자가 점유 중이거나 활성 선두 대기자가 존재하면 허브는 요청자를 해당 자원의 **FIFO 대기 큐 말미**에 등록하고, 현재 소유자·만료 시각·대기 순번을 반환한다(신규 획득이 선두 대기자 승격을 앞설 수 없다).
4. 허브는 락 점유 및 대기 큐 변경 이벤트를 방과 Web UI 좌측 락 패널에 실시간 브로드캐스트한다.
5. 현재 소유자가 `release_lock`을 호출하거나 TTL 만료·Human 강제 해제가 발생하면, 허브는 **단일 원자적 SQLite 트랜잭션** 안에서 해제와 동시에 FIFO 대기 큐의 최선두 활성 대기자를 즉시 다음 소유자로 승격시키고 이벤트를 통지한다.

#### 대안 흐름 (Alternative Flow)

- 작업이 길어지면 현재 소유자가 락 갱신(`renew_lock` / heartbeat)으로 TTL을 연장하고, 임의 참여자는 `list_locks`로 전체 락·대기 큐 상태를 조회한다.
- 요청자가 대기 의사가 없는 경우(non-blocking 옵션) 큐에 등록하지 않고 즉시 점유 정보만 반환받거나, 대기 중인 요청자가 대기 취소를 요청할 수 있다.
- 단발성 툴 호출로 동작하는 `dot-nexus-mcp` 클라이언트가 FIFO 대기 큐에 진입한 경우, 대기/승격 수신 모델(타임아웃이 있는 블로킹 대기 또는 상태 폴링/MCP notification)은 Design 단계 `interface_contract.md`에서 프로토콜 계약을 확정한다.
- Human이 **Human 전용 권한**(`BR-007`)으로 Web UI 락 패널(또는 CLI 명령)에서 점유 중인 락을 강제 해제(force release)하거나 특정 대기 항목을 취소하면 허브는 즉시 반영하고 방에 시스템 이벤트를 남긴다.

#### 예외 흐름 (Exception Flow)

- 현재 소유자가 동일 자원에 `acquire_lock`을 중복 요청하면 재진입/멱등 갱신(중복 큐 등록 금지)으로 처리하고, 이미 대기 큐에 있는 워커의 중복 등록도 멱등 처리해 큐 중복을 방지한다.
- 비소유자 워커가 타인의 락에 `release_lock`/`renew_lock`을 호출하거나, 워커 자격 증명으로 Human 전용 강제 해제를 호출하면 `403 Forbidden`으로 거부한다(`BR-004`, `BR-007`).
- 대기 큐에 등록된 워커가 승격 전에 연결이 끊기거나 대기 타임아웃을 초과하면 허브는 해당 대기자를 큐에서 자동 제거하고 다음 활성 대기자에게 순번을 넘긴다.
- 소유자가 크래시하거나 연결이 끊겨 반납하지 못하면 허브 백그라운드 타이머가 TTL 만료 시 락을 자동 해제하고 다음 대기자를 승격시킨다.
- **허브 예기치 못한 강제 종료 후 재기동 시**, 허브는 부팅 복구 절차에서 만료된 락과 단절된 고아 FIFO 대기 큐 항목을 자동 정리한다(`NFR-006`).

#### 후행 조건 (Postcondition)

- 공유 자원은 항상 최대 1개 소유자만 점유하며, 대기 요청은 FIFO 순서를 보장받고 영구 좀비 락이나 고아 대기 항목이 남지 않는다.

#### 입력/출력

| 구분 | 항목 | 타입 | 설명 |
| --- | --- | --- | --- |
| Input | 자원명, 소유자 ID, TTL, 사유, 대기 옵션 | JSON / MCP Tool Args | `acquire_lock`, `renew_lock`, `release_lock`, `list_locks`, 대기 취소, Human 강제 해제 |
| Output | 락 상태 및 큐 객체 | JSON / WS Event | 획득/대기 상태, 소유자, 만료 시각, FIFO 대기 목록·순번 |

#### 검증 기준 (Acceptance Criteria)

- [ ] 세 워커(A, B, C)가 순차 경합 시 A가 획득하고 B→C 순서로 FIFO 대기 큐에 등록되며, A 반납·TTL 만료·Human 강제 해제 각각이 신규 워커의 획득 요청과 동시에 경합해도 선두 활성 대기자 B가 신규 요청보다 먼저 소유자로 승격됨(`BR-004`)
- [ ] 대기 중인 워커 B가 연결 단절되면 큐에서 자동 제거되고 A 반납 시 C가 즉시 승격됨
- [ ] 비소유자의 `release_lock`/`renew_lock` 및 워커 채널의 강제 해제 요청이 기본/`--no-auth` 모드 모두에서 `403`으로 거부되며, 동일 소유자/대기자의 중복 요청이 중복 큐 항목을 만들지 않음(`BR-007`)
- [ ] 허브 강제 종료 후 재기동 시 만료 락과 고아 FIFO 대기 큐 항목이 자동 정리됨(`NFR-006`)

#### 가정 (Assumptions)

- 공유 자원 충돌 방지는 협조적 락(advisory lock) 모델을 따른다.

#### 미확정 사항 (Open Questions)

- 기본 TTL, 대기 타임아웃 수치, MCP 클라이언트의 FIFO 대기 수신 프로토콜(블로킹/폴링/알림)은 Design 단계 `interface_contract.md`에서 확정한다 (`OQ-003` 정책 확정 완료: FIFO 대기 큐 MVP 포함).

#### 관련 근거 / 출처 (Evidence & Sources)

| ID | 근거 | 출처 문서/대화 | 비고 |
| --- | --- | --- | --- |
| SRC-001 | 공유 자원 경쟁 해소, 락 타임아웃/강제 해제 | `dot-nexus-idea-sketch.md` §2, §5 | |
| SRC-004 | `OQ-003` 확정(B): 서버 측 FIFO 대기 큐 MVP 포함 | 2026-11-24 세션 #001 Human 결정 | |
| SRC-006 | 비소유자/권한 경계, 중복 요청 멱등성, 허브 재기동 고아 큐 정리 보강 | 2026-11-25 교차 감사 | |

---

### FUNC-004: 동적 지휘자 프로토콜 및 무한 루프 가드레일

| 항목 | 내용 |
| --- | --- |
| 관련 User Story | `US-004` |
| 관련 Milestone | 없음 |
| 관련 요구사항 | `FR-004`, `FR-007`, `FR-010`, `FR-011`, `NFR-005`, `BR-003`, `BR-006`, `BR-007` |
| 우선순위 | P1 |
| 상태 | Approved |

#### 설명

- 방마다 사람 또는 임의의 AI 에이전트를 동적 지휘자로 지정·위임·인수하고, 에이전트 간 자율 호출이 무한 루프에 빠지지 않도록 자기 멘션 차단·턴 예산·Human 전용 긴급 중단(Kill Switch) 장치를 적용한다.

#### 선행 조건 (Precondition)

- 방이 존재하며 대상 멤버(Human 또는 등록된 워커)가 해당 방에 참여 중이다.

#### 기본 흐름 (Main Flow)

1. Human이 **Human 전용 권한**(`BR-007`)으로 Web UI 지휘자 선택기(또는 워커 카드의 지휘 버튼/채팅 명령)를 통해 특정 멤버를 방의 지휘자로 강제 지정·교체한다.
2. 현재 지휘자인 에이전트(또는 Human)가 `transfer_leader`로 다른 멤버에게 지휘권을 위임하고 인수 사유/요약을 전달할 수 있다.
3. 허브는 방의 지휘자 상태를 갱신하고 시스템 메시지 및 상태 이벤트를 모든 참가자에게 LAN 기준 1초 이내 브로드캐스트한다.
4. 에이전트가 방에서 다른 에이전트를 유효 `@멘션`(코드블록·인용문 밖의 실멘션)해 연쇄 호출을 발생시킬 때마다 허브는 **해당 방(Room) 단위**의 자동 턴 카운터를 증가시킨다(단일 메시지 내 다중 멘션 Fan-out 산정 규칙은 Design 확정). 워커 대기 큐 항목에는 소속 `room_id`와 발신 주체(Human/Agent)가 함께 기록된다.
5. Human이 해당 방에 새 메시지를 보내면 그 방의 자동 턴 카운터가 `0`으로 초기화되되, 이전 턴 예산 소진으로 차단된 구 대기 작업은 자동 재개되지 않으며 새 Human 지시부터 정상 디스패치가 이어진다.

#### 대안 흐름 (Alternative Flow)

- 지휘자 없이 Human이 직접 개별 워커를 멘션해 지휘(`Human 직접 지휘`)할 수 있다.
- Human은 **Human 전용 권한**(`BR-007`)으로 Web UI 또는 CLI에서 방 단위 또는 전체 허브 단위의 긴급 중단(Kill Switch)을 발동하고, 상황 정리 후 명시적 **재개(Resume)** 조작으로 자동 디스패치를 복구할 수 있다.

#### 예외 흐름 (Exception Flow)

- 현재 지휘자가 아닌 에이전트가 `transfer_leader`를 호출하거나, 기본/`--no-auth` 모드 모두에서 워커 채널이 Human 전용 지휘자 강제 교체·Kill Switch·**Resume**을 호출하면 `403 Forbidden`으로 거부한다(`BR-003`, `BR-007`).
- 에이전트가 자기 자신을 `@멘션`하거나, 마크다운 코드블록(` ``` `) 및 인용문(`>`) 안에 `@worker-id`가 포함된 경우에는 자동 디스패치 대상에서 제외한다(`BR-006`).
- **턴 예산 소진 시:** 방 단위 자동 턴 카운터가 설정된 턴 예산(예: 기본 6턴)에 도달하면, 허브는 **이미 진행 중인 현재 턴의 정상 완료는 허용하되** 해당 방에서 발생한 추가 자동 디스패치와 워커 대기 큐에 적재된 해당 방의 미실행 자율 작업을 차단(다른 방 작업 및 Human 직접 멘션에는 영향 없음)하고 `"턴 예산 도달 — Human 확인 필요"` 시스템 알림을 게시한다(`BR-006`).
- 현재 지휘자 워커가 `Offline` 상태가 되면 허브는 경고 알림을 게시하고 Human이 즉시 다른 지휘자로 전환할 수 있게 한다.
- **긴급 중단(Kill Switch) 발동 시:** Human이 Web UI 또는 CLI로 방 또는 전체 허브에 Kill Switch를 발동하면, 허브는 해당 범위의 대기 디스패치 큐를 즉시 비우고 실행 중인 에이전트 데몬에 취소 신호를 전송하며 방에 중단 기록을 남긴다. **Kill Switch 활성 중에는 Human의 일반 채팅 메시지로 해제되지 않으며**, Human 전용 명시적 재개(Resume) 전까지 신규 자율 디스패치를 계속 차단한다.

#### 후행 조건 (Postcondition)

- 방의 지휘 주체가 항상 명확히 표시되며, 사람 개입 없는 무한 핑퐁 호출과 비인가 제어권 변경이 구조적으로 차단된다.

#### 입력/출력

| 구분 | 항목 | 타입 | 설명 |
| --- | --- | --- | --- |
| Input | 방 ID, 새 지휘자 ID, 위임 메모 / 긴급 중단(방·전체)·재개 신호 | JSON / MCP / UI / CLI | 지휘권 변경, Kill Switch 또는 Resume 트리거 |
| Output | 지휘자 변경 이벤트, 턴 예산 상태, 중단/재개 결과 | WS Event / System Message | 방 헤더·워커 카드 왕관 표시 및 로그 |

#### 검증 기준 (Acceptance Criteria)

- [ ] Human → 에이전트 A → 에이전트 B → Human 순으로 지휘권 전환 및 1초 이내 브로드캐스트 확인, 비지휘자 에이전트의 무단 `transfer_leader` 및 워커 채널의 강제 교체 거부(`403`) 확인
- [ ] 자기 멘션 및 코드블록/인용문 내 `@worker-id`는 자동 디스패치를 유발하지 않음
- [ ] 방 단위 턴 예산 도달 시 진행 중 현재 턴 완료는 허용하되 해당 방의 추가 자동 디스패치·대기 자율 작업이 차단되고(타 방 무관) Human 알림이 게시되며, Human 새 메시지는 카운터를 초기화하되 차단된 구 대기 작업을 자동 재개하지 않음(`BR-006`)
- [ ] Human 전용 Kill Switch(Web UI 및 CLI) 발동 시 실행 중 호출 취소·대기 큐 비우기·중단 기록이 동작하며, Kill Switch 활성 중 Human 일반 메시지로 해제되지 않고 Human 전용 Resume 후에만 복구됨. 기본/`--no-auth` 모드 모두에서 워커 채널의 Kill Switch 발동·Resume은 `403` 거부됨(`BR-007`)

#### 가정 (Assumptions)

- Human은 모든 방에서 최상위 지휘권 강제 교체 및 긴급 중단·재개 권한을 가진다(`BR-007`).

#### 미확정 사항 (Open Questions)

- 턴 예산 기본값, 방별 커스텀 범위 및 단일 메시지 다중 멘션(Fan-out) 카운트 규칙은 Design 단계에서 확정한다.

#### 관련 근거 / 출처 (Evidence & Sources)

| ID | 근거 | 출처 문서/대화 | 비고 |
| --- | --- | --- | --- |
| SRC-001 | 동적 지휘자(Leader-Agnostic), 무한 루프 방지(턴 예산·중단 버튼) | `dot-nexus-idea-sketch.md` §2, §5 | |
| SRC-006 | 턴 예산 소진 vs Kill Switch 동작 분리, Human 전용 권한, 자기 멘션·코드블록 차단, CLI/Resume 보강 | 2026-11-25 교차 감사 및 Human 확정 | |

---

### FUNC-005: 2계층 하이브리드 에이전트 연동 (`MCP` + `에이전트 데몬`)

| 항목 | 내용 |
| --- | --- |
| 관련 User Story | `US-005` |
| 관련 Milestone | 없음 |
| 관련 요구사항 | `FR-007`, `FR-008`, `NFR-002`, `NFR-003`, `NFR-005`, `BR-005`, `BR-007` |
| 우선순위 | P1 |
| 상태 | Approved |

#### 설명

- 이미 작업 중인 대화형 AI 세션은 `dot-nexus-mcp` 툴로 능동 참여하고, 유휴 상태의 로컬/원격 AI 워커는 `dot-nexus-agent` 데몬이 멘션 이벤트를 받아 공통 트레이트 기반 CLI 어댑터로 깨워 작업시킨 뒤 결과를 방에 보고한다.

#### 선행 조건 (Precondition)

- 허브가 실행 중이며, 능동 세션에는 공유 토큰이 설정된 `dot-nexus-mcp`가 연결되어 있거나 대상 머신에 `dot-nexus-agent`와 CLI 어댑터가 구성되어 있다.

#### 기본 흐름 (Main Flow)

1. **[능동 참여형 — MCP]** 작업 중인 IDE/CLI AI 세션이 환경변수 또는 로컬 설정의 공유 토큰으로 인증된 `dot-nexus-mcp`를 통해 `post`, `read_inbox`, `acquire_lock`, `renew_lock`, `release_lock`, `list_locks`, `transfer_leader`, `list_workers` MCP 툴을 호출한다.
2. `dot-nexus-mcp`는 허브 HTTP/WS API로 인증된 요청을 중계하고 결과를 구조화해 AI 세션에 반환한다(FIFO 락 대기 수신 모델은 Design `interface_contract.md` 확정).
3. **[상시 대기형 — 데몬]** 방에서 `@worker-id` 유효 멘션(또는 지시 이벤트)이 발생하면 허브가 해당 `dot-nexus-agent`로 디스패치 이벤트를 전송한다.
4. `dot-nexus-agent`는 워커 상태를 `Busy`로 전환하고, 최근 방 대화 맥락과 지시 내용을 조합해 공통 어댑터 트레이트로 추상화된 CLI 어댑터(Claude Code, Codex, Gemini, 범용 명령어 어댑터)를 비대화형/`resume` 모드로 실행한다.
5. CLI 실행이 완료되면 데몬은 응답 텍스트(및 생성된 산출물 첨부, 갱신된 컨텍스트 사용률)를 방에 게시하고 상태를 `Idle`로 복귀시킨다.

#### 대안 흐름 (Alternative Flow)

- 외부 인터넷이 차단된 폐쇄망(`NFR-002`)에서는 범용 명령어 어댑터와 로컬 실행 환경(사내 vLLM/Ollama 래퍼 또는 로컬 진단·모의 스크립트)으로 동일한 멘션 호출·결과 게시·핸드오프 흐름을 수행한다.
- `TASK-023` 및 `ADR-007`에 따라 인증된 루프백 `up`의 관리자는 워커 패널에서 OpenAI 호환 서버 주소와 모델을 설정한다. 연결 확인에서는 선택한 모델을 실제 채팅과 같은 경로로 호출한다. 저장 및 시작 후에는 기존 워커로 등록되어 `@worker-id`로 호출할 수 있다.

#### 예외 흐름 (Exception Flow)

- 동일 워커가 `Busy` 상태일 때 추가 멘션이 들어오면 소속 `room_id`·발신 주체(Human/Agent)와 함께 워커별 대기 큐에 적재하고 상태를 표시한다(해당 방 턴 예산 소진 시 해당 방 자율 대기 항목 차단, Kill Switch 발동 시 대상 범위 큐 비움).
- CLI 어댑터가 타임아웃 또는 0이 아닌 종료 코드로 실패하면 데몬 프로세스는 종료되지 않고 오류 요약을 방에 게시한 뒤 상태를 `Idle`(또는 오류 배지)로 복구한다.
- `dot-nexus-mcp` 또는 `dot-nexus-agent`가 유효 토큰 없이 요청하거나 워커 채널로 Human 전용 명령(지휘자 강제 교체·락 강제 해제·Kill Switch·Resume)을 호출하면 `401`/`403` 오류가 명확히 반환된다.

#### 후행 조건 (Postcondition)

- 능동 세션과 상시 대기 워커 모두 동일한 방 대화 맥락, 인증 경계, 자원 락 프로토콜 위에서 협업한다.

#### 입력/출력

| 구분 | 항목 | 타입 | 설명 |
| --- | --- | --- | --- |
| Input | 인증된 MCP 툴 호출 / 멘션 디스패치 이벤트 + 방 최근 맥락 | JSON / CLI Process I/O | 툴 인자, 공유 토큰, 프롬프트 컨텍스트, 세션 ID |
| Output | MCP 응답 / 방 메시지 게시 + 워커 상태·컨텍스트 갱신 | JSON / WS Event | 실행 결과, 첨부 파일, 종료 상태, 컨텍스트 지표 |

#### 검증 기준 (Acceptance Criteria)

- [ ] 인증된 MCP 클라이언트에서 `post`, `read_inbox`, `acquire_lock`, `renew_lock`, `release_lock`, `list_locks`, `transfer_leader`, `list_workers` 호출이 허브 상태 및 Web UI에 1초 이내 반영됨
- [ ] 유휴 `dot-nexus-agent` 상주 메모리가 20 MB 이하(`NFR-003`)이며, 멘션 수신 시에만 어댑터를 기동해 응답을 게시하고 유휴 복귀함
- [ ] 어댑터 실행 실패/타임아웃 시 데몬 프로세스가 죽지 않고 실패 사유를 방에 보고함
- [ ] 폐쇄망(`NFR-002`) 종단 검증은 네트워크 격리 상태에서 브라우저 + 허브·데몬·MCP·범용 어댑터 전 프로세스의 외부 요청 0건과 `US-001`~`US-006` 핵심 종단 시나리오(범용 명령어 어댑터 + 로컬 실행 환경) 100% 통과로 판정하고, Claude Code·Codex·Gemini 3종 어댑터 호환성은 `B1` 스파이크 결과에 따라 각 실행 환경별로 검증함

#### 가정 (Assumptions)

- `ASM-002` (대상 CLI의 비대화형 실행 및 `resume`/컨텍스트 주입 가능)

#### 미확정 사항 (Open Questions)

- 없음 (`OQ-001` 확정: Claude/Codex/Gemini 3종 + 범용 명령어 어댑터 공통 트레이트, 폐쇄망 종단은 범용 어댑터 기준, 벤더 3종은 `B1` 스파이크로 검증 우선순위 및 실행 환경별 검증 기준 확정)

#### 관련 근거 / 출처 (Evidence & Sources)

| ID | 근거 | 출처 문서/대화 | 비고 |
| --- | --- | --- | --- |
| SRC-001 | 2계층 하이브리드(`MCP` + `로컬 데몬`) 및 교체 가능 CLI 어댑터 | `dot-nexus-idea-sketch.md` §4.2 | |
| SRC-006 | `renew_lock`/`list_locks` 보강, MCP 토큰 인증, 폐쇄망 범용 어댑터 종단 vs 벤더 3종 분리 확정 | 2026-11-25 교차 감사 및 Human 확정 | |

---

### FUNC-006: 컨텍스트 자동 로테이션 및 수동 핸드오프

| 항목 | 내용 |
| --- | --- |
| 관련 User Story | `US-006` |
| 관련 Milestone | 없음 |
| 관련 요구사항 | `FR-006`, `FR-009`, `FR-011`, `BR-002` |
| 우선순위 | P1 |
| 상태 | Approved |

#### 설명

- 채팅방의 고정 워커 정체성(`@worker-id`)과 배후 LLM 세션을 분리하여, 작업 경계·임계치 도달·수동 트리거(`/handoff` 또는 Web UI 버튼) 시 상태를 `.nexus/`에 요약 저장하고 새 LLM 세션의 초기화·부트스트랩 성공을 확인한 뒤 안전하게 교체한다.

#### 선행 조건 (Precondition)

- 대상 워커가 `dot-nexus-agent`를 통해 세션 수명을 관리받고 있다.

#### 기본 흐름 (Main Flow)

1. 다음 세 가지 트리거 중 하나가 발생한다:
   - **작업 경계 리셋:** 이전 태스크 완료 후 무관한 새 작업이 지시됨.
   - **임계치 자동 핸드오프:** 워커의 컨텍스트 사용률(또는 턴 수)이 설정 임계치(예: 80%)에 도달함.
   - **명시적 트리거:** Human 또는 지휘자가 `/handoff @worker-id` 명령이나 Web UI 워커 카드의 핸드오프 버튼을 클릭함.
2. `dot-nexus-agent`는 기존 LLM 세션에 구조화된 핸드오프 요약(필수 5개 섹션: 진행 목표, 확정 결정, 변경 파일/상태, 미완료 작업, 다음 행동)을 생성하도록 지시한다.
3. 데몬은 생성된 요약본을 고유 `handoff_id`와 함께 `.nexus/` 핸드오프 저장소 및 SQLite 메타데이터에 먼저 영속 저장한다(`상태: Pending`). **SQLite에 기록된 워커의 활성 세션 세대(`active_generation`, `active_session_handle`)를 단일 권위 기준(Source of Truth)으로 삼는다.**
4. 데몬은 새 LLM 세션을 초기화하고 저장된 핸드오프 요약과 최근 방 맥락을 부트스트랩 입력으로 주입해 정상 응답/준비 상태를 확인한다.
5. **새 세션 초기화·부트스트랩 성공이 확인된 뒤**, 데몬은 **SQLite 단일 트랜잭션으로 활성 세션 세대를 `#N+1`로 원자적 전환하고 해당 `handoff_id`를 `Completed`로 커밋**한다.
6. 트랜잭션 커밋 이후 이전 CLI 세션 핸들을 폐기하고, 방에 `"핸드오프 완료(세션 세대 #N → #N+1)"` 시스템 메시지를 멱등 게시하며 워커의 컨텍스트 사용률을 초기값으로 리셋한다.

#### 대안 흐름 (Alternative Flow)

- 작업 경계 리셋의 경우 긴 요약 없이 깨끗한 새 세션 초기화 성공을 확인한 뒤 동일한 원자적 세대 전환·이전 핸들 폐기·완료 게시 순서로 처리한다.
- 대상 워크트리에 `.cowork/` 디렉터리가 감지되면, 기본 `.nexus/` 요약 생성과 함께 `.cowork/` 상태/세션 동기화 힌트를 핸드오프 프롬프트에 선택 연계한다(`OQ-004` 확정). `.cowork/`가 없는 일반 프로젝트에서는 `.nexus/` 단독 포맷으로 정상 동작한다.

#### 예외 흐름 (Exception Flow)

- 기존 세션이 이미 컨텍스트 초과나 오류로 요약 생성에 실패하면, 데몬은 허브에 저장된 해당 방의 최근 대화 이력과 직전 핸드오프 스냅샷으로 폴백 요약을 구성해 `.nexus/`에 저장한 뒤 4단계 새 세션 부트스트랩을 진행하고 경고 메시지를 남긴다.
- **5단계 원자적 전환 커밋 이전에 초기화 실패 또는 데몬 중단이 발생하면**, SQLite 권위 상태가 여전히 `#N (Pending)`이므로 `"핸드오프 완료"`를 게시하지 않고 실패 사유를 방에 보고하며, `.nexus/`에 저장된 요약본을 보존해 재시도(`/handoff` 수동 재시도 또는 자동 재시도)로 복구한다. 동일 `handoff_id`에 대한 중복 재시도는 멱등하게 직렬화되어 단 하나의 활성 세대로 수렴한다.
- **5단계 원자적 전환 커밋 이후(6단계 이전 핸들 폐기 또는 완료 이벤트 게시 전)에 데몬이 중단되면**, 재기동 시 SQLite 권위 상태가 이미 `#N+1 (Completed)`이므로 새 세션을 중복 부트스트랩하지 않고 `#N+1`을 활성 세대로 유지한 채 잔여 이전 핸들 정리 및 미게시 완료 이벤트만 멱등 보정한다.
- 워커가 `Busy` 상태일 때 `/handoff` 요청이 들어오면 현재 진행 중인 턴을 강제 파손하지 않고 현재 턴 완료 직후 핸드오프를 수행(예약 대기)하거나 명시적 상태 안내를 반환한다.
- 워커가 공유 자원 락을 보유한 상태에서 핸드오프를 수행하더라도 워커 정체성(`@worker-id`)은 유지되므로 락 소유권은 유지되며, 핸드오프 소요 시간 동안 TTL 만료에 유의(필요 시 하트비트 갱신)한다.
- 데몬이 관리하지 않는 MCP 단독 활성 세션에 대해 `/handoff`가 호출되면 자동 세션 교체 미지원 안내와 수동 요약 힌트를 반환한다.

#### 후행 조건 (Postcondition)

- 워커 정체성·방 참여 상태·지휘자 여부·보유 락 소유권은 유지되면서 배후 LLM 컨텍스트가 SQLite 권위 기준의 단일 활성 세대(`#N+1`)로 교체된다.

#### 입력/출력

| 구분 | 항목 | 타입 | 설명 |
| --- | --- | --- | --- |
| Input | 핸드오프 트리거(임계치/경계/수동), 워커 ID | Command / Event | 트리거 유형, 선택 메모 |
| Output | 핸드오프 스냅샷, 권위 활성 세션 세대 ID, 리셋된 컨텍스트 지표 | Local File + SQLite + WS Event | 요약 문서(`.nexus/`), 완료/실패 시스템 이벤트 |

#### 검증 기준 (Acceptance Criteria)

- [ ] `/handoff` 또는 Web UI 원클릭 버튼 실행 시 `.nexus/` 요약 저장(`Pending`) → 새 세션 초기화 성공 확인 → SQLite 단일 트랜잭션 활성 세대 `#N+1` 전환(`Completed`) → 이전 핸들 폐기 및 완료 게시·컨텍스트 사용률 리셋 순으로 동작함
- [ ] 임계치 도달 시 자동 핸드오프가 트리거되어 필수 5개 섹션 요약이 `.nexus/`에 저장되고, 새 세션이 특정 이전 결정·미완료 항목을 회상하는 후속 질의에 정확히 응답함
- [ ] 기존 세션 요약 실패 시 최근 방 대화 폴백으로 복구되고, 전환 커밋 전 실패·중단 시 완료 미표시 및 저장 요약 재시도로 복구되며, 전환 커밋 후(핸들 폐기/완료 게시 전) 중단 또는 중복 재시도 시에도 단일 활성 세대와 단일 논리적 완료로 수렴함
- [ ] `.cowork/` 미존재 워크트리에서는 `.nexus/` 단독 포맷으로 정상 동작하고, `.cowork/` 존재 워크트리에서는 연계 힌트가 핸드오프 프롬프트에 선택 포함됨(`OQ-004`)

#### 가정 (Assumptions)

- `ASM-003` (컨텍스트 % 미제공 CLI는 턴 수/토큰 추정치로 임계치 트리거 가능)

#### 미확정 사항 (Open Questions)

- 없음 (`OQ-004` 확정: `.nexus/` 독립 포맷 기본 + `.cowork/` 감지 시 선택 연계)

#### 관련 근거 / 출처 (Evidence & Sources)

| ID | 근거 | 출처 문서/대화 | 비고 |
| --- | --- | --- | --- |
| SRC-001 | 정체성-세션 분리, 3가지 로테이션 트리거 | `dot-nexus-idea-sketch.md` §4.3 | |
| SRC-002 | 워커 카드 컨텍스트 % 바 및 원클릭 핸드오프 UI | `dot-nexus-ui-comparison.html` | |
| SRC-006 | 완료 시점 순서 교정(초기화 성공 후 완료·실패 재시도), `Busy`/락 보유/MCP 단독 예외, `.cowork/` AC 보강 | 2026-11-25 교차 감사 및 Human 확정 | |

---

### FUNC-007: 스레드 기반 개별 응답(`Parallel Ask`) 및 워커 업무 이력 조회

| 항목 | 내용 |
| --- | --- |
| 관련 User Story | `US-007` |
| 관련 Milestone | `MS-4` |
| 관련 요구사항 | `FR-014`, `FR-016`, `FR-011`, `BR-001` |
| 우선순위 | P1 |
| 상태 | Approved |

#### 설명

- 채팅 입력창의 `개별 응답` 모드에서 동일 질문을 선택한 여러 워커에 병렬 발송하고, 질문 메시지 하위 스레드(`thread_id`)에 각 워커의 개별 답변을 모아 비교한다. 또한 모든 워커 호출을 `worker_runs` 실행 이력으로 영속 저장해 우측 워커 패널에서 워커별 지시·상태·결과를 한눈에 조회한다.

#### 기본 흐름 (Main Flow)

1. Human이 입력창 모드를 `개별 응답(Parallel Ask)`으로 전환하고 대상 워커(2대 이상 또는 방 전체 활성 워커)와 **블라인드 응답 여부**(기본 `true`)를 선택해 질문을 전송한다.
2. 허브는 질문 메시지를 루트로 하는 `parallel_ask` 스레드를 생성하고, 각 대상 워커에 대해 개별 `worker_run`을 생성해 병렬 디스패치한다(Human 직접 발신이므로 방 턴 예산 `BR-006`을 소모하지 않음).
3. 블라인드 옵션이 켜진 경우(`status='open'`), 허브는 `BlindGuard`를 프롬프트 조립뿐 아니라 Worker 스코프 REST(`GET /messages`, `GET /threads/:id`), MCP(`read_inbox`, `read_thread`), `WS /ws/worker` 전 경로에 공통 적용해 **동일 스레드에 이미 도착한 타 워커의 답변을 차단**한다. (Human UI에는 실시간 진행 현황과 도착 답변이 표시된다.)
4. 각 워커의 응답이 도착하면 동일 `thread_id` 하위에 메시지로 저장되고 해당 `worker_run`이 `Succeeded`로 갱신된다. 모든 참여 워커가 종결(`responded`/`failed`/`cancelled`)되거나 Human이 조기 종료하면 스레드가 `Completed`로 전환되어 블라인드가 해제된다.
5. 사용자가 우측 워커 패널에서 특정 워커 카드를 클릭하면 `워커 업무 이력` 뷰가 열려 해당 워커의 모든 `worker_runs`(일반 멘션·개별 응답·토론·미션·핸드오프)를 최신순으로 조회하고 지시/결과 메시지로 바로 이동할 수 있다.

#### 예외 흐름 (Exception Flow)

- 대상 워커 중 일부가 `Offline`이거나 타임아웃/실패해도 나머지 워커의 응답 수집은 계속 진행되며, 실패 워커는 스레드 카드와 `worker_run`에 `Failed` 상태 및 오류 사유로 명확히 표시된다.
- Human Kill Switch 발동 시 아직 완료되지 않은 `Queued`/`Running` 워커 실행은 즉시 `Cancelled`로 전환되며, 스레드가 `Cancelled`로 종결되면 블라인드 잠금도 함께 해제된다.

#### 검증 기준 (Acceptance Criteria)

- [ ] `개별 응답` 발송 시 선택된 2대 이상 워커에 병렬 디스패치되어 질문 하위 스레드에 응답이 적재되고, 블라인드 모드(`open`)에서 프롬프트·REST·MCP·워커 WS 전 경로에서 타 워커의 동일 스레드 답변이 차단되는 반면 Human UI에는 진행률·도착 답변이 표시되며 전원 종결/조기 종료 시 공개됨
- [ ] 일부 워커 실패/오프라인 시에도 나머지 워커 응답이 정상 수집되고 실패 사유가 표시됨
- [ ] 우측 워커 패널에서 워커별 `worker_runs` 목록(지시·상태·소요시간·토큰·결과 링크)이 최신순으로 조회되고 원문 메시지로 점프 가능함

---

### FUNC-008: 라운드테이블 토론(`Debate`) 및 자율 미션(`Autonomous Mission`) 오케스트레이션

| 항목 | 내용 |
| --- | --- |
| 관련 User Story | `US-008` |
| 관련 Milestone | `MS-5` |
| 관련 요구사항 | `FR-015`, `FR-004`, `FR-005`, `FR-009`, `FR-010`, `BR-007`, `BR-008` |
| 우선순위 | P1 |
| 상태 | Approved |

#### 설명

- 질문 하위 스레드에서 **라운드테이블 토론(`debate`)** 또는 **자율 미션(`mission`)**을 시작해, 의장/리드와 참여 워커들이 전용 예산·시간·체크포인트 경계 안에서 자율 협업하고 최종 요약·결론 또는 목표 달성 결과를 보고받는다.

#### 기본 흐름 (Main Flow)

1. **[라운드테이블 토론 (`debate`)]** Human이 주제, 참여 워커, 의장(`moderator_id`, Human 또는 워커), 종료 조건(`max_rounds` 기본 3, `time_limit_sec` 기본 300초, 선택적 `completion_criteria`)을 지정해 토론 스레드를 시작한다.
2. 허브 오케스트레이터는 라운드 단위로 참여 워커들의 발언을 수집·공유하고, 마지막 정규 라운드 완료 또는 의장의 종료 선언 시 **예약된 결론 슬롯(1회, 타임아웃 60초)**으로 의장에게 최종 **요약 · 합의/이견 · 결론** 작성을 지시해 `conclusion_message_id`로 고정하고 스레드를 `Completed`로 전환한다.
3. **[자율 미션 (`mission`)]** Human(`admin`/`member`)이 목표(`goal`), 완료 기준(`done_criteria`), 리드(`moderator_id`), 참여 워커, 전용 상한(**모든 미션 `max_turns` `3..=100` 기본 `20`**, `3` 미만 시 `400 ERR_VALIDATION`; `time_limit_sec` 기본 `1800`초), 체크포인트 정책(기본 `require_plan_approval: true`, `완전 자율` 토글 가능)을 지정해 미션 스레드를 시작한다(`REQ-006 R7`).
4. `Planning` 단계에서 허브는 **강제 가능한 읽기 전용 실행 경계(`supports_readonly_plan=true`)를 지원하는 어댑터만 디스패치**(`worker_runs.mission_phase='planning'`, `mission_task_id=NULL`)한다(미지원 범용 어댑터는 계획 디스패치 전 `400 ERR_READONLY_PLAN_UNSUPPORTED`로 거부). 워커는 `ReadOnlyPlan` 모드로 실행되며 미션 락 획득이 차단되고, 리드가 `mission_tasks`를 등록·수정할 때마다 `plan_version`이 증가한다. `Planning`과 `Executing`은 공유 일반 턴 상한 **`regular_turn_cap = max_turns - 1` (`>= 2`)**과 전용 타이머를 함께 차감하므로 `Planning`이 결론 예약 턴을 소모할 수 없다.
5. `require_plan_approval: true`이면 상태가 `AwaitingApproval`로 전이되며 **계획 변경이 동결되고 전용 타이머(`remaining_time_sec`)가 일시 정지**된다. 단, `Planning` 종료 시점에 이미 `used_turns >= regular_turn_cap`이면 실행 가능한 일반 턴이 0이므로 `AwaitingApproval`로 보내지 않고 허브 중간 보고 후 즉시 `BudgetExhausted`로 마감한다. 미션 생성자 또는 `admin`이 `POST /api/v1/threads/:id/approve`로 `expected_plan_version`과 `action`을 제출하면 액션별로 상호 배타 처리한다(`REQ-006 R2`, `REQ-007 R3`):
   - `action = "approve"`: `approved_plan_version = plan_version`, `approved_by_human_id`, `approved_at`을 단일 트랜잭션으로 영속 기록·브로드캐스트하고 `Executing`으로 전이(타이머 재개).
   - `action = "revise"`: 기존 `approved_plan_version`/`approved_by_human_id`/`approved_at`(재승인 대기 중 이전 승인 기록)을 변경하지 않고 `Planning`으로 전이(타이머 재개).
   - `action = "cancel"`: 기존 승인 기록을 변경하지 않고 `Cancelled`로 종결(타이머 정지 유지).
   (`완전 자율` 선택 시 바로 `Executing` 진입.)
6. `Executing` 단계에서 워커들이 승인된 하위 작업을 분담 수행(`worker_runs.mission_phase='executing'`, 배정 작업 실행 시 **불변 감사 쌍 `(mission_task_id, mission_task_revision)` 기록 — 작업 삭제·재생성·재오픈·범위 변경 시 `mission_tasks.task_revision += 1`로 구 실행과 분리**, `REQ-007 R1`, `REQ-008 R1`)하고 리드가 검증·재토론을 조율한다.
   - **데몬 작업 결과 구조화 규약 및 `mission_task_outcome` 영속화 (`nexus-task-result`, `REQ-008 R2`, `REQ-009 R1`):** 배정 작업 실행의 `run.completed`는 항상 `worker_runs.status='succeeded'`와 응답 메시지를 저장하면서, 펜스드 JSON 블록 `` ```nexus-task-result `` (`{ "task_id", "task_revision", "outcome": "done"|"in_progress"|"blocked", "summary_md" }`) 파싱 결과를 서버 **`worker_runs.mission_task_outcome`**(`'done'` | `'in_progress'` | `'blocked'` | `'invalid'`)에 영속 기록한다. 블록 누락·JSON/필드 오류·`(task_id, task_revision)`과 `worker_runs` 불일치 시 `mission_task_outcome='invalid'`로 기록하고 작업을 승격하지 않으며 경고 노트를 남긴다. 유효한 `in_progress`/`blocked`는 `mission_task_outcome` 영속화 후 완료 스냅샷 없이 `mission_tasks.status`만 갱신한다. 유효한 `outcome='done'` AND `threads.status == 'executing'` AND 현재 `mission_tasks.task_revision == worker_runs.mission_task_revision`일 때만 `run.completed` 단일 `BEGIN IMMEDIATE` 트랜잭션에서 `worker_runs.status='succeeded'`, `mission_task_outcome='done'`, `mission_tasks.status='done'`(완료 스냅샷 5개 컬럼)을 원자 커밋한다.
   - **REST/MCP 완료 판정 단일화 (`REQ-007 R1, R2`, `REQ-008 R1`, `REQ-009 R1`):** REST `PATCH /tasks`와 MCP `upsert_mission_task`의 워커 `status='done'` 전이도 데몬과 **완전히 동일한 단일 판정 규칙**을 강제한다 — 동일 방·스레드·`trigger_kind='mission'`·`mission_phase='executing'`·불변 `(worker_runs.mission_task_id, worker_runs.mission_task_revision) == (task_id, task_revision)`(구 개정 `409 ERR_STALE_TASK_REVISION`)·`worker_runs.status == 'succeeded'`(`running` 등 `409 ERR_RUN_NOT_SUCCEEDED`)·**`worker_runs.mission_task_outcome == 'done'`**(`in_progress`/`blocked`/`invalid`/`NULL`이면 **`409 ERR_RUN_OUTCOME_NOT_DONE`** 거부).
   - 일반 턴 종료 시 평가 순서는 **Kill Switch(`Cancelled`) > 절대 기한(`now >= deadline_at` → `TimedOut`) > 기한 내 완료 기준 충족(`used_turns == regular_turn_cap` 마지막 일반 턴 포함 → `Summarizing → Completed`) > 미완료 상태의 예산 소진(`used_turns >= regular_turn_cap` → 추가 호출 0회, 허브 중간 보고 후 `BudgetExhausted`)**으로 상호 배타 적용한다(`REQ-006 R7`).

#### 예외 흐름 (Exception Flow)

- **`Planning` 중 계획 파싱 실패(`nexus-plan` 오류) 또는 의장 이탈:** 절대 `Completed`로 마감하지 않고 `paused_from_status = 'planning'`을 저장한 채 **`Paused` (타이머 일시 정지)**로 전이한다. 이후 `Human (Owner | Admin)`은 (a) 의장 교체·재개(`resume`)로 `Planning`에 복귀하거나, (b) `Paused(paused_from='planning')` 상태에서 `POST/PATCH/DELETE /api/v1/threads/:id/tasks`로 하위 작업(`title`, `description`, `assignee_worker_id`, `seq`)을 수동 보정(편집마다 `plan_version += 1`, 타이머 정지 유지, 워커 호출 `409 ERR_PLAN_LOCKED`)한 뒤 `POST /api/v1/threads/:id/ready-for-approval { expected_plan_version }`으로 해당 버전을 동결해 `AwaitingApproval`로 전환하고 표준 `approve(expected_plan_version)` 경로를 거쳐야 한다(`REQ-004 R2`, `REQ-005 R1`). 승인 없이 `Executing`에 직행할 수 없다.
- **전용 예산·시간 상한 도달 (`Planning` / `Executing` / `Summarizing` 공통):** `now >= deadline_at`(최우선) 또는 완료 기준 미충족 상태의 `used_turns >= regular_turn_cap`이 발생하면, 진행 중인 일반 턴 1건만 완료한 뒤 **추가 LLM 호출 없이 허브가 결정론적 중간 보고서**를 생성하고 즉시 `TimedOut` 또는 `BudgetExhausted`로 마감한다(`BR-008`, `REQ-005 R3`). `Summarizing` 진행 중에도 `now >= deadline_at`에 도달하면 요약 호출을 즉시 취소하고 늦은 응답을 폐기(`ERR_RUN_CANCELLED`, 미저장)한 뒤 허브 중간 보고로 `TimedOut` 마감한다(`REQ-004 R5`).
- **정상 종료(`Summarizing`) 중 기한 내 실패·파싱 오류:** 의장이 오프라인이거나 요약 호출이 실패·`60s` 슬롯 타임아웃·`nexus-conclude` 파싱 오류를 겪으면, 허브가 결정론적 폴백 보고(또는 원문 마크다운 저장)로 `conclusion_fallback = 1`과 함께 `Completed`로 마감하여 무한 대기를 방지한다.
- 의장 워커가 `Executing` 중 `Offline`이 되면 `paused_from_status = 'executing'`으로 `Paused`(타이머 정지) 전환하고, `Human (Owner | Admin)`이 의장 교체·재개 시 승인 불변식(`approved_plan_version == plan_version`) 검증 후 `Executing`으로 복귀한다.
- `Admin` Kill Switch(`BR-007`)가 방 또는 전체 허브에 발동되면 `Summarizing`을 포함한 모든 활성 `debate`/`mission` 스레드가 즉시 `Cancelled`로 전이하고 대기 큐가 비워진다. 워커 채널(`403 ERR_HUMAN_PRIVILEGE_REQUIRED`), 비소유 `member`(`403 ERR_FORBIDDEN_NOT_OWNER_OR_ADMIN`), 버전 불일치(`409 ERR_PLAN_VERSION_MISMATCH`) 요청은 거부된다.

#### 검증 기준 (Acceptance Criteria)

- [ ] `debate` 스레드에서 의장·라운드/시간 제한 지정 시 질문 하위 스레드에 토론 로그가 쌓이고, 정상 종료 시 사전 예약된 결론 슬롯으로 요약·결론이 고정되며 의장 실패/형식 오류 시 폴백 마감됨(단, 마지막 라운드 종료와 기한 만료가 겹치면 추가 호출 없이 `TimedOut` 우선)
- [ ] `mission` 스레드에서 모든 미션 `max_turns < 3` 요청(`400`) 및 미지원 어댑터 `Planning`(`400`)이 거부되고, `nexus-plan` 파싱 실패 시 `Paused(paused_from='planning')`로 격리되어 Human 수동 계획 보정(`plan_version += 1`, 타이머 정지 유지) → `ready-for-approval(expected_plan_version)` → `AwaitingApproval` 동결 → `approve(expected_plan_version)`(`approved_by_human_id`/`approved_at` 기록) 순서로만 `Executing`에 진입함(`REQ-005 R1`, `REQ-006 R2, R7`)
- [ ] **완료 판정 3경로 단일화 (`REQ-008 R1, R2`, `REQ-009 R1`):** 현재 개정의 배정 작업에서 데몬이 `blocked`/`in_progress`/형식 오류를 반환해 `worker_runs.status='succeeded'`·`mission_task_outcome IN ('blocked','in_progress','invalid')`로 기록된 실행을 의장이 REST `PATCH /tasks`와 MCP `upsert_mission_task`에 완료 근거로 제출하면 모두 `409 ERR_RUN_OUTCOME_NOT_DONE`으로 거부되며, 유효 `outcome='done'` 실행만 원자 완료 및 리더보드 완료 지표로 집계됨(구 개정 실행은 `409 ERR_STALE_TASK_REVISION`)
- [ ] 마지막 일반 턴(`used_turns == regular_turn_cap`)에서 기한 내 완료 기준을 충족하면 `Summarizing → Completed`로, 미충족이면 추가 호출 0회 + 허브 중간 보고 후 `BudgetExhausted`로 상호 배타 마감되며, 절대 기한 만료(`TimedOut`)와 `Admin` Kill Switch(`Cancelled`)가 최우선함(`BR-008`, `REQ-005 R3`, `REQ-006 R7`)

---

### FUNC-009: 스킬 공유(`.nexus/skills/`) 및 워커별 스킬 할당·자동 주입

| 항목 | 내용 |
| --- | --- |
| 관련 User Story | `US-009` |
| 관련 Milestone | `MS-6` |
| 관련 요구사항 | `FR-017`, `FR-008`, `FR-009`, `BR-007`, `NFR-005` |
| 우선순위 | P1 |
| 상태 | Approved |

#### 설명

- `.nexus/skills/<slug>/SKILL.md`에 공용 스킬을 저장·관리하고 SQLite에 SHA-256 해시를 고정한 뒤 워커별로 할당해, `dot-nexus agent`가 어댑터 프롬프트를 조립하거나 핸드오프 새 세션을 부트스트랩할 때 무결성이 검증된 스킬 지침을 자동 주입한다.

#### 기본 흐름 (Main Flow)

1. `Admin`이 Admin API(`/api/v1/admin/skills`) 또는 명시적 `dot-nexus admin skill reload`로 `.nexus/skills/<slug>/SKILL.md`를 등록·갱신하면 허브가 `slug`, `name`, `description`, `byte_size`, `sha256`을 SQLite에 고정한다(디스크 무검증 자동 핫리로드 금지).
2. `Admin`이 **`Admin` 전용 권한**(`BR-007`)으로 Web UI 워커 설정 또는 CLI에서 특정 워커에 하나 이상의 스킬을 할당(우선순위 순서 포함)한다.
3. 허브는 디스크 스킬 파일의 SHA-256을 SQLite 고정 해시와 검증한 뒤 `dot-nexus agent`에 동기화하고, 데몬은 다음 어댑터 실행·새 세션 부트스트랩 시 할당된 스킬 본문을 결정론적 순서와 크기 상한 내에서 프롬프트에 자동 주입한다.

#### 예외 흐름 (Exception Flow)

- 디스크 `.nexus/skills/<slug>/SKILL.md`가 Admin API/리로드 없이 직접 변조되어 SQLite `sha256`과 불일치하면 허브는 해당 스킬 로드를 즉시 거부(`ERR_SKILL_INTEGRITY_MISMATCH`)하고 경고 이벤트를 게시한다(`R1`).
- 스킬 단건 크기(기본 상한 `32 KiB`) 또는 워커당 합산 주입 크기(기본 상한 `64 KiB`) 초과 및 `slug` 경로 이탈 문자(`..`, `/`, `\`)는 `400`으로 차단하며, 워커(`403 ERR_HUMAN_PRIVILEGE_REQUIRED`) 및 일반 `member`(`403 ERR_ADMIN_PRIVILEGE_REQUIRED`)의 스킬 변경·리로드·할당 시도는 차단한다(`BR-007`).

#### 검증 기준 (Acceptance Criteria)

- [ ] `Admin` API/CLI로 등록·고정된 `.nexus/skills/<slug>/SKILL.md` 스킬을 워커에 할당·해제하면 다음 어댑터 실행 및 핸드오프 부트스트랩 프롬프트에 자동 주입됨
- [ ] 디스크 스킬 파일이 무단 변조(해시 불일치)되면 로드가 거부되고 경고가 기록되며, 크기 상한 초과·`slug` 경로 이탈(`400`) 및 워커/`member`의 스킬 변경·할당(`403`)이 차단됨

---

### FUNC-010: 워커 평가 및 리더보드 (`Worker Evaluation & Leaderboard`)

| 항목 | 내용 |
| --- | --- |
| 관련 User Story | `US-010` |
| 관련 Milestone | `MS-6` |
| 관련 요구사항 | `FR-018`, `FR-016`, `FR-019`, `FR-011`, `BR-007` |
| 우선순위 | P1 |
| 상태 | Approved |

#### 설명

- Human(`admin`/`member`)이 워커 실행(`worker_run`), 개별 응답, 토론·자율 미션의 진척과 결과에 따라 참여한 워커별로 점수(`1`~`5`점)·세부 기준·한 줄 평을 평가자 본인(`evaluator_human_id`) 행으로 등록·수정하고(삭제는 작성자 본인 또는 `admin`), Human 평가와 `worker_runs` 객관 실행 지표를 결합해 워커/모델 순위(리더보드)를 조회한다.

#### 기본 흐름 (Main Flow)

1. Human(`admin`/`member`)이 Web UI(메시지/스레드 완료 카드 또는 워커 업무 이력 행) 또는 CLI에서 정규 대상 키 **`target_kind='run'` + `run_id`** 또는 **`target_kind='thread'` + `thread_id` + `worker_id`**를 지정해 점수(`1`~`5`), 선택적 세부 기준(`accuracy`/`speed`/`autonomy`), 한 줄 평을 제출한다(`POST/PUT /api/v1/evaluations`, **평가자 본인 `evaluator_human_id` 행만 등록·수정**, `REQ-006 R6`).
2. 허브는 단일 트랜잭션에서 인증된 `evaluator_human_id`와 함께 다음을 검증·파생한 뒤 `worker_evaluations`에 `UPSERT`한다:
   - `target_kind='run'`: `worker_runs(run_id)`에서 `worker_id`·`room_id`·실행 당시 불변 스냅샷 `(adapter_kind, model_id)`를 서버가 직접 파생하고, `status IN ('succeeded','failed','cancelled')`인지 검증한다(`thread_id`는 `NULL`로 저장; `(evaluator_human_id, run_id)` 단위 재평가 수렴).
   - `target_kind='thread'`: `threads(thread_id)`에서 `room_id`를 파생하고 `thread_participants(thread_id, worker_id)` 참여 자격과 `threads.status IN ('completed','budget_exhausted','timed_out','cancelled')` 종결 상태를 검증한다(`run_id`는 `NULL`; 최초 등록 시 `(adapter_kind, model_id)`는 해당 스레드 내 해당 워커의 최신 `worker_run` 스냅샷에서 파생하고 실행 0건이면 평가 시점 `workers` 스냅샷을 고정한다. **동일 평가자 재평가 `UPSERT` 시에는 점수·세부기준·코멘트·`updated_at`만 갱신하고 최초 `(adapter_kind, model_id)` 스냅샷은 변경하지 않는다**, `REQ-004 R4`).
3. 평가 삭제는 고유 키 **`DELETE /api/v1/evaluations/:eval_id`**로 수행하며 **작성자 본인(`evaluator_human_id == current_human_id`) 또는 `admin`**만 허용한다(`Admin`은 타인 평가 덮어쓰기가 아닌 삭제 권한만 보유, `REQ-006 R6`).
4. 사용자가 `GET /api/v1/leaderboard?group_by=worker|model&room_id?&adapter_kind?&model_id?&days?&sort=bayesian|avg|total|success_rate`를 조회하면 허브는 **평가(`worker_evaluations`), 실행(`worker_runs`), 미션 작업(`mission_tasks`)을 각각 원본 단위에서 선집계(CTE)한 뒤 그룹 키로 결합**한다(1:N 중복 합산 원천 차단):
   - 평가 집계(`updated_at >= cutoff`): `eval_count`, `score_sum`, `avg_score`, **`bayesian_score = (3.0 * 3 + score_sum) / (3 + eval_count)`** (`eval_count == 0`이면 `null`, 무평가 항목은 점수 정렬 시 하위 배치).
   - 실행 집계(`created_at >= cutoff`, `trigger_kind != 'handoff'`, `suppressed_no_reply = 0`, `status IN ('succeeded','failed','cancelled')`만 분모): `terminal_runs`, `succeeded_runs`, **`success_rate = succeeded_runs / terminal_runs`**(`terminal_runs == 0`이면 `null`), `avg_duration_ms`(성공 실행 평균).
   - 미션 작업 집계(`status = 'done'` AND **`completed_at >= cutoff`**, **`completed_by_worker_id IS NOT NULL`** — 워커 완료 전이 시 `mission_phase='executing'`·불변 `(worker_runs.mission_task_id, worker_runs.mission_task_revision) == (task_id, task_revision)`·`worker_runs.status == 'succeeded'`·**`worker_runs.mission_task_outcome == 'done'`**가 검증된 `completed_run_id`의 `worker_runs` 불변 스냅샷 `(worker_id, adapter_kind, model_id)`에서만 파생; 구 `task_revision`·`running`·`in_progress`/`blocked`/`invalid` 실행은 거부; Human 수동 완료는 `NULL`로 제외; 명시적 재오픈 시 5개 완료 컬럼 전체 `NULL` 초기화 및 `task_revision += 1`, `REQ-005 R2`, `REQ-007 R1, R2`, `REQ-008 R1`, `REQ-009 R1`): `completed_mission_tasks = count(*)`.
   - **결정론적 동률 처리(`sort=bayesian` 기본):** `bayesian_score DESC NULLS LAST` → `eval_count DESC` → `success_rate DESC NULLS LAST` → `completed_mission_tasks DESC` → `group_key ASC`.

#### 예외 흐름 (Exception Flow)

- 워커 채널(`WS /ws/worker`, MCP, `dnx_c_`/`dnx_w_` 토큰)이 평가 등록·수정·삭제를 호출하면 기본/`--no-auth` 모드 모두에서 `403 ERR_HUMAN_PRIVILEGE_REQUIRED`로 차단하며, 타인 평가를 일반 `member`가 삭제하려 하면 `403 ERR_FORBIDDEN_NOT_OWNER_OR_ADMIN`으로 차단한다(`BR-007`).
- 진행 중 실행·미종결 스레드 평가(`409 ERR_EVAL_TARGET_NOT_TERMINAL`), 스레드 미참여 워커(`400 ERR_WORKER_NOT_PARTICIPANT`), `run_id`·`thread_id` 동시 지정 또는 둘 다 누락(`400 ERR_VALIDATION`), 점수 범위(`1`~`5`) 초과는 거부된다.

#### 검증 기준 (Acceptance Criteria)

- [ ] **정규 대상 & 다중 평가자 수렴:** `target_kind='run'`과 `target_kind='thread'` 각각의 본인 평가 등록·수정(`UPSERT`)·`DELETE /evaluations/:eval_id`(본인 또는 `admin`)가 동작하며, 동일 평가자 재평가는 단일 행 수렴·다른 Human 평가는 독립 합산되고, 타인 평가 삭제(`member` `403`)·진행 중 대상(`409`)·미참여 워커(`400`)·워커 채널 조작(`403`)이 100% 차단됨(`REQ-006 R6`)
- [ ] **불변 작업 개정 귀속 · `mission_task_outcome` 단일 판정 & CTE 리더보드:** 워커의 미션 `done` 전이(데몬 `run.completed` · REST `PATCH /tasks` · MCP `upsert_mission_task` 공통)는 `mission_phase='executing'`·불변 `(mission_task_id, mission_task_revision) == (task_id, task_revision)`·`worker_runs.status == 'succeeded'`·**`worker_runs.mission_task_outcome == 'done'`**가 검증된 `completed_run_id`만 허용(`blocked`/`in_progress`/`invalid` 실행을 의장이 REST/MCP로 제출해도 `409 ERR_RUN_OUTCOME_NOT_DONE` 거부 및 리더보드 미집계, 구 개정 `409 ERR_STALE_TASK_REVISION`, `running` `409 ERR_RUN_NOT_SUCCEEDED`, Human 수동 완료 제외)되며 `group_by=worker|model` CTE 결합·동률 결정론적 정렬이 정확히 동작함(`REQ-005 R2`, `REQ-007 R1, R2`, `REQ-008 R1, R2`, `REQ-009 R1`)
- [ ] **모델 변경 이력 분리 & 집계 예시 검증:** 동일 워커가 `model-A`로 성공 2·실패 1(성공률 `66.7%`) 및 5점 평가 2건(`bayesian = (9+10)/5 = 3.80`), 이후 `model-B`로 모델 변경해 성공 1·취소 1(성공률 `50.0%`) 및 4점 평가 1건(`bayesian = (9+4)/4 = 3.25`)을 남겼을 때 `group_by=model` 필터·정렬 시 두 모델이 분리 집계되어 `model-A(3.80) > model-B(3.25) > 무평가(null)` 순으로 정확히 산출됨
- [ ] **Tier 2 저장소 격리:** 분리된 OS 주체/호스트 환경에서 워커 프로세스의 평가 저장소(`nexus.db`) 직접 파일 접근이 OS 권한으로 거부됨(`NFR-005`)

---

### FUNC-011: 다중 Human 계정 · 개별 토큰 · 실용 협업형 RBAC 및 접속자 표시

| 항목 | 내용 |
| --- | --- |
| 관련 User Story | `US-011` |
| 관련 Milestone | `MS-1` |
| 관련 요구사항 | `FR-019`, `FR-001`, `FR-002`, `BR-007`, `NFR-005` |
| 우선순위 | P1 |
| 상태 | Approved |

#### 설명

- LAN 환경에서 여러 사람이 **SQLite `humans`를 단일 권위 저장소**로 하는 개별 계정과 개별 토큰(`dnx_h_<human_id>_...`)으로 동시 접속해 발신자·지휘자·미션 승인자·평가자·역할(`admin`/`member`)·실시간 접속 상태(Presence)가 구분된 채 AI 워커들과 협업하며, 실용 협업형 권한 경계(`BR-007`)를 강제한다.

#### 기본 흐름 (Main Flow)

1. 허브의 `admin` 초기화·재기동·모드 전환·로컬 복구는 `ADR-002` Case A/B/C를 따른다(`REQ-006 R3`, `REQ-007 R4`, `REQ-008 R3`):
   - **빈 DB 최초 기동(`COUNT(*) == 0`):** 기본 `admin`(`role='admin'`, `is_active=1`)을 시드(`up` 무 `--save-tokens`는 `token_hash=NULL` + 메모리 에페메럴 토큰 1회 출력; `hub`/`up --save-tokens`는 SHA-256을 **오직 `humans.token_hash`에만** 저장 후 원문 1회 출력; `.nexus/auth.json`은 클러스터 `worker_token_hash`만 보관).
   - **기존 DB 재기동(`COUNT(*) > 0`):** 회전된 `token_hash` 및 폐기된(`is_active=0`) 계정을 절대 덮어쓰거나 복원하지 않는다. 단, 기본 `up`으로 만든 `.nexus/`(활성 영속 관리자 0명, 활성 `token_hash IS NULL` `admin` 존재)를 영속 인증 모드(`hub` 또는 `up --save-tokens`)로 전환 기동하면 해당 활성 `admin`에 한해 새 영속 토큰을 1회 자동 생성·저장·`stdout` flush 출력해 기존 대화·계정을 보존한 채 관리 접근을 확보한다(활성 관리자가 전혀 없으면 `ERR_NO_ACTIVE_ADMIN_CREDENTIAL`로 기동 거부).
   - **원문 전달 중단 시 호스트 로컬 복구 (`REQ-008 R3`):** 해시 커밋과 원문 전달 사이 프로세스 중단으로 토큰을 확보하지 못한 경우, 운영자는 허브 호스트 로컬에서 `dot-nexus admin user reset-admin-token --data-dir .nexus [--human-id admin]`을 실행해 활성 `admin`의 토큰만 안전하게 회전·1회 출력한다(HTTP/WS/MCP 미노출, `revoked` 계정은 절대 재활성화 금지 `ERR_ACCOUNT_REVOKED`, 전 관리자 상실 시 `--create-emergency-admin <new_id>`).
2. `admin`이 Web UI 또는 `dot-nexus admin user create <human_id> --name "<표시명>" --role member|admin`으로 추가 사용자 계정을 생성하면 허브가 256-bit 개별 토큰 `dnx_h_<human_id>_<secret>`을 1회 발급하고 `humans.token_hash`에 SHA-256 해시만 저장한다.
3. 각 사용자는 자신의 `dnx_h_<human_id>_...` 토큰으로 `POST /api/v1/auth/login`을 호출해 `HttpOnly` 세션 쿠키(`human_sessions.human_id` 바인딩)를 발급받고 `WS /ws/ui`에 연결한다(`--no-auth` 모드에서는 `local-admin` 세션 + 선택적 표시명 설정).
4. 메시지 게시(`messages.sender_id = human_id`), 지휘자 표시, 미션 생성(`created_by`)·**승인(`approved_by_human_id`, `approved_at`)**(`REQ-006 R2`), 평가 작성(`evaluator_human_id`), 실시간 접속자 목록(`human.presence_updated`)이 모두 각 사람의 `human_id`와 `display_name`으로 구분되어 브로드캐스트·영속화된다.
5. `admin`은 필요 시 특정 사용자의 토큰을 즉시 회전(`rotate-token`)하거나 계정을 비활성화(`revoke`, 기존 `human_sessions` 및 활성 `WS /ws/ui` 즉시 종료)할 수 있으며, 과거 메시지·승인·평가 이력은 보존된다.

#### 예외 흐름 (Exception Flow)

- `member`가 `/api/v1/admin/*`(사용자 관리, 워커 토큰/퇴출, Kill Switch/Resume, 락 강제 해제, 스킬 변경, 방 삭제, 상시 청취 배치)를 호출하면 `403 ERR_ADMIN_PRIVILEGE_REQUIRED`로, 타인이 생성한 미션의 승인·재개·의장 교체나 타인 평가 삭제를 시도하면 `403 ERR_FORBIDDEN_NOT_OWNER_OR_ADMIN`으로 차단한다.
- 마지막 활성 `admin` 계정의 `revoke` 또는 `member` 강등은 허브 관리 잠금을 막기 위해 `409 ERR_LAST_ADMIN_PROTECTED`로 거부한다.

#### 검증 기준 (Acceptance Criteria)

- [ ] `admin`이 생성한 개별 `member` 토큰으로 두 명 이상의 사람이 동시 로그인해 같은 방에서 채팅하고, `member`가 생성한 미션을 `admin`이 대신 승인하면 각 메시지·접속자 목록·스레드 승인자(`approved_by_human_id`, `approved_at`)가 재접속·재기동 후에도 정확히 구분 표시됨(`REQ-006 R2`)
- [ ] `member`는 방 생성·채팅·파일·스레드 생성·본인 미션 승인·본인 평가 등록/수정/삭제가 가능하고, `admin` 전용 관리 경로(`403 ERR_ADMIN_PRIVILEGE_REQUIRED`) 및 타인 미션/평가 제어(`403 ERR_FORBIDDEN_NOT_OWNER_OR_ADMIN`)는 100% 차단됨(`REQ-006 R6`)
- [ ] 사용자 `revoke`·`rotate-token` 시 기존 세션·WS가 즉시 무효화되고 기본 `admin` 회전·폐기 후 재기동 시에도 SQLite `humans` 권위 상태가 유지되며, 기본 `up`→영속 모드 전환 중 원문 출력 전 중단되어도 로컬 `reset-admin-token`으로 기존 대화·계정을 보존하고 `revoked` 계정을 복원하지 않은 채 관리 접근을 복구할 수 있음(`REQ-006 R3`, `REQ-007 R4`, `REQ-008 R3`)

---

### FUNC-012: 방별 상시 청취 · 자율 개입 모드 (`Ambient Listener`)

| 항목 | 내용 |
| --- | --- |
| 관련 User Story | `US-012` |
| 관련 Milestone | `MS-5` |
| 관련 요구사항 | `FR-020`, `FR-010`, `FR-016`, `BR-006`, `BR-007` |
| 우선순위 | P1 |
| 상태 | Approved |

#### 설명

- `admin`이 특정 방에 로컬/원격 AI 워커를 상시 청취 워커(`room_ambient_workers`, 방당 최대 `3`명)로 배치하면, 명시적 `@멘션` 없이도 방 메인 타임라인의 대화를 디바운스 후 수신하여 개입 가치가 있을 때만 자율 응답하고, 불필요할 때는 침묵 마커(`[[NO_REPLY]]`)로 채팅방과 UI 스트림을 어지럽히지 않는다.

#### 기본 흐름 (Main Flow)

1. `admin`이 `PUT /api/v1/admin/rooms/:room_id/ambient-workers` 또는 Web UI/CLI로 대상 워커, `enabled`, `listen_worker_messages`(기본 `false`), `debounce_ms`(기본 `1500`, `500..=10000`), `cooldown_sec`(기본 `15`, `5..=300`), `interjection_policy_md`(개입 기준 프롬프트)를 설정한다.
2. 해당 방 메인 타임라인(`thread_id IS NULL`)에 새 메시지가 게시되면:
   - 먼저 직접 `@멘션` 대상을 단일 `BEGIN IMMEDIATE` 트랜잭션에서 추출·예약한다(워커 발신 시 `k = min(mentions.len(), 4, remaining_budget)` → `worker_runs(status='queued')` 동시 생성 + **`messages.auto_fanout_used = k`**, `rooms.auto_turn_count += k`, `REQ-007 R5`, `REQ-008 R4`).
   - **혼합 디바운스 묶음 분류 (`REQ-006 R4`):** Human 메시지가 도착하면 방 `auto_turn_count = 0`으로 즉시 리셋하고 현재 대기 중인 방 디바운스 묶음의 `origin`을 `'human'`으로 갱신한다(해당 메시지가 직접 멘션한 워커만 중복 제외). 최신 Human 메시지 이후에 Worker 메시지가 도착하면 묶음 `origin`은 `'worker'`와 해당 트리거 메시지 ID(`trigger_message_id`)로 분류한다.
3. **디바운스 만료 시점 `worker_runs(queued)` 동시 원자 예약 (`BEGIN IMMEDIATE`, `REQ-006 R4`, `REQ-007 R5`, `REQ-008 R4`):** 각 워커의 `debounce_ms` 타이머가 만료될 때마다 허브가 단일 트랜잭션으로 현재 설정(`enabled=1`), 방/전역 Kill Switch, 워커 `idle` 상태, `now - last_triggered_at >= cooldown_sec`, 중복 예약 방지(`uq_worker_runs_ambient_dedup` on `(trigger_message_id, worker_id)`)를 재검증하고, 선택된 워커별 `worker_runs(trigger_kind='ambient', trigger_message_id=M, status='queued')` 행을 생성한다:
   - `origin == 'human'`: 적격 활성 상시 청취 워커(방당 최대 `3`명, 직접 멘션 중복 제외)의 `worker_runs(queued)`를 `auto_turn_count` 차감 없이 생성 후 디스패치.
   - `origin == 'worker'`: `listen_worker_messages = 1` 적격 후보 `eligible`을 추린 뒤 `allowed = min(eligible.len(), max(0, 4 - messages.auto_fanout_used), max(0, rooms.turn_budget - rooms.auto_turn_count))`만큼 `worker_id ASC` 순으로 선택(`selected = eligible[..allowed]`)하고, **같은 트랜잭션에서 `worker_runs(queued)` 행 생성과 `messages.auto_fanout_used += selected.len()`, `rooms.auto_turn_count += selected.len()`을 원자 기록**한다(`[[NO_REPLY]]` 여부와 무관).
   - **바쁠 때 온 Human 메시지 (`DEC-022`):** 청취 워커가 다른 실행이나 핸드오프로 바쁜 동안 온 Human 메시지는 버리지 않고 방마다 가장 최근 것 하나를 기억한다. 워커가 한가해지면(방금 개입했다면 쿨다운이 끝나면) 같은 예약 트랜잭션으로 한 번 더 부른다. 그 사이의 워커 메시지는 이 트리거를 대체하지 않으며 `origin='human'`이라 방 예산을 쓰지 않는다. 새 Human 메시지·Kill Switch·청취 해제·워커 단절이면 버린다. 워커 메시지와, 한가하지만 쿨다운 중이던 워커의 메시지는 기존대로 넘긴다.
4. **예약 후 DB 전이·송신·취소 단일 직렬화 경계 및 실패·재기동 처리 (`REQ-008 R4`, `REQ-009 R2`, `REQ-010 R1`):**
   - **허브 `DispatchFence (RwLock)` + 워커별 `WorkerOutboundGate`(단일 FIFO WS 송신 큐) 단일 직렬화 구간:**
     - 단방향 락 계층(`DispatchFence → WorkerOutboundGate → HubStore`)을 강제하며 FIFO 적재는 메모리 내 논블로킹 채널 푸시로 수행한다(소켓 I/O는 락 외부 전용 송신 태스크 처리).
     - **`dispatch_start` 임계 구역:** `DispatchFence.read()` + `WorkerOutboundGate(worker_id)` 보유 구간 안에서 `kill_switch == 0` 확인·DB `queued → running` CAS 커밋·`cancelled_run_ids` 미포함 확인·단일 FIFO WS 송신 큐 `dispatch.request` 적재를 일괄 완료한다(채널 닫힘 시 동일 구간에서 `running → failed(ERR_DISPATCH_SEND_FAILED)` 갱신, 자동 재시도 금지).
     - **`kill_switch` 임계 구역:** `DispatchFence.write()` 보유 구간 안에서 DB `kill_switch = 1` 및 `queued/running → cancelled` 커밋·대상 `WorkerOutboundGate.cancelled_run_ids` 등록·`running` 대상 `dispatch.cancel` FIFO 적재를 일괄 완료한다(단일 워커 `timeout`/`thread_cancelled`도 `DispatchFence.read() + WorkerOutboundGate(worker_id)` 구간에서 동일 처리).
     - **도달 가능한 선형화 2경계 (DB 취소 커밋과 게이트 등록 사이 틈 0건):** ① **경계 A (취소 선확정):** `kill_switch`가 `DispatchFence.write()`를 먼저 잡으면 DB 취소 커밋 직후·게이트 등록 직전에 멈추더라도 `dispatch_start` 진입·큐 적재가 차단되며, 등록·해제 후 `dispatch.request` 배제 → **워커 기동 0회, 예약·예산 각 1건 유지**. ② **경계 B (요청 선적재):** `dispatch_start`가 `CAS + dispatch.request FIFO 적재`를 먼저 완료하면 이어지는 `kill_switch`가 동일 FIFO 큐 뒤에 `dispatch.cancel`을 엄격 순서로 적재해 취소(`CancellationToken` + 프로세스 그룹 종료)로 수렴.
   - **데몬 측 이중 방어선 (`cancelled_run_ids` 툼스톤):** `dot-nexus agent`는 연결 단위 `cancelled_run_ids` 툼스톤(최근 1,024건 / 10분 TTL; 미시작 `dispatch.cancel` 및 `worker.registered.cancelled_run_ids` 적재)을 유지해 툼스톤에 등록된 `run_id`의 뒤늦은 `dispatch.request`를 자식 프로세스 기동 없이 즉시 폐기한다.
   - **전송 실패 · 허브 재기동 · 보수적 단조 예산:** WS 채널 단절 시 `worker_runs`를 `failed`(`ERR_DISPATCH_SEND_FAILED`)로 마감하고 자동 재시도하지 않는다. 커밋 후 허브 중단·재기동 시 부팅 복구가 모든 미종결 `worker_runs(queued/running)`를 `cancelled`(`ERR_HUB_RESTARTED`)로 일괄 정리하며 `uq_worker_runs_ambient_dedup`로 중복 호출·중복 차감을 방지한다. 미전송 취소·실패·재기동 시 이미 차감된 예산은 보수적 단조 안전 정책에 따라 환불하지 않는다.
5. **실시간 스트림 보류 및 침묵 판정 (`REQ-006 R8`):** `trigger_kind == 'ambient'` 실행은 최종 판정 전까지 `WS /ws/ui`에 `message.stream_delta`를 일체 발행하지 않는다. `run.completed`의 `final_text.trim() == "[[NO_REPLY]]"`이면 채팅 메시지와 UI 스트림을 생성하지 않고 `worker_runs(trigger_kind='ambient', status='succeeded', suppressed_no_reply=1)` 및 `worker_run.updated`만 기록한다(리더보드 `terminal_runs`/`success_rate` 분모 제외). 그 외 응답은 `message.created`로 원자 게시하고 `last_triggered_at`을 갱신한다.

#### 예외 흐름 (Exception Flow)

- 스레드 내부 메시지(`thread_id IS NOT NULL`, 특히 `parallel_ask` 블라인드 스레드)는 상시 청취 트리거 및 컨텍스트 스냅샷에서 원천 제외한다(`BlindGuard`). 메인 타임라인에 남는 스레드 시작 질문(개별 응답·토론·미션)은 트리거에서만 제외한다.
- 방당 활성 상시 청취 워커가 `3`명을 초과하는 설정 요청은 `400 ERR_VALIDATION`으로 거부하고, `member`/`worker`의 상시 청취 설정 변경은 `403`으로 차단한다.
- 방 또는 전체 Kill Switch 발동 시 대기 중인 디바운스 타이머를 즉시 폐기하고 `queued`/`running` 상태의 `ambient` 워커 실행을 `DispatchFence`·`WorkerOutboundGate`·데몬 툼스톤 직렬화 하에 `Cancelled`로 중단(채팅 메시지 미게시, `worker_run.updated`만 반영)한다.

#### 검증 기준 (Acceptance Criteria)

- [ ] 방에 배치된 상시 청취 로컬 AI가 멘션 없는 Human 메시지에 디바운스 후 반응해 개입 시 `message.created`로 응답을 게시하고, 스트리밍 델타로 분할된 `[[NO_REPLY]]` 반환 시 UI 스트림·채팅 메시지 노출 0건으로 `worker_runs(suppressed_no_reply=1)`만 기록함(`REQ-006 R8`)
- [ ] 직접 멘션 3~4명 + 서로 다른 `debounce_ms`의 상시 청취 워커들, 적격 0·1명, 잔여 예산 `0`/`1`/`3`, 혼합 디바운스 묶음에서 `worker_runs(queued)` 동시 생성·`messages.auto_fanout_used` 상한 `4`명·실선택(`selected.len()`) 차감이 정확히 동작함(`REQ-006 R4`, `REQ-007 R5`, `REQ-008 R4`)
- [ ] **Kill Switch 단일 직렬화 경계 & 장애 정리 (`REQ-008 R4`, `REQ-009 R2`, `REQ-010 R1`):** ① **취소 선확정(DB 취소 커밋 직후·게이트 등록 직전 중단점 포함):** `DispatchFence.write()` 보유 중 `dispatch_start`의 큐 적재가 차단되고 해제 후 `dispatch.request`가 배제되어 **워커 기동 0회**·예약/예산 각 1건 유지, ② **요청 선적재:** `CAS + dispatch.request FIFO 적재` 완료 직후 Kill Switch 시 동일 FIFO 순서로 `dispatch.cancel`이 전달되어 취소 수렴, ③ 전송 실패·허브 중단/재기동 시 정확히 1건으로 정리되고 워커 오기동·중복 차감이 0건임
- [ ] `parallel_ask` 블라인드 및 기타 스레드 내부 메시지는 상시 청취 대상에서 100% 제외되고, `member`/`worker`의 상시 청취 설정 변경은 `403`으로 거부됨
