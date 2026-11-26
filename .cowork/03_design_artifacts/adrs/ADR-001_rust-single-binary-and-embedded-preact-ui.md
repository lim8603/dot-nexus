# ADR-001: 단일 Rust 워크스페이스 바이너리 · 내장 SQLite(WAL) · Preact/Vite(`rust-embed`) 기술 스택

---

## ADR ID
`ADR-001`

## 제목
단일 Rust 워크스페이스 바이너리, 정적 내장 SQLite(`rusqlite bundled` + WAL), Preact/TypeScript/Vite(`rust-embed`) 기반 초경량 아키텍처 채택

## 상태
Accepted *(2026-11-25 Human 확정 `D1`, `CON-001`, `OQ-005`)*

## 날짜
2026-11-25

---

## ADR 필요성 판단
- [x] 제약: 배포 형태(단일 바이너리), 언어, DB 엔진, 프론트엔드 런타임을 장기적으로 고정한다.
- [x] 비용: 크로스 OS(`Windows x64`, `Linux x64/arm64`) 빌드 및 폐쇄망 설치 비용을 좌우한다.
- [x] 확장성: 향후 TUI, VS Code Webview, LAN 모바일 앱 확장 시 허브 API 분리 구조를 결정한다.
- [x] 운영 영향: 외부 런타임·Docker·DB 없이 10초 내 기동과 유휴 워커 RSS <= 20 MB 달성 여부를 좌우한다.

---

## Context (맥락)
`dot-nexus`는 외부 인터넷, 외부 DB, Docker가 없는 폐쇄망 LAN 및 로봇 현장 머신에 바이너리 1개를 복사해 10초 이내 기동해야 한다(`NFR-001`, `NFR-002`). 동시에 PC 브라우저·PWA 독립 창·LAN 모바일/태블릿에서 반응형 3단 UI를 외부 CDN 요청 0건으로 제공해야 하며(`FR-011`), 상시 대기 에이전트 데몬은 유휴 메모리 20 MB 이하를 유지해야 한다(`NFR-003`).

## Decision Drivers (결정 요인)
- 폐쇄망 자립성: OS 공유 라이브러리(`libsqlite3`, `OpenSSL`) 의존 없이 단일 실행 파일 배포(`RSK-004`).
- 자원 효율: 유휴 `dot-nexus agent` RSS <= 20 MB, 허브 동시 워커 >= 20 처리(`NFR-003`).
- 원자성: 락 FIFO 승격(`BR-004`)과 핸드오프 세대 전환(`FR-009`)을 단일 트랜잭션으로 직렬화.
- 내장 Web UI 경량성 및 유지보수성: `rust-embed` 번들 크기 억제 및 실시간 WebSocket 상태 반영.

## Options Considered (검토한 옵션)

### Option A: Rust 워크스페이스 단일 바이너리 + `axum` + `rusqlite(bundled, WAL)` + Preact/Signals/TS/Vite(`rust-embed`)
- 장점:
  - `up`/`hub`/`agent`/`mcp`/`admin`을 단일 `dot-nexus` 바이너리 서브커맨드로 통합 배포.
  - `rusqlite(bundled)` + 단일 쓰기 직렬화(`BEGIN IMMEDIATE`)로 외부 라이브러리 의존과 `SQLITE_BUSY` 경합을 원천 제거.
  - `rustls` 기반 TLS로 `Windows x64` 및 `Linux x64/arm64` 교차 컴파일 시 OpenSSL 링크 오류 회피.
  - Preact(~4 KB gzip) + `@preact/signals`는 WebSocket 고빈도 상태 갱신에 강하고 TSX 기반 코드 생성·리뷰 품질이 높음.
- 단점:
  - 빌드 머신에 Rust 툴체인 외 Node.js/pnpm(Vite 번들 빌드용)이 별도로 필요(배포 대상 폐쇄망 머신에는 불필요).

### Option B: Rust 단일 바이너리 + Svelte 5/TS/Vite(`rust-embed`)
- 장점: 컴파일러 기반 초경량 번들 및 스코프드 CSS 내장.
- 단점: Svelte 5 Runes 전환기 특성상 AI 생성·리뷰 혼용 리스크가 Preact 대비 높고 생태계가 작음.

### Option C: Go 또는 Node/Electron 기반 서버 + 외부 SQLite/웹서버 분리
- 장점: 프론트엔드 단일 언어 개발 편의.
- 단점: Electron/Node 런타임은 유휴 RSS <= 20 MB(`NFR-003`) 및 단일 초경량 바이너리(`CON-001`) 목표에 불리함.

## Decision (결정)
**Option A**를 채택하고, 내부 구현 구조의 큰 틀로 **실용적 헥사고날 모듈러 모놀리스(Pragmatic Hexagonal Modular Monolith)**를 확정한다 (`2026-11-26` Human 확정).

1. **워크스페이스 & 스택:** Cargo 워크스페이스 5개 크레이트(`nexus-protocol`, `nexus-core`, `nexus-agent`, `nexus-mcp`, `nexus-cli`)를 단일 `dot-nexus` 바이너리로 빌드하고, `web/`(Preact + `@preact/signals` + TypeScript + Vite + 순수 CSS 변수 토큰) 정적 산출물을 `rust-embed`로 내장한다. SQLite는 `rusqlite(bundled)` WAL 모드를 사용하고, TLS가 필요한 클라이언트는 `rustls`를 사용한다.
2. **내부 모듈 의존 경계 (`nexus-core` 기준 단방향 의존, `REQ-006 R5`):**
   - `transport` (`http/`, `ws/`): `axum` 라우터·인증/RBAC 미들웨어·요청 파싱·응답 직렬화만 담당하며 SQL 및 상태 전이 로직을 직접 작성하지 않는다.
   - `service` (`orchestrator/`, `lock/`, `ambient/`, `handoff/`, `eval/`, `auth/`): 유스케이스 조율, `HubStore` 원자 트랜잭션 호출, 이벤트 발행 담당.
   - `domain` (`model/`, `mention/`, `blind_guard/`, `state_machine/`): 순수 도메인 타입·불변식·파서·상태 전이 규칙(I/O 및 `axum`/`rusqlite` 무의존).
   - `infra` (`store/`, `fs/`, `tls/`, `mdns/`): SQLite 단일 쓰기 `BEGIN IMMEDIATE` 유스케이스 단위 원자 저장소(`HubStore`, Unit-of-Work 스타일), `.nexus/` 파일, TLS, mDNS 어댑터.
   - **허용 의존 방향 및 조립 지점 (`AppState`):**
     - `transport` → `service`, `domain`
     - `service` → `domain`, `ports (Clock, EventPublisher)`, **`infra::store::HubStore`** (불변 제약 `CON-001`에 따라 명시적으로 허용하는 단일 구체 저장소 의존)
     - `infra` → `domain`, `ports`
     - `domain` → *(없음 — 순수 계층, 바깥 계층 역참조 금지)*
     - `nexus-core` 최상위 조립 지점(`AppState`)이 `HubStore`, `Clock`, `EventPublisher`를 생성해 각 `service`에 주입하고 `transport`에 전달한다.
3. **핵심 Port(Trait) 3종 한정 원칙:**
   - 교체 가능성과 결정론적 테스트가 실질적으로 필요한 3개 경계에만 트레이트를 도입한다: **`AgentAdapter`**(`ADR-003`), **`Clock`**(TTL·기한·쿨다운·디바운스의 무지연 결정론적 테스트), **`EventPublisher`**(도메인 서비스와 WebSocket 전송 구현 분리).
   - SQLite는 불변 제약(`CON-001`)이므로 테이블별 미세 Repository 트레이트와 수동 `InMemoryMock`을 남발하지 않고, `service`가 구체 `infra::store::HubStore`의 유스케이스 단위 원자 메서드를 직접 호출하며 인메모리 SQLite(`:memory:`) 통합 테스트로 복합 FK·트리거·트랜잭션을 실제 엔진에서 검증한다.

## Consequences (결과)

### 긍정적
- 폐쇄망 대상 머신에 외부 의존성 0개, 단일 바이너리 복사로 `up`/`hub`/`agent`/`mcp`/`admin` 전 기능 즉시 실행 가능.
- 단일 쓰기 직렬화 SQLite 모델로 FIFO 락 승격과 핸드오프 전환의 동시성 결함 가능성을 크게 낮춤.
- 외부 CDN·폰트·스크립트 0건의 경량 PWA 내장 Web UI 달성.

### 부정적 / Trade-off
- 개발/CI 빌드 환경에서는 `web/` 정적 번들을 선행 빌드한 뒤 `cargo build`를 실행해야 함(개발 머신에 Node/pnpm 설치 필요, CI 파이프라인에서 자동화).

## 관련 문서
| 항목 | 참조 |
|------|------|
| 관련 Intent | `INT-001` |
| 관련 Milestone | `MS-1` |
| 관련 Requirement / User Story | `FR-001`, `FR-011`, `NFR-001`, `NFR-002`, `NFR-003`, `NFR-004`, `CON-001`, `US-001` |
| 관련 ADR | `ADR-002`, `ADR-004` |
