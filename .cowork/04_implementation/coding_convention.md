# Coding Convention

> 코드 작성 규칙 — AI가 생성하는 코드와 Human이 작성하는 코드가 동일한 스타일을 유지하도록
> 명시적인 규칙을 정의한다.

---

## 사용 방법

1. **기술스택 확정 시**: `03_design_artifacts/tech_stack.md`에 기술이 확정되면, AI가 이 문서의 언어/프레임워크별 섹션을 자동으로 구성한다.
   - 확정된 기술에 해당하는 컨벤션 섹션만 존재한다.
   - 프로젝트에서 사용하지 않는 기술의 컨벤션은 포함하지 않는다.
   - 기존에 없는 기술이 선정되면 AI가 모범 사례 기반으로 초안을 제안한다.
2. **AI 자동 적용**: `CLAUDE.md` 또는 `copilot-instructions.md`에서 이 파일을 참조하므로,
   세션 시작 후 AI가 자동으로 해당 컨벤션을 따른다.
3. **추가/수정**: 팀 규칙에 맞게 각 섹션을 자유롭게 수정한다.

---

## 공통 규칙 (모든 언어)

| 항목 | 규칙 |
|------|------|
| 파일 인코딩 | UTF-8 |
| 줄 끝 | LF (Windows 프로젝트는 CRLF) |
| 후행 공백 | 제거 |
| 최종 개행 | 파일 끝 개행 1개 |
| 대화 언어 | 한국어 |
| 코드 / 커밋 언어 | 영문 |
| 테스트 파일 명명 | 도메인·기능·동작 기준 (`http_ws_streaming.rs`, `locks_and_fifo.rs`, `security_and_sync.test.ts`). `taskNNN_` 등 내부 WBS 작업 번호 접두사 금지 |

### 주석 규칙 (공통)

| 항목 | 규칙 |
|------|------|
| 공개 API | 반드시 문서 주석 작성 |
| 복잡한 로직 | Why 중심 주석 (What은 코드가 설명) |
| TODO | `// TODO(담당자): 설명` |
| FIXME | `// FIXME: 설명 + 재현 조건` |

### Git 컨벤션 (공통)

**Commit Message (Conventional Commits)**
```
<type>(<scope>): <subject>

<body>

<footer>
```
**Types:** `feat` `fix` `refactor` `docs` `test` `chore` `perf` `ci`

**Branch Naming**
```
<type>/<short-description>
예: feat/motion-planner-refactor, fix/velocity-overflow
```

### Git Workflow (팀 프로젝트)

> 아래는 기본 템플릿이다. 프로젝트 초기에 AI가 팀 규모와 프로젝트 성격을 분석하여 적절한 전략을 제안하고, Human 승인 후 확정한다.

**브랜치 전략**

| 브랜치 | 역할 | 머지 대상 |
|---------|------|----------|
| `main` | 안정 릴리즈 | ← `develop` (Quality Gate 통과 후) |
| `develop` | 통합 개발 | ← `feature/*`, `fix/*`, `docs/*` |
| `feature/<설명>` | 기능 개발 | → `develop` |
| `fix/<설명>` | 버그 수정 | → `develop` |
| `docs/<설명>` | 문서 변경 (`.cowork/` 포함) | → `develop` |

> 1인 프로젝트나 소규모 팀에서는 `main` + `feature/*` 단순 구조로 충분하다.

**머지 규칙**

| 대상 | 규칙 |
|------|------|
| feature → develop | PR 필수, 최소 1인 리뷰 (팀 2인 이상 시) |
| develop → main | Quality Gate 통과 + Master 승인 |
| 긴급 수정 (hotfix) | main에서 분기 → main + develop 동시 머지 |

**커밋 분리 원칙**

| 커밋 유형 | 접두사 | 예시 |
|----------|---------|------|
| `.cowork/` 문서 변경 | `docs(cowork):` | `docs(cowork): update project_state for Phase 2` |
| 소스코드 변경 | `feat/fix/refactor:` | `feat(planner): add velocity limit check` |
| 테스트 변경 | `test:` | `test(planner): add boundary condition tests` |

> `.cowork/` 문서 변경과 소스코드 변경은 별도 커밋으로 분리한다.

### .cowork 파일 충돌 방지 및 해결

팀 프로젝트에서 `.cowork/` 파일의 머지 충돌을 최소화하기 위한 규칙이다.

**충돌 방지 설계**

| 파일 | 수정 범위 | 충돌 위험 |
|------|----------|----------|
| `project_state.md` | 세션 종료 시 동기화 | 중간 — push 전 pull 필수 |
| `team_board.md` | 각자 담당 행만 수정 | 낮음 — 행 단위 분리로 충돌 최소 |
| `my_state.md` | 본인만 수정 | 없음 |
| 개인 `session_logs/` | 본인만 생성, git 제외 | 없음 |
| ADR 파일 | 신규 생성 (기존 수정 듬무) | 낮음 |
| `deliverable_plan.md` | 확정 후 변경 드뭄 | 낮음 |
| `requirement_spec.md` 등 공유 문서 | 복수 팀원 수정 가능 | 중간 — docs/ 브랜치 권장 |

**충돌 발생 시 해결 우선순위**

1. **`project_state.md`**: 최신 세션 데이터 우선 — 더 최근에 갱신된 데이터 채택
2. **`team_board.md`**: 각자 담당 행은 해당 팀원의 버전 우선
3. **공유 소스 문서**: 승인된 ADR/결정 기록 우선 → 세션 로그 → 대화 내용
4. **판단 불가 시**: 두 버전 모두 보존하고 Human에게 확인 요청

---

## 언어/프레임워크별 컨벤션

### 아키텍처 경계 규칙 (Pragmatic Hexagonal Modular Monolith — `ADR-001`, `REQ-006 R5`)

`nexus-core` 내부는 아래 단방향 의존 경계를 강제한다. 최상위 조립 지점(`AppState`)이 `HubStore`, `Clock`, `EventPublisher`를 생성해 각 `service`에 주입하고 `transport`에 연결한다.

```text
transport (http/, ws/)  ──▶  service (orchestrator/, lock/, ambient/, handoff/, eval/, auth/)
                                  │                 │                   │
                                  ▼                 ▼                   ▼
                            domain (model/,    ports (Clock,       infra::store (HubStore —
                                    parser/,          EventPublisher)   concrete SQLite UoW)
                                    blind_guard/)       ▲               │
                                  ▲                     │               ▼
                                  └────── infra (store/, fs/, tls/, mdns/) ──┘
```

- **`transport` 금지 사항:** `axum` 핸들러와 WS 라우터에서 SQL을 직접 실행하거나 상태 머신·예산·권한 불변식을 인라인 작성하지 않는다. 요청 파싱·인증 컨텍스트 추출·서비스 호출·에러 엔벨로프 매핑만 수행한다.
- **`domain` 순수성:** `domain` 모듈은 `axum`, `rusqlite`, `tokio::fs`, 네트워크 I/O에 의존하지 않으며 순수 함수·불변식 단위 테스트로 빠르게 검증한다.
- **`service → infra::store::HubStore` 명시적 허용:** SQLite는 불변 제약(`CON-001`)이므로 `service`는 유스케이스 단위 원자 `BEGIN IMMEDIATE` 저장소(`HubStore`, Unit-of-Work 스타일)를 구체 타입으로 직접 호출한다. 테이블별 과도한 미세 Repository 트레이트 대신 인메모리 SQLite(`:memory:`)로 실제 FK·트리거·트랜잭션을 검증한다.
- **Port 3종 한정:** `AgentAdapter`(`nexus-agent`), `Clock`, `EventPublisher` 트레이트만 경계 인터페이스로 유지해 결정론적 단위·통합 테스트를 보장한다.

### Rust (Backend / CLI / Daemon / MCP — Edition 2024, MSRV 1.85+)

- **포맷 & 린트:** `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings` 통과 필수.
- **에러 처리:** 라이브러리 크레이트(`nexus-protocol`, `nexus-core`, `nexus-agent`, `nexus-mcp`)는 `thiserror` 기반 구조화 도메인 에러 타입(`DomainError` → HTTP 에러 코드 1:1 매핑) 사용, `unwrap()`/`expect()`는 프로덕션 경로 금지(테스트 전용).
- **보안 코딩:**
  - 토큰·시크릿·쿠키 원문을 `tracing` 로그나 에러 메시지에 절대 출력하지 않는다(`Debug` 수동 마스킹).
  - 토큰 해시 비교는 상수 시간 비교(`subtle::ConstantTimeEq`)를 사용한다.
  - 파일·스킬 경로는 정규화 및 UUID/슬러그 화이트리스트 정규식으로 Path Traversal을 차단한다.
- **비동기 & SQLite:** `rusqlite` 블로킹 호출은 전용 쓰기 스레드/채널 또는 `tokio::task::spawn_blocking`으로 격리해 Tokio 워커 스레드 차단을 방지한다.

### TypeScript / Preact / Vite (`web/` Embedded UI)

- **엄격 모드:** `tsconfig.json` `strict: true`, `noUncheckedIndexedAccess: true` 유지.
- **외부 네트워크 0건 (`BR-005`):** CDN 스크립트·외부 웹폰트·외부 아이콘 URL 금지. 모든 정적 자산은 `web/dist/` 로컬 번들로 빌드해 `rust-embed`에 포함한다.
- **XSS 방어 (`NFR-005`):** 마크다운은 반드시 `marked` + `DOMPurify`를 거쳐 렌더링하며 `dangerouslySetInnerHTML`에 비정제 HTML을 직접 전달하지 않는다.
- **상태 관리:** `@preact/signals` 스토어와 API 클라이언트(`api/`, `ws/`)를 UI 컴포넌트(`components/`)와 분리한다.
