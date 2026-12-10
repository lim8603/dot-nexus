# Test Strategy

> 테스트 전략 — `dot-nexus` `v0.1` (`MS-1`~`MS-4`) 검증 범위, 시나리오, 요구사항 추적 및 환경 정의

---

## 문서 정보

| 항목 | 내용 |
|------|------|
| 관련 Intent | `INT-001` |
| 관련 Milestone | `MS-1`, `MS-2`, `MS-3`, `MS-4` (`v0.1` 릴리즈 범위) |
| 관련 Requirement Spec | `02_project_definition/requirement_spec.md` |
| 관련 Verification Evidence | `verification_evidence.md` |
| 버전 | v1.2 (`TASK-015`, 2026-12-10) |

---

## 1. 테스트 피라미드

| 계층 | 범위 | 담당 | 도구 |
|------|------|------|------|
| Unit Test | 도메인 파서·불변식·권한·토큰·핸드오프·어댑터 프로토콜·UI 상태 스토어 | AI 작성, 독립 리뷰(`Sage`) 검증 | `cargo test --lib`, Vitest(`jsdom`) |
| Integration Test | SQLite WAL 트랜잭션·FK/트리거·HTTP/WS/TLS·락 FIFO·지휘자/예산/Kill Switch·MCP stdio·핸드오프·`worker_runs` | AI 작성, 독립 리뷰(`Sage`) 검증 | `cargo test --tests`, `wiremock`, `tokio::test` |
| E2E Test | 실제 `dot-nexus` 단일 바이너리(`up`/`hub`/`agent`/`mcp`/`admin`/`status`) 기반 폐쇄망 종단·CA 신뢰 HTTPS/WSS·강제 종료 복구 | Joint 설계, AI 작성 | `crates/nexus-cli/tests/airgapped_v01_e2e.rs`, `mcp_cli_stdio_e2e.rs` |
| Performance / Resource Test | 콜드 부팅 시간(`< 10s`), 유휴 `dot-nexus agent` RSS(`<= 20 MB`), 동시 워커 `>= 20` 안정 처리, `web/dist` 번들 경량화 | Joint | PowerShell/Linux `/proc` 실측, CI 스텝, `airgapped_v01_e2e.rs` |

---

## 2. 테스트 커버리지 목표

| 영역 | 목표 기준 | 비고 |
|------|-----------|------|
| 핵심 도메인 로직 (`domain/`, `service/`) | 모든 `BR-001`~`BR-007` 불변식 및 상태 전이 100% 회귀 커버 | `unsafe_code = "forbid"`, 양 feature(`default`/`--no-default-features`) `clippy -D warnings` 0건 |
| API / 프로토콜 계약 (`HTTP`/`WS`/`MCP`) | `v0.1` 전 엔드포인트·WS 프레임·MCP 기본 10종+스레드 2종 계약 검증 | `interface_contract.md` 기준 에러 코드·권한 경계(`401`/`403`/`409`) 전수 확인 |
| 보안 / 에러 핸들링 (`NFR-005`, `NFR-006`) | 미인증 차단·RBAC·XSS/경로이탈·링크/TOCTOU·TLS CA·Tier 2 ACL·WAL/락 복구 100% 검증 | 프로덕션 `unwrap()`/`expect()` 금지, 토큰 로그 마스킹 |
| 내장 Web UI (`web/`) | 핵심 보안·동기화·조율 패널·이력 드로어·모바일/PWA 단위·스토어 테스트 통과 + 외부 URL 0건 | `tsc --noEmit`, Vitest, Vite 프로덕션 번들 오프라인 스캔 |

---

## 3. 테스트 시나리오 (`v0.1` 범위)

| ID | 시나리오 | 관련 Milestone | 유형 | 우선순위 | 상태 |
|----|----------|----------------|------|----------|------|
| `TS-001` | 단일 바이너리 `dot-nexus up` 10초 이내 기동, 미인증 보호 API `401` 차단, 내장 Web UI 오프라인 자산(외부 URL 0건) 검증 | `MS-1`, `MS-4` | E2E / Performance | P1 | Covered |
| `TS-002` | 다중 Human 개별 토큰(`dnx_h_`)·실용 협업형 RBAC(`Admin`/`Member`/`Worker`)·접속자 Presence 및 `admin user reset-admin-token` 복구 | `MS-1` | Integration / Unit | P1 | Covered |
| `TS-003` | 방 메시징, 100 MiB+ 스트리밍 파일 업/다운로드(`Range` 200/206/416), `.svg`/`.html` XSS `sandbox`·경로 이탈/하드링크 차단 | `MS-1`, `MS-4` | Integration / E2E | P1 | Covered |
| `TS-004` | 공유 자원 락, Fencing Token(`lease_id`), 서버 FIFO 대기 큐 원자 승격, TTL 만료 및 단절 대기자 정리 | `MS-2` | Integration / E2E | P1 | Covered |
| `TS-005` | 동적 지휘자 지정/위임, 마크다운 멘션 파서(자기/코드블록 차단), 방 단위 턴 예산, Kill Switch/Resume 및 `DispatchFence`/`WorkerOutboundGate` 직렬화 | `MS-2` | Integration / E2E | P1 | Covered |
| `TS-006` | 상시 대기 `dot-nexus agent` + 5종 `AgentAdapter` + `dot-nexus mcp` stdio(12종 툴·Bounded Wait·3단계 전달 확인) 폐쇄망 종단 협업 | `MS-3`, `MS-4` | Integration / E2E | P1 | Covered |
| `TS-007` | 2단계 원자적 컨텍스트 핸드오프(`generation` 귀속, `HANDOFF_READY`, `.cowork/` 조건부 연계, 재기동 복구) | `MS-3`, `MS-4` | Integration / E2E | P1 | Covered |
| `TS-008` | 스레드 기반 `개별 응답(Parallel Ask)` 전 경로 `BlindGuard`, `worker_runs` 업무 이력 조회(`SCR-004`) 및 모바일 반응형/PWA(`SCR-005`) | `MS-4` | Integration / Unit / E2E | P1 | Covered |
| `TS-009` | 비루프백 자동 TLS(`rcgen`) + `admin tls export-ca` → CA 신뢰 HTTPS(`Secure` 쿠키) & `WSS /ws/ui` 로그인 + Tier 2 OS 소유자 전용 접근 거부(`0700`/`0600`·Windows DACL·Linux `nobody` `EACCES`) | `MS-1`, `MS-4` | E2E / Security | P1 | Covered |
| `TS-010` | 자원 효율성(유휴 `dot-nexus agent` RSS `<= 20 MB`, 허브 동시 워커 24대 `>= 20`) · 강제 종료 후 WAL/락/FIFO 재기동 복구 · Win/Linux(`x64`/`arm64`)/macOS(`aarch64`/`x86_64`) CI·릴리즈 검증(`T3`) | `MS-4` | Performance / E2E / CI | P1 | Detailed |

---

## 4. 요구사항 추적 표 (`v0.1` 필수 범위)

> `v0.2`(`FR-015`, `FR-020`) 및 `v0.3`(`FR-017`, `FR-018`)는 `MS-5`/`MS-6` 착수 시 확장한다.

| 요구사항 ID | 요구사항 요약 | 관련 테스트 시나리오 | 관련 테스트 케이스 | 최신 결과 / 근거 | 검증 상태 | 비고 |
|---|---|---|---|---|---|---|
| `FR-001` | 단일 바이너리 실행 모드(`up`/`hub`/`agent`) · 기본 바인딩 · 인증 | `TS-001`, `TS-009` | `TC-001`, `TC-008` | `EV-001`, `EV-003`, Pass | Covered | 양 feature 통과 (`--no-default-features` `rust-embed` 0건 + `GET /` 404 JSON 검증 포함) |
| `FR-002` | 방 기반 실시간 메시징 및 SQLite 영속 공유 | `TS-003`, `TS-006` | `TC-002`, `TC-005` | `EV-001`, `EV-003`, Pass | Covered | |
| `FR-003` | 로컬 파일·미디어 스트리밍 업/다운로드(Range) 및 XSS/경로이탈 차단 | `TS-003` | `TC-002`, `TC-005` | `EV-001`, `EV-003`, Pass | Covered | |
| `FR-004` | 동적 지휘자 지정·위임 및 권한 경계 | `TS-005` | `TC-004` | `EV-001`, Pass | Covered | `leader_budget_killswitch` |
| `FR-005` | 공유 자원 락 · `lease_id` · FIFO 대기 큐 원자 승격 | `TS-004`, `TS-006` | `TC-003`, `TC-005` | `EV-001`, `EV-003`, Pass | Covered | `locks_and_fifo` + MCP E2E |
| `FR-006` | 워커 레지스트리 및 실시간 상태 표시 | `TS-006`, `TS-010` | `TC-005`, `TC-007` | `EV-001`, `EV-003`, Pass | Covered | |
| `FR-007` | `dot-nexus mcp` stdio 서버 및 툴 인터페이스 | `TS-006` | `TC-005` | `EV-001`, `EV-003`, Pass | Covered | `mcp_server_e2e` 43건 + CLI stdio |
| `FR-008` | 상시 대기 `dot-nexus agent` 및 5종 CLI 어댑터 | `TS-006` | `TC-005` | `EV-001`, `EV-003`, Pass | Partial | 범용/Mock 100% 통과; 외부 벤더 CLI 실기기 실측은 `T1` (`GAP-003`) |
| `FR-009` | 2단계 원자적 컨텍스트 핸드오프 및 `.cowork/` 연계 | `TS-007` | `TC-005` | `EV-001`, `EV-003`, Pass | Covered | `context_handoff_e2e` 17건 + `nfr002` |
| `FR-010` | 자기/코드블록 멘션 차단 · 방 턴 예산 · Kill Switch/Resume | `TS-005`, `TS-006` | `TC-004`, `TC-005` | `EV-001`, `EV-003`, Pass | Covered | |
| `FR-011` | 내장 초경량 반응형 Web UI + PWA | `TS-001`, `TS-008` | `TC-001`, `TC-006` | `EV-002`, `EV-003`, Pass | Partial | Vitest 46/46 + 오프라인 번들 통과; 실기기 브라우저/PWA 설치는 `GAP-002` |
| `FR-012` | LAN mDNS 자동 발견 및 `--hub` 명시 폴백 | `TS-001`, `TS-006` | `TC-001`, `TC-005` | `EV-001`, Pass | Partial | 단위 테스트 + `--no-mdns`/`--hub` 검증; 멀티 디바이스 LAN mDNS 실측은 `GAP-002` |
| `FR-014` | 스레드 기반 `개별 응답(Parallel Ask)` 및 전 경로 `BlindGuard` | `TS-008` | `TC-005`, `TC-006` | `EV-001`, `EV-003`, Pass | Covered | `REQ-082` 0/0/0 사인오프 + `nfr002` |
| `FR-016` | 워커 업무 이력(`worker_runs`) 조회 및 `SCR-004` 드로어 | `TS-008` | `TC-005`, `TC-006` | `EV-001`, `EV-002`, `EV-003`, Pass | Covered | `worker_run_history` + Vitest + `nfr002` |
| `FR-019` | 다중 Human 개별 토큰 · 실용 협업형 RBAC · 접속자 Presence | `TS-002` | `TC-002` | `EV-001`, `EV-002`, Pass | Covered | |
| `NFR-001` | 외부 의존성 0개 단일 바이너리 10초 이내 기동 | `TS-001` | `TC-001` | `EV-003`, `EV-004`, Pass | Covered | 릴리즈 23.47 MB · 589 ms 기동 |
| `NFR-002` | 폐쇄망(외부 요청 0건) `US-001`~`US-007` 범용 어댑터 종단 동작 | `TS-001`, `TS-006` | `TC-001`, `TC-005` | `EV-002`, `EV-003`, Partial | Partial | 루프백 실제 바이너리 E2E(블라인드 공개 전 비가시성 포함)·정적 번들 외부 URL 0건은 Pass; 외부망 격리 환경의 브라우저·전 프로세스 DNS/아웃바운드 요청 계측은 `GAP-002` |
| `NFR-003` | 유휴 `dot-nexus agent` RSS `<= 20 MB`, 동시 워커 `>= 20` | `TS-010` | `TC-007` | `EV-003`, `EV-004`, Pass | Covered | Win 유휴 11.45 MB(Private 2.11 MB), Linux CI `VmRSS 10,704 KiB`(`48535309179`), 24워커 통과 |
| `NFR-004` | Win(`x64`)/Linux(`x64`/`arm64`)/macOS(`aarch64`/`x86_64`) CI·릴리즈(`T3`) | `TS-010` | `TC-010` | `EV-005`, Partial | Partial | 6개 CI 잡 개별 통과(`48535309179`/`48532932721`) + Release 3/5(`48519198914`); `699ab75` 동시 6/6·5타깃 드라이런은 한도 차단(`GAP-001`), 이기종 OS 혼합 연동은 `GAP-002` |
| `NFR-005` | 자동 TLS CA 신뢰 HTTPS/WSS 로그인(`R9`) · Tier 2 OS 접근 거부(`R7`) · XSS/경로이탈 | `TS-009` | `TC-008` | `EV-003`, `EV-005`, Pass | Partial | 자동화 TLS/WSS·Win DACL·Linux `nobody` `EACCES`(`48535309179`) 통과; 원격 브라우저 수동 CA 신뢰(`GAP-002`) 대기 |
| `NFR-006` | 강제 종료 후 재기동 시 WAL 무손실 · 만료 락/고아 FIFO 대기자 100% 정리 | `TS-010` | `TC-009` | `EV-003`, Pass | Covered | 실제 `kill` + 11s 후 재기동 통과 |

---

## 5. 테스트 환경

| 환경 | 구성 | 용도 |
|------|------|------|
| Local (Windows 11 x64) | `rustc 1.100.0` (Edition 2024, MSRV 1.85), Node `v26.13.1` (`fnm`), Vitest `3.2.7` | 개발 중 단위·통합·E2E·릴리즈 RSS/부팅 실측 |
| CI (GitHub Actions) | `.github/workflows/ci.yml` (`windows-latest`, `ubuntu-latest` + `gcc-aarch64-linux-gnu`, `macos-latest` `aarch64` + `x86_64` cross) | PR/푸시 전 크로스 OS 테스트, Linux `nobody` `EACCES` 및 유휴 RSS 실측, `arm64`/`macOS x64` 교차 빌드 |
| Release (GitHub Actions) | `.github/workflows/release.yml` (5개 타깃 아카이브 + `SHA256SUMS.txt`) | 태그 푸시(`v*`) 및 `workflow_dispatch` 드라이런 패키징 검증 |

---

## 6. 가정 (Assumptions)

| ID | 가정 | 영향 |
|----|------|------|
| `ASM-001` | 폐쇄망 종단 합격 판정(`NFR-002`)은 `generic-command` 어댑터 + 로컬 실행 환경으로 검증하며, 벤더 3종 CLI 실기기 검증은 `T1`으로 분리 관리한다(`OQ-001`). | 외부 API 키/인터넷 없이 결정론적 100% 폐쇄망 CI 검증 가능 |
| `ASM-002` | `Linux arm64` 및 `macOS x86_64`는 CI 교차 빌드 아티팩트 검증(`file` 형식 검사 포함)을 필수 게이트로 두고, 실기기 스모크는 장비 보유 시 선택 수행한다(`DEC-008`, `DEC-020`). | GitHub 호스티드 러너 환경에서 전 5개 배포 타깃 자동 검증 가능 |

---

## 7. 미확정 검증 항목 (Open Questions)

| ID | 항목 | 질문 | 상태 |
|----|------|------|------|
| `OQ-V01` | LAN 원격 기기 실제 브라우저 CA 신뢰 수동 검증 (`REQ-003 R9`) | 자동화 `rustls` CA 신뢰 HTTPS/WSS 검증(`TC-008`) 외에 실제 LAN 기기 브라우저(Edge/Chrome/Safari) CA 설치 및 모바일 PWA 설치를 Human이 `v0.1` 태그 전 직접 스모크할지 여부 | Open (`GAP-002`) |

---

## 8. 관련 근거 / 출처 (Evidence & Sources)

> Gate 판정용 요약 근거와 링크 인덱스는 `verification_evidence.md`에 함께 유지한다.

| ID | 근거 | 출처 문서/대화 | 비고 |
|----|------|----------------|------|
| `SRC-001` | `v0.1` 기능/비기능 요구사항 (`FR-001`~`019`, `NFR-001`~`006`) | `02_project_definition/requirement_spec.md` | `v1.0 Approved` |
| `SRC-002` | `REQ-003 R7`(Tier 2 OS `EACCES`) · `REQ-003 R9`(LAN 브라우저 CA 신뢰 HTTPS/WSS) · `REQ-004 R7`(호스트 로컬 `export-ca`) | `.cowork/members/sage/reviews/review_2026-11-25_003.md`, `review_2026-11-25_004.md` | 설계·검증 반영 |
| `SRC-003` | `DEC-020` / `T3`: `macos-latest` (`aarch64-apple-darwin` 테스트 + `x86_64-apple-darwin` 교차 빌드) | `06_evolution/project_state.md`, `03_design_artifacts/tech_stack.md` | `ci.yml` / `release.yml` 반영 |
