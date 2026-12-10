# Verification Evidence

> 검증 근거 인덱스 — `dot-nexus` `v0.1` (`MS-1`~`MS-4`) 테스트, 독립 리뷰, NFR 실측, 릴리즈 readiness 근거 요약

---

## 문서 정보

| 항목 | 내용 |
|------|------|
| 관련 Intent | `INT-001` |
| 관련 Milestone | `MS-1`~`MS-4` (`v0.1` 릴리즈 게이트, `TASK-015`) |
| 관련 Test Strategy | `test_strategy.md` |
| 관련 Test Case | `test_case.md` |
| 버전 | v1.0 (`TASK-015`, 2026-12-10) |

---

## 운영 원칙

- 증거의 유효 범위는 **대상 commit/빌드 · 실행일 · 환경/구성 · 시나리오**로 명시하고, 실행 주체(AI / Human / CI)를 구분한다.
- 로컬 Windows Pass를 Linux/macOS CI나 실기기 수동 검증의 Pass로 확장하지 않는다. 미실행·미검증 범위는 반드시 `Open Evidence Gaps`에 남긴다.
- Gate 4/5 판정은 대상 revision과 필수 시나리오가 일치하는 유효 근거로만 판단한다.

---

## 근거 영역 요약

| 영역 | 최근 상태 | 주요 근거 문서 | 마지막 갱신일 | 비고 |
|------|-----------|----------------|---------------|------|
| Review Evidence | In Progress | `04_implementation/review_checklist.md`, `.cowork/members/sage/reviews/review_*.md` | 2026-12-10 | `TASK-001`~`014` (`REQ-012`~`085`) 전수 사인오프 완료; `TASK-015` 독립 리뷰(`REQ-086`) 예정 |
| Test Execution Evidence | Ready (Local Win x64) | `test_case.md`, `crates/nexus-cli/tests/airgapped_v01_e2e.rs` | 2026-12-10 | Rust 양 feature 302/302, Web Vitest 46/46, `fmt`/`clippy` 0경고 |
| NFR Evidence | Partial | `test_strategy.md`, `EV-003`, `EV-004`, `EV-005` | 2026-12-10 | 로컬 Win `NFR-001`/`002`/`003`/`005`/`006` 실측 완료; Linux/macOS CI(`GAP-001`) 및 원격 브라우저 수동 스모크(`GAP-002`) 대기 |
| Release Readiness Evidence | In Progress | `.github/workflows/ci.yml`, `.github/workflows/release.yml`, `quality_gate.md` | 2026-12-10 | CI·릴리즈 워크플로 작성 완료(`T3` 포함); 원격 CI 실행 및 `v0.1` Human 판단 대기 |

---

## Evidence Index

| EV ID | 유형 | 검증 대상 / 범위 | 판정 | 관련 Gate | 원본 근거 위치 | 마지막 갱신일 | 대상 revision / 환경 / 실행자 |
|-------|------|------------------|------|-----------|----------------|---------------|-------------------------------|
| `EV-001` | Unit / Integration / Review | `TASK-001`~`TASK-014` 전 크레이트 단위·통합 테스트 및 `Sage` 독립 리뷰(`REQ-012`~`REQ-085`) + `TASK-015` Tier 2 `.nexus/`/`nexus.db` 권한 강화 회귀 | Pass | Gate 4 | `crates/*/tests/*.rs`, `.cowork/members/sage/reviews/review_2026-12-09_003.md` | 2026-12-10 | `7d6aa43`; Windows 11 x64, `rustc 1.100.0`; AI (`default` & `--no-default-features` 302/302, `fmt`/`clippy --locked` 0경고) |
| `EV-002` | Unit / Build | 내장 Web UI(`web/`) 타입 검사, Vitest 46/46(보안·동기화·조율 패널·`SCR-004`·`SCR-005`/오프라인 SW), `web/dist/` 번들(JS 56.21 kB gzip, 외부 URL 0건) | Pass | Gate 4 / Gate 5 | `web/src/lib/__tests__/*.test.ts`, `web/dist/*` | 2026-12-10 | `84f1828` (Web 무변경); Windows 11 x64, Node `v26.13.1`, Vitest `3.2.7`; AI |
| `EV-003` | E2E / Security / NFR | 실제 단일 바이너리 `dot-nexus` 폐쇄망 종단 스위트 5종 (`NFR-001` `<10s` 기동·외부 URL 0건, `NFR-002` `hub`+`agent`+`mcp`+`Parallel Ask`+핸드오프, `NFR-003` 24 동시 워커, `NFR-005` 자동 TLS `export-ca` CA 신뢰 HTTPS/WSS `snapshot.init`·Tier 2 Owner-Only ACL, `NFR-006` 강제 `kill` 후 WAL·락·FIFO 복구) | Pass | Gate 4 / Gate 5 | `crates/nexus-cli/tests/airgapped_v01_e2e.rs` | 2026-12-10 | `7d6aa43`; Windows 11 x64 (`default` & `--no-default-features` 각 5/5 Pass); AI |
| `EV-004` | Performance / NFR | 릴리즈 단일 바이너리 크기(`23.47 MB`), 콜드 부팅 + `/api/v1/health`(`589 ms` `<= 10s`), 온라인 유휴 3초 후 `dot-nexus agent` 메모리(WorkingSet `11.45 MB`, Private `2.11 MB` `<= 20 MB`; 유휴 허브 WorkingSet `15.39 MB`, Private `3.80 MB`) | Pass | Gate 5 | `cargo build --release --locked --bin dot-nexus` 실측 스크립트 | 2026-12-10 | `7d6aa43`; Windows 11 x64 release build; AI |
| `EV-005` | CI / Release (`T3`) | 크로스 플랫폼 GitHub Actions CI(`.github/workflows/ci.yml`: Web 오프라인 스캔, 양 feature `fmt`/`clippy`, `windows-latest`/`ubuntu-latest`/`macos-latest` `aarch64` 테스트 + `x86_64-apple-darwin` & `aarch64-unknown-linux-gnu` 교차 빌드, Linux `nobody` `EACCES` 및 유휴 RSS 실측) 및 5타깃 릴리즈 워크플로(`.github/workflows/release.yml`) | Partial | Gate 5 | `.github/workflows/ci.yml`, `.github/workflows/release.yml` | 2026-12-10 | `7d6aa43`; 워크플로 작성 완료, 원격 GitHub Actions 실행 중(`GAP-001`); AI |

---

## Gate 판정 메모

| Gate | 판정 상태 | 핵심 EV ID | 요약 | 비고 |
|------|-----------|------------|------|------|
| Gate 4 (`MS-1`~`MS-4` Implementation → Verification) | Partial | `EV-001`, `EV-002`, `EV-003` | 로컬 양 feature 302/302, Web 46/46, 폐쇄망 E2E 5/5, `fmt`/`clippy` 0경고 충족. `TASK-015` 독립 리뷰(`REQ-086`) 및 커밋 기준 재정렬 후 `Ready` 전환 | F-11 소비자 점검: `HubStore::open_file`·`NexusDataDir`·`tls.rs` 권한 강화 → `infra` 33/33 및 전체 302/302 종단 검증 완료 |
| Gate 5 (`v0.1` Verification → Release) | Blocked | `EV-002`, `EV-003`, `EV-004`, `EV-005` | `GAP-001`(GitHub Actions 3 OS + `arm64`/`macOS x64` CI 실제 실행 및 Linux `nobody` `EACCES`/RSS 실측) 해소 필요; `GAP-002`(원격 브라우저 CA 신뢰/실기기 PWA 수동 스모크)는 Human 수행 또는 명시적 예외 승인 필요 | 영문 공식 산출물(`README.md`, `docs/` 14종)은 `MS-6` `TASK-021`(`v0.3`) 예정 범위 |

---

## Open Evidence Gaps

| ID | 항목 / 마지막 검증 revision | 미검증 범위 | 담당 / 재실행 시점·조건 | 상태 |
|----|-----------------------------|-------------|-------------------------|------|
| `GAP-001` | 크로스 플랫폼 GitHub Actions CI·릴리즈 실실행 (`T3`, `NFR-004`, Linux `NFR-003`/`NFR-005`) / 미실행 | `ubuntu-latest` 테스트·Linux `nobody` `EACCES`·Linux 유휴 RSS 실측·`aarch64-unknown-linux-gnu` 교차 빌드, `macos-latest` `aarch64-apple-darwin` 테스트·`x86_64-apple-darwin` 교차 빌드, `windows-latest` CI 러너 테스트, `release.yml` 5타깃 패키징 | Joint / `TASK-015` 커밋·원격 푸시 직후 GitHub Actions 실행 및 Run URL 기록 | Open |
| `GAP-002` | LAN 원격 브라우저 수동 CA 신뢰 로그인(`REQ-003 R9`) · 실기기 모바일 PWA 설치 · 멀티 디바이스 mDNS 실측 / 미실행 | 자동화 `rustls` HTTPS/WSS(`EV-003`)로 프로토콜 경로는 검증했으나, 실제 OS 인증서 저장소(Windows/macOS/iOS/Android) CA 등록 후 브라우저 로그인, 모바일 실기기 PWA 설치, 실제 LAN 멀티 디바이스 mDNS 탐색은 미실측 | Human / `v0.1` 실사용 스모크 시 확인 (또는 Human 명시적 예외 승인 후 후속 보완) | Open |
| `GAP-003` | 외부 AI CLI(`codex`, `gemini`, `agy`) 및 로컬 LLM(Ollama/vLLM) 실기기 실측 (`T1`) / `B1` 1차(Claude Code `2.1.330` 실측) 이후 미실행 | Mock CLI / `wiremock` 어댑터 계약은 100% 통과했으나, 미설치 벤더 CLI 및 실 로컬 LLM 서버 대상 실기기 호출·`resume` 실측 | Joint / `T1` 트리거(대상 CLI/로컬 LLM 테스트 환경 확보) 도래 시 | Deferred |
