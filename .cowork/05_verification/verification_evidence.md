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
| 버전 | v1.7 (`TASK-015` Done · `v0.1.0` Pre-release, 2026-12-11) |

---

## 운영 원칙

- 증거의 유효 범위는 **대상 commit/빌드 · 실행일 · 환경/구성 · 시나리오**로 명시하고, 실행 주체(AI / Human / CI)를 구분한다.
- 로컬 Windows Pass를 Linux/macOS CI나 실기기 수동 검증의 Pass로 확장하지 않는다. 미실행·미검증 범위는 반드시 `Open Evidence Gaps`에 남긴다.
- Gate 4/5 판정은 대상 revision과 필수 시나리오가 일치하는 유효 근거로만 판단한다.

---

## 근거 영역 요약

| 영역 | 최근 상태 | 주요 근거 문서 | 마지막 갱신일 | 비고 |
|------|-----------|----------------|---------------|------|
| Review Evidence | Ready (Code Sign-off) | `04_implementation/review_checklist.md`, `.cowork/members/sage/reviews/review_2026-12-11_002.md` | 2026-12-11 | `TASK-001`~`014` (`REQ-012`~`085`) 전수 사인오프; `TASK-015` **`REQ-089` 통과 권고(0/0/1 · 기준점 `bdbe9fc` 전진)** 수락 및 Minor R1 문서 표기 즉시 정정 완료 |
| Test Execution Evidence | Ready (3 OS CI 6/6 + Local Both Features) | `test_case.md`, `crates/nexus-cli/tests/airgapped_v01_e2e.rs`, CI Run `48772406175` | 2026-12-11 | `e86c7dc`(코드 `7becf19`) Public 전환 후 원격 **CI 6/6 동시 통과(`48772406175`)**: Win/Linux/macOS 양 feature(`--no-default-features` `rust-embed` 0건 검증 포함) 전체 테스트·Linux `O_DIRECTORY \| O_NONBLOCK` `fchmod`+`mkfifo`·Linux `arm64` & macOS `x64` 교차 빌드·Web UI 46/46 전원 통과 (`GAP-001` 해소) |
| NFR Evidence | Partial (`GAP-002` Only) | `test_strategy.md`, `EV-003`, `EV-004`, `EV-005` | 2026-12-11 | `e86c7dc` 기준 Win+Linux+macOS `NFR-001`/`003`(Linux `VmRSS 10,460 KiB`)/`005`(POSIX `0700`/`0600`+`nobody` `Permission denied`)/`006`(부팅 복구 로그+RO DB 직접 확인) 완료; `NFR-002` 격리망 브라우저·전 프로세스 요청 계측 및 `NFR-004` 이기종 혼합 연동만 `GAP-002` 잔존 |
| Release Readiness Evidence | Approved with Exception (`v0.1.0` Pre-release) | `.github/workflows/ci.yml`, `.github/workflows/release.yml`, Run `48772535921` | 2026-12-11 | `e86c7dc` `release.yml` 5타깃 드라이런(`48772535921`) **5/5 타깃 + `SHA256SUMS.txt` 통과**(`T3`·`GAP-001` 해소) · `v0.*` 자동 `--prerelease` 반영 · Human `GAP-002` 조건부 예외 승인(`DEC-021`)으로 `v0.1.0` Pre-release 태그 발행 |

---

## Evidence Index

| EV ID | 유형 | 검증 대상 / 범위 | 판정 | 관련 Gate | 원본 근거 위치 | 마지막 갱신일 | 대상 revision / 환경 / 실행자 |
|-------|------|------------------|------|-----------|----------------|---------------|-------------------------------|
| `EV-001` | Unit / Integration / Review | `TASK-001`~`TASK-014` 전 크레이트 단위·통합 테스트 및 `Sage` 독립 리뷰(`REQ-012`~`REQ-085`) + `TASK-015` / `REQ-086`~`REQ-089` 보완·사인오프(TLS 락 순서·Unix `O_DIRECTORY \| O_NONBLOCK` 비-`O_PATH` `fchmod`+`mkfifo`·스레드 로컬 경로 일치 훅·`--no-default-features` `rust-embed` 0건·부팅 복구 `RUST_LOG=info` 로그+RO DB 단언·블라인드 게이트 실패 종료 및 스레드 매칭) 회귀 | Pass | Gate 4 | `crates/*/tests/*.rs`, `.cowork/members/sage/reviews/review_2026-12-11_002.md`, CI Run `48772406175` | 2026-12-11 | `e86c7dc`(코드 `7becf19`) 원격 CI `48772406175` **6/6 통과**(Win x64 · Linux x64 · macOS arm64 양 feature 전체 테스트 + `fmt`/양 feature `clippy` 0경고 + `--no-default-features` `rust-embed` 0건 + Linux `O_DIRECTORY \| O_NONBLOCK` `fchmod`/`mkfifo` 실실행) + `REQ-089` 통과 권고 0/0/1; CI / AI |
| `EV-002` | Unit / Build | 내장 Web UI(`web/`) 타입 검사, Vitest 46/46(보안·동기화·조율 패널·`SCR-004`·`SCR-005`/오프라인 SW), `web/dist/` 번들(JS 56.21 kB gzip, 정적 리터럴 스캔 외부 URL 0건) | Pass | Gate 4 / Gate 5 | `web/src/lib/__tests__/*.test.ts`, `web/dist/*`, CI Run `48772406175` | 2026-12-11 | `e86c7dc` (`web/`은 `84f1828` 이후 무변경); GitHub Actions `ubuntu-latest` CI `48772406175`(16s Pass) + Win 11 x64; CI / AI |
| `EV-003` | E2E / Security / NFR | `airgapped_v01_e2e.rs` 전체 7종 — **실제 단일 바이너리 `dot-nexus` 루프백 종단 6종** (`NFR-001` `<10s` 기동·정적 자산 외부 URL 0건·`--no-default-features` `GET /` 404 JSON, `NFR-002` `hub`+`agent`+`mcp`+결정론적 게이트 블라인드 공개 전 비가시성[`thread_id`·`result_message_seq_id` 매칭]+핸드오프, `NFR-003` 24 동시 워커, `NFR-005` 자동 TLS `export-ca` CA 신뢰 HTTPS/WSS `snapshot.init`·Tier 2 ACL, `NFR-006` 종료 전 락/대기자 확인 + 강제 `kill` 후 `RUST_LOG=info` 고정 부팅 복구 로그+RO DB `locks=0`/`lock_waiters=0`/`expired` 직접 단언, `REQ-086 R1` 비루프백 2차 기동 TLS 미변경 및 최초 동시 기동 CA 일관성) + **모의 어댑터 회귀 1종** (`REQ-088 R2` PowerShell·POSIX 모의 스크립트 게이트 미존재 실패/정상 해제 단독 실행). 단, `NFR-002` 전체 기준 중 격리망 브라우저·전 프로세스 외부 요청 계측은 미확인(`GAP-002`) | Partial | Gate 4 / Gate 5 | `crates/nexus-cli/tests/airgapped_v01_e2e.rs`, CI Run `48772406175` | 2026-12-11 | **`e86c7dc`(코드 `7becf19`)** GitHub Actions `48772406175` **Win x64 · Linux x64 · macOS arm64 3 OS 양 feature 각 7/7 Pass** (루프백 종단 6종 + 모의 어댑터 회귀 1종) + Win 로컬 `RUST_LOG=warn` `nfr006` 1/1 Pass; CI / AI |
| `EV-004` | Performance / NFR | 릴리즈 단일 바이너리 크기(`23.47 MB`), 콜드 부팅 + `/api/v1/health`(`589 ms` `<= 10s`), 온라인 유휴 `dot-nexus agent` 메모리 — Win 11 x64 WorkingSet `11.45 MB` / Private `2.11 MB` (`<= 20 MB`, 유휴 허브 WorkingSet `15.39 MB` / Private `3.80 MB`), Linux CI `ubuntu-latest` `/proc/<pid>/status` `VmRSS: 10,460 KiB` (`~10.21 MiB <= 20,480 KiB`) | Pass | Gate 5 | `cargo build --release --locked --bin dot-nexus` 실측, `.github/workflows/ci.yml` (`48772406175`) | 2026-12-11 | Win 실측 `7d6aa43` (Windows 11 x64 release, AI); Linux 최신 실측 **`e86c7dc`** (`ubuntu-latest` CI `48772406175` job `149939634732`: `VmRSS 10,460 KiB`, CI) |
| `EV-005` | CI / Release (`T3`) | 크로스 플랫폼 GitHub Actions CI(`.github/workflows/ci.yml`) 및 5타깃 릴리즈 워크플로(`.github/workflows/release.yml`): Public 전환 후 **`48772406175`(`e86c7dc`)에서 CI 6/6 잡 전원 통과**(`Web UI` 16s · `Format & Clippy` 54s [`--no-default-features` `rust-embed` 0건 검증] · `Cross-Build Linux arm64` 1m52s · `Test Linux x64` 4m44s [POSIX `0700`/`0600`·`nobody` `Permission denied`·`VmRSS 10,460 KiB`·`mkfifo` 회귀] · `Test Windows x64` 10m35s · `Test macOS arm64 + x64 cross (T3)` 7m44s; 초회 macOS `mcp_cli_stdio_e2e` `+120ms` 경계 1회 재실행으로 통과) 및 **`48772535921`(`e86c7dc`, `v0.1.0-dryrun`)에서 `release.yml` 5/5 타깃(`Win x64` · `Linux x64` · `Linux arm64` · `macOS arm64` · `macOS x64`) 패키징·스모크 + `SHA256SUMS.txt` 생성 전원 통과** 및 수동 게시 잡 스킵 확인 (`GAP-001`·`T3` 완전 해소). **미확인:** 이기종 OS 혼합 연동(`GAP-002`) | Partial (`GAP-002` Only) | Gate 5 | `.github/workflows/ci.yml`, `.github/workflows/release.yml`, Runs `48772406175`, `48772535921` | 2026-12-11 | **`e86c7dc`** Public 원격 CI 6/6 + Release 5타깃 드라이런 전원 통과(`48772406175`, `48772535921`); CI |

---

## Gate 판정 메모

| Gate | 판정 상태 | 핵심 EV ID | 요약 | 비고 |
|------|-----------|------------|------|------|
| Gate 4 (`MS-1`~`MS-4` Implementation → Verification) | Ready | `EV-001`, `EV-002`, `EV-003` | **`e86c7dc`(코드 `7becf19`) 기준 `REQ-089` 독립 리뷰 사인오프(0/0/1) + 원격 CI 6/6(`48772406175`) 3 OS 양 feature 전원 통과**(Linux `O_DIRECTORY \| O_NONBLOCK` `fchmod`·`mkfifo` 실기동 포함) 달성 — Gate 4 충족(`Ready`) | F-11 소비자 점검 및 3 OS 원격 자동화 검증 완료 |
| Gate 5 (`v0.1` Verification → Release) | Approved with Exception (`DEC-021`) | `EV-002`, `EV-003`, `EV-004`, `EV-005` | `REQ-089` 사인오프 + `GAP-001`·`T3` 완전 해소(CI 6/6 `48772406175` + Release 5타깃 드라이런 `48772535921` 전원 통과). `GAP-002` 수동 환경 스모크는 `v0.1.0` Pre-release 배포 후 실사용 스모크 보완 조건으로 Human 예외 승인(`DEC-021`) — `TASK-015`·`MS-4` `Done` 마감 및 `v0.1.0` Pre-release 발행 | 영문 `README.md` 공개 완료; `docs/` 나머지 산출물은 `MS-6` `TASK-021`(`v0.3`) 예정 범위 |

---

## Open Evidence Gaps

| ID | 항목 / 마지막 검증 revision | 미검증 범위 | 담당 / 재실행 시점·조건 | 상태 |
|----|-----------------------------|-------------|-------------------------|------|
| `GAP-001` | **[해소 — 2026-12-11]** `e86c7dc`(코드 `7becf19`) Public 전환 후 원격 CI 6/6(`48772406175`) 및 `release.yml` 5타깃 드라이런(`48772535921`, `v0.1.0-dryrun`) 전원 통과 (`T3`, `NFR-004`) | 없음 — Linux `O_DIRECTORY \| O_NONBLOCK` `fchmod`·`mkfifo`·`nobody` `EACCES`·`VmRSS 10,460 KiB`, Win/Linux/macOS 양 feature(`rust-embed` 0건 포함), 5타깃 패키징+`SHA256SUMS.txt` 모두 실측 완료 | 해소 완료 | Closed |
| `GAP-002` | 외부망 격리 브라우저·전 프로세스 요청 계측(`NFR-002`) · LAN 원격 브라우저 수동 CA 신뢰 로그인(`REQ-003 R9`) · 실기기 모바일 PWA 설치 · 멀티 디바이스 mDNS · 이기종 OS 혼합 연동(`NFR-004`) / `v0.1.0` Pre-release 조건부 예외 승인(`DEC-021`) | 루프백 실제 바이너리 E2E(`EV-003`)·정적 번들 스캔(`EV-002`)·3 OS CI 6/6(`EV-005`)는 통과했으며, 실제 외부망 차단(방화벽/네트워크 네임스페이스) 환경 계측·OS 인증서 저장소 CA 등록 로그인·모바일 실기기 PWA·LAN 멀티 디바이스 mDNS·이기종 OS 혼합 연동은 `v0.1.0` Pre-release 실사용 스모크에서 후속 확인 | Human / `v0.1.0` Pre-release 실사용 스모크 후속 검증 (`DEC-021`) | Accepted Exception |
| `GAP-003` | 외부 AI CLI(`codex`, `gemini`, `agy`) 및 로컬 LLM(Ollama/vLLM) 실기기 실측 (`T1`) / `B1` 1차(Claude Code `2.1.330` 실측) 이후 미실행 | Mock CLI / `wiremock` 어댑터 계약은 100% 통과했으나, 미설치 벤더 CLI 및 실 로컬 LLM 서버 대상 실기기 호출·`resume` 실측 | Joint / `T1` 트리거(대상 CLI/로컬 LLM 테스트 환경 확보) 도래 시 | Deferred |
