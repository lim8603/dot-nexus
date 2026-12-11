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
| 버전 | v1.5 (`TASK-015`, 2026-12-11) |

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
| Test Execution Evidence | Ready (Local Win Both Features + Split CI) | `test_case.md`, `crates/nexus-cli/tests/airgapped_v01_e2e.rs` | 2026-12-11 | `699ab75` 로컬 Win 양 feature 전체 306/306 + `7becf19` `fmt`/양 feature `clippy --locked --offline` 0경고·기능 그래프 `rust-embed` 0건·`fs` 6/6·`store` 25/25·양 feature `airgapped_v01_e2e` 각 7/7(루프백 종단 6종 + 모의 어댑터 회귀 1종, `RUST_LOG=warn` `nfr006` 1/1 포함) 통과; 원격 CI 6개 잡 과거 개별 통과(`491f134`, `79e70f0`) |
| NFR Evidence | Partial | `test_strategy.md`, `EV-003`, `EV-004`, `EV-005` | 2026-12-11 | `NFR-001`/`003`/`005`(자동화+`491f134` Linux `nobody` `EACCES`) 완료; `NFR-006`은 `7becf19` Win 부팅 복구 로그+RO DB 직접 확인 및 과거 `491f134` Linux CI 기본 복구 통과(수정본 Linux 실기동 미확인); `NFR-002` 격리망 브라우저·전 프로세스 요청 계측 및 `NFR-004` 이기종 혼합 연동은 `GAP-002`, `7becf19` 원격 CI 6/6(Linux 실기동 포함)·5타깃 드라이런은 `GAP-001` |
| Release Readiness Evidence | Partial | `.github/workflows/ci.yml`, `.github/workflows/release.yml`, `quality_gate.md` | 2026-12-11 | `release.yml` 수동 태그 게시 차단·버전 라벨 환경변수 전달·`-cnotmatch`/`LC_ALL=C` ASCII 일치(`7becf19`) 및 11케이스 로컬 교차 검증·`REQ-089` 코드 사인오프 완료; `GAP-001`/`GAP-002` 해소(또는 예외 결정) 대기 |

---

## Evidence Index

| EV ID | 유형 | 검증 대상 / 범위 | 판정 | 관련 Gate | 원본 근거 위치 | 마지막 갱신일 | 대상 revision / 환경 / 실행자 |
|-------|------|------------------|------|-----------|----------------|---------------|-------------------------------|
| `EV-001` | Unit / Integration / Review | `TASK-001`~`TASK-014` 전 크레이트 단위·통합 테스트 및 `Sage` 독립 리뷰(`REQ-012`~`REQ-085`) + `TASK-015` / `REQ-086`~`REQ-089` 보완·사인오프(TLS 락 순서·Unix `O_DIRECTORY \| O_NONBLOCK` 비-`O_PATH` `fchmod`·스레드 로컬 경로 일치 훅·`--no-default-features` `rust-embed` 0건·부팅 복구 `RUST_LOG=info` 로그+RO DB 단언·블라인드 게이트 실패 종료 및 스레드 매칭) 회귀 | Pass | Gate 4 | `crates/*/tests/*.rs`, `.cowork/members/sage/reviews/review_2026-12-11_002.md` | 2026-12-11 | `699ab75` 양 feature 전체 306/306 + `3e130da` 증분 검증 + **`7becf19`** `fmt`/양 feature `clippy --locked --offline` 0경고 · `fs` 6/6 · `store` 25/25 · 양 feature `airgapped_v01_e2e` 각 7/7(루프백 종단 6종 + 모의 어댑터 회귀 1종) · `RUST_LOG=warn` `nfr006` 1/1 · `REQ-089` 통과 권고 0/0/1 (Windows 11 x64, AI; Linux/macOS 실기동·FIFO 실행은 `GAP-001` 미확인) |
| `EV-002` | Unit / Build | 내장 Web UI(`web/`) 타입 검사, Vitest 46/46(보안·동기화·조율 패널·`SCR-004`·`SCR-005`/오프라인 SW), `web/dist/` 번들(JS 56.21 kB gzip, 정적 리터럴 스캔 외부 URL 0건) | Pass | Gate 4 / Gate 5 | `web/src/lib/__tests__/*.test.ts`, `web/dist/*`, CI Run `48535309179` | 2026-12-10 | `491f134` (`web/`은 `84f1828` 이후 무변경); Windows 11 x64(Node `v26.13.1`) + GitHub Actions `ubuntu-latest` CI; AI / CI |
| `EV-003` | E2E / Security / NFR | `airgapped_v01_e2e.rs` 전체 7종 — **실제 단일 바이너리 `dot-nexus` 루프백 종단 6종** (`NFR-001` `<10s` 기동·정적 자산 외부 URL 0건·`--no-default-features` `GET /` 404 JSON, `NFR-002` `hub`+`agent`+`mcp`+결정론적 게이트 블라인드 공개 전 비가시성[`thread_id`·`result_message_seq_id` 매칭]+핸드오프, `NFR-003` 24 동시 워커, `NFR-005` 자동 TLS `export-ca` CA 신뢰 HTTPS/WSS `snapshot.init`·Tier 2 ACL, `NFR-006` 종료 전 락/대기자 확인 + 강제 `kill` 후 `RUST_LOG=info` 고정 부팅 복구 로그+RO DB `locks=0`/`lock_waiters=0`/`expired` 직접 단언, `REQ-086 R1` 비루프백 2차 기동 TLS 미변경 및 최초 동시 기동 CA 일관성) + **모의 어댑터 회귀 1종** (`REQ-088 R2` PowerShell·POSIX 모의 스크립트 게이트 미존재 실패/정상 해제 단독 실행). 단, `NFR-002` 전체 기준 중 격리망 브라우저·전 프로세스 외부 요청 계측은 미확인(`GAP-002`) | Partial | Gate 4 / Gate 5 | `crates/nexus-cli/tests/airgapped_v01_e2e.rs`, CI Run `48535309179` & `48532932721` | 2026-12-11 | **`7becf19`** Win 11 x64 양 feature 각 7/7(루프백 종단 6종 + 모의 어댑터 회귀 1종) Pass + 상위 `RUST_LOG=warn` `nfr006` 1/1 Pass (AI; 직전 `3e130da` 양 feature 6/6, `699ab75` 양 feature 6/6); 과거 원격 CI 5종은 `491f134` Linux x64·macOS `aarch64` 및 `79e70f0` Win CI 통과 (단, 과거 원격 CI의 `--no-default-features` 잡은 `dev-dependencies` 통합으로 `embedded-ui`가 활성 상태였음 — `REQ-086 R4` 정정) |
| `EV-004` | Performance / NFR | 릴리즈 단일 바이너리 크기(`23.47 MB`), 콜드 부팅 + `/api/v1/health`(`589 ms` `<= 10s`), 온라인 유휴 `dot-nexus agent` 메모리 — Win 11 x64 WorkingSet `11.45 MB` / Private `2.11 MB` (`<= 20 MB`, 유휴 허브 WorkingSet `15.39 MB` / Private `3.80 MB`), Linux CI `ubuntu-latest` `/proc/<pid>/status` `VmRSS: 10,704 KiB` (`~10.45 MiB <= 20,480 KiB`) | Pass | Gate 5 | `cargo build --release --locked --bin dot-nexus` 실측, `.github/workflows/ci.yml` (`48535309179`) | 2026-12-10 | Win 실측 `7d6aa43` (Windows 11 x64 release, AI); Linux 실측 `491f134` (`ubuntu-latest` CI `48535309179`, CI) |
| `EV-005` | CI / Release (`T3`) | 크로스 플랫폼 GitHub Actions CI(`.github/workflows/ci.yml`) 및 5타깃 릴리즈 워크플로(`.github/workflows/release.yml`): 과거 실행 `48535309179`(`491f134`)에서 5/6 잡 통과(`Web UI`, `Format & Clippy`, `Cross-Build Linux arm64`, `Test (macOS arm64 + x64 cross (T3))`, `Test (Linux x64)` [POSIX `0700`/`0600`·`sudo -u nobody` `Permission denied`·`VmRSS 10,704 KiB`]), `48532932721`(`79e70f0`)에서 `Test (Windows x64)` 통과(단, 두 과거 CI의 `--no-default-features` 잡은 `dev-dependencies` 통합으로 `embedded-ui`가 활성 상태였음을 정정), `48519198914`(`fbc36e3`)에서 `release.yml` 3/5 타깃(`Win x64`/`Linux x64`/`Linux arm64`) 패키징·스모크 통과. 이후 `699ab75`→`3e130da`→**`7becf19`**에서 수동 태그 게시 차단·`ci.yml` 기능 그래프 조회 실패 구분·버전 라벨 `-cnotmatch`/`LC_ALL=C` ASCII 통일을 반영하고 로컬 기능 그래프 0건 및 PowerShell/Git Bash 11케이스 교차 검증 통과. **미확인:** **`7becf19`** 기준 원격 CI 6/6 동시 실행(Unix `O_DIRECTORY \| O_NONBLOCK` `fchmod`·`mkfifo` 실실행 포함) 및 `release.yml` 5타깃 드라이런(`GAP-001`, GitHub Actions 한도 차단), 이기종 OS 혼합 연동(`GAP-002`) | Partial | Gate 5 | `.github/workflows/ci.yml`, `.github/workflows/release.yml`, Runs `48535309179`, `48532932721`, `48519198914`, `48538114890` | 2026-12-11 | 과거 원격 CI 통과(`491f134`/`79e70f0`/`fbc36e3`) + **`7becf19`** 로컬 기능 그래프·11케이스 라벨 교차 검증 + 원격 한도 차단(`GAP-001`); CI / AI |

---

## Gate 판정 메모

| Gate | 판정 상태 | 핵심 EV ID | 요약 | 비고 |
|------|-----------|------------|------|------|
| Gate 4 (`MS-1`~`MS-4` Implementation → Verification) | Partial | `EV-001`, `EV-002`, `EV-003` | `699ab75` 양 feature 전체 306/306 + `7becf19` `REQ-089` 독립 리뷰 **통과 권고(0/0/1 · 기준점 `bdbe9fc` 전진)** 수락 및 Minor R1 문서 표기 정정 완료(`fmt`/양 feature `clippy` 0경고, `fs` 6/6, `store` 25/25, 양 feature `airgapped_v01_e2e` 각 7/7[루프백 종단 6종 + 모의 어댑터 회귀 1종], `RUST_LOG=warn` `nfr006` 1/1). Linux `O_DIRECTORY \| O_NONBLOCK` `fchmod`·`mkfifo` 실기동(`GAP-001`) 확인 후 `Ready` 전환 | F-11 소비자 점검: `open_dir_file_no_link_for_chmod`(`O_DIRECTORY \| O_NONBLOCK`, 비-`O_PATH`)·`restrict_owner_only_file`(`O_NONBLOCK`)·블라인드 게이트 타임아웃 실패 종료+`thread_id` 매칭·`RUST_LOG=info` 고정 반영 및 코드 사인오프 완료 |
| Gate 5 (`v0.1` Verification → Release) | Blocked | `EV-002`, `EV-003`, `EV-004`, `EV-005` | `REQ-089` 코드 사인오프 완료 + `GAP-001`(`7becf19` 원격 CI 6/6 동시 실행·Linux `O_DIRECTORY \| O_NONBLOCK` `fchmod`·`mkfifo` 실기동·통합 macOS `release.yml` 5타깃 드라이런 — GitHub Actions 한도 차단) + `GAP-002`(외부망 격리 브라우저·전 프로세스 요청 계측, LAN 원격 브라우저 CA 신뢰, 실기기 PWA, 멀티 디바이스 mDNS, 이기종 OS 혼합 연동 — Human 수행 또는 예외 승인 필요) | 영문 공식 산출물(`README.md` 초안 작성 완료, `docs/` 나머지 산출물은 `MS-6` `TASK-021` `v0.3` 예정 범위) |

---

## Open Evidence Gaps

| ID | 항목 / 마지막 검증 revision | 미검증 범위 | 담당 / 재실행 시점·조건 | 상태 |
|----|-----------------------------|-------------|-------------------------|------|
| `GAP-001` | `7becf19` 단일 커밋 원격 CI 6/6 동시 실행(Linux `O_DIRECTORY \| O_NONBLOCK` 비-`O_PATH` `fchmod`·`mkfifo` 실기동 및 진짜 `--no-default-features` CI 포함) 및 `release.yml` 5타깃 드라이런 (`T3`, `NFR-004`) / 과거 개별 통과(`491f134` 5/6, `79e70f0` Win, `fbc36e3` Release 3/5), `d013537` 원격 차단(`48538114890`) | 과거 원격 6개 CI 잡 각각의 통과와 `release.yml` 3/5 타깃은 실측 확보했으나, `7becf19` 기준 원격 CI 6/6 동시 통과(Linux `open_dir_file_no_link_for_chmod` `O_DIRECTORY \| O_NONBLOCK` `fchmod`·`mkfifo` 실기동 및 수정된 `--no-default-features` CI 포함)와 `release.yml` 5타깃 드라이런은 GitHub 계정 Actions 한도/결제 제한(`spending limit`) 차단으로 미확인 | Joint / GitHub `Billing & plans` 한도 복구 또는 Linux 장비/태그 푸시 시 재실행 | Open |
| `GAP-002` | 외부망 격리 브라우저·전 프로세스 요청 계측(`NFR-002`) · LAN 원격 브라우저 수동 CA 신뢰 로그인(`REQ-003 R9`) · 실기기 모바일 PWA 설치 · 멀티 디바이스 mDNS · 이기종 OS 혼합 연동(`NFR-004`) / 미실행 | 루프백 실제 바이너리 E2E(`EV-003`)·정적 번들 스캔(`EV-002`)·3 OS 개별 CI(`EV-005`)는 확인했으나, 실제 외부망 차단(방화벽/네트워크 네임스페이스) 환경에서 브라우저와 허브/데몬/MCP 전 프로세스의 외부 DNS·연결 시도 0건 계측, OS 인증서 저장소 CA 등록 후 브라우저 로그인, 모바일 실기기 PWA 설치, 실제 LAN 멀티 디바이스 mDNS 탐색, Windows/Linux/macOS 장비 간 이기종 혼합 연동은 미실측 | Human / `v0.1` 실사용 스모크 시 확인 (또는 Human 명시적 예외 승인 후 후속 보완) | Open |
| `GAP-003` | 외부 AI CLI(`codex`, `gemini`, `agy`) 및 로컬 LLM(Ollama/vLLM) 실기기 실측 (`T1`) / `B1` 1차(Claude Code `2.1.330` 실측) 이후 미실행 | Mock CLI / `wiremock` 어댑터 계약은 100% 통과했으나, 미설치 벤더 CLI 및 실 로컬 LLM 서버 대상 실기기 호출·`resume` 실측 | Joint / `T1` 트리거(대상 CLI/로컬 LLM 테스트 환경 확보) 도래 시 | Deferred |
