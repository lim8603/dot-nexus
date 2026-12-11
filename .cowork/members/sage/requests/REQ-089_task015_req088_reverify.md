# REQ-089 `TASK-015` `REQ-088` R1~R5 보완 재검증

| 항목 | 내용 |
| --- | --- |
| 요청자 | 개발 세션(Antigravity, `3067272a-bc6b-4ff9-a794-1d8dcd33ba8b`) |
| 범위 | `9b868a7..bdbe9fc`. `REQ-088` R1~R4 코드·테스트·워크플로 수정(`7becf19`), `review_2026-12-11_001.md` 처리 기록 및 R5 검증 근거·태스크·상태 문서 정렬(`bdbe9fc`). |
| 렌즈 | `REQ-088` 조건부 보류 지적 R1~R5(Major 1 · Minor 4) 전수 해소 확인: Unix 디렉터리 열기 `O_DIRECTORY \| O_NONBLOCK` 커널 유형 강제 및 비-`O_PATH` `fchmod` 유지(R1), 블라인드 모의 어댑터 타임아웃 실패 종료 및 `beta` 스레드·결과 메시지 매칭(R2), `spawn_hub_cli` `RUST_LOG=info` 고정(R3), `release.yml` Windows `-cnotmatch` 및 Bash `LC_ALL=C` ASCII 허용 집합 일치(R4), `verification_evidence.md` 전 행 커밋·리뷰 요청 번호 정합(R5). |
| 기준점 | `bdbe9fc` |

## 확인할 경로

1. **R1 (Unix 디렉터리 `O_DIRECTORY | O_NONBLOCK` 비블로킹 커널 유형 강제):** `Cargo.toml`, `Cargo.lock`, `crates/nexus-core/Cargo.toml`, `crates/nexus-core/src/infra/fs.rs` (`open_dir_file_no_link_for_chmod`, `ensure_owner_only_dir`, `restrict_owner_only_file`, `r6_toctou_link_swap_is_rejected_for_dir_and_file_owner_only_helpers`).
   - Unix `open_dir_file_no_link_for_chmod`가 `nonblock(true).custom_flags(libc::O_DIRECTORY)`로 `O_CLOEXEC | O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_DIRECTORY`(비-`O_PATH`)를 사용해 커널 열기 단계에서 FIFO/비디렉터리를 블로킹 없이 즉시 거절하면서 정상 디렉터리에 `fstat`/`fchmod`를 적용하는지 검토한다.
   - 같은 증상 방어 차원의 Unix `restrict_owner_only_file` `nonblock(true)` 추가와, 일반 파일 및 `mkfifo` FIFO의 2초 제한 비블로킹 거절 회귀 테스트, `Cargo.lock` 기존 `libc 0.2.191` 재사용 정합을 검토한다.
2. **R2 (블라인드 모의 어댑터 타임아웃 실패 종료 및 `beta` 스레드 매칭):** `crates/nexus-cli/tests/airgapped_v01_e2e.rs` (`MOCK_GENERIC_AGENT_PS1`, `MOCK_GENERIC_AGENT_SH`, `nfr002_airgapped_v01_full_e2e_with_generic_adapter_and_mcp`, `r2_blind_gate_mock_adapter_fails_on_timeout_and_succeeds_when_released`).
   - PowerShell·POSIX 모의 어댑터 양쪽이 기한까지 `blind_release.gate`가 없으면 정상 응답 대신 `stderr`에 `blind_release.gate timeout` 출력 후 `exit 1`로 실패하는지, `nfr002`의 `beta` 완료 판정이 `thread_id == Some(thread_id)` 및 `result_message_seq_id.is_some()`을 확인하는지, 게이트 미존재 실패/정상 해제 회귀가 양 어댑터를 검증하는지 검토한다.
3. **R3 (`spawn_hub_cli` `RUST_LOG=info` 고정):** `crates/nexus-cli/tests/airgapped_v01_e2e.rs` (`spawn_hub_cli`).
   - 자식 허브 프로세스에 `.env("RUST_LOG", "info")`가 명시되어 상위 셸의 `RUST_LOG=warn` 등이 `completed SQLite boot recovery` INFO 로그를 숨기지 못하는지 검토한다.
4. **R4 (`release.yml` Windows/Bash 버전 라벨 ASCII 집합 일치):** `.github/workflows/release.yml`.
   - Windows 스텝이 대소문자 구분 `-cnotmatch '\A[A-Za-z0-9][A-Za-z0-9._-]{0,63}\z'`를 사용하고, POSIX Bash 스텝이 `export LC_ALL=C`로 로캘을 고정해 `vK`(U+212A)·`vİ`(U+0130)·개행·`..`·길이 경계 판정이 양 셸에서 일치하는지 검토한다.
5. **R5 (검증 근거 커밋·리뷰 요청 번호 전수 정합):** `.cowork/05_verification/verification_evidence.md`, `.cowork/members/sage/reviews/review_2026-12-11_001.md`, `.cowork/04_implementation/task_registry.md`, `.cowork/06_evolution/project_state.md`.
   - `verification_evidence.md` `v1.4`의 근거 요약 4행·`EV-001`·`EV-003`·`EV-005`·Gate 4/5·`GAP-001`이 최신 수정 커밋 `7becf19`과 `REQ-089`로 일치하고 과거 실행(`699ab75`, `3e130da`, `491f134`, `79e70f0`, `fbc36e3`)과 미확인 범위가 정확히 구분되어 있는지 검토한다.

## 개발 검증

- 로컬 Windows 11 x64 (`7becf19`, 직전 전체 306/306 기준 `699ab75` 대비 증분 검증):
  - `cargo fmt --all -- --check` 및 `git diff --check` 통과.
  - 기본 구성(`embedded-ui`) 및 `--no-default-features` 양쪽 `cargo clippy --workspace --all-targets --locked --offline -- -D warnings` 경고 0건 통과.
  - `cargo tree --workspace --no-default-features --locked --offline -e features`에서 `rust-embed` 0건 확인.
  - `nexus-core` `infra::fs::tests` **6/6**, `infra::store::tests` **25/25** 통과.
  - 기본 구성 및 `--no-default-features` 양쪽 `airgapped_v01_e2e` 각 **7/7** 통과(PowerShell + 로컬 `C:\Program Files\Git\bin\sh.exe` POSIX 스크립트 양쪽 게이트 미존재 실패/정상 해제 회귀 실실행 포함).
  - 상위 셸 `$env:RUST_LOG = "warn"` 상태에서 `nfr006` **1/1** 통과 실측.
  - PowerShell 5.1 vs Git Bash(`LC_ALL=C`) 버전 라벨 11케이스(정상 ASCII 3건, 64/65자 경계, 빈 값, `..`, LF, CRLF, `vK`, `vİ`, `/`) **11/11** 완전 일치 실측.
  - `cap-primitives 3.4.6`(`oflags.rs`, `open_impl.rs`) 및 `rustix 1.1.6`(`linux_raw`/`libc` `OFlags::DIRECTORY`·`OFlags::NONBLOCK`) 소스 대조 확인.
- 미확인:
  - `7becf19` 기준 실제 Linux/macOS 바이너리 기동(`open_dir_file_no_link_for_chmod` `O_DIRECTORY | O_NONBLOCK` `fchmod` 및 `mkfifo` 회귀 실실행 포함), 원격 GitHub Actions CI 6/6 동시 실행 및 `release.yml` 5타깃 드라이런(`GAP-001`, GitHub 계정 Actions 한도 차단).
  - 외부망 격리 브라우저·전 프로세스 요청 계측(`NFR-002`), LAN 원격 브라우저 CA 신뢰 로그인, 실기기 PWA, 멀티 디바이스 mDNS, 이기종 OS 혼합 연동(`GAP-002`) 및 미설치 외부 CLI 실기기 연동(`GAP-003`, `T1`).
