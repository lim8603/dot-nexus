# REQ-088 `TASK-015` `REQ-087` R1~R6 보완 재검증

| 항목 | 내용 |
| --- | --- |
| 요청자 | 개발 세션(Antigravity, `3067272a-bc6b-4ff9-a794-1d8dcd33ba8b`) |
| 범위 | `edd0407..9b868a7`. `REQ-087` R1~R6 코드·테스트·워크플로 수정(`3e130da`), `review_2026-12-10_002.md` 처리 기록 및 검증 근거·태스크·상태 문서 갱신(`9b868a7`). |
| 렌즈 | `REQ-087` 지적 R1~R6(Critical 1 · Major 1 · Minor 4) 전수 해소 확인: Linux 비-`O_PATH` 단일 핸들 디렉터리 `fchmod`(R1), 스레드 로컬+경로 일치 테스트 훅 병렬 격리(R2), `nfr006` 부팅 복구 구조화 로그(`expired_locks=1`, `cleared_waiters=1`) 직접 단언(R3), `ci.yml` 기능 그래프 조회 실패와 `rust-embed` 부재 분리(R4), `nfr002` 파일 기반 결정론적 블라인드 게이트(R5), `release.yml` PowerShell `\A...\z` 및 Bash 개행 차단 정합(R6). |
| 기준점 | `9b868a7` |

## 확인할 경로

1. **R1 (Linux 정상 기동 비-`O_PATH` 디렉터리 `fchmod`):** `crates/nexus-core/src/infra/fs.rs` (`open_dir_file_no_link_for_chmod`, `ensure_owner_only_dir`, `r6_toctou_link_swap_is_rejected_for_dir_and_file_owner_only_helpers`).
   - Unix에서 `open_dir_nofollow`(`O_PATH`) 대신 부모 핸들의 `CapOpenOptions::new().read(true).follow(FollowSymlinks::No)`(`O_CLOEXEC | O_RDONLY | O_NOFOLLOW`, `dir_required=false`로 `O_PATH` 미사용)로 연 단일 fd에 대해 `fstat(is_dir)` → `fchmod(0o700)` → `fstat(mode & 0o077 == 0)`를 수행해 Linux 정상 신규/기존 디렉터리 기동 시 `EBADF`가 해소되고 심볼릭 링크·비디렉터리 교체 거절이 유지되는지 검토한다.
2. **R2 (링크 교체 시험 훅 병렬 테스트 격리):** `crates/nexus-core/src/infra/fs.rs` (`thread_local!`, `run_matching_hook`, `LockHookGuard`, `set_before_lock_open_hook`), `crates/nexus-core/src/infra/store.rs` (`r6_owner_lock_rejects_toctou_link_swap_before_open`).
   - 3종 테스트 훅이 전역 `Mutex`에서 스레드 로컬(`thread_local!`) + 기대 경로 일치(`expected == path`) 시에만 소비되도록 격리되고, RAII `LockHookGuard`로 정리되며, 무관한 임시 디렉터리/파일/저장소를 먼저 열어도 훅이 소비되지 않고 대상 경로에서만 발동해 `ErrPathTraversal`로 거절되는지 검토한다.
3. **R3 (부팅 복구 vs 주기 만료 구분 단언):** `crates/nexus-cli/tests/airgapped_v01_e2e.rs` (`SpawnedHub.stdout_lines`, `NO_COLOR=1`, `nfr006_forced_kill_and_restart_preserves_wal_and_clears_expired_locks_and_waiters`).
   - `nfr006` 재기동 시 `spawn_expiry_sweeper` 이전에 출력되는 `"completed SQLite boot recovery"` 구조화 로그에서 `expired_locks=1`·`cleared_waiters=1`을 직접 단언한 뒤, 기존 읽기 전용 SQLite 3종 쿼리 및 `GET /api/v1/locks` 응답 단언이 함께 유지되는지 검토한다.
4. **R4 (`ci.yml` 기능 그래프 조회 실패 구분):** `.github/workflows/ci.yml`.
   - `TREE_OUT="$(cargo tree --workspace --no-default-features --locked -e features)"` 선행 성공 검증 후 `grep -E '(^|[[:space:]])rust-embed v'`로 판정하여, Cargo 조회 실패가 `rust-embed` 부재 성공으로 오인되지 않고 조회 실패와 실제 의존성 포함 모두 CI 실패가 되는지 검토한다.
5. **R5 (`nfr002` 결정론적 블라인드 공개 게이트):** `crates/nexus-cli/tests/airgapped_v01_e2e.rs` (`nfr002_airgapped_v01_full_e2e_with_generic_adapter_and_mcp`).
   - 모의 어댑터(PowerShell/POSIX 셸 양쪽)에서 고정 지연(`1.8s`/`2s`)을 제거하고 `wt_alpha/blind_release.gate` 파일 대기 방식으로 전환해, `beta` 선완료 및 `mcp-peer` `read_thread` 워커 응답 0건(`BlindGuard`) 단언을 마친 뒤 게이트 파일을 생성해 `alpha`를 결정론적으로 해제하는지 검토한다.
6. **R6 (`release.yml` 후행 개행 차단 양 플랫폼 정합):** `.github/workflows/release.yml`.
   - PowerShell 버전 라벨 정규식이 `\A[A-Za-z0-9][A-Za-z0-9._-]{0,63}\z`로 절대 시작·끝을 강제하고, Bash에도 명시적 `\n`/`\r` 차단이 추가되어 후행 개행 입력을 두 셸 모두에서 패키징 전에 거절하는지 검토한다.
7. **문서 정합성:** `.cowork/members/sage/reviews/review_2026-12-10_002.md`, `.cowork/05_verification/verification_evidence.md`, `.cowork/04_implementation/task_registry.md`, `.cowork/06_evolution/project_state.md`.
   - `3e130da` 로컬 검증 범위와 Linux 실기동·원격 CI(`GAP-001`)·수동 환경 검증(`GAP-002`) 미확인 표기가 과장 없이 일치하는지 검토한다.

## 개발 검증

- 로컬 Windows 11 x64 (`3e130da`, 직전 전체 306/306 통과 기준 커밋 `699ab75` 대비 증분 검증):
  - `cargo fmt --all -- --check` 통과.
  - 기본 구성(`embedded-ui`) 및 `--no-default-features` 양쪽 `cargo clippy --workspace --all-targets --locked --offline -- -D warnings` 경고 0건 통과.
  - `nexus-core` `fs` 6/6, `store` 25/25 통과.
  - 기본 구성 및 `--no-default-features` 양쪽 `airgapped_v01_e2e` 각 6/6 통과 (`nfr002` 파일 게이트, `nfr006` 부팅 복구 로그+RO DB 포함).
  - `ci.yml` 기능 그래프 명령 3케이스(`--no-default-features` 0건 통과, 기본 피처 `rust-embed` 검출, 잘못된 `cargo tree` 호출 비정상 종료) 및 `release.yml` PowerShell 정규식(`v0.1.0-dryrun` 허용, 후행 `\n`/`\r\n`·`..` 거절) 로컬 평가 통과.
  - `cap-primitives 3.4.6` 소스(`oflags.rs`, `open_impl.rs`)에서 `dir_required=false` 시 `O_PATH`가 붙지 않음을 대조 확인.
- 미확인:
  - `3e130da` 기준 실제 Linux 바이너리 기동(`open_dir_file_no_link_for_chmod` `fchmod` 실실행 포함), 원격 GitHub Actions CI 6/6 동시 실행 및 `release.yml` 5타깃 드라이런(`GAP-001`, GitHub 계정 Actions 한도 차단).
  - 외부망 격리 브라우저·전 프로세스 요청 계측(`NFR-002`), LAN 원격 브라우저 CA 신뢰 로그인, 실기기 PWA, 멀티 디바이스 mDNS, 이기종 OS 혼합 연동(`GAP-002`) 및 미설치 외부 CLI 실기기 연동(`GAP-003`, `T1`).
