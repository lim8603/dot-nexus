# REQ-087 `TASK-015` `REQ-086` R1~R7 보완 재검증

| 항목 | 내용 |
| --- | --- |
| 요청자 | 개발 세션(Antigravity, `ed4c96da-1bb8-416b-9dbe-af15f61b91f2`) |
| 범위 | `57f1ff1..edd0407`. `REQ-086` R1~R7 코드·테스트·워크플로 수정(`699ab75`), `review_2026-12-10_001.md` 처리 기록 및 검증·상태 문서 정정(`edd0407`). |
| 렌즈 | `REQ-086` 지적 R1~R7(Major 6 · Minor 1) 전수 해소 확인: CLI `.nexus.lock` 우선 획득 후 자동 TLS 준비(R1), `release.yml` 수동 태그 게시 차단(R2) 및 버전 라벨 환경 변수 전달·검증(R7), `NFR-002`/`004` 검증 범위 정정 및 블라인드 공개 전 비가시성 단언(R3), `--no-default-features` 기능 그래프 `rust-embed` 0건 분리 및 `GET /` 404 계약(R4), 강제 종료 직전 확인 + 재기동 직후 읽기 전용 DB 부팅 복구 직접 단언(R5), Unix/Windows 링크 비추적 단일 핸들 권한·소유권 락 및 TOCTOU 교체 거절 회귀(R6). |
| 기준점 | `edd0407` |

## 확인할 경로

1. **R1 (소유권 락 후 자동 TLS 초기화·갱신):** `crates/nexus-cli/src/main.rs` (`run_hub_server`), `crates/nexus-cli/tests/airgapped_v01_e2e.rs` (`r1_non_loopback_second_hub_does_not_mutate_tls_and_concurrent_first_boot_produces_consistent_ca`).
   - `HubStore::open_file`이 `prepare_tls_runtime`보다 먼저 호출되어, 점유 중인 루프백 데이터 디렉터리에 2차 비루프백 기동 시 `.nexus/tls`가 생성/변경되지 않고, 최초 비루프백 2대 동시 경합에서도 단일 승자만 TLS를 초기화해 재시작 후 `export-ca` 기반 HTTPS/WSS `snapshot.init` 로그인이 성공하는지 검토한다.
2. **R2 & R7 (`release.yml` 수동 태그 게시 차단 및 버전 라벨 안전화):** `.github/workflows/release.yml`.
   - `checksums`(`contents: read`)과 `publish-release`(`needs: checksums`, `if: github.event_name == 'push' && startsWith(github.ref, 'refs/tags/v')`, `contents: write`) 잡 분리로 `workflow_dispatch`의 태그 대상 실행이 릴리즈 게시에 진입할 수 없는지 검토한다.
   - Bash/PowerShell 패키징 스텝에서 `${{ inputs.version_label }}`·`${{ matrix.* }}` 직접 삽입이 제거되고 `env:` 전달 + 단일 안전 파일명 정규식(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`, `..` 금지)으로 조기 거절되는지 검토한다.
3. **R3 (`NFR-002` 블라인드 공개 전 비가시성 및 문서 정정):** `crates/nexus-cli/tests/airgapped_v01_e2e.rs` (`nfr002`), `.cowork/05_verification/{test_strategy.md,test_case.md,verification_evidence.md}`.
   - `nfr002`에서 `beta` 선완료·`alpha` 지연 실행(`status == "open"`) 시점에 `mcp-peer` `read_thread`의 워커 응답 0건(`BlindGuard`)이 단언되고, 이후 양쪽 완료 시 공개되는지 검토한다.
   - `NFR-002`가 `Partial`로 정정되었으며, 루프백 E2E/정적 번들 결과와 외부망 격리 브라우저·전 프로세스 요청 계측(`GAP-002`), `NFR-004` 이기종 OS 혼합 연동(`GAP-002`)이 정직하게 구분되어 있는지 검토한다.
4. **R4 (`--no-default-features` 기능 그래프 완전 분리):** `crates/nexus-agent/Cargo.toml`, `crates/nexus-mcp/Cargo.toml`, `.github/workflows/ci.yml`, `crates/nexus-cli/tests/airgapped_v01_e2e.rs` (`nfr001`), `.cowork/05_verification/verification_evidence.md`.
   - `cargo tree --workspace --no-default-features --locked --offline -e features -i rust-embed`에서 `rust-embed`가 0건인지, `ci.yml`에 그래프 검증 스텝이 추가되었는지, `nfr001`의 `#[cfg(not(feature = "embedded-ui"))]` 분기에서 `GET /` `404 ERR_NOT_FOUND` JSON 계약이 단언되는지, 과거 원격 CI의 `--no-default-features` 적용 범위가 정정되었는지 검토한다.
5. **R5 (강제 종료 전후 부팅 복구 직접 단언):** `crates/nexus-cli/tests/airgapped_v01_e2e.rs` (`nfr006`), `crates/nexus-cli/Cargo.toml`, `.cowork/05_verification/test_case.md`.
   - 강제 종료 직전 `GET /api/v1/locks`에서 활성 락과 FIFO 대기자 존재를 확인하고, 재기동 직후 `GET /api/v1/locks` 호출 전에 읽기 전용 SQLite(`SQLITE_OPEN_READ_ONLY`)로 `locks == 0`, `lock_waiters == 0`, `lock_leases.status == 'expired'`를 직접 단언한 뒤 API 응답에서도 `locks`·`waiters` 양쪽 빈 배열을 단언하는지 검토한다.
6. **R6 (Unix/Windows 링크 비추적 단일 핸들 권한·소유권 락):** `crates/nexus-core/src/infra/fs.rs`, `crates/nexus-core/src/infra/store.rs`.
   - `open_dir_no_link_handle`(`open_dir_nofollow`)과 `open_owner_lock_file_no_link`(`FollowSymlinks::No` + Unix `mode(0o600)`/`fchmod`/`fstat`)를 통해 `ensure_owner_only_dir`, `restrict_owner_only_file`, `DataDirOwnerLock::try_acquire`가 링크 비추적 단일 핸들에서 유형·링크수 검증, 권한 변경, 락 획득을 완결하는지, 테스트 훅 TOCTOU 교체 거절 회귀와 정상 별칭 중복 소유 방지 계약이 함께 유지되는지 검토한다.

## 개발 검증

- 로컬 Windows 11 x64 (`699ab75`):
  - `cargo tree --workspace --no-default-features --locked --offline -e features -i rust-embed` → 0건 (`package ID specification 'rust-embed' did not match any packages`).
  - `release.yml` 이벤트 조건 3건(`workflow_dispatch` 브랜치/태그 -> false, `push` `refs/tags/v*` -> true) 및 버전 라벨 6건(정상 2건 허용, 따옴표·`..`·`/` 포함 4건 거절) 로컬 평가 통과.
  - `cargo fmt --all -- --check` 및 `git diff --check` 통과.
  - 기본 구성(`embedded-ui`) 및 진짜 `rust-embed` 0건 `--no-default-features` 양쪽에서 `cargo clippy --workspace --all-targets --locked --offline -- -D warnings` 경고 0건 통과.
  - 기본 구성 및 `--no-default-features` 양쪽에서 `cargo test --workspace --locked --offline -- --test-threads=2` 각 **306/306** 통과 (`nexus-core` 134 [`fs` 6, `store` 25 포함], `nexus-agent` 87, `nexus-mcp` 55, `nexus-cli` 20 [`airgapped_v01_e2e` 6 포함], `nexus-protocol` 10).
  - Unix `cap_std::fs::OpenOptionsExt::mode` 시그니처는 `cap-primitives 3.4.6` 소스(`open_options.rs:255`)에서 일치 확인.
- 미확인:
  - `699ab75` 기준 원격 GitHub Actions CI 6/6 동시 실행(Unix `R6` 실실행 포함) 및 `release.yml` 5타깃 드라이런(`GAP-001`, GitHub 계정 Actions 한도 차단).
  - 외부망 격리 브라우저·전 프로세스 요청 계측(`NFR-002`), LAN 원격 브라우저 CA 신뢰, 실기기 PWA, 멀티 디바이스 mDNS, 이기종 OS 혼합 연동(`GAP-002`) 및 미설치 외부 CLI 실기기 연동(`GAP-003`, `T1`).
