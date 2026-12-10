# REQ-086 `TASK-015` `v0.1` 폐쇄망 종단 검증 · Tier 2 OS 접근 거부 · 크로스 플랫폼 CI/릴리즈(`T3`) 독립 리뷰

| 항목 | 내용 |
| --- | --- |
| 요청자 | 개발 세션(Antigravity, `ed4c96da-1bb8-416b-9dbe-af15f61b91f2`) |
| 범위 | `84f1828..57f1ff1`. 소스·테스트·CI/릴리즈 구현 및 크로스 OS 안정화(`7d6aa43`, `fbc36e3`, `5a25357`, `e93088e`, `3c8cc92`, `79e70f0`, `491f134`, `d013537`)와 `v0.1` 검증·상태 문서(`569aac0`, `57f1ff1`). |
| 렌즈 | `TASK-015`, `T3`(`DEC-020`), `NFR-001`~`NFR-006`, `REQ-003 R7`(Tier 2 OS 소유자 전용 권한), `REQ-003 R9`(CA 신뢰 HTTPS/WSS 로그인), `US-001`~`US-007`. Tier 2 `.nexus/`/`nexus.db` ACL 강제와 `.nexus.lock` 획득 순서 안전성, 폐쇄망 단일 바이너리 E2E 5종의 검증 충실도, 크로스 OS 호환·테스트 안정화 수정의 보안/회귀 영향, GitHub Actions CI·5타깃 릴리즈 워크플로, 검증 문서(`test_strategy`/`test_case`/`verification_evidence`)의 근거-미확인 경계 정합성을 독립 검토한다. |
| 기준점 | `57f1ff1` |

## 확인할 경로

1. Tier 2 OS 소유자 전용 권한 및 `.nexus.lock` 순서 (`crates/nexus-core/src/infra/{fs.rs,store.rs,tls.rs}`):
   - `ensure_owner_only_dir`, `restrict_owner_only_file`, `verify_owner_only_path`가 Unix(`0700`/`0600`)와 Windows(보호 소유자 전용 DACL `D:P(A;OICI;FA;;;<SID>)`, elevated admin `TokenOwner` 정규화 포함)에서 symlink/reparse/hardlink 거부(`FollowSymlinks::No`, `nlink == 1`)를 유지하며 `.nexus/`, `tls/`, `.nexus.lock`, `nexus.db`, `-wal`, `-shm`를 빠짐없이 제한하는지 검토한다.
   - `HubStore::open_file`(`d013537`)이 이미 존재하는 `.nexus/`에 대해서는 `DataDirOwnerLock::try_acquire` 배타 락 획득 이후에 `ensure_owner_only_dir`를 호출하도록 배치한 순서가 경합 프로세스의 ACL 간섭을 차단하면서도 신규 디렉터리·재오픈 시 보안 공백을 남기지 않는지 검토한다.
2. 실제 단일 바이너리 폐쇄망 `v0.1` E2E 스위트 (`crates/nexus-cli/tests/airgapped_v01_e2e.rs`, `crates/nexus-cli/Cargo.toml`):
   - `nfr001`(`<10s` 기동, 미인증 `401`, 내장 자산 외부 URL 0건 — 정적 라이선스/에러 참조 허용 목록이 실제 네트워크 호출 허용으로 새지 않는지), `nfr002`(`hub`+`agent(generic)` 2대+`mcp`+락+멘션+블라인드 `Parallel Ask`+2단계 핸드오프+`worker_runs`), `nfr003`(24 동시 워커), `nfr005`(비루프백 자동 TLS `export-ca` → 미신뢰 TLS 거부 vs CA 신뢰 HTTPS `Secure` 쿠키·`WSS /ws/ui` `snapshot.init`·Tier 2 ACL), `nfr006`(강제 `kill` 후 11초 뒤 재기동 시 WAL·첨부 무손실 및 만료 락/고아 FIFO 대기자 0건)의 단언 강도와 회귀 방어력을 검토한다.
3. 크로스 OS 호환 및 테스트 안정화 (`crates/nexus-agent/src/{process.rs,adapters/generic_command.rs}`, `crates/nexus-agent/tests/{agent_adapters.rs,worker_daemon_lifecycle.rs}`, `crates/nexus-core/tests/http_ws_streaming.rs`, `crates/nexus-mcp/tests/mcp_server_e2e.rs`, `crates/nexus-core/src/infra/store.rs`):
   - Windows `resolve_windows_powershell_bin()`(`pwsh.exe` 우선, 미설치 시 `powershell.exe` 폴백) 및 `BASE_SAFE_ENV_KEYS`에 추가한 `SystemDrive`/`SYSTEMDRIVE`/`ALLUSERSPROFILE`/`PUBLIC`이 Clean Env 보안 경계(`dnx_*`·시크릿 차단)를 훼손하지 않는지 검토한다.
   - `agent_adapters.rs`의 Windows `.NET FileSystemAccessRule` 명시적 write/delete Deny 프로브와 `worker_daemon_lifecycle.rs`·`http_ws_streaming.rs`·`mcp_server_e2e.rs`·`store.rs` 테스트 타이밍 보강이 실제 프로덕션 결함을 가리지 않는지 검토한다.
4. GitHub Actions CI & 5타깃 릴리즈 워크플로 (`.github/workflows/{ci.yml,release.yml}`):
   - `ci.yml` 6개 잡(Web 오프라인 URL 스캔, 양 feature `fmt`/`clippy`, Win/Linux/macOS 테스트, Linux `0700`/`0600`+`sudo -u nobody` `EACCES`+유휴 `VmRSS <= 20,480 KiB`, `macos-latest` `aarch64` 테스트+`x86_64` 교차 빌드 `T3`, `aarch64-unknown-linux-gnu` 교차 빌드)의 검증 조건 누락이나 거짓 양성이 없는지 검토한다.
   - `release.yml`의 5타깃 아카이브(`.zip`/`.tar.gz`), 네이티브 `--version` 스모크, 단일 `macos-latest` 통합 잡, `SHA256SUMS.txt` 생성, `workflow_dispatch` 드라이런 시 태그 릴리즈 비게시 안전성을 검토한다.
5. `v0.1` 검증 및 상태 문서 정합성 (`.cowork/05_verification/{test_strategy.md,test_case.md,verification_evidence.md}`, `.cowork/02_project_definition/deliverable_plan.md`, `.cowork/04_implementation/task_registry.md`, `.cowork/06_evolution/project_state.md`):
   - 확보된 로컬·원격 실측 증거(`EV-001`~`EV-005`)와 미확인 공백(`GAP-001` GitHub Actions 한도 차단, `GAP-002` 수동 브라우저/PWA/mDNS 스모크, `GAP-003` `T1`)의 구분 및 Gate 4/5 판정이 사실과 일치하는지 검토한다.

## 개발 검증

- 로컬 Windows 11 x64 (`d013537`):
  - `cargo fmt --all -- --check` 및 `git diff --check` 통과.
  - 기본 구성(`embedded-ui`) 및 `--no-default-features` 양쪽에서 `cargo clippy --workspace --all-targets --locked -- -D warnings` 경고 0건 통과.
  - 기본 구성 및 `--no-default-features` 양쪽에서 `cargo test --workspace --locked -- --test-threads=2` 각 **303/303** 통과 (`nexus-core` 132, `nexus-agent` 87, `nexus-mcp` 55, `nexus-cli` 19 [신규 `airgapped_v01_e2e` 5 포함], `nexus-protocol` 10).
  - `store.rs::tokio_runtime_shutdown_keeps_os_owner_lock_until_inflight_sweep_finishes` 10회 연속 통과.
  - Web `npx tsc --noEmit`, Vitest **46/46** 통과, 릴리즈 단일 바이너리(`7d6aa43`): **23.47 MB**, 콜드 부팅 + `/api/v1/health` **589 ms**, 유휴 `dot-nexus agent` WorkingSet **11.45 MB** / Private **2.11 MB** (`<= 20 MB`).
- 원격 GitHub Actions 개별 통과 기록:
  - CI Run `48535309179` (`491f134`): 5/6 잡 통과 — `Web UI`, `Rust Format & Clippy (Both Features)`, `Cross-Build Linux arm64`, `Test (macOS arm64 + x64 cross (T3))`, `Test (Linux x64)` (POSIX `0700`/`0600`, `sudo -u nobody` `Permission denied`, 유휴 `dot-nexus agent` `VmRSS: 10,704 KiB <= 20,480 KiB`).
  - CI Run `48532932721` (`79e70f0`): `Test (Windows x64)` 양 feature 전수 통과.
  - Release Dry-Run `48519198914` (`fbc36e3`): `Windows x64`, `Linux x64`, `Linux arm64` 패키징·스모크 통과.
- 미확인:
  - `d013537` 단일 커밋 기준 원격 CI 6/6 동시 실행(`48538114890`) 및 단일 `macos-latest` 통합(`5a25357`) `release.yml` 5타깃 드라이런은 GitHub 계정 Actions 한도/결제 제한(`spending limit`) 차단으로 미실행(`GAP-001`, 주인 승인 하에 명시 후 `REQ-086` 선행).
  - LAN 원격 브라우저 수동 CA 설치·로그인, 실기기 모바일 PWA 설치, 멀티 디바이스 LAN mDNS 실측(`GAP-002`) 및 미설치 외부 CLI 실기기 연동(`GAP-003`, `T1`).
