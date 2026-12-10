# Test Case

> 테스트 케이스 — `dot-nexus` `v0.1` (`MS-1`~`MS-4`) 핵심 검증 항목의 입력, 절차, 기대 결과 및 최근 실행 요약

---

## 문서 정보

| 항목 | 내용 |
| --- | --- |
| 관련 Intent | `INT-001` |
| 관련 Milestone | `MS-1`~`MS-4` (`v0.1` 릴리즈 게이트) |
| 관련 Test Strategy | `test_strategy.md` |
| 관련 Verification Evidence | `verification_evidence.md` |
| 버전 | v1.2 (`TASK-015`, 2026-12-10) |

---

## 목적

테스트 전략(`test_strategy.md`)의 `v0.1` 시나리오(`TS-001`~`TS-010`)를 **실행 가능한 10개의 핵심 검증 케이스(`TC-001`~`TC-010`)**로 분해하여, 로컬 및 CI에서 동일한 결과를 재현할 수 있는 기준을 제공한다.

---

## 테스트 케이스 목록

### TC-001: 단일 바이너리 `dot-nexus up` 10초 이내 기동 및 오프라인 내장 UI 검증

| 항목 | 내용 |
| --- | --- |
| 관련 기능 | `FUNC-001` |
| 관련 Milestone | `MS-1`, `MS-4` |
| 관련 User Story | `US-001` |
| 관련 요구사항 | `FR-001`, `FR-011`, `NFR-001`, `NFR-002` |
| 관련 테스트 시나리오 | `TS-001` |
| 관련 검증 근거 | `EV-003`, `EV-004` |
| 유형 | E2E / Performance |
| 우선순위 | P1 |
| 케이스 상태 | Ready |
| 최근 실행 결과 | Pass |
| 마지막 실행일 | 2026-12-10 |

#### 선행 조건
- 외부 DB/Docker 없이 `dot-nexus` 단일 바이너리만 준비된 로컬 환경 (`default` `embedded-ui` 피처).

#### 테스트 절차

| Step | 동작 | 입력 데이터 | 기대 결과 |
| --- | --- | --- | --- |
| 1 | `dot-nexus up --host 127.0.0.1 --port 0 --data-dir <tmp> --no-mdns` 기동 | 신규 빈 `--data-dir` | 10초 이내 리슨 URL·초기 Admin/Worker 토큰 출력 및 `GET /api/v1/health` `200 OK` |
| 2 | 미인증 상태로 `/api/v1/rooms`, `/api/v1/workers`, `/api/v1/locks` 호출 | 인증 헤더·쿠키 없음 | 모두 `401 Unauthorized` 반환 |
| 3 | 초기 Admin 토큰으로 `POST /api/v1/auth/login` 호출 | `dnx_h_admin_...` | `200 OK`, `Set-Cookie`에 `HttpOnly; SameSite=Strict` 포함 |
| 4 | `/`, `/manifest.webmanifest`, `/sw.js`, `/assets/*` 전체 응답 본문 스캔 (`default`), 또는 `--no-default-features`에서 `GET /` 호출 | 내장 정적 자산 / 비활성 UI | `default`: 비허용 외부 `http(s)://`/`ws(s)://` URL 0건; `--no-default-features`: `rust-embed` 0건 및 `404 ERR_NOT_FOUND` JSON 반환 |

#### 후행 조건
- 임시 프로세스 종료 및 `--data-dir` 정리.

---

### TC-002: 다중 Human RBAC, 방 메시징 및 스트리밍 파일(Range/XSS 차단) 검증

| 항목 | 내용 |
| --- | --- |
| 관련 기능 | `FUNC-002`, `FUNC-011` |
| 관련 Milestone | `MS-1` |
| 관련 User Story | `US-002`, `US-011` |
| 관련 요구사항 | `FR-002`, `FR-003`, `FR-019`, `NFR-005` |
| 관련 테스트 시나리오 | `TS-002`, `TS-003` |
| 관련 검증 근거 | `EV-001`, `EV-003` |
| 유형 | Integration / E2E |
| 우선순위 | P1 |
| 케이스 상태 | Ready |
| 최근 실행 결과 | Pass |
| 마지막 실행일 | 2026-12-10 |

#### 선행 조건
- `nexus-core` 통합 테스트(`http_ws_streaming`) 및 `airgapped_v01_e2e::nfr002` 실행 환경.

#### 테스트 절차

| Step | 동작 | 입력 데이터 | 기대 결과 |
| --- | --- | --- | --- |
| 1 | `Admin`이 `Member` 계정을 발급하고 방·메시지를 생성 | 개별 토큰 `dnx_h_*` | 단조 `seq_id` 영속 저장, `Member`의 `/api/v1/admin/*` 호출 `403` 차단 |
| 2 | 바이너리 첨부 업로드 후 `Range: bytes=0-9` 요청 | 31 B 페이로드 | `206 Partial Content` 및 정확한 10바이트 슬라이스 반환 |
| 3 | `<script>` 포함 `.svg` 업로드 후 다운로드 요청 | `image/svg+xml` | `Content-Security-Policy: sandbox` 및 `Content-Disposition: attachment` 강제 |

#### 후행 조건
- 임시 테스트 DB/파일 정리.

---

### TC-003: 공유 자원 락 · Fencing Token(`lease_id`) · FIFO 대기 큐 원자 승격

| 항목 | 내용 |
| --- | --- |
| 관련 기능 | `FUNC-003` |
| 관련 Milestone | `MS-2` |
| 관련 User Story | `US-003` |
| 관련 요구사항 | `FR-005`, `NFR-006` |
| 관련 테스트 시나리오 | `TS-004` |
| 관련 검증 근거 | `EV-001`, `EV-003` |
| 유형 | Integration |
| 우선순위 | P1 |
| 케이스 상태 | Ready |
| 최근 실행 결과 | Pass |
| 마지막 실행일 | 2026-12-10 |

#### 선행 조건
- `crates/nexus-core/tests/locks_and_fifo.rs` 및 `crates/nexus-mcp/tests/mcp_server_e2e.rs`.

#### 테스트 절차

| Step | 동작 | 입력 데이터 | 기대 결과 |
| --- | --- | --- | --- |
| 1 | 워커 A가 `robot-rig` 락 획득 후 워커 B·C가 순차 획득 요청 | `ttl_sec`, `wait_timeout_sec` | A `acquired(lease_id=N)`, B `queued(pos=1)`, C `queued(pos=2)` |
| 2 | 워커 A가 `release_lock(lease_id=N)` 호출 | 정상 `lease_id` | 단일 트랜잭션으로 선두 활성 대기자 B 자동 승격(`lease_id=N+1`) |
| 3 | 구 `lease_id` 또는 비소유자로 `renew`/`release` 시도 | 오래된 `lease_id` | `409`/`403` 거부, 소유권 불변 |

#### 후행 조건
- 없음.

---

### TC-004: 동적 지휘자 · 멘션 파서 · 방 턴 예산 · Kill Switch/Resume 직렬화

| 항목 | 내용 |
| --- | --- |
| 관련 기능 | `FUNC-004` |
| 관련 Milestone | `MS-2` |
| 관련 User Story | `US-004` |
| 관련 요구사항 | `FR-004`, `FR-010`, `NFR-005` |
| 관련 테스트 시나리오 | `TS-005` |
| 관련 검증 근거 | `EV-001`, `EV-003` |
| 유형 | Integration / E2E |
| 우선순위 | P1 |
| 케이스 상태 | Ready |
| 최근 실행 결과 | Pass |
| 마지막 실행일 | 2026-12-10 |

#### 선행 조건
- `crates/nexus-core/tests/leader_budget_killswitch.rs` 및 `airgapped_v01_e2e::nfr002`.

#### 테스트 절차

| Step | 동작 | 입력 데이터 | 기대 결과 |
| --- | --- | --- | --- |
| 1 | 코드블록·인용문·자기 `@멘션` 메시지 게시 | 마크다운 본문 | 자동 디스패치 0건 발생 |
| 2 | 방 턴 예산 소진 후 추가 자율 멘션 게시 | `turn_budget` 도달 상태 | 진행 중 턴만 허용, 추가 자율 디스패치 차단 |
| 3 | Admin `admin kill --scope global` / `resume` 실행 및 워커 토큰으로 동일 API 시도 | Admin 토큰 vs Worker 토큰 | Admin 성공, Worker `401`/`403` 차단 |

#### 후행 조건
- 없음.

---

### TC-005: 폐쇄망 `v0.1` 전체 종단 흐름 (`hub` + `agent(generic)` + `mcp` + `Parallel Ask` + 핸드오프)

| 항목 | 내용 |
| --- | --- |
| 관련 기능 | `FUNC-005`, `FUNC-006`, `FUNC-007` |
| 관련 Milestone | `MS-3`, `MS-4` |
| 관련 User Story | `US-005`, `US-006`, `US-007` |
| 관련 요구사항 | `FR-006`, `FR-007`, `FR-008`, `FR-009`, `FR-014`, `FR-016`, `NFR-002` |
| 관련 테스트 시나리오 | `TS-006`, `TS-007`, `TS-008` |
| 관련 검증 근거 | `EV-003` |
| 유형 | E2E |
| 우선순위 | P1 |
| 케이스 상태 | Ready |
| 최근 실행 결과 | Pass |
| 마지막 실행일 | 2026-12-10 |

#### 선행 조건
- 실제 `dot-nexus` 바이너리 및 크로스 플랫폼 모의 `generic-command` 스크립트(`airgapped_v01_e2e::nfr002`).

#### 테스트 절차

| Step | 동작 | 입력 데이터 | 기대 결과 |
| --- | --- | --- | --- |
| 1 | `dot-nexus hub` + `agent` 2대(`alpha`, `beta`) + `mcp`(`mcp-peer`) 기동 | `--adapter generic-command --generic-durable-sessions` | 3개 워커 모두 `/api/v1/workers` 온라인 확인 |
| 2 | MCP `acquire_lock`/`release_lock` 및 `@alpha` 멘션 메시지 게시 | `robot-rig`, `@alpha ...` | 락 획득/반납 성공, `alpha` 응답 게시 및 `/api/v1/workers/alpha/runs` `succeeded` 기록 |
| 3 | 블라인드 `Parallel Ask` 스레드 생성 (`alpha` 지연, `beta` 우선 완료) | `kind="parallel_ask"`, `blind_mode=true` | `beta` 완료·`status="open"` 시점에 타 워커(`mcp-peer`) `read_thread`에서 미공개 워커 응답 0건(`BlindGuard`), `alpha` 완료 후 `status="completed"` 일괄 공개 |
| 4 | `POST /api/v1/workers/alpha/handoff` 호출 | Admin 토큰 | 2단계 원자 핸드오프(`HANDOFF_READY` + fresh `session_handle`) 후 `active_generation >= 2` |

#### 후행 조건
- 모든 자식 프로세스 및 임시 디렉터리 정리. 실제 외부망 격리 환경의 브라우저·전 프로세스 DNS/아웃바운드 요청 0건 계측은 `GAP-002`로 추적.

---

### TC-006: Web UI 조율 패널 · `SCR-004` 워커 이력 드로어 · `SCR-005` 모바일/PWA 오프라인 동작

| 항목 | 내용 |
| --- | --- |
| 관련 기능 | `FUNC-002`, `FUNC-007` |
| 관련 Milestone | `MS-1`, `MS-2`, `MS-4` |
| 관련 User Story | `US-002`, `US-007` |
| 관련 요구사항 | `FR-011`, `FR-014`, `FR-016` |
| 관련 테스트 시나리오 | `TS-008` |
| 관련 검증 근거 | `EV-002` |
| 유형 | Unit / Integration |
| 우선순위 | P1 |
| 케이스 상태 | Ready |
| 최근 실행 결과 | Pass |
| 마지막 실행일 | 2026-12-10 |

#### 선행 조건
- `web/` Node 환경(`npm run typecheck`, `npm test`, `npm run build`).

#### 테스트 절차

| Step | 동작 | 입력 데이터 | 기대 결과 |
| --- | --- | --- | --- |
| 1 | `npm run typecheck` 및 `npm test` 실행 | `web/src/lib/__tests__/*.test.ts` | TypeScript 오류 0건, Vitest 46/46 통과 |
| 2 | `worker_runs_and_pwa.test.ts`로 지연 재조회·복귀 스크롤·빈 캐시 오프라인 SW 폴백 검증 | 모의 REST/WS/SW 캐시 | 경합 상태·오프라인 네비게이션 폴백 100% 통과 |
| 3 | 프로덕션 번들(`web/dist/`) 크기 및 외부 URL 스캔 확인 | `web/dist/*` | JS 56.21 kB gzip, 외부 URL 0건 |

#### 후행 조건
- 실기기 모바일 PWA 설치 및 실제 브라우저 UI 조작은 `GAP-002`로 별도 추적.

---

### TC-007: 자원 효율성 — 유휴 `dot-nexus agent` RSS `<= 20 MB` 및 허브 동시 워커 24대 처리

| 항목 | 내용 |
| --- | --- |
| 관련 기능 | `FUNC-001`, `FUNC-005` |
| 관련 Milestone | `MS-3`, `MS-4` |
| 관련 User Story | `US-001`, `US-005` |
| 관련 요구사항 | `FR-006`, `NFR-003` |
| 관련 테스트 시나리오 | `TS-010` |
| 관련 검증 근거 | `EV-003`, `EV-004` |
| 유형 | Performance / E2E |
| 우선순위 | P1 |
| 케이스 상태 | Ready |
| 최근 실행 결과 | Pass |
| 마지막 실행일 | 2026-12-10 |

#### 선행 조건
- 릴리즈 단일 바이너리(`target/release/dot-nexus`) 및 `airgapped_v01_e2e::nfr003`.

#### 테스트 절차

| Step | 동작 | 입력 데이터 | 기대 결과 |
| --- | --- | --- | --- |
| 1 | 릴리즈 `dot-nexus hub` + `dot-nexus agent` 연결 후 3초 유휴 대기 | Windows `Get-Process` / Linux `/proc/<pid>/status` | 유휴 에이전트 RSS `<= 20 MB` (Win 실측: WorkingSet `11.45 MB`, Private `2.11 MB`; Linux CI `48535309179` 실측: `VmRSS 10,704 KiB`) |
| 2 | 24대 워커(`scale-w-00`~`23`) 동시 `WS /ws/worker` 등록·유지 | `airgapped_v01_e2e::nfr003` | 24/24 온라인(`GET /api/v1/workers`), 누락·크래시 0건 |

#### 후행 조건
- Win(`EV-004`) 및 Linux CI(`EV-004`/`EV-005`, `48535309179`) 실측 모두 `<= 20 MB` 충족.

---

### TC-008: 비루프백 자동 TLS + `export-ca` → CA 신뢰 HTTPS/WSS 로그인(`R9`) 및 Tier 2 OS 접근 거부(`R7`)

| 항목 | 내용 |
| --- | --- |
| 관련 기능 | `FUNC-001` |
| 관련 Milestone | `MS-1`, `MS-4` |
| 관련 User Story | `US-001` |
| 관련 요구사항 | `FR-001`, `NFR-005` |
| 관련 테스트 시나리오 | `TS-009` |
| 관련 검증 근거 | `EV-003`, `EV-005` |
| 유형 | E2E / Security |
| 우선순위 | P1 |
| 케이스 상태 | Ready |
| 최근 실행 결과 | Pass |
| 마지막 실행일 | 2026-12-10 |

#### 선행 조건
- `airgapped_v01_e2e::nfr005` 및 Linux CI `sudo -u nobody` 스텝(`.github/workflows/ci.yml`).

#### 테스트 절차

| Step | 동작 | 입력 데이터 | 기대 결과 |
| --- | --- | --- | --- |
| 1 | `dot-nexus hub --host 0.0.0.0 --port 0 --data-dir <tmp>` 기동 | 자동 `rcgen` TLS | `https://` 바인드 및 `--tls-pin` 출력 |
| 2 | `dot-nexus admin tls export-ca --data-dir <tmp> --out exported-ca.pem` 실행 | 호스트 로컬 CLI | 유효한 PEM CA 인증서 출력 |
| 3 | 미신뢰 클라이언트 vs `exported-ca.pem` 신뢰 클라이언트로 HTTPS 로그인 및 `WSS /ws/ui` 접속 | Admin 토큰 | 미신뢰는 TLS 오류 거부; 신뢰 클라이언트는 `Secure; HttpOnly; SameSite=Strict` 쿠키 획득 후 `WSS /ws/ui` `snapshot.init` 수신 |
| 4 | `.nexus/`, `tls/`, `nexus.db`, `auth.json`, `tls/key.pem`, `tls/ca-key.pem` OS 권한 및 Linux 별도 계정 `nobody` 읽기 검증 | `verify_owner_only_path` / `sudo -u nobody cat` | Unix `0700`/`0600` · Windows Protected Owner-Only DACL 충족, Linux `nobody` 접근 `Permission denied (EACCES)` |

#### 후행 조건
- Linux CI `nobody` `EACCES`(`0700`/`0600` + `Permission denied`)는 `48535309179` 통과 확인(`EV-005`); LAN 원격 브라우저 수동 CA 신뢰 스모크는 `GAP-002`로 추적.

---

### TC-009: 허브 강제 종료(`kill`) 후 재기동 WAL 무손실 및 만료 락/고아 FIFO 대기자 정리

| 항목 | 내용 |
| --- | --- |
| 관련 기능 | `FUNC-002`, `FUNC-003` |
| 관련 Milestone | `MS-1`, `MS-2`, `MS-4` |
| 관련 User Story | `US-002`, `US-003` |
| 관련 요구사항 | `FR-002`, `FR-003`, `FR-005`, `NFR-006` |
| 관련 테스트 시나리오 | `TS-010` |
| 관련 검증 근거 | `EV-003` |
| 유형 | E2E |
| 우선순위 | P1 |
| 케이스 상태 | Ready |
| 최근 실행 결과 | Pass |
| 마지막 실행일 | 2026-12-10 |

#### 선행 조건
- `airgapped_v01_e2e::nfr006`.

#### 테스트 절차

| Step | 동작 | 입력 데이터 | 기대 결과 |
| --- | --- | --- | --- |
| 1 | 방·메시지·첨부파일 생성 및 `ttl_sec=10` 활성 락 + FIFO 대기자 1명 등록 후 `GET /api/v1/locks` 확인 | `crash-rig` 락 | `locks` 1건(`lock-holder`)·`waiters` 1건(`lock-waiter`) 존재 확인 |
| 2 | 허브 프로세스 강제 종료(`kill`) 후 11초 대기 | 비정상 종료 시뮬레이션 | 프로세스 즉시 종료 |
| 3 | 동일 `--data-dir`로 허브 재기동 후 **`GET /api/v1/locks` 호출 전** 읽기 전용 SQLite 쿼리, 이어서 REST 조회 | 기존 Admin 토큰, `SQLITE_OPEN_READ_ONLY` | 읽기 전용 DB에서 `locks=0` · `lock_waiters=0` · `lock_leases.status='expired'` 직접 확인; 방·메시지·첨부 바이트 100% 일치 및 `GET /api/v1/locks`의 `locks`·`waiters` 모두 빈 배열 |

#### 후행 조건
- 임시 프로세스 및 디렉터리 정리.

---

### TC-010: 크로스 플랫폼 CI · 릴리즈 매트릭스 (`Windows x64`, `Linux x64/arm64`, `macOS arm64/x64`, `T3`)

| 항목 | 내용 |
| --- | --- |
| 관련 기능 | `FUNC-001` |
| 관련 Milestone | `MS-4` |
| 관련 User Story | `US-001` |
| 관련 요구사항 | `NFR-004`, `NFR-003`, `NFR-005` |
| 관련 테스트 시나리오 | `TS-010` |
| 관련 검증 근거 | `EV-005` |
| 유형 | CI / Release |
| 우선순위 | P1 |
| 케이스 상태 | Ready |
| 최근 실행 결과 | Partial |
| 마지막 실행일 | 2026-12-10 (`48535309179`, `48532932721`, `48519198914`; `699ab75` 동시 실행·5타깃 드라이런은 한도 차단 `GAP-001`) |

#### 선행 조건
- `.github/workflows/ci.yml` 및 `.github/workflows/release.yml` 원격 저장소 반영 및 실행.

#### 테스트 절차

| Step | 동작 | 입력 데이터 | 기대 결과 |
| --- | --- | --- | --- |
| 1 | `ci.yml` 실행 (`web`, `lint` [`rust-embed` 비포함 그래프 검증 포함], `test-native` 3 OS, `cross-linux-arm64`) | PR / `main` push | 전 잡 통과 (`windows-latest`, `ubuntu-latest`, `macos-latest` `aarch64` 테스트 + `x86_64-apple-darwin` & `aarch64-unknown-linux-gnu` 교차 빌드, Linux `nobody` `EACCES` 및 RSS `<= 20 MB`) |
| 2 | `release.yml` `workflow_dispatch` 드라이런(안전 버전 라벨 검증 + `checksums` `contents: read` 전용) 또는 `push` `refs/tags/v*` 태그 실행(`publish-release` `contents: write`) | 5개 공식 타깃 | 5종 아카이브(`.zip`/`.tar.gz`) + `SHA256SUMS.txt` 생성, 수동 실행(태그 포함)에서는 릴리즈 비게시 |

#### 후행 조건
- `48535309179`(5/6 통과), `48532932721`(Windows 통과), `48519198914`(`release.yml` 3/5 통과) 증거를 `EV-005`에 기록. `699ab75` 단일 커밋 동시 6/6 실행(`R4`/`R6` 반영) 및 통합 macOS 잡 `release.yml` 5타깃 드라이런은 GitHub Actions 한도 복구 시 재실행(`GAP-001`).

---

## 최근 실행 결과 요약

| TC ID | 테스트명 | 관련 요구사항 | 관련 테스트 시나리오 | 관련 Milestone | 유형 | 우선순위 | 마지막 결과 | 실행일 | 근거 ID | 비고 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `TC-001` | `dot-nexus up` 10초 기동 및 오프라인 UI 외부 URL 0건 | `FR-001`, `FR-011`, `NFR-001`, `NFR-002` | `TS-001` | `MS-1`, `MS-4` | E2E / Perf | P1 | Pass | 2026-12-10 | `EV-003`, `EV-004` | 589 ms 기동, 외부 URL 0건 |
| `TC-002` | 다중 Human RBAC · 메시징 · 스트리밍 파일(Range/XSS) | `FR-002`, `FR-003`, `FR-019`, `NFR-005` | `TS-002`, `TS-003` | `MS-1` | Integration / E2E | P1 | Pass | 2026-12-10 | `EV-001`, `EV-003` | |
| `TC-003` | 공유 자원 락 · `lease_id` · FIFO 원자 승격 | `FR-005`, `NFR-006` | `TS-004` | `MS-2` | Integration | P1 | Pass | 2026-12-10 | `EV-001`, `EV-003` | |
| `TC-004` | 동적 지휘자 · 멘션 파서 · 턴 예산 · Kill Switch | `FR-004`, `FR-010`, `NFR-005` | `TS-005` | `MS-2` | Integration / E2E | P1 | Pass | 2026-12-10 | `EV-001`, `EV-003` | |
| `TC-005` | 루프백 `v0.1` 전체 종단 (`hub`+`agent`+`mcp`+`Parallel Ask` 블라인드+핸드오프) | `FR-006`~`009`, `FR-014`, `FR-016`, `NFR-002` | `TS-006`, `TS-007`, `TS-008` | `MS-3`, `MS-4` | E2E | P1 | Partial | 2026-12-10 | `EV-003` | 루프백 양 feature 통과(블라인드 공개 전 비가시성 포함); 격리망 브라우저·전 프로세스 요청 계측은 `GAP-002` |
| `TC-006` | Web UI 조율 패널 · 워커 이력 드로어 · 모바일/PWA | `FR-011`, `FR-014`, `FR-016` | `TS-008` | `MS-4` | Unit / Integration | P1 | Pass | 2026-12-10 | `EV-002` | Vitest 46/46, 실기기 PWA는 `GAP-002` |
| `TC-007` | 유휴 `agent` RSS `<= 20 MB` 및 허브 동시 워커 24대 | `FR-006`, `NFR-003` | `TS-010` | `MS-4` | Perf / E2E | P1 | Pass | 2026-12-10 | `EV-003`, `EV-004` | Win 11.45 MB (Private 2.11 MB), Linux CI `VmRSS 10,704 KiB` (`48535309179`) |
| `TC-008` | 비루프백 자동 TLS `export-ca` HTTPS/WSS 로그인 · Tier 2 ACL | `FR-001`, `NFR-005` | `TS-009` | `MS-4` | E2E / Security | P1 | Pass | 2026-12-10 | `EV-003`, `EV-005` | 자동화 TLS/WSS + Win DACL + Linux `nobody` `EACCES`(`48535309179`) 통과; 원격 브라우저(`GAP-002`) |
| `TC-009` | 허브 강제 종료 후 WAL 무손실 · 만료 락/고아 FIFO 정리 | `FR-002`, `FR-003`, `FR-005`, `NFR-006` | `TS-010` | `MS-4` | E2E | P1 | Pass | 2026-12-10 | `EV-003` | 종료 전 확인 + 재기동 직후 RO DB 직접 단언 + API `locks`/`waiters` 확인 통과 |
| `TC-010` | 크로스 플랫폼 GitHub Actions CI · 릴리즈 매트릭스 (`T3`) | `NFR-004`, `NFR-003`, `NFR-005` | `TS-010` | `MS-4` | CI / Release | P1 | Partial | 2026-12-10 | `EV-005` | 6개 CI 잡 개별 통과(`48535309179`/`48532932721`) + Release 3/5(`48519198914`); `699ab75` 동시 실행·5타깃 드라이런 한도 차단(`GAP-001`), 이기종 혼합 연동(`GAP-002`) |
