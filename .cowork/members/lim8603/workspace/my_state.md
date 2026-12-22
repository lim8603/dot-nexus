# My State — lim8603

> solo 모드 개인 상태 인덱스 — 공유 상태([project_state.md](../../../06_evolution/project_state.md))의 서사·백로그를 복제하지 않고 개인 작업 ID·링크·최신 로그만 유지한다.

---

## 문서 정보

| 항목 | 내용 |
|---|---|
| 이름 | lim8603 |
| 역할 (Role ID) | 프로젝트 오너 (Master) |
| 활성 Milestone | `MS-5` (`v0.2` 오케스트레이션) |
| 마지막 갱신일 | 2026-12-22 |
| 참조 세션 로그 | [2026-12-22 B3·TASK-018 완료, TASK-022 인계](session_logs/session_2026-12-22_001.md) |

---

## 현재 담당 작업

| Task ID | 제목 | 관련 Milestone | 상태 | 진행률 | 블로커 |
|---|---|---|---|---|---|
| `TASK-022` | [방별 상시 청취·자율 개입](../../../04_implementation/tasks/TASK-022_ambient-listeners.md) | `MS-5` | Review | 90% | `REQ-094` 독립 리뷰, 원격 CI |
| `TASK-018` | [자율 미션 Web UI](../../../04_implementation/tasks/TASK-018_mission-web-ui.md) | `MS-5` | Done | 100% | 없음 (`REQ-093` 통과 권고, CI `51052424088` 6/6) |
| `TASK-017` | [자율 미션](../../../04_implementation/tasks/TASK-017_autonomous-mission.md) | `MS-5` | Done | 100% | 없음 (전 범위 Sage 통과 권고, CI `50563281005` 6/6) |
| `TASK-004` | 허브 HTTP/WS(`axum` + `tokio-rustls`) 방·메시지·스트리밍 파일·Human Presence·mDNS | `MS-1` | Done | 100% | 없음 (`REQ-029` 0/0/0 사인오프) |
| `TASK-005` | 내장 Web UI(Preact + Signals + Vite → `rust-embed`, `T2` `embedded-ui` feature) | `MS-1` | Done | 100% | 없음 (`REQ-033` 0/0/0 사인오프) |
| `TASK-006` | 공유 자원 락 · Fencing Token(`lease_id`) · FIFO 대기 큐 원자 승격 · 복구 엔진 | `MS-2` | Done | 100% | 없음 (`REQ-037` 0/0/2 사인오프 + R1·R2 보완 및 테스트 도메인 리네임 `199d15c`, Rust 98/98 통과) |
| `TASK-007` | 동적 지휘자 · 멘션 파서 · 방 턴 예산 · Kill Switch/Resume · `DispatchFence`/`WorkerOutboundGate` · `admin` CLI | `MS-2` | Done | 100% | 없음 (`REQ-043` 통과 권고 0/0/1 · 기준점 `1a6cd8c` 전진 · Minor 1 보완 `41ee246`, Rust 120/120 통과) |
| `TASK-008` | Web UI 좌측 락/FIFO 패널 · 상단 지휘자/턴예산/Kill Switch 바 · 우측 워커 기본 패널 연동 | `MS-2` | Done | 100% | 없음 (`REQ-046` 통과 권고 0/0/1 · 기준점 `d458d51` 전진 · Minor 1 `interface_contract.md` 즉시 반영, Web 27/27 · 52.40 kB gzip · Rust 121/121 통과) |
| `TASK-009` | `dot-nexus agent` 상시 대기 데몬 (`WS /ws/worker`, `conn_epoch`/`dnx_c_`, 재연결 `rebound_runs` 조정, 단절 `30s` 데드맨 취소, `cancelled_run_ids` 툼스톤) | `MS-3` | Done | 100% | 없음 (`REQ-051` 통과 권고 0/0/1 · 기준점 `858bb02` 전진 · Minor 1 보완 `ee22e49`, 양 feature Rust 150/150 · 최신 릴리즈 유휴 RSS 10.20 MB) |

---

## 오늘의 세션 Intent

| 세션 | 날짜 | 세션 Intent | 대상 Milestone | 대상 Task | 결과 |
|---|---|---|---|---|---|
| #001 | 2026-11-24 | 온보딩 완료 및 Define 기준 문서 정식화 | 공통 | 프로젝트 공통 | 완료 |
| #002 | 2026-11-25 | GitHub 초기 업로드, 독립 리뷰 체계 구축, `REQ-001` 반영·Define Gate 2 통과, `B1` 1차 스파이크 | 공통 | 프로젝트 공통 | 완료 |
| #003 | 2026-11-25 | Design 핵심 결정(`D1`~`D7`), `F1`~`F6` 범위 확장, Design 5대 문서·ADR 6종·WBS 작성, `REQ-002`~`004` 27건 전수 보완 | 공통 | 프로젝트 공통 | 완료 |
| #004 | 2026-11-26 | 다중 Human RBAC(`FR-019`)·상시 청취(`FR-020`)·실용적 헥사고날(`ADR-001`) 확정 및 `REQ-005`~`011` 전수 해소 → **Gate 3 사인오프(0/0/0) 달성** | 공통 | 프로젝트 공통 | 완료 |
| #005 | 2026-11-27 | Design Gate 3 최종 승인(`DEC-019`) · `Build` (`MS-1`) 전환 · `TASK-001` 사인오프(`Done`) · `TASK-002` 구현 및 `REQ-014`~`016` 전수 해소(`REQ-017` 발행) | `MS-1` | `TASK-001` (`Done`), `TASK-002` (`Review`) | 완료(인계) |
| #006 | 2026-11-27 | `TASK-002` 독립 리뷰 4라운드(`REQ-017`~`020`) 전수 해소(`fs4` OS 배타 락·OS 스레드 스윕·소유 루트 고정·`SQLITE_OPEN_NOFOLLOW`·`cap-fs-ext` Windows NTFS 하드 링크 차단, 47/47 통과) 및 `REQ-021` 최종 사인오프 발행 | `MS-1` | `TASK-002` (`Review`) | 완료(인계) |
| #007 | 2026-11-28 | `REQ-021` 사인오프(`TASK-002` `Done`), `TASK-003` 구현 및 `REQ-022`~`023` 전수 해소(66/66 통과), macOS CI·릴리즈 대상 추가(`DEC-020`, `T3`) 및 `REQ-024` 최종 재검증 발행 | `MS-1` | `TASK-002` (`Done`), `TASK-003` (`Review`) | 완료(인계) |
| #008 | 2026-11-29 | `REQ-029` 사인오프(`TASK-004` `Done`), `TASK-005` 구현(`T2` 해소) 및 `REQ-030`~`033` 사인오프 → `MS-1` 완료 | `MS-1` | `TASK-004` (`Done`), `TASK-005` (`Done`) | 완료(마감) |
| #009 | 2026-12-02 | `review_2026-11-30_001` 정리, `MS-2` `TASK-006` 구현 및 `REQ-034` R1~R3 전수 해소(Rust 95/95) → `REQ-035` 재검증 발행 | `MS-2` | `TASK-006` (`Review`) | 완료(마감) |
| #010 | 2026-12-03 | `TASK-006` `REQ-035`~`037` 사인오프(`Done`) · 테스트 도메인 리네임(`199d15c`), `TASK-007` 구현(`55ed789`) 및 `REQ-038`~`040` 전수 해소(`880d74f`, Rust 117/117) → `REQ-041` 최종 재검증 발송 후 마감 | `MS-2` | `TASK-006` (`Done`), `TASK-007` (`Review`) | 완료(마감) |
| #011 | 2026-12-04 | `TASK-007` `REQ-041`~`043` 사인오프(`Done`) · Minor 1 보완(`41ee246`), `TASK-008` 구현(`237499e`) 및 `REQ-044`~`046` 전수 해소(`5a3c629`·`1fe2191`, Web 27/27 · 52.40 kB gzip · Rust 121/121) · `interface_contract.md` 리비전 계약 보강 → **`TASK-008` `Done` · `MS-2` 완료** 후 `MS-3` 경계에서 인계 마감 | `MS-2` | `TASK-007` (`Done`), `TASK-008` (`Done`) | 완료(마감) |
| #012 | 2026-12-05 | `MS-3` `TASK-009` (`WS /ws/worker` · `WorkerService` · `AgentDaemon` · `--tls-ca`/`--tls-pin` · `rebound_runs` 재귀속 · `30s` 데드맨 · `cancelled_run_ids` 툼스톤 · `up`/`hub` `StdoutLock` 데드락 수정, `bcb2dcb`, 양 feature Rust 136/136 · 실측 유휴 RSS 10.27 MB) 구현 및 `REQ-047` 발송 후 채팅 모드 세션 스위치 마감 | `MS-3` | `TASK-009` (`Review`) | 완료(마감) |
| #013 | 2026-12-05 | `TASK-009` 독립 리뷰 5라운드(`REQ-047`~`REQ-051`) 전수 해소(`3399049`·`c648c0d`·`46eac6f`·`4a92100`) · `REQ-051` 통과 권고(0/0/1 · 기준점 `858bb02` 전진) 수락 및 Minor 1 보완(`ee22e49`, 양 feature Rust 150/150 · 최신 릴리즈 인증 `idle` 유휴 RSS 10.20 MB) → **`TASK-009` `Done` 확정** 후 `TASK-010` 경계 마감 | `MS-3` | `TASK-009` (`Done`) | 완료(마감) |

---

## 다음 시작점

- 공유 상태 링크: [project_state.md](../../../06_evolution/project_state.md#다음-시작점)
- 다음 순서: **`MS-5` `TASK-022` (방별 상시 청취·자율 개입)** 착수.

---

## 최근 결정/작업 메모

- 2026-12-05: **`REQ-051` (`review_2026-12-05_005.md`, 통과 권고 · Critical 0 · Major 0 · Minor 1 · 기준점 `858bb02` 전진) 반입 및 사인오프 수락 → `TASK-009` `Done` 확정.** Minor 1 즉시 보완(`ee22e49`: 구 허브 ID 전용 재등록 확인 시 `last_context_pct`/`last_context_metric_kind` 초기화 및 세대 변경 시 로컬 지표 초기화, 허브 `handle_heartbeat` `turn_count_in_gen = MAX(...)` 비역행, `interface_contract.md` §3.2 호환 제약 명시 및 회귀 추가; 양 feature `fmt`/`clippy --locked` 경고 0건 · **Rust 150/150 통과**) 및 최신 릴리즈 바이너리 인증 `idle` 유휴 RSS 재실측 완료(**10.20 MB**, Private **2.03 MB** `<= 20 MB`). 다음은 `MS-3` `TASK-010`(`AgentAdapter` 5종).

- 2026-12-05: **`REQ-050` (`review_2026-12-05_004.md`, Critical 0 · Major 2 · Minor 1) 반입 및 R1~R3 전수 해소(`4a92100`) → `REQ-051` 최종 재검증 발행·발송(새 리뷰어 세션 `be7cb44c-29d8-4a60-a614-44fc17a191e2`)** — ① `daemon.rs` `validate_adapter_result`로 `NaN`/`±∞` 컨텍스트 지표 및 `256 KiB` 초과 결과를 버퍼 저장 전 사전 검증해 `LocalRunOutcome::Failed`로 전환(`clamp`/`serde_json` `NaN→null` 우회 차단, R1), ② `ws.rs` `WorkerRegisteredPayload.acknowledged_runs` + `auth.rs` 확정 상태 기록 + `daemon.rs` `apply_acknowledged_run` `Succeeded` 전용 메타데이터 반영 및 재연결 `active_session_handle` 동기화로 실패 확정 결과의 세션·지표 유출 차단(R2), ③ `delta_queue_capacity`·`dropped_delta_count` 추가 및 WS 프록시 일시 정지 기반 결정론적 델타 큐 포화 패닉 회귀 강화(R3) + `interface_contract.md` §3.2 동기화. 양 feature `fmt`/`clippy --locked` 경고 0건 · **Rust 149/149 통과**.

- 2026-12-05: **`REQ-049` (`review_2026-12-05_003.md`, Critical 0 · Major 2 · Minor 0) 반입 및 R1~R2 전수 해소(`46eac6f`) → `REQ-050` 최종 재검증 발행·발송** — ① `worker.rs` `handle_run_completed`에서 `final_text > 256 KiB` 또는 비유한 `context_pct` 위반 시 `handle_run_failed`로 위임해 연결·소유권·취소·세대·멱등 검증 후 `failed` 마감·실패 요약 게시·`idle` 복구·`run.acked(failed)` 회신 및 후속 대기열 수거 보장(R1), ② `daemon.rs`에서 스트림 델타(유한 128, `try_send`)와 어댑터 종료 알림(무제한 `unbounded_channel`)을 완전 분리하고 `JoinHandle` 감독 태스크로 델타 폭주 중 패닉 시에도 정확히 1회 슬롯 해제·실패 보고·후속 진행 보장(R2) + `interface_contract.md` §3.2 동기화. 양 feature `fmt`/`clippy --locked` 경고 0건 · **Rust 147/147 통과**.

- 2026-12-05: **`REQ-048` (`review_2026-12-05_002.md`, Critical 0 · Major 2 · Minor 0) 반입 및 R1~R2 전수 해소(`c648c0d`) → `REQ-049` 재검증 발행·발송** — ① `daemon.rs` `in_flight_adapter_runs` + `AdapterSlotGuard`로 서버 보고 집합(`active_runs`)과 실제 어댑터 생존 슬롯을 분리해 취소·데드맨 후 어댑터 실제 반환(`Finished`) 전까지 후속 작업 겹침 차단(R1), ② `transport/ws.rs` `error.details.{run_id, retryable}` 첨부 및 `daemon.rs` 확인 시한(`outcome_ack_timeout`)·백오프 재전송·확정 거절(`ERR_RUN_CANCELLED` 등) 즉시 정리·상한 초과 재연결 재조정 구현(R2) + `interface_contract.md` §3.2 동기화. 양 feature `fmt`/`clippy --locked` 경고 0건 · **Rust 145/145 통과**.

- 2026-12-05: **`REQ-047` (`review_2026-12-05_001.md`, Critical 0 · Major 3 · Minor 1) 반입 및 R1~R4 전수 해소(`3399049`) → `REQ-048` 재검증 발행·발송** — ① `DispatchService::dispatch_next_queued_for_worker` + `WorkerService::drain_next_queued_run`으로 단일 `DispatchFence.read() -> WorkerOutboundGate -> HubStore` 구간에서 연결·Busy(`running == 0`) 판정과 최선입 적격 `queued` 1건 선점·등록 직후/종결/취소/지연 수거 구현 + 데몬 `pending_dispatches` 이중 직렬화 구현(R1), ② `WorkerServerFrame::RunAcked` + `WorkerRegisteredPayload.acknowledged_run_ids` + 동일 연결 멱등 재확인 + 데몬 확인 전 결과/ID 보존으로 커밋 전 단절 결과 복구 및 커밋 후 확인 유실 중복 방지 구현(R2), ③ `auth_revoke_token.child_token()` 분리로 큐 포화 단절은 `Close 4002`(자동 재접속 + `cancelled_run_ids` 즉시 취소 수렴), Admin `kick`/인수/토큰 회전은 `Close 4001`(치명 종료)로 분리(R3), ④ `disconnect_grace` `5..=120s` 범위 검사를 CLI 파서(`clap::value_parser!`)와 `AgentDaemon::run_until` 양쪽 강제 적용(R4) 및 `interface_contract.md` §3.2 동기화. 양 feature `fmt`/`clippy --locked` 경고 0건 · **Rust 143/143 통과**.

- 2026-12-05: **`MS-3` `TASK-009` 구현·검증 완료(`bcb2dcb`) 및 `REQ-047` 발행·발송** — 허브 `WS /ws/worker` + `GET /api/v1/workers` + `WorkerService`(`DispatchFence.read() -> WorkerOutboundGate -> HubStore` 단일 직렬화 등록·게이트 연결, 워커 UPSERT·중복 충돌 `409`/인수 티켓·`dnx_c_`·`rebound_runs`/`cancelled_run_ids`/`unknown_run_ids`·고아 `running` 정리, `R4` 세대 보호, `R7` 취소 실행 거부, `MessageStreamDelta` 중계·`ambient` 억제, `LockPromoted` 전달, `ERR_STALE_CONNECTION` 오류 선전송 후 `Close 4001`) + `AgentDaemon`(WS/WSS `--tls-ca`/`--tls-pin` 서명·체인 검증, 비루프백 평문 차단, 무손실 재연결 결과 버퍼링·재귀속, `30s` 데드맨 취소, `1024/10m` `cancelled_run_ids` 툼스톤, `dot-nexus agent` 배선, `up`/`hub` `StdoutLock` 데드락 수정). 양 feature **Rust 136/136 통과** · `fmt`/`clippy --locked` 경고 0건 · 릴리즈 바이너리 실측 유휴 RSS **10.27 MB**(Private 2.05 MB `<= 20 MB`) → `REQ-047` 발행 및 Orca 리뷰어(`6773c870-b64d-40cb-951c-23e2ebf21637`) 발송 후 채팅 모드 세션 스위치 마감(`session_2026-12-05_001.md`).

- 2026-12-04: `REQ-046` (`review_2026-12-04_005.md`, 통과 권고 · Critical 0 · Major 0 · Minor 1 · 기준점 `d458d51` 전진) 반입 및 사인오프 수락 → **`TASK-008` `Done` 및 `MS-2` (`v0.1` 조율) 완료 확정**. Minor 1(`interface_contract.md` §2.4·§2.6·§3.1·§4에 `hub_state.lock_revision`/`kill_switch_revision` 필드명 및 클라이언트 낮은 리비전 폐기·방 플래그 권위 정규화 규칙 보강) 즉시 반영 완료(Web **27/27** · `web/dist/` **52.40 kB gzip** · 양 feature **Rust 121/121 통과**). 다음은 `MS-3` `TASK-009`(`dot-nexus agent` 데몬).

- 2026-12-04: `REQ-045` (`review_2026-12-04_004.md`, Critical 0 · Major 2 · Minor 0) 반입 및 R1~R2 전수 해소(`1fe2191`: `HubStore::read`에 `ReadTxGuard`(`BEGIN DEFERRED` + `ROLLBACK`) 도입으로 파일 DB 다중 `SELECT` 스냅샷 일관성 보장 + `snapshot.init` 권위 Kill Switch 기준 방 플래그 정규화, SQLite additive `v7` `0007_lock_revision`(`hub_state.lock_revision`) 및 `LockListResponse`/`LockUpdated`/`UiSnapshotInit` 리비전 전파 + `applyLockSnapshot` 양방향 순서 가드; **Vitest 27/27** · `web/dist/` **52.40 kB gzip** · 외부 URL 0건 · `fmt`/`clippy --locked`/`--offline check` 양 feature 경고 0건 · 양 feature **Rust 121/121 통과**) → `REQ-046` 최종 재검증 발행 및 Orca 리뷰어(`6773c870-b64d-40cb-951c-23e2ebf21637`) 직접 요청.

- 2026-12-04: `REQ-044` (`review_2026-12-04_003.md`, Critical 0 · Major 2 · Minor 1) 반입 및 R1~R3 전수 해소(`5a3c629`: 수동·변경 후 `GET /locks`를 `refreshLocksInternal` + 단조 `lockFetchEpoch` 단일 경로로 통합해 역순 덮어쓰기 차단, SQLite additive `v6` `0006_kill_switch_revision` + `KillSwitchStateDto.revision`으로 REST·WS `kill_switch.updated`·`snapshot.init`·`room.updated` 양방향 리비전 순서 보장, 보조 `GET /locks` 및 `loadActiveAdminHumans` `401`을 `authGeneration` 검증과 함께 공통 세션 종료로 전달 + 종료된 세션 지연 `401` 격리; **Vitest 25/25** · `web/dist/` **52.2 KB gzip** · 외부 URL 0건 · `fmt`/`clippy --locked`/`--offline check` 양 feature 경고 0건 · 양 feature **Rust 120/120 통과**) → `REQ-045` 최종 재검증 발행 및 Orca 리뷰어(`6773c870-b64d-40cb-951c-23e2ebf21637`) 직접 요청.

- 2026-12-04: **`TASK-008` 구현 및 검증 완료(`237499e`)** — 좌측 공유 자원 락/FIFO 패널(`LocksPanel`, 1s TTL 카운트다운 · Admin `[Force Release]`/대기자 제거), 상단 지휘자/턴예산/Kill Switch 바(`GuardrailBar`/`GuardrailBanners`, Admin 지휘자·예산 `0..50`·방/전역 중단 및 재개, 현재 지휘자 `Member` 위임), 우측 워커 패널(`WorkersPanel`, 정렬·컨텍스트 임계 색상·지휘자 배지·`@Mention`·`Set Leader`/`Transfer`/`Kick`), WS 버전 가드(`lock`/`room`/`killSwitch`/`worker`) 및 `authGeneration` 차단. **Vitest 23/23** · `web/dist/` **52.1 KB gzip** · 외부 URL 0건 · `fmt`/`clippy --locked`/`--offline check` 경고 0건 · 양 feature **Rust 120/120 통과** → `REQ-044` 독립 리뷰 발행 및 Orca 리뷰어(`6773c870-b64d-40cb-951c-23e2ebf21637`) 직접 요청.

- 2026-12-04: `REQ-043` (`review_2026-12-04_002.md`, 통과 권고 · Critical 0 · Major 0 · Minor 1 · 기준점 `1a6cd8c` 전진) 반입 및 사인오프 수락 → **`TASK-007` `Done` 확정**. Minor 1(`CountingClock` 기반 결정론적 `Drop` `ABORT` 진입 + 백그라운드 재시도 확인) 즉시 보완(`41ee246`, `fmt`/`clippy --locked` 양 feature 경고 0건 · **Rust 120/120** · `leader_budget_killswitch` **15/15** 양 feature 통과). 다음은 `MS-2` 마지막 태스크 `TASK-008`.

- 2026-12-04: `REQ-042` (`review_2026-12-04_001.md`, Critical 0 · Major 2 · Minor 0) 반입 및 R1~R2 전수 해소(`c7d926e`: `trigger_kill_switch` 커밋 후 정리를 관여 워커 게이트별(`touched_workers`)로 격리하고 정리 실패 시 커밋 응답 유지+백그라운드 재조정 이관, `WorkerOutboundReceiver` 허브 Tokio `Handle` 캡처로 비-Tokio OS 스레드 `Drop` 자동 정리·재조정 보장, 교차방/다중 게이트 격리·비-Tokio `Drop` 정상/롤백·post-CAS FIFO-full 회귀 테스트 추가; `fmt`/`clippy --locked` 양 feature 경고 0건 · **Rust 120/120** · `leader_budget_killswitch` **15/15** · CLI **7/7** 양 feature 통과) → `REQ-043` 최종 재검증 발행 및 Orca 리뷰어(`6773c870-b64d-40cb-951c-23e2ebf21637`) 직접 요청.

- 2026-12-04: `REQ-041` (`review_2026-12-03_006.md`, Critical 0 · Major 1 · Minor 0) 반입 및 R1 해소(`eb7c7e5`: `WorkerGateState`에 `PendingSendFailSet` 도입으로 미전송 `run_id`를 SQLite `COMMIT` 전까지 보존하고 `attach`/`detach`/`close`/포화 취소/사멸 채널 감지 전 경로 오류 전파·재시도 복구, `Drop` 실패 시 단일 플라이트 백그라운드 재조정 및 7경로 SQLite `ABORT` 롤백 회귀 테스트 추가; `fmt`/`clippy --locked` 양 feature 경고 0건 · **Rust 118/118** · `leader_budget_killswitch` **13/13** · CLI **7/7** 양 feature 통과) → `REQ-042` 최종 재검증 발행.

- 2026-12-03: `REQ-040` (`review_2026-12-03_005.md`, Critical 0 · Major 1 · Minor 0) 반입 및 R1 해소(`880d74f`: `OutboundQueueInner` `pending_fail_run_ids` + 단일 종료 드레인 도입으로 포화/일반 해제/교체/수신부 Drop/명시적 `close`/`dispatch_start` 사멸 채널 모두 미전송 요청을 `ERR_DISPATCH_SEND_FAILED`로 마감하고 기인도 프레임은 `running` 보존; `fmt`/`clippy --locked` 양 feature 경고 0건 · **Rust 117/117** · `leader_budget_killswitch` **12/12** · CLI **7/7** 양 feature 통과) → `REQ-041` 최종 재검증 발행·발송 후 세션 마감(`session_2026-12-03_001.md`).

- 2026-12-03: `REQ-039` (`review_2026-12-03_004.md`, Critical 0 · Major 2 · Minor 1) 반입 및 R1~R3 전수 해소(`9458bce`: 게이트 소유 `WorkerOutboundReceiver` + 필수 `CancellationToken` 포화 시 미전송 요청 퍼지·채널 폐쇄·강제 단절 및 타 실행 `ERR_DISPATCH_SEND_FAILED` 마감, CommonMark `commonmark_lines` 단독 CR(`\r`) 줄바꿈 지원, `review_2026-12-03_003.md`/`004.md` `> 처리 =` 표식 정합화; `fmt`/`clippy --locked` 양 feature 경고 0건 · **Rust 116/116** · `leader_budget_killswitch` **11/11** · CLI **7/7** 양 feature 통과) → `REQ-040` 최종 재검증 발행 및 Orca 리뷰어 직접 요청.

- 2026-12-03: `REQ-038` (`review_2026-12-03_003.md`, Critical 0 · Major 3 · Minor 1) 반입 및 R1~R4 전수 해소(`5c52c80`: `DispatchService` 소유 태스크 취소 안전화, 턴 예산 정확 도달 시 기존 대기 자율 실행 차단·소진 알림 분리, CommonMark 컨테이너 스택 멘션 파서(lazy 인용문·들여쓰기 코드·중첩 리스트), `admin` CLI `validate_slug` + `path_segments_mut` URL 안전 조립; `fmt`/`clippy --locked` 양 feature 경고 0건 · **Rust 115/115** · `leader_budget_killswitch` **10/10** · CLI **7/7** 양 feature 통과) → `REQ-039` 최종 재검증 발행 및 Orca 리뷰어 직접 요청.

- 2026-12-03: **`TASK-007` 구현 및 검증 완료(`55ed789`)** — 동적 지휘자(`set`/`transfer`, `403 ERR_NOT_LEADER`, `409 ERR_STALE_CONNECTION`), CommonMark 마크다운 멘션 파서(코드블록·인라인 코드·인용문·자기 멘션·이메일/경로 차단), 방 턴 예산(Per-Dispatch 1:1 차감 · Fan-out `4` · `blocked_budget` · Human 리셋 비자동재개), 방/전역 Kill Switch(`Summarizing` 포함 취소) 및 명시적 Admin Resume, `DispatchService`(`DispatchFence (RwLock)` → `WorkerOutboundGate` → `HubStore` 단일 직렬화 경계 A/B · `CancelledRunSet` 툼스톤 · `ERR_DISPATCH_SEND_FAILED`), `dot-nexus admin` CLI 5종(`kill`/`resume`/`leader set`/`budget set`/`lock force-release`). `fmt`/`clippy --locked` 양 feature 경고 0건 · **Rust 109/109** (`leader_budget_killswitch` **6/6**, CLI **6/6**) 양 feature 통과 → `REQ-038` 발행 및 Orca 리뷰어 직접 요청.

- 2026-12-03: `REQ-037` (`review_2026-12-03_002.md`, 통과 권고 · Critical 0 · Major 0 · Minor 2 · 기준점 `3932c69` 전진) 반입 및 사인오프 수락 → **`TASK-006` `Done` 확정**. Minor 2건(직접 future 폴링 제어, 강제 해제 실패 직후 `lock_leases` 단언) 즉시 보완 및 Human 지시에 따른 통합 테스트 2개 도메인 명명 리네임(`http_ws_streaming.rs`, `locks_and_fifo.rs`, `199d15c`) + `coding_convention.md` 명명 규칙 추가 완료 (`fmt`/`clippy --locked` 양 feature 경고 0건 · **Rust 98/98** · `locks_and_fifo` **14/14** 양 feature 통과). 다음은 `TASK-007`.

- 2026-12-03: `REQ-036` (`review_2026-12-03_001.md`, Critical 0 · Major 1 · Minor 2) 반입 및 R1~R3 전수 해소(`BusinessCheck<T>` 타입 분리로 SQL/저장소 실패 전체 롤백·커밋 후 이벤트 0건 보장 + `ABORT` 트리거 실패 주입 회귀 테스트, `GateOnPromotedEventPublisher` + 동기 `poll` 장벽 및 5개 축 교차 단언, bounded wait 타임아웃 알림 회수 단언, `fmt`/`clippy --locked` 양 feature 경고 0건 · **Rust 98/98** · `task006_locks_and_fifo` **14/14** 양 feature 통과) → `REQ-037` 재검증 발행 및 Orca 리뷰어(`9ce53834-7bc5-4e57-b56e-0ec9059cd6fa`) 직접 요청.

- 2026-12-03: `REQ-035` (`review_2026-12-02_002.md`, Critical 0 · Major 1 · Minor 1) 반입 및 R1~R2 전수 해소(`inspect_wait_state` 기승격 소유권 선확인으로 소유권-응답 일치화, `LockNotifierRegistry` 참조 카운트 + RAII `LockNotifierGuard` 자원별 `Notify` 즉시 회수, `fmt`/`clippy --locked` 양 feature 경고 0건 · **Rust 97/97** · `task006_locks_and_fifo` **13/13** 양 feature 통과) → `REQ-036` 재검증 발행 및 Orca 독립 리뷰어 요청.

- 2026-12-02: `REQ-034` (`review_2026-12-02_001.md`, Critical 0 · Major 3 · Minor 0) 반입 및 R1~R3 전수 해소(트랜잭션 진입 후 `clock.now_utc()` 단일 시각 통일, Additive `v5` `0005_lock_leases_history` 영속 Fencing Token 이력 및 `recover_on_boot` 만료 갱신, FIFO 승격·Bounded Wait 게이트 미션 `Planning`/`AwaitingApproval` 재검증 및 차단 후보 제거, `fmt`/`clippy --locked` 양 feature 경고 0건 · **Rust 95/95** · `task006_locks_and_fifo` **11/11** 양 feature 통과) → `REQ-035` 재검증 발행 및 Orca 리뷰어 직접 요청.

- 2026-12-02: 미반입 인계 보고서 `review_2026-11-30_001.md`(조건부 보류 · 지적 0건 · 문서 동기화 전용) 반입·정리 후 `MS-2` **`TASK-006` 구현 완료**(`LockService` 단일 `BEGIN IMMEDIATE` 획득·멱등 갱신·`lease_id` Fencing Token `409 ERR_STALE_LEASE`/비소유자 `403`·FIFO 원자 승격·게이트 미션 `Planning`/`AwaitingApproval` `409 ERR_PLAN_LOCKED`·`Notify` Bounded Wait·1s 백그라운드 스윕·`#general` 시스템 이벤트, `AuthService` 단절/강퇴 시 `lock_waiters` 원자 정리, REST 7종 + `WS /ws/ui` `lock.updated`, `recover_on_boot` `owner_connection_id` 초기화, Windows Elevated `fs.rs` 소유자 정규화; `fmt`/`clippy --locked` 양 feature 경고 0건 · **Rust 92/92 통과** · `task006_locks_and_fifo` 8/8) → `REQ-034` 발행.

- 2026-11-29: `REQ-033` (`review_2026-11-29_009.md`, Critical 0 · Major 0 · Minor 0) 반입 및 사인오프 수락 → **`TASK-005` `Done` 확정, `MS-1` 완료** (Web 15/15 · Rust 83/83). 다음은 `MS-2` `TASK-006`.

- 2026-11-29: `REQ-032` (`review_2026-11-29_008.md`, Critical 0 · Major 1 · Minor 0) 반입 및 R1 해소(`inFlightRoomLoads` 공유 Promise 대기 + 초기 로드 완료 후 역전 재접속 자동 `resyncRoomAfterLag` 기동 + 재실패/로그아웃 취소 방어, Web Vitest **15/15** · 47.3 KB gzip · `fmt`/`clippy --locked` 양 feature 경고 0건 · 오프라인 `cargo check` · **Rust 83/83 통과**) → `REQ-033` 최종 재검증 발행 및 Orca 리뷰어 직접 요청.

- 2026-11-29: `REQ-031` (`review_2026-11-29_007.md`, Critical 0 · Major 2 · Minor 0) 반입 및 R1~R2 전수 해소(WS `onDisconnect` 즉시 커서 동결 · `applyRestPostedMessageToTimeline` `lastRoomSeq` 비갱신 · 초기 로드 중 단절/중첩 재접속 방어, 다중 파일 업로드 배치 `AbortController` + `authGeneration` + `signOut` 동기 초기화 + `pendingLogoutPromise` 직렬화, Web Vitest **13/13** · 47.2 KB gzip · `fmt`/`clippy --locked` 양 feature 경고 0건 · 오프라인 `cargo check` · **Rust 83/83 통과**) → `REQ-032` 최종 재검증 발행 및 Orca 리뷰어 직접 요청.

- 2026-11-29: `REQ-030` (`review_2026-11-29_006.md`, Critical 0 · Major 4 · Minor 1) 반입 및 R1~R5 전수 해소(`web/dist/` Git 추적 + `crates/nexus-core/build.rs` + `web/README.md`, 전 로드 방 `stale`/`staleEpoch`·무제한 `has_more=false` 재동기화·`resyncCursor` 실시간 WS 격리·재시도 배너, `composers` 방별 초안/첨부/업로드 격리 및 취소/로그아웃 레이스 차단, `UiWsClient` 비정상 종료 백오프 `/api/v1/auth/me` 세션 프로브 `401` 로그아웃/네트워크 오류 재시도, `AdminUsersModal` 훅 순서 정규화 및 재개방마다 목록 갱신, Web Vitest **9/9** · 46.8 KB gzip · `fmt`/`clippy --locked` 양 feature 경고 0건 · 오프라인 기본/`--no-default-features` 양쪽 빌드 · **Rust 83/83 통과**) → `REQ-031` 최종 재검증 발행 및 Orca 리뷰어 직접 요청.

- 2026-11-29: `TASK-005` 구현 및 이월 트리거 `T2` 해소 완료(`web/` Preact 10 + `@preact/signals` + TypeScript + Vite + `marked` + `DOMPurify`, 45.9 KB gzip · 외부 요청 0건 · `npm audit --omit=dev` 0건 · Vitest 3/3 통과, `SCR-001` 로그인/`--no-auth` 자동 진입/`up` Tier 1 배지 · `SCR-002` 3단 워크스페이스+모바일 3탭 · `WS /ws/ui` 다중 Presence/`4001` 즉시 로그아웃/`resync.required`+`4002` 자동 재접속+`include_threads=true` 복구 · `SCR-004` `Admin` 전용 사용자 관리 모달, `rust-embed` + `default = ["embedded-ui"]` 및 `web/dist` 부재 시 `--no-default-features` 독립 빌드·테스트 검증, `fmt`/`clippy --locked` 양 feature 경고 0건 · **Rust 83/83 + Web 3/3 통과**) → `REQ-030` 발행 및 Orca 리뷰어 직접 요청.

- 2026-11-29: `REQ-029` (`review_2026-11-29_005.md`, Critical 0 · Major 0 · Minor 0) 반입 및 최종 사인오프 수락 → **`TASK-004` `Done` 확정** (82/82 테스트 통과, `fmt`/`clippy --locked` MSRV 1.85 경고 0건). Human 지시에 따라 `TASK-005` 착수 전 대기.

- 2026-11-29: `REQ-028` (`review_2026-11-29_004.md`, Critical 0 · Major 1 · Minor 0) 반입 및 R1 해소(부팅 고아 스윕 `files/`·방 디렉터리 스캔 및 `remove_file` 비-`NotFound` 실패 구조 보존 + `HubStore` 내장 전용 OS 스레드 `Condvar` 자동 백오프 재시도 + `InFlightUploadGuard` 라이브 HTTP 업로드 보호, `fmt`/`clippy --locked` MSRV 1.85 경고 0건 · **82/82 테스트 통과**) → `REQ-029` 발행 및 Orca 리뷰어 직접 요청.

- 2026-11-29: `REQ-027` (`review_2026-11-29_003.md`, Critical 0 · Major 3 · Minor 0) 반입 및 R1~R3 전수 해소(OS 스레드 `Condvar` 고아 파일 자동 재시도·종료 경합 제거·무제한 상한 백오프 + `recover_on_boot` 크래시 잔여 업로드 스윕, `GET /rooms/:id/messages?include_threads=true` 메인+스레드 통합 `BlindGuard` 선필터 재생 및 타임라인별 커서 계약 동기화, `WS /ws/ui` 유한 큐(`64`)·전용 송신 태스크·유한 타임아웃·즉시 취소/드롭, `fmt`/`clippy --locked` MSRV 1.85 경고 0건 · **81/81 테스트 통과**) → `REQ-028` 발행 및 Orca 리뷰어 직접 요청.

- 2026-11-29: `REQ-026` (`review_2026-11-29_002.md`, Critical 0 · Major 4 · Minor 0) 반입 및 R1~R4 전수 해소(`UploadLifecycleGuard` 취소 안전 생성·게시·Windows 핸들 순서 정리, `HubStore::write_with_hooks` + `PublishedAttachmentCleanup` + `OrphanCleanupQueue` 재시도 큐, `MessageListResponse.has_more` + 방향성 `next_seq` + SQL `LIMIT` 전 `BlindGuard` 선필터, WS `BroadcastStep::Lagged` → `resync.required` + Close `4002` + `snapshot.init`/`after_seq` 복구, `interface_contract.md` §2.2/§3.1 동기화, `fmt`/`clippy --locked` MSRV 1.85 경고 0건 · **79/79 테스트 통과**) → `REQ-027` 발행 및 Orca 리뷰어 직접 요청.

- 2026-11-29: `TASK-004` 구현 완료(`BoundHubServer` HTTP/HTTPS·WSS 자동 TLS 리스너, 방/메시지/`BlindGuard`/`R9` 타방 참조 차단, 104 MiB 스트리밍 업/다운로드·Range 206/416·XSS `sandbox`·하드링크/경로이탈 차단, `WS /ws/ui` 다중 Human Presence·`room.subscribe`·CSWSH 방어·즉시 폐기, `mdns-sd` mDNS, `up`/`hub`/`status` CLI 배선, `fmt`/`clippy --locked` MSRV 1.85 경고 0건 · **75/75 테스트 통과**) → `REQ-026` 발행 및 Orca 리뷰어 직접 요청.

- 2026-11-29: `REQ-025` (`review_2026-11-29_001.md`, Critical 0 · Major 0 · Minor 0) 반입 및 사인오프 수락 → **`TASK-003` `Done` 확정** (67/67 테스트 통과). 앞으로 `REQ-NNN` 발행 및 응답 수신은 Orca CLI(`orca.exe agent list --json` → `orca.exe orchestration send --to "orca_session_id:<id>" --type question --body-file <파일>` → 응답 확인 → `review.py pull`)로 `dot-nexus-review` 리뷰어와 직접 소통하도록 운영 메모리 기록(`project_state.md`, `members/sage/profile.md`, `members/sage/requests/README.md`).

- 2026-11-29: `REQ-024` (`review_2026-11-28_004.md`, Critical 0 · Major 3 · Minor 1) 반입 및 R1~R4 전수 해소(`pending_worker_cleanups` 보정 재시도·선제 트랜잭션 수렴 및 인수 미전달 운영 의미 명시, Windows 검증 스테이징 `Dir` 핸들 상대 `CreateFileAtW` 임시 생성·출생 시점 상속 DACL 선검증, 바이너리 `Sid`(`EqualSid`) 서비스 별칭 정규화, `US-001` AC-5 macOS 반영, `fmt`/`clippy --locked` MSRV 1.85 경고 0건 · **67/67 테스트 통과**) → `REQ-025` 발행.

- 2026-11-28: `REQ-023` (`review_2026-11-28_003.md`, Critical 0 · Major 4 · Minor 0) 반입 및 R1~R4 전수 해소(`write_cancellable_delivery`+`DeliveryGuard` 등록 취소 정리, 유휴 Human WS `watch` 자동 만료 감시, `windows-permissions` 열린 핸들 `GetSecurityInfo`/`SetSecurityInfo`·`.nexus-private-staging` 생성 시점 소유자 전용 ACL, `ca-key.pem` SPKI 선검증·기존 `key.pem` 재사용 단일 파일 원자 SAN 갱신, `fmt`/`clippy --locked` MSRV 1.85 경고 0건 · **66/66 테스트 통과**) → `REQ-024` 발행.

- 2026-11-28: `REQ-022` (`review_2026-11-28_002.md`, Critical 0 · Major 5 · Minor 2) 반입 및 R1~R7 전수 해소(`write_with_post_commit` 워커·Human/WS 원자화, `--no-auth` CSRF 출처 검증, Windows `icacls`/Unix 소유자 전용 ACL, `if-addrs`+`x509-parser` 복수 NIC/기존 CA 리프 재서명, HTTP 슬라이딩 쿠키 갱신, CLI stdout 오류 전파, `fmt`/`clippy --locked` MSRV 1.85 경고 0건 · **64/64 테스트 통과**) → `REQ-023` 발행.

- 2026-11-28: `TASK-003` 구현 완료(다중 Human 개별 토큰·SQLite `humans` 단일 권위 저장소·`.nexus/auth.json` 워커 해시 전용·3계층 RBAC/`Owner|Admin`·`dnx_c_` 연결 토큰·`up` 메모리 토큰 및 Case A/B/C 전환·로컬 `reset-admin-token`/`tls export-ca` CLI·자동 TLS `rcgen`+`rustls` `ring`, `fmt`/`clippy --locked` MSRV 1.85 경고 0건 · **63/63 테스트 통과**) → `REQ-022` 발행.
- 2026-11-28: `REQ-021` (`review_2026-11-28_001.md`, Critical 0 · Major 0 · Minor 0) 반입 및 사인오프 수락 → `TASK-002` `Done` 확정, `TASK-003` 착수.
- 2026-11-27 (#005 후속 4): `REQ-020` (`review_2026-11-27_009.md`, Critical 0 · Major 1 · Minor 0) 반입 및 R1 해소(Windows NTFS 하드 링크 `cap-fs-ext 3.4.6` 열린 핸들 `nlink() != 1` 차단·읽기 연결/사이드카 포함, `fmt`/`clippy --locked` MSRV 0건 · **47/47 테스트 통과**) → `REQ-021` 발행.
- 2026-11-27 (#005 후속 3): `REQ-019` (`review_2026-11-27_008.md`, Critical 0 · Major 2 · Minor 1) 반입 및 R1~R3 전수 해소(파일 백엔드 소유 루트 일치 검증·`SQLITE_OPEN_NOFOLLOW`+DB/사이드카/락 비링크 검증·쓰기 스레드 소유 락 수명 결합/자기 join 방지, `fmt`/`clippy --locked` MSRV 0건 · **47/47 테스트 통과**) → `REQ-020` 발행.
- 2026-11-27 (#005 후속 2): `REQ-018` (`review_2026-11-27_007.md`, Critical 0 · Major 2 · Minor 0) 반입 및 R1~R2 전수 해소(OS `canonicalize`+열린 루트 핸들 결합 · `fs4` `.nexus.lock` OS 배타적 소유권 · Tokio 런타임 독립 OS 스레드 스윕 · `recover_on_boot` 직렬화, `fmt`/`clippy --locked` MSRV 0건 · **44/44 테스트 통과**) → `REQ-019` 발행.
- 2026-11-27 (#005 후속): `REQ-017` (`review_2026-11-27_006.md`, Critical 0 · Major 1 · Minor 2) 반입 및 R1~R3 전수 해소(취소 안전 소유 스윕 + 데이터 디렉터리 전역 직렬화 · `v4` `BEFORE UPDATE` 재사용 차단 트리거 · Windows `remove_open_dir` 플랫폼 경계 명시/실패 회귀 검증, `fmt`/`clippy --locked` MSRV 0건 · **42/42 테스트 통과**) → `REQ-018` 발행.
- 2026-11-27 (#005): Human Design Gate 3 최종 승인(`DEC-019`) → `Build` (`MS-1`) 진입, 이월 트리거 `T2`(`embedded-ui` Cargo feature) 등록, `TASK-001` 완료(`REQ-012`~`013` 사인오프), `TASK-002` SQLite WAL 20개 테이블 `HubStore` 구현 및 `REQ-014`~`016` 전수 해소(`fmt`/`clippy --locked` MSRV 0건 · **38/38 테스트 통과**) → `REQ-017` 발행(`26210f5` 푸시 완료).

- 2026-11-26 (#004): `REQ-005`~`011` 7라운드 전수 해소(`v1.9`) + Human 확정 3건(`FR-019`, `FR-020`, `ADR-001` 실용적 헥사고날 + `HubStore`) 반영(`DEC-013`~`018`) → `review_2026-11-26_007.md` **Gate 3 통과 권고(Critical 0 · Major 0 · Minor 0)** 달성.

- 2026-11-25 (#003): `D1`~`D7` (`DEC-010`) 및 1차 범위 확장 `F1`~`F6` (`DEC-011`) 확정, `ADR-001`~`006`·Design 5대 문서(`v1.3`)·`MS-1`~`6`/`TASK-001`~`21` 작성, `Sage` 독립 리뷰 3라운드(`REQ-002`~`004`, 총 27건, Critical 0) 전수 보완 및 `REQ-005` 발행.
- 2026-11-25 (#002): GitHub `lim8603/dot-nexus` Private 생성·초기 업로드, `Sage` 독립 리뷰 왕복 체계(`review.py`, `../dot-nexus-review`) 구축·검증, `REQ-001` (`Sage (GPT-6)`) R1~R7 전수 반영, **Define Gate 2 통과 및 Design 단계 진입 (`DEC-009`)**, `B1` 1차 CLI 스파이크 완료.
- 2026-11-24: `INT-001` 승인, `deliverable_plan.md` 14종 확정, `OQ-001`~`OQ-005` 전부 해소 (`MIT OR Apache-2.0` + 내장 Web UI 경량 SPA 옵션 B). Gate 1 충족 완료.

---

## 이월 항목

- 공유 이월 참조: `T1`, `T2`, `T3`, `B1`(1차 완료), `B2` ([project_state.md](../../../06_evolution/project_state.md))

---

## 참조 세션 로그

| 세션 | 날짜 | 주요 내용 |
|---|---|---|
| #001 | 2026-11-24 | 프로젝트 온보딩, 4대 진입점 동기화, Define 기준 문서(`INT-001`, 요구사항·기능·용어집·US 6종·리스크·산출물 계획) 초안 작성 |
| #002 | 2026-11-25 | GitHub 초기 업로드, `Sage` 독립 리뷰 왕복 체계 구축, `REQ-001` 반입·R1~R7 반영, Define Gate 2 통과, `B1` 1차 CLI 스파이크 및 로컬 LLM 전략 정리 |
| #003 | 2026-11-25 | `D1`~`D7`·`F1`~`F6` 확정, `ADR-001`~`006`·Design 5대 문서(`v1.3`)·WBS 초안 작성, `REQ-002`~`004` 27건 보완 및 `REQ-005` 발행 (`session_2026-11-25_002.md`) |
| #004 | 2026-11-26 | `FR-019`·`FR-020`·실용적 헥사고날(`ADR-001`) 확정 및 `REQ-005`~`011` 전수 해소(`v1.9`), **Design Gate 3 독립 리뷰 0/0/0 사인오프 달성** (`session_2026-11-26_001.md`) |
| #005 | 2026-11-27 | Human Design Gate 3 최종 승인(`DEC-019`), `Build` (`MS-1`) 전환, `T2` 등록, `TASK-001` 완료(`Done`), `TASK-002` 구현 및 `REQ-014`~`016` 전수 해소 → `REQ-017` 발행 (`session_2026-11-27_001.md`) |
| #006 | 2026-11-27 | `TASK-002` 독립 리뷰 `REQ-017`~`020` 전수 해소(`v4` UPDATE 재사용 트리거·`fs4` `.nexus.lock`·OS 스레드 스윕·소유 루트 고정·POSIX/NTFS 하드 링크 차단, 47/47 통과) → `REQ-021` 발행 (`session_2026-11-27_002.md`) |
| #007 | 2026-11-28 | `REQ-021` 사인오프(`TASK-002` `Done`), `TASK-003` 구현 및 `REQ-022`~`023` 전수 해소(`write_cancellable_delivery`+`DeliveryGuard`·유휴 WS 자동 만료·`windows-permissions` 핸들 ACL·단일 파일 원자 TLS SAN 갱신, 66/66 통과), macOS CI·릴리즈 반영(`DEC-020`, `T3`) → `REQ-024` 발행 (`session_2026-11-28_001.md`) |
| #008 | 2026-11-29 | `REQ-029` 사인오프(`TASK-004` `Done`), `TASK-005` 내장 Preact Web UI + `T2` `embedded-ui` 구현 및 `REQ-030`~`033` 사인오프, `MS-1` 완료 (`session_2026-11-29_001.md`) |
| #009 | 2026-12-02 | `review_2026-11-30_001` 정리, `MS-2` `TASK-006` 구현 및 `REQ-034` R1~R3 전수 해소(`v5` 영속 `lock_leases` · 트랜잭션 내부 시각 · 승격 계획 단계 검증, Rust 95/95) → `REQ-035` 발행 후 마감 (`session_2026-12-02_001.md`) |
| #010 | 2026-12-03 | `TASK-006` `REQ-035`~`037` 사인오프(`Done`) · 테스트 도메인 리네임 규칙 도입, `TASK-007` 구현 및 `REQ-038`~`040` 전수 해소(Rust 117/117) → `REQ-041` 최종 재검증 발송 후 마감 (`session_2026-12-03_001.md`) |
| #011 | 2026-12-04 | `TASK-007` `REQ-041`~`043` 사인오프(`Done`), `TASK-008` 구현 및 `REQ-044`~`046` 전수 해소(`BEGIN DEFERRED` 단일 WAL 스냅샷 · `v6`/`v7` 리비전 순서 보장, Web 27/27 · Rust 121/121) → **`MS-2` 완료** 및 `MS-3` 경계 세션 교체 인계 마감 (`session_2026-12-04_001.md`) |
| #012 | 2026-12-05 | `MS-3` `TASK-009` 구현·검증 완료(`bcb2dcb`, 양 feature Rust 136/136 · 실측 유휴 RSS 10.27 MB `<= 20 MB`) 및 `REQ-047` 리뷰 요청 발송 후 채팅 모드 세션 스위치 마감 (`session_2026-12-05_001.md`) |
