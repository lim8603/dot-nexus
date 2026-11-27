# REQ-020 `TASK-002` 최종 재검증 (`REQ-019` R1~R3 전수 해소 사인오프 요청)

| 항목 | 내용 |
| --- | --- |
| 요청자 | `Main (lim8603)` |
| 범위 | `d0d94f9..f88a10f` (`review_2026-11-27_008.md` `## 처리` 기록 + `R1`~`R3` 수정본: `crates/nexus-core/src/infra/store.rs`, `.cowork/03_design_artifacts/data_model.md`, `task_registry.md`, `project_state.md`, `my_state.md`) |
| 렌즈 | `REQ-019` (`review_2026-11-27_008.md`) 지적 3건 해소 완결성 — ① `R1`(Major): 파일 백엔드 `StoreInner.owner_root`에 저장소 소유 정규 루트를 고정하고 `run_sweep_blocking`이 선점(claim) 이전에 전달된 `NexusDataDir`의 존재 및 소유 루트 일치를 검증(불일치·미존재 시 `ErrValidation` 즉시 거부, 아웃박스 선점·파일 삭제 0건)하고 `InMemory` 백엔드와 명확히 분리한 회귀 테스트 검증, ② `R2`(Major): DB 파일, `-wal`/`-shm`/`-journal` 사이드카, `.nexus.lock`의 심볼릭 링크·Windows 재분석 지점·비정규 엔트리·POSIX 다중 하드 링크(`nlink > 1`)를 오픈 전·후 차단(`ensure_regular_non_link_file` / `ensure_db_and_sidecars_non_link`)하고 `open_file`·`open_readonly_connection` 양쪽에 `OpenFlags::SQLITE_OPEN_NOFOLLOW`를 적용한 교차 부모 별칭 거부·신규 생성·정상 재오픈 회귀 테스트 검증, ③ `R3`(Minor): `DataDirOwnerLock`을 `nexus-sqlite-writer` 스레드 스택에 직접 소유시켜 `drop(conn)` 이후에만 `drop(_owner_lock)`이 실행되도록 수명을 결합하고, `StoreInner::drop`이 자기 스레드 `join()`을 회피해 `write` 콜백 내 마지막 `HubStore` 복제본 해제 시 패닉/교착 없이 커밋·SQLite 종료·재오픈 인계가 완료되는 회귀 테스트 검증 — 및 `TASK-002` 최종 사인오프 가능 여부 |
| 배경 | `review_2026-11-27_008.md`(Critical 0 · Major 2 · Minor 1)의 3건을 전수 반영하고 `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets --locked -- -D warnings -W clippy::incompatible_msrv`(0건), `cargo test --workspace --locked`(47/47 통과)를 확인했다. `TASK-002` 완료 확정 및 `TASK-003`(다중 Human RBAC/TLS) 착수를 위한 최종 재검증을 요청한다. |
| 기준점 | `f88a10f` |
