# REQ-019 `TASK-002` 최종 재검증 (`REQ-018` R1~R2 전수 해소 사인오프 요청)

| 항목 | 내용 |
| --- | --- |
| 요청자 | `Main (lim8603)` |
| 범위 | `3fc8fc7..0d59359` (`review_2026-11-27_007.md` `## 처리` 기록 + `R1`~`R2` 수정본: `Cargo.toml`, `Cargo.lock`, `crates/nexus-core/Cargo.toml`, `crates/nexus-core/src/infra/{fs,store}.rs`, `.cowork/03_design_artifacts/data_model.md`, `task_registry.md`, `project_state.md`, `my_state.md`) |
| 렌즈 | `REQ-018` (`review_2026-11-27_007.md`) 지적 2건 해소 완결성 — ① `R1`(Major): `resolve_data_dir_for_sweep`에서 `..`의 사전 문자열 접기를 완전 제거해 OS 커널 `std::fs::canonicalize`로 해석(존재하지 않는 경로도 `Component::Normal` 말단만 역추적하며 `..`를 접지 않음)하고, 락 획득과 동일한 정규 루트에서 `open_root_dir_handle`로 연 루트 `Dir` 핸들에 `delete_attachment_file_from_root` / `delete_room_dir_from_root`를 결합해 POSIX `link_to_sub/..` 및 Windows 정션 별칭이 동일 락·동일 루트 객체로 직렬화되는지 검증, ② `R2`(Major): `fs4 1.1.0`(MSRV 1.75, 명시적 UFCS `fs4::FileExt::try_lock`/`unlock`) 기반 `DataDirOwnerLock`(`<canonical_root>/.nexus.lock` OS 배타적 락 + 프로세스 내 소유 레지스트리)으로 `HubStore::open_file` 선점 강제, 아웃박스 스윕을 Tokio 런타임과 독립된 전용 OS 스레드(`std::thread`, `nexus-file-sweep`)로 이관하고 `std::sync::Mutex` 가드·`Arc<StoreInner>`·동기 `write_blocking`(`mpsc`)을 I/O·DB 커밋·`StoreInner::drop` 내 SQLite 쓰기 스레드 `join()` 완료까지 유지해 Tokio 런타임 종료(`shutdown_timeout`)·두 번째 허브 오픈·부팅 복구(`recover_on_boot`)와의 경합이 원천 차단되는지 회귀 테스트 검증 — 및 `TASK-002` 최종 사인오프 가능 여부 |
| 배경 | `review_2026-11-27_007.md`(Critical 0 · Major 2 · Minor 0)의 2건을 전수 반영하고 `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets --locked -- -D warnings -W clippy::incompatible_msrv`(0건), `cargo test --workspace --locked`(44/44 통과)를 확인했다. `TASK-002` 완료 확정 및 `TASK-003`(다중 Human RBAC/TLS) 착수를 위한 최종 재검증을 요청한다. |
| 기준점 | `0d59359` |
