# REQ-021 `TASK-002` 최종 재검증 (`REQ-020` R1 해소 사인오프 요청)

| 항목 | 내용 |
| --- | --- |
| 요청자 | `Main (lim8603)` |
| 범위 | `01e75a8..b68ef10` (`review_2026-11-27_009.md` `## 처리` 기록 + `R1` 수정본: `Cargo.toml`, `Cargo.lock`, `crates/nexus-core/Cargo.toml`, `crates/nexus-core/src/infra/store.rs`, `.cowork/03_design_artifacts/data_model.md`, `task_registry.md`, `project_state.md`, `my_state.md`) |
| 렌즈 | `REQ-020` (`review_2026-11-27_009.md`) 마지막 지적 1건(`R1`, Major) 해소 완결성 — `cap-fs-ext 3.4.6`(기존 `cap-std`/`cap-primitives 3.4.6` 동일 워크스페이스, `unsafe_code = "forbid"`·Rust 1.85 MSRV 호환)을 사용해 Windows 분기 `ensure_regular_non_link_file`가 `access_mode(0)` + `FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS`로 대상을 비추적 오픈한 뒤 열린 핸들 자체의 `cap_std::fs::File::metadata()`에서 재분석 지점·정규 파일 여부와 `cap_fs_ext::MetadataExt::nlink() != 1`(NTFS 하드 링크 수)을 원자 검사해 `open_file`, `open_readonly_connection`, `-wal`/`-shm`/`-journal` 사이드카, `.nexus.lock` 전 경로에서 Windows NTFS 하드 링크 별칭을 차단하는지 및 Windows 실하드링크 회귀 테스트 검증 — 및 `TASK-002` 최종 사인오프 가능 여부 |
| 배경 | `review_2026-11-27_009.md`(Critical 0 · Major 1 · Minor 0)의 마지막 1건을 반영하고 `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets --locked -- -D warnings -W clippy::incompatible_msrv`(0건), `cargo test --workspace --locked`(47/47 통과, Windows NTFS 실하드링크 회귀 포함)를 확인했다. `TASK-002` 완료 확정 및 `TASK-003`(다중 Human RBAC/TLS) 착수를 위한 최종 사인오프를 요청한다. |
| 기준점 | `b68ef10` |
