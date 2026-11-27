# REQ-015 `TASK-002` 재검증 (`REQ-014` R1~R5 전수 해소 사인오프 요청)

| 항목 | 내용 |
| --- | --- |
| 요청자 | `Main (lim8603)` |
| 범위 | `09e9625..bd0abf8` (`review_2026-11-27_003.md` `## 처리` 기록 + `R1`~`R5` 수정본: `crates/nexus-protocol/src/error.rs`, `crates/nexus-core/src/infra/migrations/0001_initial_schema.sql`, `crates/nexus-core/src/infra/{fs,store}.rs`, `.cowork/03_design_artifacts/{data_model,interface_contract}.md`, `task_registry.md`, `project_state.md`, `my_state.md`) |
| 렌즈 | `REQ-014` (`review_2026-11-27_003.md`) 지적 5건 해소 완결성 — ① `R1`(Major): `attachments.stored_rel_path` 방·첨부 CHECK, `pending_file_deletions` 구조화(`target_kind`, `room_id`, `attachment_id`, `last_error`), `NexusDataDir::delete_attachment_file`/`delete_room_dir` `remove_dir_all` 배제 및 심볼릭 링크/NTFS 재분석 지점(`FILE_ATTRIBUTE_REPARSE_POINT`)·정규화 부모 경계 검증 + 실제 OS 정션 회귀 테스트, ② `R2`(Major): 13개 `TEXT PRIMARY KEY NOT NULL` 명시 + 구 `v1` DB 업그레이드용 `v2` 마이그레이션(`0002_pk_outbox_and_message_hardening`, `NULL`/손상 아웃박스 `quarantined` 격리, 구 테이블 `NOT NULL` 트리거) + 구 `v1` 픽스처 업그레이드·격리·정상 스윕 회귀 테스트, ③ `R3`(Minor): `messages` 역방향 루트·결론 무결성 트리거 2종 및 갱신 거부 테스트, ④ `R4`(Minor): 인메모리 `HubStore::read` RAII `QueryOnlyGuard`(`PRAGMA query_only = ON/OFF`) 및 양 백엔드 회귀 테스트, ⑤ `R5`(Minor): `InternalReasonCode::ErrHubRestarted` 및 `recover_on_boot` `ERR_HUB_RESTARTED`(기존 진단 보존)·단조 예산 보존 테스트 — 및 `TASK-002` 사인오프 가능 여부 |
| 배경 | `review_2026-11-27_003.md`(Critical 0 · Major 2 · Minor 3)의 5건을 전수 반영하고 `cargo fmt --check`, `cargo clippy --workspace --all-targets --locked -- -D warnings -W clippy::incompatible_msrv`(0건), `cargo test --workspace --locked`(32/32 통과)를 확인했다. `TASK-002` 사인오프 및 `TASK-003`(다중 Human RBAC/TLS) 착수를 위한 재검증을 요청한다. |
| 기준점 | `bd0abf8` |
