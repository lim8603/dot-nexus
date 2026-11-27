# REQ-016 `TASK-002` 최종 재검증 (`REQ-015` R1~R5 전수 해소 사인오프 요청)

| 항목 | 내용 |
| --- | --- |
| 요청자 | `Main (lim8603)` |
| 범위 | `44ce36f..8301e0c` (`review_2026-11-27_004.md` `## 처리` 기록 + `R1`~`R5` 수정본: `Cargo.toml`, `Cargo.lock`, `crates/nexus-core/Cargo.toml`, `crates/nexus-core/src/infra/migrations/0001_initial_schema.sql`, `crates/nexus-core/src/infra/{fs,store}.rs`, `.cowork/03_design_artifacts/data_model.md`, `task_registry.md`, `project_state.md`, `my_state.md`) |
| 렌즈 | `REQ-015` (`review_2026-11-27_004.md`) 지적 5건 해소 완결성 — ① `R1`(Major): `cap-std 3.4.6` OS 디렉터리 핸들 상대 열기·열거·삭제(`open_child_dir_no_link`, `delete_attachment_from_room_handle`, `delete_children_from_room_handle`, `remove_dir`) 및 경로 교체 TOCTOU 회귀 테스트, ② `R2`(Major): `target_exists_in_live_db`로 구 `v1` 이관 및 스윕 선점 양쪽에서 활성 `rooms`/`attachments` 참조 경로 즉시 `quarantined` 격리 + 방 재생성 충돌 테스트, ③ `R3`(Major): `pending_file_deletions` 재사용 불가 UUID v7 `job_id` + `claim_token`/`lease_expires_at` 배타 선점(만료 60초·부팅 복구 시 선점 해제)·`(job_id, claim_token)` 조건부 커밋 + 겹치는 스윕·`rowid` 재사용 회귀 테스트, ④ `R4`(Major): `v2` 이관·스윕 전 경로 `rusqlite::types::Value` 원시 디코딩(`BLOB` 행별 격리, `rows.flatten()` 제거) + `typeof(...)` 저장 타입 CHECK + 구 `v1` `BLOB` 픽스처·`v2` `BLOB` 거부 테스트, ⑤ `R5`(Minor): `recover_on_boot` `substr` 이진 리터럴 접두사 비교 및 유사/소문자 트랩 테스트 — 및 `TASK-002` 최종 사인오프 가능 여부 |
| 배경 | `review_2026-11-27_004.md`(Critical 0 · Major 4 · Minor 1)의 5건을 전수 반영하고 `cargo fmt --check`, `cargo clippy --workspace --all-targets --locked -- -D warnings -W clippy::incompatible_msrv`(0건), `cargo test --workspace --locked`(34/34 통과)를 확인했다. `TASK-002` 완료 확정 및 `TASK-003`(다중 Human RBAC/TLS) 착수를 위한 최종 재검증을 요청한다. |
| 기준점 | `8301e0c` |
