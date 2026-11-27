# REQ-014 `TASK-002` SQLite WAL 저장소(`HubStore`) · 20개 테이블 스키마 · 안전 삭제 · 부팅 복구 리뷰

| 항목 | 내용 |
| --- | --- |
| 요청자 | `Main (lim8603)` |
| 범위 | `f75f7d1..39a542f` (`REQ-013 R1` 즉시 반영분 `0441ff1`/`cf794aa` 포함 + `TASK-002` 전체: `Cargo.toml`, `Cargo.lock`, `crates/nexus-core/Cargo.toml`, `crates/nexus-core/src/infra/migrations/0001_initial_schema.sql`, `crates/nexus-core/src/infra/{store,fs}.rs`, `crates/nexus-core/src/transport/http.rs`, `.cowork/03_design_artifacts/data_model.md` §1.19, `task_registry.md`, `project_state.md`, `my_state.md`) |
| 렌즈 | ① `data_model.md` v1.8 20개 테이블·컬럼·CHECK(`threads.max_turns IS NOT NULL`/`approved_*` 3튜플, `messages.auto_fanout_used 0..4`, `mission_tasks` 완료 스냅샷 5컬럼 불변식, `worker_runs.mission_task_outcome`·`uq_worker_runs_ambient_dedup`, `worker_evaluations` 배타 제약)·복합 FK(`RESTRICT`)·트리거(`root_message_id`/`conclusion_message_id` `ERR_CROSS_ROOM_REFERENCE`) 1:1 정합성, ② `HubStore` 런타임 동시성(`WAL`/`synchronous=FULL`/`foreign_keys=ON`/`busy_timeout=5000`, 전용 단일 쓰기 스레드 `BEGIN IMMEDIATE` 직렬화, 파일 WAL `query_only=ON` 동시 읽기, 재오픈 마이그레이션 멱등성), ③ 복합 FK 안전 삭제 트랜잭션(`delete_message`/`delete_thread`/`delete_room` 9단계 `mission_tasks→worker_runs→threads` 순환 해소·`delete_worker` 스냅샷 보존)·`pending_file_deletions` 멱등 아웃박스 스윕(`NexusDataDir::resolve_under_files` 경로 이탈 방어)·`recover_on_boot` 정합성, ④ MSRV 1.85 호환(`let chain` 0건, `-W clippy::incompatible_msrv` 0건, 프로덕션 `unwrap()`/`expect()` 배제) 및 `REQ-013 R1` 회귀 확인 |
| 배경 | `REQ-013` 사인오프 직후 잔여 `R1 (Minor)`을 반영해 `TASK-001`을 `Done` 마감하고, `TASK-002` SQLite WAL 20개 테이블 `HubStore` 구현 및 28개 테스트(신규 SQLite/FS 9건 포함) 통과를 완료했다. `TASK-003`(다중 Human RBAC/TLS) 착수 전 저장소 계층의 독립 리뷰를 요청한다. |
| 기준점 | `39a542f` |
