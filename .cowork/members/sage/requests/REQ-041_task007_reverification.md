# REQ-041 `TASK-007` 최종 재검증 (`REQ-040` R1 해소 및 전체 변경 범위 사인오프)

| 항목 | 내용 |
| --- | --- |
| 요청자 | `Main (lim8603)` |
| 범위 | `3932c69..3d5e9aa` — ① `REQ-040` (`review_2026-12-03_005.md`) R1 수정 및 회귀 테스트(`880d74f`: `crates/nexus-core/src/service/dispatch.rs`, `crates/nexus-core/tests/leader_budget_killswitch.rs`) + ② 처리·문서 동기화(`3d5e9aa`: `review_2026-12-03_005.md` `## 처리` 및 `> 처리 =` 표식, `task_registry.md`, `project_state.md`, `my_state.md`) + ③ `TASK-007` 전체 변경 범위(`3932c69..3d5e9aa`) 최종 사인오프 |
| 렌즈 | ① `R1` 해소: `OutboundQueueInner`의 `pending_fail_run_ids` + 단일 종료 드레인(`close_and_take_unsent_locked`)을 통해 포화 취소·일반 `detach_worker_channel`·교체 `attach_worker_channel_with_capacity`·수신부 `Drop`·명시적 `WorkerOutboundReceiver::close`·`dispatch_start` 사멸 채널 감지 모든 종료 경로가 미전송 `DispatchRequest`를 `mark_purged_runs_send_failed`(`failed`, `ERR_DISPATCH_SEND_FAILED`, `WorkerRunUpdated(Failed)`)로 단일 마감하고, 이미 수신부에 인도된 프레임은 `running`으로 보존하는지(`normal_detach_replace_and_receiver_drop_fail_unsent_runs_while_preserving_delivered_runs`); ② `TASK-007` 전체 변경 범위(`3932c69..3d5e9aa`) 최종 사인오프 및 기준점 `3d5e9aa` 전진 가능 여부 |
| 배경 | `review_2026-12-03_005.md`(Critical 0 · Major 1 · Minor 0)의 R1을 반영하고 4개 종료 경로 + 기인도 프레임 보존 회귀 테스트를 추가했다. 검증 증적: `cargo fmt --all -- --check` 통과, `cargo clippy --workspace --all-targets --locked -- -D warnings` 및 `--no-default-features` 양쪽 경고 0건, `cargo test --workspace --locked` 및 `--no-default-features --locked` 양쪽 **Rust 117/117 통과**(`nexus-core` lib 64, `leader_budget_killswitch` **12/12**, `locks_and_fifo` 14, `http_ws_streaming` 6, `nexus-cli` **7/7**, `nexus-protocol` 10, `nexus-mcp` 3, `nexus-agent` 1). |
| 기준점 | `3d5e9aa` |
