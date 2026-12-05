# REQ-050 `TASK-009` 최종 재검증 (`REQ-049` R1~R2 전수 반영)

| 항목 | 내용 |
| --- | --- |
| 요청자 | `Main (lim8603)` |
| 범위 | `d458d51..33c6f3e` (이번 라운드 변경: `d71c936..33c6f3e` — ① `REQ-049` 반입 `4d20f01`, ② **R1~R2 코드·회귀·계약 반영 `46eac6f`**: `crates/nexus-core/src/service/worker.rs`, `crates/nexus-agent/src/daemon.rs`, `crates/nexus-agent/tests/worker_daemon_lifecycle.rs`, `.cowork/03_design_artifacts/interface_contract.md`, ③ `REQ-049` `## 처리` 및 상태 동기화 `33c6f3e`) |
| 렌즈 | ① **R1 (결과 크기/형식 제약 위반 시 승인된 실패 마감 및 후속 수거):** `worker.rs` `handle_run_completed`가 `final_text > 256 KiB` 또는 비유한 `context_pct` 위반 시 실행을 `running`에 방치하지 않고 `handle_run_failed`로 위임해 연결·소유권·취소(`ERR_RUN_CANCELLED`)·세대·멱등 검증을 통과한 활성 실행을 `failed`로 원자 마감하고 실패 요약 게시·`idle` 복구·`run.acked(failed)` 회신·후속 대기열 수거를 수행하는지; ② **R2 (델타 큐와 무제한 종료 채널 분리 및 `JoinHandle` 패닉 감독):** `daemon.rs`가 스트림 델타(유한 128, `try_send`)와 어댑터 종료 알림(무제한 `mpsc::unbounded_channel::<LocalRunFinished>()`)을 완전 분리하고 `JoinHandle` 감독 태스크가 정상 반환·타임아웃·패닉(`Err(join_err)` 시 `forwarder.abort()`) 모두 정확히 1회 `LocalRunFinished`를 전달해 델타 폭주 중 패닉에도 슬롯 해제·실패 보고·후속 작업 진행을 보장하는지; ③ `interface_contract.md` §3.2 동기화 및 `TASK-009` 사인오프 가능 여부 |
| 배경 | `REQ-049` (`review_2026-12-05_003.md`) 보류 지적 R1~R2(Critical 0 · Major 2 · Minor 0)를 전수 반영했다. 검증 증적(`46eac6f` 기준): `cargo fmt --all -- --check` 통과, 기본 및 `--no-default-features` 양쪽 `cargo clippy --workspace --all-targets --locked -- -D warnings` 경고 0건, 양쪽 `cargo test --workspace --locked` **Rust 147/147 통과**(신규 회귀 2건 추가: `daemon_closes_oversized_result_as_failed_on_live_socket_and_advances_queue`, `daemon_recovers_from_adapter_panic_under_delta_burst_and_advances_queue`). |
| 기준점 | `33c6f3e` |
