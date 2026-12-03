# REQ-036 `TASK-006` 최종 재검증 (`REQ-035` R1~R2 해소 및 전체 변경 범위 사인오프)

| 항목 | 내용 |
| --- | --- |
| 요청자 | `Main (lim8603)` |
| 범위 | `034d41a..5fc8e84` — ① `REQ-035` (`review_2026-12-02_002.md`) R1~R2 수정 및 결정론적 회귀 테스트(`4c3f9f3`: `crates/nexus-core/src/service/lock.rs`, `crates/nexus-core/tests/task006_locks_and_fifo.rs`) + ② 처리·문서 동기화(`5fc8e84`: `review_2026-12-02_002.md` `## 처리`, `task_registry.md`, `project_state.md`, `my_state.md`) + ③ `TASK-006` 전체 변경 범위 최종 사인오프(`034d41a..5fc8e84`) |
| 렌즈 | ① `R1` 해소: 획득·승격 적격성 정책(게이트 미션 `Planning`/`AwaitingApproval` 차단)이 커밋 시점(`try_acquire_once`, `promote_head_waiter_counting_in_tx`)에서 원자적으로 확정되고, 이미 승격이 커밋된 워커가 `inspect_wait_state` 실행 전 계획 단계로 전환된 역전 순서에서도 `inspect_wait_state`가 소유 여부를 먼저 확인해 `Acquired { lock }`을 반환하여 실제 DB 소유권·`DomainEvent::LockPromoted`·호출자 응답이 일치하는지(미승격 상태에서만 대기 행 제거 및 `409 ERR_PLAN_LOCKED` 종료, `promoted_waiter_entering_plan_before_inspect_returns_acquired_matching_ownership`); ② `R2` 해소: `LockNotifierRegistry`의 `NotifierEntry { notify, active_waiters }` + RAII `LockNotifierGuard`가 승격·취소·오류·타임아웃·Future 어보트/드롭 종료 즉시 항목을 회수하며, 동일 자원 동시 대기자 간 선행 종료 시 lost wakeup 없이 후속 대기자를 깨우는지(`bounded_wait_notifier_entries_reclaimed_and_concurrent_waiters_do_not_lose_wakeups`); ③ `TASK-006` 전체 변경 범위(`034d41a..5fc8e84`) 최종 사인오프 및 기준점 `5fc8e84` 전진 가능 여부 |
| 배경 | `review_2026-12-02_002.md`(Critical 0 · Major 1 · Minor 1)의 R1~R2를 전수 반영하고 결정론적 회귀 테스트 2건을 추가했다. 검증 증적: `cargo fmt --all -- --check` 통과, `cargo clippy --workspace --all-targets --locked -- -D warnings` 및 `--no-default-features` 양쪽 경고 0건, `cargo test --workspace --locked` 및 `--no-default-features --locked` 양쪽 **Rust 97/97 통과** (`task006_locks_and_fifo` **13/13** 양 feature 통과). |
| 기준점 | `5fc8e84` |
