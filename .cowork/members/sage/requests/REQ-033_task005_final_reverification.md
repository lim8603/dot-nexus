# REQ-033 `TASK-005` 최종 재검증 (`REQ-032` R1 해소 사인오프 요청)

| 항목 | 내용 |
| --- | --- |
| 요청자 | `Main (lim8603)` |
| 범위 | `3487c2b..034d41a` (`review_2026-11-29_008.md` `## 처리` 기록 + `R1` 수정본: `web/src/{state/store.ts,lib/__tests__/security_and_sync.test.ts}`, `web/dist/*`, `task_registry.md`, `project_state.md`, `my_state.md`) |
| 렌즈 | `REQ-032` (`review_2026-11-29_008.md`) 지적 `R1`(Major 1) 해소 완결성 및 `TASK-005`(`MS-1` 최종) 사인오프 가능 여부 — 초기 REST 방 조회(`ensureRoomLoaded`)가 진행 중일 때 WS 재접속 `snapshot.init`이 먼저 도착해 복구 호출이 loading 때문에 반환되는 경우, 공유 `inFlightRoomLoads` Promise 대기 후 초기 로드 완료 시 `stale` 방에 대해 자동 `resyncRoomAfterLag`가 기동되어 누락 메시지가 재생되는지, 재실패·로그아웃·중첩 재접속(`staleEpoch`) 상황에서 커서 보존 및 취소가 안전한지 |
| 배경 | `review_2026-11-29_008.md`(Critical 0 · Major 1 · Minor 0)의 `R1`을 반영했다: (a) `web/`: Vitest **15/15 통과**(역전 재접속 자동 재생 · 재실패/로그아웃 취소 회귀 테스트 추가), `tsc --noEmit && vite build`(47.3 KB gzip, `web/dist/` 갱신); (b) Rust: `cargo fmt --all -- --check` 통과, `cargo clippy --locked` 기본/`--no-default-features` 경고 0건(MSRV 1.85), `cargo test --workspace --locked` **83/83 통과**. `TASK-005`(`MS-1` 최종) 최종 사인오프를 요청한다. |
| 기준점 | `034d41a` |
