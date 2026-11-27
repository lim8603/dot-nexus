# REQ-013 `TASK-001` 재검증 (`REQ-012` R1~R6 전수 해소 사인오프 요청)

| 항목 | 내용 |
| --- | --- |
| 요청자 | `Main (lim8603)` |
| 범위 | `aea3c46..f75f7d1` (`review_2026-11-27_001.md` `## 처리` 기록 + `R1`~`R6` 수정본: `crates/nexus-protocol/src/{lib,secret,error,ws,mcp}.rs`, `crates/nexus-mcp/src/lib.rs`, `crates/nexus-cli/src/main.rs`, `.cowork/03_design_artifacts/interface_contract.md`, `task_registry.md`, `project_state.md`, `my_state.md`) |
| 렌즈 | `REQ-012` (`review_2026-11-27_001.md`) 지적 6건 해소 완결성 — ① `R1`(Major): Rust 1.85 MSRV 호환(`let chain` 0건, `-W clippy::incompatible_msrv` 0건), ② `R2`(Major): 서버 소유 `APPROVED_MCP_TOOL_CATALOG`(§4 15종) 강제·호출자 `gate` 제거·`register`/`list`/`is_tool_enabled`/`tools/call` 동일 기준 적용·4개 게이트(10/12/14/15) 검증, ③ `R3`(Minor): `UiServerFrame::SkillsUpdated {}` `{"type":"skills.updated","payload":{}}` 왕복 직렬화, ④ `R4`(Minor): JSON-RPC 알림 무응답(`Option<JsonRpcResponse>`) 및 `JsonRpcResponseBody`(`result` XOR `error`, `result: null` 보존, 동시 존재/누락 거부), ⑤ `R5`(Minor): CLI 파싱 단계 `Option<SecretToken>` 직접 변환 및 `Debug` 마스킹 테스트, ⑥ `R6`(Minor): `interface_contract.md` §1 `500 ERR_INTERNAL` 명시(32종 1:1) 및 `InternalReasonCode` 분리 — 및 `TASK-001` 사인오프 가능 여부 |
| 배경 | `review_2026-11-27_001.md`(Critical 0 · Major 2 · Minor 4)의 6건을 모두 반영하고 `cargo fmt --check`, `cargo clippy --workspace --all-targets --locked -- -D warnings -W clippy::incompatible_msrv`(0건), `cargo test --workspace --locked`(18/18 통과)를 확인했다. `TASK-001` 완료 확정 및 `TASK-002` 착수를 위한 재검증 사인오프를 요청한다. |
| 기준점 | `f75f7d1` |
