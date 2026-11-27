# REQ-012 `TASK-001` Cargo 워크스페이스 · 실용적 헥사고날 계층 · `nexus-protocol` 공통 계약 코드 리뷰

| 항목 | 내용 |
| --- | --- |
| 요청자 | `Main (lim8603)` |
| 범위 | `eea1230..accf363` (Design Gate 3 최종 승인 `DEC-019` · `T2` 이월 트리거 기록 + `TASK-001` 전체: `Cargo.toml`, `Cargo.lock`, `.gitignore`, `crates/nexus-{protocol,core,agent,mcp,cli}/*`) |
| 렌즈 | ① `ADR-001`/`REQ-006 R5` 실용적 헥사고날 단방향 의존 경계(`transport`→`service`/`domain`, `service`→`domain`/`ports`/`infra::store::HubStore`, `domain` 순수 무-I/O, `AppState` 조립), ② `interface_contract.md` §1~§6 계약 정합성(`ErrorCode` 34종 및 1:1 HTTP 상태 매핑·`ErrorEnvelope`, `SecretToken` 마스킹, WS `/ws/ui`·`/ws/worker` 프레임, JSON-RPC 2.0/MCP 스키마, `AgentAdapter` 트레이트, CLI 기본 바인드 `up`:`127.0.0.1` / `hub`:`0.0.0.0`), ③ 보안·권한 불변식(`BR-007` 3계층 RBAC `ActorContext`, `McpToolRegistry` Admin 툴 차단 및 `R10` 마일스톤 게이트, 경로 이탈 `validate_slug`, `unsafe_code = "forbid"`, 프로덕션 `unwrap()`/`expect()` 배제), ④ 빌드·테스트 품질(`cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings` 0건, 12개 단위 테스트) |
| 배경 | Human Design Gate 3 최종 승인(`DEC-019`) 후 `Build` (`MS-1`) 첫 작업인 `TASK-001`을 완료하고 자체 검증(`fmt`/`clippy`/12 tests 통과)을 마쳤다. `TASK-002`(SQLite WAL 20개 테이블) 착수 전 기반 워크스페이스·계약·모듈 경계의 결함 여부를 독립 리뷰 요청한다. |
| 기준점 | `accf363` |
