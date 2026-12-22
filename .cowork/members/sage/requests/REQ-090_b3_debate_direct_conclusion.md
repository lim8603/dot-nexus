# REQ-090 이월 `B3` — 토론 의장의 직접 결론 뒤 늦은 데몬 결과 거부

| 항목 | 내용 |
| --- | --- |
| 요청자 | 개발 세션(Claude, Sonnet 5.6) |
| 범위 | `77da477..36d07b8`. 토론 결론 경로(`service/dispatch/debate.rs`), 회귀 시험(`tests/worker_ws_protocol.rs`), 인터페이스 계약의 conclude 행. `TASK-016` 범위의 재리뷰다. |
| 렌즈 | 늦은 `run.completed`의 ACK 의미, `dispatch.cancel` 순서, 실행 이력과 결론 메시지의 연결, MCP 전용 의장 경로의 유지, 회귀 시험의 판별력 |

## 배경

`review_2026-12-20_001` R1(미션)과 같은 결함이 토론에 남아 있었다. 의장이 자기 연결로 REST 결론을 내면 실행 중인 결론 실행을 `succeeded`로 바꿔, 늦게 온 데몬 결과가 성공 ACK를 받았다.

## 확인할 경로

1. 실행 중인 데몬 의장 실행은 `cancelled`(`debate_concluded`)로 닫히고 `dispatch.cancel`이 나가며, 늦은 결과는 `ERR_RUN_CANCELLED`다. 실행의 `result_message_id`는 결론 메시지를 가리킨다.
2. 아직 보내지 않은 실행(MCP 전용 의장 등)은 전처럼 `succeeded`다. 보내지 않은 데몬 실행이 이 분기에 들어와도 늦은 결과가 생기지 않는지 확인한다.
3. `TASK-016` 첫 리뷰 R2(직접 제출 시 자기 실행 취소, 작성자 정보 유실)를 다시 열지 않았는지 본다. 상태는 `cancelled`로 바뀌었고 작성자와 결론 연결은 남긴다.

## 개발 검증

- Windows: 수정 전에 `debate_shares_rounds_and_reserves_exactly_one_moderator_call`이 취소 프레임 대기 시간 초과로 실패했고, 수정 후 통과했다.
- `cargo fmt --all -- --check`, 워크스페이스 전체 대상 Clippy(기본·내장 UI 제외) 통과.
- 워크스페이스 시험은 두 구성 모두 382건 통과·1건 실패다. 실패는 `nexus-agent` `agent_adapters` 샌드박스 프로브로, 이 PC에서 수정 전 커밋에도 있던 환경 문제다(CI는 통과).
- 미확인: 원격 CI(푸시 직후), Linux/macOS, 실제 모델 서버 연동.
