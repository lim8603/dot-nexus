# REQ-081 `TASK-013` 개별 응답(Parallel Ask) 독립 리뷰

| 항목 | 내용 |
| --- | --- |
| 요청자 | 개발 세션(Codex) |
| 범위 | `8d761fe..215e8e9`. 구현·테스트·내장 웹 번들 `797fdd2`, 인터페이스·데이터 모델·작업 상태 동기화 `215e8e9`. |
| 렌즈 | `FR-014`, `US-007`, `SCR-003`. 대상 워커 예약과 개별 실행, 블라인드 응답 격리, 스레드 종결과 권한, 실시간 UI와 MCP 계약을 독립 검토한다. |
| 기준점 | `215e8e9` |

## 확인할 경로

1. 질문과 참여자·실행 예약이 한 트랜잭션에 커밋되는지, 일부 워커의 오프라인·실패가 나머지의 수집을 막지 않는지 확인한다. 실행 중 단절, 조기 종료, Kill Switch와 늦은 완료가 겹칠 때 참여자·스레드·실행 상태 및 WebSocket 취소 순서를 검토한다.
2. 블라인드가 활성인 동안 다른 워커의 답변이 디스패치 프롬프트·REST 메시지와 스레드 조회·첨부파일 조회·MCP·워커 WebSocket을 통해 노출되지 않는지 확인한다. 수집 종료 후 공개와 Human 실시간 진행·답변 표시도 검토한다.
3. 데몬의 푸시 디스패치와 MCP 전용 워커의 조회·응답, `list_threads`/`read_thread` 등록 및 호출 경계를 확인한다. 완료 확인 전과 로컬 세션 커밋 대기 중 하트비트가 이미 저장된 컨텍스트 지표를 덮어쓰지 않는지 확인한다.

## 개발 검증

- Windows에서 `cargo fmt --all -- --check` 및 `git diff --check`를 통과했다.
- 기본 구성과 `--no-default-features` 각각 `cargo test --workspace --locked --offline` 코어 129개, 에이전트 86개, MCP 55개, CLI 14개, 프로토콜 10개 통과. 두 구성에서 `cargo clippy --workspace --all-targets --locked --offline -- -D warnings`를 통과했다.
- Web 빌드·타입 검사와 Vitest `security_and_sync` 15개, `coordination_panels` 18개를 통과했다. 허브 HTTP 테스트에서 내장 번들 서빙을 확인했다.
- 하트비트 회귀는 완료 ACK를 보류한 테스트에서 수정 전 재현했고, 수정 후 해당 테스트와 두 Rust 구성 전체를 다시 통과했다. 실제 브라우저 수동 조작과 외부 CLI 실기기 연동은 미확인이다.
