# REQ-094 `TASK-022` 방별 상시 청취 · 자율 개입

| 항목 | 내용 |
| --- | --- |
| 요청자 | 개발 세션(Claude, Opus 5.6. 웹 화면 구현은 Claude Sonnet 서브 에이전트) |
| 범위 | `e4ec11b..6501729`. 상시 청취 조정기·예약·설정 API(`nexus-core`), 계약 필드(`nexus-protocol`), CLI, 데몬 프롬프트, 웹 설정 창과 배지(`web/src`, `web/dist`), 시험, 기준 문서 |
| 렌즈 | 동시성(타이머와 커밋, Kill Switch·Resume, 이벤트 유실, 단절·재기동), 팬아웃·예산 차감의 정확성, 침묵·실패의 비노출, 권한, 기존 멘션·토론·미션 경로 영향, 시험의 판별력 |

## 확인할 경로

1. `service/ambient.rs`의 조정기: 이벤트 우선 처리, `kill_switch_revision` 대조, 유실 뒤 재동기화, 묶음의 폐기와 교체.
2. 같은 파일의 예약 트랜잭션: 조건 재확인, `auto_fanout_used`와 `auto_turn_count` 차감, 예산 도달 처리, 중복 방지.
3. `infra/orchestration.rs`의 TEMP 트리거: 워커가 오프라인이 되는 모든 경로에서 미전송 `ambient` 실행을 한 번만 닫는지, 이벤트 발행과 부팅 복구에 영향이 없는지.
4. `service/worker.rs`: 침묵·개입·실패의 기록과 노출, 내장 개입 지침, 쿨다운 시작 시점.
5. `service/dispatch.rs`가 방 요약 조회를 `room.rs`의 것으로 합친 변경.
6. `AmbientSettings.tsx`: 입력 보존, 늦은 응답, 방 전환.

## 개발 검증과 결정

- [TASK-022 작업 문서](../../../04_implementation/tasks/TASK-022_ambient-listeners.md)의 「결정」·「검증 결과」를 참조한다.
- 청취 워커가 바쁘거나 쿨다운 중일 때 온 메시지를 다시 부르지 않는 것은 명세를 따른 결정이며 Human 확인을 기다린다.
