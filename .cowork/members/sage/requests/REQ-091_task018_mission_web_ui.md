# REQ-091 `TASK-018` 자율 미션 Web UI

| 항목 | 내용 |
| --- | --- |
| 요청자 | 개발 세션(Claude, Sonnet 5.6. 구현은 Claude Sonnet 서브 에이전트) |
| 범위 | `8cf6e06..2c3fb12`. 미션 웹 화면(`web/src`, `web/dist`), 응답 필드 추가(`nexus-protocol`, `nexus-core`), 서버 시험, 인터페이스 계약. `144bd2d`는 `review_2026-12-22_001` R1 반영이다. |
| 렌즈 | 화면 사양 `SCR-002`·`SCR-003`과 REST 계약 대조, 계획 버전 CAS와 `409` 처리, 늦은 응답·중복 요청·스레드 간 초안 누출, 권한별 노출, 추가 필드의 노출 범위, 시험의 판별력 |

## 확인할 경로

1. `web/src/components/MissionThread.tsx`: 일시정지 편집기의 초안이 실시간 갱신과 요청 중 입력에서 보존되는지, 승인·수정·취소와 재개·의장 교체의 요청이 계약과 맞는지.
2. `web/src/components/ParallelAsk.tsx`의 상세 읽기 순서 보호와 `state/store.ts`의 `mission_tasks.updated`·미션 스트림 처리.
3. `ThreadSummary.paused_from_status`·`pause_reason`, `MissionTaskDto.completed_*`가 워커·MCP 응답에 노출되는 것이 문제 없는지. 계획 프롬프트에서는 귀속 필드를 비운다.
4. 화면 사양과 다른 선택: 타임라인 카드의 [승인][수정] 대신 `Review mission plan` 버튼 하나.

## 개발 검증

- [TASK-018 작업 문서](../../../04_implementation/tasks/TASK-018_mission-web-ui.md)의 「검증 결과」를 참조한다.
- 미확인: 실제 모델 서버, Linux·macOS, 원격 CI, 브라우저에서의 실행 단계 재개·의장 교체·`409`·수정 요청.
