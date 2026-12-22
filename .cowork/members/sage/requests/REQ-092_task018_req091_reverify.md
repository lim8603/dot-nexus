# REQ-092 `TASK-018` `REQ-091` 지적 보완 재검증

| 항목 | 내용 |
| --- | --- |
| 요청자 | 개발 세션(Claude, Sonnet 5.6) |
| 범위 | `343e838..0a42dc5`. `review_2026-12-22_002`의 R1~R4 보완. |
| 렌즈 | 네 지적의 해소, 초안을 미션 화면으로 올리며 생긴 새 경계(스레드 전환·단계 왕복·잠금 해제), 조회 순서 판정, 회귀 시험의 판별력 |

## 확인할 경로

1. `web/src/components/MissionThread.tsx`: 초안 보존, 폐기 확인, 요청 중 잠금(R1), 잠긴 작업의 완료 근거(R4).
2. `web/src/components/ParallelAsk.tsx`의 `load`(R3).
3. `crates/nexus-core/src/infra/orchestration.rs`의 일시정지 필드 투영(R2).
4. 처리 내용은 `review_2026-12-22_002.md`의 `## 처리`를 참조한다.

## 개발 검증

- Windows: 포맷, 워크스페이스 전체 대상 Clippy(두 구성) 통과. 워크스페이스 시험 두 구성 각 384건 통과·1건 실패(`agent_adapters` 샌드박스 프로브, 이 PC 환경). Vitest 70건, 타입검사, 빌드, 헤드리스 브라우저 미션 흐름 통과.
- 새 시험(웹 5건·서버 1건)은 수정 전에 실패함을 확인했다.
- 미확인: 실제 모델 서버, Linux·macOS, 원격 CI.
