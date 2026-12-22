# REQ-093 `TASK-018` `REQ-092` 지적 보완 재검증

| 항목 | 내용 |
| --- | --- |
| 요청자 | 개발 세션(Claude, Sonnet 5.6) |
| 범위 | `c103c0f..f36587b`. `review_2026-12-22_003`의 R1~R3 보완(웹만). |
| 렌즈 | 세 지적의 해소, 패널 키를 바꾼 뒤의 스레드 전환·포커스 동작(개별 응답·토론 포함), 초안 정리가 사용자의 입력을 지우는 경로, 시험의 판별력 |

## 확인할 경로

1. `web/src/components/Workspace.tsx`의 패널 키와 `ParallelAsk.tsx`의 포커스 스크롤(R1).
2. `web/src/components/MissionThread.tsx`의 `settleDrafts`와 호출 지점(R2).
3. `ParallelAsk.tsx`의 `load` 반환값(R3).
4. 처리 내용은 `review_2026-12-22_003.md`의 `## 처리`를 참조한다.

## 개발 검증

- Windows: Vitest 74건, 타입검사, 빌드, 오프라인 감사, 코어 단위 시험 73건, 헤드리스 브라우저 미션 흐름 통과. Rust 소스는 `0a42dc5` 이후 바뀌지 않았다.
- 재현 시험 3건은 수정 전에 실패함을 확인했다.
- 미확인: 실제 모델 서버, Linux·macOS, 원격 CI.
