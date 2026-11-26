# REQ-007 Design Gate 3 최종 사인오프 확인 (`REQ-006` R1~R8 해소 `v1.5`)

| 항목 | 내용 |
| --- | --- |
| 요청자 | `Main (lim8603)` |
| 범위 | `3ad5489..769d5cb` (`review_2026-11-26_002.md` `## 처리` 기록 + `REQ-006` R1~R8 해소 반영본: `requirement_spec`, `domain_glossary`, `functional_spec`, `deliverable_plan`, `US-008`/`010`/`011`/`012`, `ADR-001`/`002`/`006`, `domain_model`, `data_model`, `interface_contract`, `ui_spec`, `coding_convention`, `task_registry`, `project_state`, `my_state`) |
| 렌즈 | `REQ-006` 지적 `R1`~`R8` 해소 완결성(① `worker_runs.mission_phase/mission_task_id`·`running` 실패/취소 자동 롤백, ② `threads.approved_by_human_id/approved_at` 영속·이벤트·UI 연결, ③ SQLite `humans` 단일 권위 저장소·`auth.json` 워커 해시 전용·재기동 미복원, ④ 상시 청취 혼합 디바운스 분류·직접 멘션 공용 팬아웃 4·만료 시점 원자 예약, ⑤ `service → infra::store::HubStore` 의존도 및 `AppState` 조립 지점 정합, ⑥ 평가 본인 수정/`Admin` 삭제 전용 정렬, ⑦ 모든 미션 `max_turns 3..=100` 통일 및 도달 불가 분기 제거, ⑧ `ambient` `message.stream_delta` 비노출) 및 Gate 3 최종 사인오프 가능 여부 |
| 배경 | `REQ-006` 보고서(`review_2026-11-26_002.md`, Critical 0 · Major 6 · Minor 2)의 8건을 전수 반영하고 `## 처리`를 기록했다. Human의 Gate 3 최종 승인 및 Build(`MS-1`) 착수를 위한 최종 사인오프 확인을 요청한다. |
| 기준점 | `769d5cb` |
