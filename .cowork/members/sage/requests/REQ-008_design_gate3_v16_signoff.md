# REQ-008 Design Gate 3 최종 사인오프 확인 (`REQ-007` R1~R6 해소 `v1.6`)

| 항목 | 내용 |
| --- | --- |
| 요청자 | `Main (lim8603)` |
| 범위 | `769d5cb..366b2a6` (`review_2026-11-26_003.md` `## 처리` 기록 + `REQ-007` R1~R6 해소 반영본: `requirement_spec`, `domain_glossary`, `functional_spec`, `deliverable_plan`, `US-008`/`010`/`011`/`012`, `ADR-002`/`006`, `domain_model`, `data_model`, `interface_contract`, `ui_spec`, `task_registry`, `project_state`, `my_state`) |
| 렌즈 | `REQ-007` 지적 `R1`~`R6` 해소 완결성(① `worker_runs.mission_task_id` 불변 감사 키·삭제/재생성 타 작업 재해석 원천 차단, ② `mission_tasks` `done`의 `worker_runs.status == 'succeeded'` 엄격 확정·`409 ERR_RUN_NOT_SUCCEEDED`·데몬 `run.completed` 단일 트랜잭션 원자 커밋, ③ `POST /threads/:id/approve` 3액션 `approve`/`revise`/`cancel` 상호 배타 분기·이전 승인 기록 보존, ④ `ADR-002` Case A/B/C 기본 `up` 메모리 `admin` → 영속 모드 자동 전환 및 회전·폐기 불변, ⑤ `messages.auto_fanout_used` 공용 팬아웃 직렬화·`selected.len()` 실선택 차감, ⑥ `threads.max_turns IS NOT NULL` `CHECK` 제약) 및 Gate 3 최종 사인오프 가능 여부 |
| 배경 | `REQ-007` 보고서(`review_2026-11-26_003.md`, Critical 0 · Major 5 · Minor 1)의 6건을 전수 반영하고 `## 처리`를 기록했다. Human의 Gate 3 최종 승인 및 Build(`MS-1`) 착수를 위한 최종 사인오프 확인을 요청한다. |
| 기준점 | `366b2a6` |
