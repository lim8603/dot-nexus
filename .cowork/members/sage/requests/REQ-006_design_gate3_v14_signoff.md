# REQ-006 Design Gate 3 최종 검증 (`REQ-005` R1~R3 해소 + 다중 Human RBAC · 상시 청취 · 실용적 헥사고날 경계 `v1.4`)

| 항목 | 내용 |
| --- | --- |
| 요청자 | `Main (lim8603)` |
| 범위 | `1327f7b..3ad5489` (`review_2026-11-26_001.md` `## 처리` 기록 + `REQ-005` R1~R3 해소 + `FR-019` 다중 Human 개별 토큰/실용 협업형 RBAC + `FR-020` 방별 상시 청취·자율 개입 + `ADR-001` 실용적 헥사고날 모듈러 모놀리스 경계 반영본: `requirement_spec`, `domain_glossary`, `functional_spec`, `risk_register`, `deliverable_plan`, `user_story_registry`, `US-008`/`010`/`011`/`012`, `ADR-001`/`002`/`006`, `adr_registry`, `tech_stack`, `domain_model`, `data_model`, `interface_contract`, `ui_spec`, `coding_convention`, `milestone_registry`, `task_registry`, `project_state`, `my_state`) |
| 렌즈 | ① `REQ-005` R1~R3 해소 완결성 (`Paused` 수동 계획 보정·`ready-for-approval` CAS, `mission_tasks` 검증 `completed_run_id` 불변 스냅샷·재오픈 초기화·Human 수동 완료 제외, 마지막 일반 턴 상호 배타 종료 판정·승인형 `max_turns>=3`), ② `FR-019` 다중 Human 계정(`humans`)·개별 토큰·`Admin`/`Member`/`Worker` 3계층 RBAC·다중 평가자(`evaluator_human_id`)·`revoke`/마지막 `admin` 보호 정합성, ③ `FR-020` 방별 상시 청취(`room_ambient_workers`, `[[NO_REPLY]]`, 디바운스·쿨다운·`listen_worker_messages` 예산 차감·`BlindGuard` 제외) 루프·보안 경계, ④ `ADR-001` 실용적 헥사고날 모듈 경계(`coding_convention.md`) 및 20개 테이블/22개 Task Gate 3 최종 사인오프 가능 여부 |
| 배경 | `REQ-005` 보고서(`review_2026-11-26_001.md`, Critical 0 · Major 3 · Minor 0)의 3건을 전수 반영하고 `## 처리`를 기록했다. 아울러 2026-11-26 Human 확정으로 다중 Human RBAC(`MS-1`), 방별 상시 청취 모드(`MS-5`), 실용적 헥사고날 모듈러 모놀리스 아키텍처 기준을 `v1.4`에 통합했다. Gate 3 최종 승인 및 Build(`MS-1`) 진입 전 최종 크로스체크를 요청한다. |
| 기준점 | `3ad5489` |
