# REQ-009 Design Gate 3 최종 사인오프 확인 (`REQ-008` R1~R4 해소 `v1.7`)

| 항목 | 내용 |
| --- | --- |
| 요청자 | `Main (lim8603)` |
| 범위 | `366b2a6..360f720` (`review_2026-11-26_004.md` `## 처리` 기록 + `REQ-008` R1~R4 해소 반영본: `requirement_spec`, `domain_glossary`, `functional_spec`, `deliverable_plan`, `US-008`/`010`/`011`/`012`, `ADR-002`/`006`, `domain_model`, `data_model`, `interface_contract`, `task_registry`, `project_state`, `my_state`) |
| 렌즈 | `REQ-008` 지적 `R1`~`R4` 해소 완결성(① `mission_tasks.task_revision`·`worker_runs.mission_task_revision` 불변 개정 귀속·재오픈/재승인 후 구 실행 및 지연 완료 차단 `409 ERR_STALE_TASK_REVISION`, ② 배정 작업 데몬 구조화 결과 `` ```nexus-task-result `` 형식·`in_progress`/`blocked`/오류 미승격·유효 `done` `run.completed` 단일 트랜잭션 원자 커밋, ③ 호스트 로컬 복구 명령 `dot-nexus admin user reset-admin-token --data-dir .nexus` 및 `revoked` 재활성화 금지, ④ 상시 청취 예약 시 동일 `BEGIN IMMEDIATE` 트랜잭션의 `worker_runs(queued)` 동시 생성·`uq_worker_runs_ambient_dedup`·전송 전 Kill Switch/실패/허브 재기동 정리·보수적 단조 예산) 및 Gate 3 최종 사인오프 가능 여부 |
| 배경 | `REQ-008` 보고서(`review_2026-11-26_004.md`, Critical 0 · Major 4 · Minor 0)의 4건을 전수 반영하고 `## 처리`를 기록했다. Human의 Gate 3 최종 승인 및 Build(`MS-1`) 착수를 위한 최종 사인오프 확인을 요청한다. |
| 기준점 | `360f720` |
