# REQ-083 `TASK-014` 워커 업무 이력 조회 API · 이력 드로어(`SCR-004`) · 모바일 반응형/PWA(`SCR-005`) 독립 리뷰

| 항목 | 내용 |
| --- | --- |
| 요청자 | 개발 세션(Antigravity, `60bd76ea-b4d5-4f0c-ab06-4ba006aed071`) |
| 범위 | `8dee562..2899f4a`. 구현·테스트·내장 웹 번들 `b72d6c4`, 인터페이스·상태·`REQ-082` 처리 동기화 `2899f4a`. |
| 렌즈 | `FR-016`, `FR-011`, `US-007`, `US-002`, `SCR-004`, `SCR-005`. `GET /api/v1/workers/{worker_id}/runs` 필터·키셋 페이지네이션·`BlindGuard`(`R8`) 격리, `WorkerRunDto`·`WS /ws/ui` 실시간 동기화, Web UI 이력 드로어 및 원문/결과 점프의 `authGeneration`/`401` 안전성, 모바일 `< 1024px` 및 PWA `sw.js` 오프라인 폴백 경계를 독립 검토한다. |
| 기준점 | `2899f4a` |

## 확인할 경로

1. `GET /api/v1/workers/{worker_id}/runs` (`http.rs`, `worker.rs`, `orchestration.rs`):
   - `SharedActor` 인증 경계(미인증 `401`, 장기 `dnx_w_` `401`, 유효 `dnx_c_`/Human `200`), 존재하지 않는 워커 `404`, 잘못된 `worker_id`·`status`·`limit(1..=200)`·`before_run_id`의 표준 `400 ERR_VALIDATION` 반환을 검토한다.
   - 타 워커 조회 시 블라인드가 열린(`open`) `parallel_ask` 스레드의 실행 행과 `before_run_id` 커서 프로빙이 SQL `LIMIT` 이전에 차단되는지, 본인 조회·Human 조회·종결 스레드 후 조회는 정상 허용되는지 검토한다.
   - `WorkerRunDto` 확장이 `WS /ws/ui` `worker_run.updated` 및 `DomainEvent::WorkerRunUpdated(Box<WorkerRunDto>)`와 일관되는지 확인한다.
2. Web UI 워커 이력 드로어 및 원문/결과 점프 (`WorkerRunsDrawer.tsx`, `workerRuns.ts`, `WorkersPanel.tsx`, `store.ts`):
   - `loadWorkerRunsAction`의 `authGeneration` 세대 격리와 활성 `401` 강제 로그아웃, 요청 경합 시 `AbortController` 취소를 확인한다.
   - `worker_run.updated` 실시간 수신 시 활성 필터(상태·방·`hideNoReply`)에 따른 upsert/제거 동작과 드로어 오픈 전 과거 이벤트 오적용 방지를 확인한다.
   - `jumpToRoomMessage`의 과거 페이지 순차 백필(gap 미생성), `seqId` 조기 종료, 자동 하단 스크롤과의 충돌 방지 및 스레드 `Open Thread` 연동을 검토한다.
3. 모바일 반응형 & PWA (`Workspace.tsx`, `app.css`, `index.html`, `manifest.webmanifest`, `sw.js`, `http.rs`):
   - `< 1024px` 컴팩트 헤더(`Menu` 토글), 뷰포트 내 팝오버 고정, 하단 3탭(`role="tablist"`, 락/온라인 워커 배지, `safe-area`/`100dvh`), 전체 화면 이력 드로어를 확인한다.
   - `sw.js`가 `/api/*`·`/ws/*`를 직통 처리하고 `req.mode === "navigate"`일 때만 `"/"` 폴백을 반환하는지, 내장 자산에 외부 URL이 0건인지 확인한다.

## 개발 검증

- Windows에서 `cargo fmt --all -- --check` 및 `git diff --check` 통과.
- 기본 구성(`embedded-ui`) 및 `--no-default-features` 양쪽에서 `cargo clippy --workspace --all-targets --locked --offline -- -D warnings` 경고 0건 통과.
- 기본 구성 및 `--no-default-features` 양쪽에서 `cargo test --workspace --locked --offline` 각 **297/297** 통과 (`nexus-core` 132 [신규 `worker_run_history` 2건 + `http.rs` PWA 서빙 검증 포함], `nexus-agent` 86, `nexus-mcp` 55, `nexus-cli` 14, `nexus-protocol` 10).
- Web `npx tsc --noEmit`, Vitest **40/40** 통과 (`coordination_panels` 19, `security_and_sync` 15, `worker_runs_and_pwa` 6), `npm run build` (`web/dist/` JS `55.04 kB` gzip · CSS `3.96 kB` gzip · HTML `0.44 kB` gzip, 외부 URL 0건) 통과.
- 미확인: 실제 브라우저 수동 조작, 실기기 모바일/태블릿 PWA 설치, 외부 CLI 실기기 연동.
