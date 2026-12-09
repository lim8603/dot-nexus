# REQ-084 `TASK-014` 워커 업무 이력 · 모바일/PWA `REQ-083` 재검증

| 항목 | 내용 |
| --- | --- |
| 요청자 | 개발 세션(Antigravity, `60bd76ea-b4d5-4f0c-ab06-4ba006aed071`) |
| 범위 | `2899f4a..e5c3db7`, 누적 `8dee562..e5c3db7`. 수정·회귀·내장 웹 번들 `92a2da4`, `review_2026-12-09_001.md` 처리 및 상태 동기화 `e5c3db7`. |
| 렌즈 | `REQ-083`의 Major 3건(R1~R3) 및 Minor 1건(R4) 해소 여부, 지연 REST vs WS 오버레이 병합과 커서 보존, PWA 최초 설치 프리캐시 및 오프라인 셸 로드, 550건 초과 과거 원문 아카이브 점프 및 스레드 결과 메시지 포커스, `QueryRejection`의 `ERR_VALIDATION` 표준화를 재검증한다. |
| 기준점 | `e5c3db7` |

## 확인할 경로

1. **R1 (`store.ts`, `workerRuns.ts`, `WorkerRunsDrawer.tsx`):** `subscribeWorkerRunUpdates` 동기 구독과 요청 세대별 `liveOverridesRef`, `reconcileWorkerRunsPage`(`replace`/`append`)가 지연된 첫 페이지·새로고침·이전 페이지 REST 응답에서 최신 WS 상태 역행 및 필터 제거 항목 재등장을 모두 차단하고 서버 페이지 커서를 유지하는지 확인한다.
2. **R2 (`vite.config.ts`, `web/public/sw.js`, `web/dist/sw.js`, `http.rs`):** `injectSwPrecachePlugin`이 현재 빌드의 모든 `/assets/*.js`·`/assets/*.css`와 SHA-256 해시 버전을 `dist/sw.js` `SHELL_ASSETS`/`CACHE_NAME`에 주입해 최초 설치 직후 오프라인 전환 시 UI 셸과 필수 번들이 캐시에서 로드되고 `/api/*`·`/ws/*`는 직통 처리되는지 확인한다.
3. **R3 (`store.ts`, `WorkerRunsDrawer.tsx`, `ParallelAsk.tsx`, `Workspace.tsx`, `app.css`):** `jumpToRoomMessage`가 `before_seq = seqId + 1`과 `after_seq = seqId` 병렬 조회로 550건 이상 오래된 원문에도 즉시 도달하고, 미연결 구간은 기존 최신 타임라인·`oldestCursor`·`resyncCursor`를 보존한 채 `jumpFocusWindow`로 표시·복귀하는지, 스레드 실행에 `result_message_id`가 있을 때 `Jump to Result`가 `ParallelAskThread`의 대상 워커 카드와 결과 메시지를 직접 펼쳐 포커스하는지 확인한다.
4. **R4 (`http.rs`, `worker_run_history.rs`):** `list_worker_runs_handler`의 `Result<Query<...>, QueryRejection>` 매핑이 `limit=-1`, `limit=abc`, 정수 오버플로, 잘못된 `hide_no_reply` 입력에 HTTP `400`과 표준 JSON `ERR_VALIDATION` 본문을 반환하는지 확인한다.

## 개발 검증

- Windows에서 `cargo fmt --all -- --check` 및 `git diff --check` 통과.
- 기본 구성(`embedded-ui`) 및 `--no-default-features` 양쪽에서 `cargo clippy --workspace --all-targets --locked --offline -- -D warnings` 경고 0건 통과.
- 기본 구성 및 `--no-default-features` 양쪽에서 `cargo test --workspace --locked --offline` 각 **297/297** 통과 (`nexus-core` 132 [R2 내장 `sw.js` 번들 포함 단언 · R4 쿼리 오류 회귀 포함], `nexus-agent` 86, `nexus-mcp` 55, `nexus-cli` 14, `nexus-protocol` 10).
- Web `npx tsc --noEmit`, Vitest **43/43** 통과 (`coordination_panels` 19, `security_and_sync` 15, `worker_runs_and_pwa` 9 [R1 3경로 경합 · R3 `seq=15` 아카이브 점프/복귀 · R3 다중 워커 스레드 포커스 포함]), `npm run build` (`web/dist/` JS `56.11 kB` gzip · CSS `4.00 kB` gzip · HTML `0.44 kB` gzip, 외부 URL 0건).
- 빈 캐시 + 네트워크 차단 Node VM 시뮬레이션에서 `dist/sw.js` 설치 직후 `/`, `/rooms/general`, `/assets/index-C5tZrdbn.js`, `/assets/index-CxuOK8NW.css` 캐시 적중 및 `/api/*`·`/ws/*` 바이패스 확인.
- 미확인: 실제 브라우저 수동 조작, 실기기 모바일/태블릿 PWA 설치, 외부 CLI 실기기 연동.
