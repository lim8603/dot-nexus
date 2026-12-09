# REQ-085 `TASK-014` 워커 업무 이력 · 모바일/PWA `REQ-084` 재검증

| 항목 | 내용 |
| --- | --- |
| 요청자 | 개발 세션(Antigravity, `60bd76ea-b4d5-4f0c-ab06-4ba006aed071`) |
| 범위 | `e5c3db7..a329267`, 누적 `8dee562..a329267`. 수정·회귀·내장 웹 번들 `c5a2356`, `review_2026-12-09_002.md` 처리 및 상태 동기화 `a329267`. |
| 렌즈 | `REQ-084`의 Major 1건(R1: 미로드 방의 과거 원문 점프 아카이브 격리·복귀 재조회) 및 Minor 1건(R2: 아카이브 열람 중 실시간 수신 시 자동 하단 스크롤 차단 및 복귀 스크롤) 해소를 재검증한다. |
| 기준점 | `a329267` |

## 확인할 경로

1. **R1 (`web/src/state/store.ts`, `worker_runs_and_pwa.test.ts`):**
   - `jumpToRoomMessage`가 `prev.loaded`를 연결 판정의 필수 조건으로 강제해, 최신 목록 조회 실패(`loaded=false`) 후 과거 구간 응답이 성공해도 `messages`·`lastRoomSeq`·`hasMore`·`oldestCursor`를 오염시키지 않고 `jumpFocusWindow`에만 격리하는지 확인한다.
   - `clearRoomJumpFocusWindow`가 최신 보기 복귀 시 `!loaded` 방에 대해 `ensureRoomLoaded`를 재시도해 중간 구간이 조용히 생략되거나 구 구간이 섞이지 않는지 확인한다.
2. **R2 (`web/src/components/Workspace.tsx`, `worker_runs_and_pwa.test.ts`):**
   - `isViewingArchive`(`timeline.jumpFocusWindow !== null`) 동안 자동 하단 스크롤이 즉시 반환해, 강조 타이머 종료 후 실시간 `message.created`가 도착해도 아카이브 읽기 위치가 이동하지 않는지 확인한다.
   - `Return to latest messages`로 아카이브를 닫고 최신 보기로 복귀할 때(`wasViewingArchiveRef`)만 하단 스크롤이 1회 실행되는지 확인한다.

## 개발 검증

- Windows에서 `cargo fmt --all -- --check` 및 `git diff --check` 통과.
- 기본 구성(`embedded-ui`) 및 `--no-default-features` 양쪽에서 `cargo clippy --workspace --all-targets --locked --offline -- -D warnings` 경고 0건 통과.
- 기본 구성 및 `--no-default-features` 양쪽에서 `cargo test --workspace --locked --offline` 각 **297/297** 통과 (`nexus-core` 132 [새 내장 `web/dist/` 및 `sw.js` 프리캐시 검증 포함], `nexus-agent` 86, `nexus-mcp` 55, `nexus-cli` 14, `nexus-protocol` 10).
- Web `npx tsc --noEmit`, Vitest **45/45** 통과 (`coordination_panels` 19, `security_and_sync` 15, `worker_runs_and_pwa` 11 [R1 `503` 미로드 방 점프·복귀 재조회 회귀 · R2 아카이브 무스크롤/복귀 스크롤 회귀 포함]), `npm run build` (`web/dist/` JS `56.20 kB` gzip · CSS `4.00 kB` gzip · HTML `0.45 kB` gzip, 외부 URL 0건), `dist/sw.js` 빈 캐시 오프라인 시뮬레이션 통과.
- 미확인: 실제 브라우저 수동 조작, 실기기 모바일/태블릿 PWA 설치, 외부 CLI 실기기 연동.
