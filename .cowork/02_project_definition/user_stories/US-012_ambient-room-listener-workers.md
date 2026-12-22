# US-012: 방별 상시 청취 · 자율 개입 워커(`Ambient Listener`) 운영

---

## User Story ID
`US-012`

## 관련 Intent
`INT-001`

## 관련 Milestone
`MS-5`

---

## User Story

**As a** 채팅방에 로컬/원격 AI를 팀원처럼 상주시켜 멘션 없이도 대화 맥락을 듣다가 필요할 때만 자연스럽게 의견을 보태게 하려는 관리자/개발자,
**I want** 방별로 상시 청취 워커(`room_ambient_workers`, 방당 최대 3명)와 개입 정책·디바운스·쿨다운·워커 메시지 청취 여부를 설정해, AI가 불필요할 때는 침묵(`[[NO_REPLY]]`)하고 도움이 될 때만 안전하게 끼어들게 하고,
**So that** 매번 `@worker-id`를 붙이지 않아도 상주 로컬 AI의 실시간 보조를 받으면서도 채팅 잡음과 무한 루프를 예방할 수 있다.

---

## Acceptance Criteria

```gherkin
Given admin이 특정 방에 로컬 AI 워커를 상시 청취(Ambient Listener) 모드로 배치했을 때
When  사람들이 멘션 없이 방 메인 타임라인에서 대화를 나누면
Then  디바운스 후 맥락을 전달받은 워커가 개입이 필요할 때만 응답을 게시하고 불필요하면 [[NO_REPLY]]로 침묵한다.
```

- [ ] AC-1: 상시 청취 워커가 배치된 방에서 멘션 없는 Human 메시지가 게시되면 `debounce_ms` 경과 후 `trigger_kind='ambient'`로 디스패치되며, 최종 판정 전까지 `WS /ws/ui`에 `message.stream_delta`를 발행하지 않는다. 개입 응답은 `message.created`로 원자 게시되고, 스트리밍 델타로 분할된 `[[NO_REPLY]]` 반환 시 UI 스트림·채팅 메시지 노출 없이 `worker_runs(suppressed_no_reply=1)`와 `worker_run.updated`만 기록된다(`REQ-006 R8`).
- [ ] AC-2: `listen_worker_messages=false`(기본)일 때 워커 메시지에는 반응하지 않으며, `true`인 경우에도 직접 멘션 3~4명 + 서로 다른 `debounce_ms`의 상시 청취 워커들, 적격 후보 0·1명, 잔여 예산 `0`/`1`/`3`, Human+Worker 혼합 디바운스 묶음에서 ① 직접 멘션 우선 예약(`messages.auto_fanout_used` 기록), ② 만료 단일 `BEGIN IMMEDIATE` 트랜잭션에서 `worker_runs(trigger_kind='ambient', status='queued')` 행 생성(`uq_worker_runs_ambient_dedup` 중복 방지)과 `messages.auto_fanout_used`·`rooms.auto_turn_count`의 **실제 선택 수(`selected.len()`)** 원자 차감 동시 기록, ③ 허브 **`DispatchFence (RwLock)` + 워커별 `WorkerOutboundGate`(단일 FIFO WS 송신 큐)**로 `dispatch_start`(`CAS + dispatch.request FIFO 적재`)와 `kill_switch`(`DB 취소 커밋 + 게이트 등록 + dispatch.cancel FIFO 적재`)를 단일 직렬화 구간으로 결합하고 데몬 `cancelled_run_ids` 툼스톤을 이중 방어선으로 유지해, **취소 선확정(DB 취소 커밋 직후·게이트 등록 직전 중단점 포함)** 시 `dispatch.request` 배제·**워커 기동 0회**·예약/예산 각 1건, **요청 선적재** 시 동일 FIFO 순서 취소 수렴, 전송 실패·허브 중단/재기동 시 정확히 1건 정리(중복 호출·차감 0건, 보수적 단조 예산 유지)를 보장한다(`REQ-006 R4`, `REQ-007 R5`, `REQ-008 R4`, `REQ-009 R2`, `REQ-010 R1`).
- [ ] AC-4: 청취 워커가 바쁜 동안 온 Human 메시지는 가장 최근 것 하나를 워커가 한가해진 뒤(개입했다면 쿨다운 뒤) 정확히 한 번 듣고, 새 Human 메시지나 Kill Switch가 오면 버린다(`DEC-022`).
- [ ] AC-3: `parallel_ask` 블라인드 및 모든 스레드 내부 메시지(`thread_id IS NOT NULL`)는 상시 청취 대상에서 원천 제외되며, `member`/`worker`의 상시 청취 설정 변경은 `403`으로 거부된다.

---

## 기술 노트
- 관련 요구사항: `FR-020`, `FR-010`, `FR-016`, `BR-006`, `BR-007`
- 관련 기능 명세: `FUNC-012`
- 관련 ADR: `ADR-006`

## 우선순위
Must

## 크기 추정
M
