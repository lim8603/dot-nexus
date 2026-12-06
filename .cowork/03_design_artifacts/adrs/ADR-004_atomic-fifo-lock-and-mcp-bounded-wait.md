# ADR-004: SQLite 단일 원자 트랜잭션 공유 자원 락 · FIFO 대기 큐 및 MCP Bounded Wait 프로토콜

---

## ADR ID
`ADR-004`

## 제목
SQLite `BEGIN IMMEDIATE` 단일 트랜잭션 기반 공유 자원 락·FIFO 자동 승격 및 `dot-nexus mcp` Bounded Wait 프로토콜

## 상태
Accepted *(2026-11-25 Human 확정 `D3`, `D5`, `OQ-003`, `BR-004`)*

## 날짜
2026-11-25

---

## ADR 필요성 판단
- [x] 확장성: 병렬 에이전트(상시 데몬 + 단발 MCP 세션) 간 기아(starvation)·새치기·좀비 락 없이 공정한 상호 배제를 보장한다.
- [x] 운영 영향: 허브 강제 종료 후 재기동 복구(`NFR-006`) 및 단절 대기자 자동 정리 신뢰성을 결정한다.
- [x] 제약: MCP 툴 호출 타임아웃과 서버 푸시 이벤트 모델 사이의 프로토콜 계약을 고정한다.

---

## Context (맥락)
`FR-005`와 `BR-004`는 공유 자원 락에 대해 (1) 단일 소유자 + 필수 TTL, (2) 서버 측 FIFO 대기 큐, (3) 반납·TTL 만료·Human 강제 해제 시 단일 원자적 트랜잭션으로 최선두 활성 대기자 자동 승격 및 신규 요청의 새치기 금지, (4) 연결 단절 대기자 및 허브 재기동 시 만료 락·고아 큐 자동 정리(`NFR-006`)를 요구한다. 한편 `dot-nexus mcp`는 상시 WS 데몬과 달리 LLM의 단발성 툴 호출로 동작하므로 대기 수신 프로토콜을 확정해야 한다.

## Decision Drivers (결정 요인)
- 원자성·공정성: 해제와 승격 사이에 틈이 있으면 신규 요청이 선두 대기자를 추월(새치기)하는 레이스 컨디션 발생.
- MCP 호환성: Claude/Codex/VS Code 등 MCP 호스트의 툴 호출 타임아웃에 걸리지 않으면서 불필요한 폴링 턴 소모 최소화.
- 장애 복구: 워커/MCP 프로세스 크래시 또는 허브 강제 종료 후 좀비 락·고아 대기자 0건.

## Options Considered (검토한 옵션)

### Option A: SQLite `BEGIN IMMEDIATE` 단일 쓰기 트랜잭션 + 인메모리 `tokio::sync::Notify` + MCP Bounded Wait(기본 30초) & 내부 WS 하트비트
- 장점:
  - 모든 락 획득·갱신·해제·만료 정리·강제 해제가 단일 쓰기 트랜잭션에서 "만료 스윕 → 선두 활성 대기자 확인 → 승격/대기 등록"을 원자적으로 수행해 새치기 불가.
  - `acquire_lock(wait_timeout_sec = 30, 범위 0..=120)`으로 짧은 락은 1회 MCP 호출로 즉시 획득하고, 긴 락은 큐 순번을 유지한 채 `queued` 상태를 반환해 LLM이 멱등 재대기 가능.
  - `dot-nexus mcp`가 허브와 경량 백그라운드 WS 세션(`connection_id`)을 유지하므로 MCP 프로세스 종료 즉시 서버가 연결 단절을 감지해 고아 대기자를 자동 제거.
- 단점: `dot-nexus mcp`가 stdio 외에 허브로의 백그라운드 WS 1개를 유지해야 함(자원 사용량 < 5 MB).

### Option B: 순수 Non-blocking 폴링 전용
- 단점: 5~10초짜리 짧은 빌드 락에도 LLM이 여러 턴을 소비하며 `acquire_lock`/`list_locks`를 반복 호출해야 함.

### Option C: 무제한 블로킹 대기
- 단점: MCP 클라이언트의 툴 호출 타임아웃(보통 60~120초) 초과로 호출 실패 및 상태 불일치 유발.

## Decision (결정)
**Option A**를 채택하고 기본 정책 수치를 아래와 같이 확정한다.
1. **기본 수치 (`D5`):**
   - 기본 락 TTL `default_ttl_sec = 300` (허용 `10`..=`3600`초).
   - 자동 하트비트 갱신 주기: TTL의 `1/3` (예: 300초 TTL 시 100초).
   - FIFO 큐 기본 대기 만료 `default_queue_timeout_sec = 600` (허용 `10`..=`3600`초).
   - 허브 만료 스윕 타이머: `1`초 주기 + 모든 락 변경/조회 트랜잭션 진입 시 지연 스윕 병행.
   - 연결 단절 감지: WS Ping/Pong 하트비트 `5`초 주기, `15`초 무응답 시 단절 판정 → 해당 `connection_id`의 모든 대기 큐 항목 즉시 삭제.
   - 2단계 전달 확인(`require_delivery_ack = true`, MCP `stdout` 공개 경계, `REQ-058`~`061`): 허브는 락의 전달 상태를 **`Pending(0)` → `Publishing(1)` → `Published(2)`** 3단계로 관리한다.
     - `Pending(0)`: 획득/승격 직후 선확정 전 상태. WS 단절·대체·재기동 시 즉시 반납 및 FIFO 선두 대기자 승격.
     - `Publishing(1)`: `stdout` 쓰기 직전 `POST /confirm(stage="publishing")` 커밋 상태. `lock_request_refs`를 유지하며 `request_id`가 제공된 경우 `lock_cancelled_requests` 툼스톤 및 활성 참조 존재를 검증해 취소된 요청의 지연 확인을 거절한다(`request_id` 생략 REST 호출은 기존 호환 분기 유지). `confirmed: true` 응답에는 허브 시각 기준 잔여 유효 시간 `remaining_ttl_ms`가 포함되며, MCP는 `attempt_started + remaining_ttl_ms` 단조 시계 기한을 계산해 사전 검사·큐 삽입~개행 완료 단일 기한(전용 OS 스레드 `SyncStdoutWriter`로 실제 OS 파이프 쓰기 완료를 확인하고 본문 완료→기한 재확인→1바이트 `\n` 2단계 쓰기, 쓰기 시작 전 잔여 TTL `> 500ms` 미달 시 0바이트 `ERR_STALE_LEASE`, 허브 만료 `200ms` 전 쓰기 마감 및 **이미 끝난 `\n` 완료 통지를 취소·마감보다 우선 채택하며 `Writing` 중 정상 EOF 시 `wait_deadline`까지 완료 통지를 대기**해 호스트가 읽은 락을 `Written`으로 확정; 실제로 정체된 **락 보유 프레임(`acquired_locks`/`min_lock_deadline`)의 `\n`에 한해** 실시간 `stalled_newline_abort` 취소 토큰을 발동해 stdin EOF 선행 여부와 무관하게 5s in-flight·3s 드레인 대기를 즉시 중단하고 만료 전 CLI 프로세스 즉시 종료; 락이 없는 일반 응답의 `\n` 정체는 비상 종료를 세우지 않아 이미 공개된 락의 3s 드레인을 보존)·최종 확인(백오프·재연결 대기·HTTP 왕복 전 구간)을 모두 동일 시간 기준으로 통제한다(`REQ-064 R2/R3`, `REQ-065 R1/R3`, `REQ-066 R1`, `REQ-067 R1/R2`, `REQ-068 R1`). 소유 WS 연결이 살아 있는 동안에는 `publish_grace_until = NULL`로 유지하며, 공개 전 실패·취소는 `DELETE /wait?rollback_confirmed=true`로 즉시 회수한다(남은 참조가 0일 때만 반납). 공개 완료 후 `stage="published"`는 첫 시도부터 MCP `PublishFinalizerPool`이 `(resource, lease_id)`당 단일 엔트리로 추적하며 동시 실행 상한(`64`)을 개별 HTTP 시도에만 적용해 일시 실패 시 백오프 중 슬롯을 즉시 반납하고 `fresh_queue`(`attempt == 0`) 최대 3회 연속 디스패치 뒤 `retry_queue`에 최소 25% 실행 기회를 보장한다(`REQ-066 R2`). 동일 `(resource, lease_id)` 재획득 시 미만료 생존 엔트리는 만료 정리 전에 기한을 연장하고 이미 취소된 엔트리는 병합하지 않고 새 `task_id` 엔트리로 교체하며(`REQ-066 R3`), 허브 재기동·WS 재연결 중 구 `dnx_c_` 토큰이 `401 ERR_UNAUTHORIZED`를 받으면 백그라운드 WS 세션에 `notify_token_unauthorized`로 반열림 구 소켓 즉시 재연결(진행 중 `Ping`/`Pong`/`Heartbeat` 송신 중에도 `send_ws_msg_interruptible`로 즉시 인터럽트)을 유도하고 동일 구 토큰으로 중복 요청하지 않은 채 `wait_for_fresh_conn_token_after`로 토큰 교체를 대기해 새 `dnx_c_`로 최종 확인을 복구한다(엔트리당 생애 인증 복구 상한 `2`회 초과 시 공유 WS를 더 이상 끊지 않고 오류 기록 후 확정 종료하며, WS 전환 없이 유한 상한 `1.5s` 초과 또는 `Fatal`/`Stopped` 세션도 확정 종료, `REQ-069 R1`, `REQ-070 R1`, `REQ-071 R1/R2`). 명시적 `release_lock`/`renew_lock` 시 진행 중 첫 시도까지 즉시 취소·세션 툼스톤 등록으로 늦은 재시도를 차단한다(`REQ-064 R1/R4`, `REQ-065 R2/R3`). 정상 `stdin` EOF·개행 후 `flush` 실패·비-락 응답 개행 정체 종료 시 WS를 닫기 전 최대 `3`초간(`PUBLISH_FINALIZE_SHUTDOWN_TIMEOUT`) 실행 중·대기열 전체를 드레인하며, 종료 드레인 기한 안에 끝내 복구되지 못하거나 비상/강제 종료되어 **WS가 단절되거나 허브가 재기동될 때** `publish_grace_until = now + lock_publishing_grace_sec`(기본 `5`초) 유예 타이머가 시작되어 만료 시 1초 만료 스윕·부팅 복구·락 진입점에서 자동 회수 및 선두 대기자 원자 승격한다.
     - `Published(2)`: `stdout` 개행(`\n`) 공개 직후 `POST /confirm(stage="published")`·`renew_lock`·일반 REST(`require_delivery_ack = false`)로 확정된 영구 상태. `lock_request_refs`를 비우며 지연 롤백·WS 단절·허브 재기동과 무관하게 전체 TTL 만료 또는 명시적 `release_lock`까지 보존한다. 모호 구간(개행 출력 직후~`Published` 확정 직전 강제 종료)에서 재개한 호스트는 `renew_lock(lease_id)` Fencing Token으로 소유권을 확인·확정한다.
2. **원자적 승격 불변식 및 Fencing Token (`lease_id`, `R3`):**
   - `hub_state.next_lease_id` 단조 증가 카운터로 **모든 즉시 획득 및 FIFO 자동 승격마다 고유한 `lease_id`(Fencing Token)**를 발급해 반환한다.
   - `acquire_lock`: ① 만료 락/대기자 정리 → ② 요청자(서버 인증 `authenticated_worker_id`)가 이미 소유자면 기존 `lease_id` 유지 + TTL 멱등 갱신(`acquired`) → ③ 요청자가 이미 큐에 있으면 기존 순번 유지(`queued`) → ④ 활성 소유자가 없고 활성 큐도 비어 있을 때만 새 `lease_id` 발급 후 즉시 `acquired` → ⑤ 그 외에는 큐 말미 등록(`queued`).
   - `renew_lock` / `release_lock`: 반드시 **`(resource_name, authenticated_worker_id, lease_id)`** 일치를 단일 `BEGIN IMMEDIATE` 트랜잭션에서 검증한다. 만료된 이전 점유의 지연 `renew`/`release` 요청이 동일 워커·동일 연결의 새 점유에 도달해도 `lease_id` 불일치로 **`409 ERR_STALE_LEASE`**를 반환해 새 점유를 훼손하지 않는다.
   - `release_lock` / TTL 만료 / Human `force_release`: 단일 `BEGIN IMMEDIATE` 트랜잭션에서 기존 소유자 제거 + 최선두 활성 대기자(`ORDER BY seq ASC LIMIT 1`)에 새 `lease_id`를 발급해 즉시 새 소유자(`expires_at = now + requested_ttl_sec`)로 승격 + 커밋 후 `Notify` 및 `lock.promoted`(새 `lease_id` 포함) 이벤트 브로드캐스트.
3. **허브 재기동 복구 (`NFR-006`):**
   - 허브 부팅 직후 `locks`의 만료 항목을 삭제하고, 재기동 시점에는 모든 기존 TCP/WS 연결이 끊긴 상태이므로 `lock_waiters`의 고아 항목을 전량 정리(감사 로그 기록)한 뒤 서버 리스닝을 시작한다.

## Consequences (결과)

### 긍정적
- 동시 경합·TTL 만료·강제 해제 상황에서도 새치기와 기아가 구조적으로 발생하지 않음.
- MCP 단발 호출의 타임아웃 리스크와 과도한 폴링 토큰 낭비를 동시에 회피함.

### 부정적 / Trade-off
- 허브 재기동 시 대기 중이던 FIFO 큐는 연결 단절과 동일하게 초기화되므로, 재연결된 클라이언트가 재요청해야 함(`NFR-006` 요구사항과 정확히 일치).

## 관련 문서
| 항목 | 참조 |
|------|------|
| 관련 Intent | `INT-001` |
| 관련 Milestone | `MS-2`, `MS-3` |
| 관련 Requirement / User Story | `FR-005`, `FR-007`, `NFR-006`, `BR-004`, `BR-007`, `OQ-003`, `US-003`, `US-005` |
| 관련 ADR | `ADR-001`, `ADR-002` |
