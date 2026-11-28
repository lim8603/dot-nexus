# Risk Register

> 식별된 리스크와 대응 전략 — 선제적 리스크 관리

---

## 목적

프로젝트 수행 중 예상되는 리스크를 **사전에 식별하고 대응 전략**을 수립한다.
AI는 기술적 리스크를, Human은 비즈니스/운영적 리스크를 주로 식별한다.

---

## Risk Register

| ID | 리스크 | 카테고리 | 발생 확률 | 영향도 | 등급 | 대응 전략 | 담당 | 상태 |
|---|---|---|---|---|---|---|---|---|
| RSK-001 | Claude Code / Codex / Gemini CLI별 비대화형 실행, 세션 `resume`, 컨텍스트 사용량 노출 방식이 상이하거나 버전 업데이트로 변경됨 | 외부/기술 | High | High | Critical | 완화: Design 진입 전 CLI 연동 스파이크(`B1`) 선행 수행, 공통 CLI 어댑터 트레이트 분리(`OQ-001` 확정), 폐쇄망 종단 검증은 범용 어댑터+로컬 실행 환경으로 격리, 컨텍스트 % 미제공 시 턴/토큰 추정 폴백 적용 | AI | Open |
| RSK-002 | 멀티 에이전트 간 상호 멘션 핑퐁(무한 루프)으로 인한 토큰·API 비용 폭주 및 시스템 과부하 | 기술 | Medium | High | High | 회피: 자기 멘션 및 코드블록 내 멘션 자동 디스패치 차단, 방별 턴 예산 상한(소진 시 추가 디스패치 차단) 및 Human 전용 Web UI/CLI 긴급 중단(Kill Switch) MVP 필수 포함(`FR-010`, `BR-006`, `BR-007`) | AI | Open |
| RSK-003 | 원격 워커 비정상 종료·네트워크 단절 또는 허브 크래시로 공유 자원 락이 해제되지 않거나(좀비 락) FIFO 대기 큐에 고아 항목이 잔존함 | 기술 | Medium | Medium | Medium | 완화: 모든 락에 TTL 필수 부여 및 서버 자동 만료 회수, 하트비트 연장, 연결 단절 대기자 및 허브 재기동 시 만료 락·고아 큐 자동 정리, Human 전용 강제 해제 UI 제공(`FR-005`, `NFR-006`, `BR-004`) | AI | Open |
| RSK-004 | Rust 단일 바이너리 크로스 플랫폼(Windows `x64` / Linux `x64`·`arm64` / macOS `aarch64`·`x86_64`) 빌드 시 내장 SQLite·경량 SPA(Vite → `rust-embed`) 번들링 또는 폐쇄망 실행 호환성 이슈 | 기술 | Medium | Medium | Medium | 완화: `rusqlite` bundled 등 정적 의존성 우선 채택, Vite 정적 번들 빌드 재현성 및 번들 크기 예산 관리(`OQ-005` 확정), 초기 마일스톤부터 Windows/Linux/macOS 빌드 및 오프라인 실행 스모크 테스트 구성(`NFR-004`) | AI | Open |
| RSK-005 | 컨텍스트 자동 핸드오프 시 요약 품질 저하 또는 새 세션 초기화·전환 기록 도중 중단으로 핵심 작업 맥락·제약이 누락됨 | 기술 | Medium | Medium | Medium | 완화: 구조화된 핸드오프 요약(필수 5개 섹션) `.nexus/` 선저장(`Pending`) → 새 세션 초기화 성공 확인 → SQLite 단일 트랜잭션으로 활성 세대 전환·`Completed` 원자 기록 후 이전 핸들 폐기·완료 게시(중단·중복 재시도 시 단일 활성 세대로 수렴), 기존 세션 요약 실패 시 최근 방 대화 폴백, `.nexus/` 독립 기본 + `.cowork/` 감지 시 선택 연계(`OQ-004` 확정, `FR-009`) | Joint | Open |
| RSK-006 | 사내 폐쇄망/Windows 방화벽 정책으로 mDNS 패킷이나 비표준 LAN 포트가 차단되어 자동 발견 실패 | 외부/운영 | High | Low | Medium | 완화: 명시적 `--hub http://<IP>:<port> --token <TOKEN>` 설정을 1급 기본 경로로 유지하고 mDNS(`FR-012`)는 선택적 편의 기능으로 격리, 운영서에 방화벽 가이드 포함 | Joint | Open |
| RSK-007 | 자율 미션(`FR-015`)의 다중 턴 실행 중 의도치 않은 코드/환경 변경, 예산 초과 또는 의장 워커 이탈로 인한 교착 | 기술 | Medium | High | High | 완화: 미션 전용 최대 턴·제한 시간 상한 강제, 기본 `계획 수립 후 1회 Human 승인` 체크포인트(`BR-008`), 공유 락 조율 및 Human Kill Switch 즉시 중단, 의장 `Offline` 시 Human 알림 및 인수·중단 | Joint | Open |
| RSK-008 | 공유 스킬(`SKILL.md`)에 악성/오류 지침 주입 또는 과대 스킬 부착으로 인한 컨텍스트 폭주·권한 오남용 | 보안/기술 | Low | High | Medium | 완화: 스킬 등록·수정·워커 할당은 `Admin` 전용 권한(`BR-007`)으로 제한, SQLite SHA-256 고정 검증, 스킬 단건 크기(`32 KiB`) 및 워커당 총 주입 크기(`64 KiB`) 상한 강제(`FR-017`) | AI | Open |
| RSK-009 | 방별 상시 청취(`Ambient Listener`) 워커의 불필요한 끼어들기(채팅 잡음), 로컬 GPU/토큰 과소비 또는 다수 상시 청취 워커 간 무멘션 연쇄 루프 | 기술/운영 | Medium | High | High | 회피·완화: `Admin` 전용 배치 및 방당 최대 `3`명 상한, 디바운스(`1.5s`)·워커별 쿨다운(`15s`)·`[[NO_REPLY]]` 침묵 프로토콜 적용, `listen_worker_messages` 기본 OFF(활성 시 `NO_REPLY` 포함 Per-Dispatch 방 턴 예산 차감), Kill Switch 즉시 중단 및 `BlindGuard` 스레드 제외(`FR-020`, `BR-006`) | AI | Open |

---

## 리스크 등급 기준

| 영향도 \ 확률 | High | Medium | Low |
|--------------|------|--------|-----|
| **High** | Critical | High | Medium |
| **Medium** | High | Medium | Low |
| **Low** | Medium | Low | Low |
