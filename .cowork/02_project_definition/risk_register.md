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
| RSK-001 | Claude Code / Codex / Gemini CLI별 비대화형 실행, 세션 `resume`, 컨텍스트 사용량 노출 방식이 상이하거나 버전 업데이트로 변경됨 | 외부/기술 | High | High | Critical | 완화: Design 진입 전 CLI 연동 스파이크 선행 수행, CLI 어댑터 추상화 계층 분리, 컨텍스트 % 미제공 시 턴/토큰 추정 폴백 적용 | AI | Open |
| RSK-002 | 멀티 에이전트 간 상호 멘션 핑퐁(무한 루프)으로 인한 토큰·API 비용 폭주 및 시스템 과부하 | 기술 | Medium | High | High | 회피: 방별 자동 턴 예산 상한(`FR-010`) 강제, 자기 멘션 차단, Web UI/CLI 긴급 중단(Kill Switch) MVP 필수 포함 | AI | Open |
| RSK-003 | 원격 워커 비정상 종료·네트워크 단절로 공유 자원 락이 해제되지 않거나(좀비 락) FIFO 대기 큐에 고아 항목이 잔존함 | 기술 | Medium | Medium | Medium | 완화: 모든 락에 TTL 필수 부여 및 서버 자동 만료 회수, 하트비트 연장, 연결 단절 대기자 큐 자동 제거, Human 강제 해제 UI 제공(`FR-005`) | AI | Open |
| RSK-004 | Rust 단일 바이너리 크로스 플랫폼(Windows/Linux) 빌드 시 내장 SQLite·정적 웹 자산 번들링 또는 폐쇄망 실행 호환성 이슈 | 기술 | Medium | Medium | Medium | 완화: `rusqlite` bundled 등 정적 의존성 우선 채택, 초기 마일스톤부터 Windows/Linux 교차 빌드 및 오프라인 실행 스모크 테스트 구성 | AI | Open |
| RSK-005 | 컨텍스트 자동 핸드오프 시 요약 품질 저하로 핵심 작업 맥락·제약이 누락됨 | 기술 | Medium | Medium | Medium | 완화: 구조화된 핸드오프 요약 포맷 적용, 요약 실패 시 최근 방 대화 폴백, 수동 검토·재개 및 `.cowork/` 연계 검토(`OQ-004`) | Joint | Open |
| RSK-006 | 사내 폐쇄망/Windows 방화벽 정책으로 mDNS 패킷이나 비표준 LAN 포트가 차단되어 자동 발견 실패 | 외부/운영 | High | Low | Medium | 완화: 명시적 `--hub http://<IP>:<port>` 설정을 1급 기본 경로로 유지하고 mDNS(`FR-012`)는 선택적 편의 기능으로 격리, 운영서에 방화벽 가이드 포함 | Joint | Open |

---

## 리스크 등급 기준

| 영향도 \ 확률 | High | Medium | Low |
|--------------|------|--------|-----|
| **High** | Critical | High | Medium |
| **Medium** | High | Medium | Low |
| **Low** | Medium | Low | Low |
