# US-001: 단일 바이너리 즉시 실행 및 멀티 디바이스 연결

---

## User Story ID
`US-001`

## 관련 Intent
`INT-001`

## 관련 Milestone
없음

---

## User Story

**As a** 폐쇄망·멀티 디바이스 환경의 개발자,
**I want** 외부 DB나 Docker 없이 단일 바이너리(`dot-nexus up` 또는 `hub`+`agent`)로 허브와 워커를 즉시 기동해 연결하고,
**So that** 개인 개발 머신, 로봇 현장 로컬망, 사내 폐쇄망 어디서든 10초 안에 멀티 에이전트 협업 환경을 열 수 있다.

---

## Acceptance Criteria

```gherkin
Given 외부 인터넷과 외부 인프라(Docker, PostgreSQL, Redis)가 없는 클린 로컬 머신에서
When  사용자가 `dot-nexus up`을 실행하면
Then  10초 이내에 `.nexus/` 상태 폴더가 초기화되고 내장 Web UI와 로컬 에이전트가 활성 상태로 기동된다.
```

- [ ] AC-1: `dot-nexus up` 실행 후 10초 이내 내장 Web UI에 접속 가능하며 외부 네트워크 요청이 0건이다.
- [ ] AC-2: `dot-nexus hub`와 다른 OS 머신의 `dot-nexus agent --hub <URL>` 연결 시 워커(기기·OS·worktree·어댑터)가 Web UI에 3초 이내 표시된다.
- [ ] AC-3: 네트워크 일시 단절 후 복구 시 에이전트 데몬이 자동 재연결된다.

---

## 기술 노트
- 관련 요구사항: `FR-001`, `FR-006`, `FR-012`, `NFR-001`, `NFR-002`, `NFR-004`
- 관련 기능 명세: `FUNC-001`
- mDNS(`FR-012`) 차단망에서는 `--hub http://<IP>:<port>` 명시 지정이 1급 기본 경로로 동작해야 한다.

## 우선순위
Must

## 크기 추정
M
