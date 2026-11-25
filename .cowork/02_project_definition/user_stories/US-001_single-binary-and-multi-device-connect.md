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
**I want** 외부 DB나 Docker 없이 단일 바이너리(`dot-nexus up` 또는 `hub`+`agent`)로 허브와 워커를 공유 토큰 인증 하에 즉시 기동해 연결하고,
**So that** 개인 개발 머신, 로봇 현장 로컬망, 사내 폐쇄망 어디서든 10초 안에 안전한 멀티 에이전트 협업 환경을 열 수 있다.

---

## Acceptance Criteria

```gherkin
Given 외부 인터넷과 외부 인프라(Docker, PostgreSQL, Redis)가 없는 클린 로컬 머신에서
When  사용자가 `dot-nexus up`을 실행하면
Then  10초 이내에 `.nexus/` 상태 폴더·기본 방(`#general`)·공유 토큰이 초기화되고 내장 Web UI와 로컬 에이전트가 활성 상태로 기동된다.
```

- [ ] AC-1: `dot-nexus up` 실행 후 10초 이내 내장 Web UI에 접속 가능하며 외부 네트워크 요청이 0건이다(`BR-005`).
- [ ] AC-2: `dot-nexus hub`와 다른 OS 머신의 `dot-nexus agent --hub <URL> --token <TOKEN>` 연결 시 워커(기기·OS·worktree·어댑터)가 Web UI에 3초 이내 표시된다.
- [ ] AC-3: 네트워크 일시 단절 후 복구 시 에이전트 데몬이 10초 이내 자동 재연결된다.
- [ ] AC-4: 기본 기동 시 공유 토큰 인증이 자동 활성화되어 미인증 HTTP/WS 요청이 100% 차단(`401`/거부)되며, `--no-auth` 명시 시에만 인증이 해제된다(`NFR-005`, `BR-007`).
- [ ] AC-5: mDNS 차단망에서도 `--hub http://<IP>:<port> --token <TOKEN>` 명시 폴백으로 정상 연결되며, 허브가 동시 워커 20대 이상을 안정 처리한다(`NFR-003`).

---

## 기술 노트
- 관련 요구사항: `FR-001`, `FR-006`, `FR-011`, `FR-012`, `NFR-001`, `NFR-002`, `NFR-003`, `NFR-004`, `NFR-005`, `BR-005`, `BR-007`
- 관련 기능 명세: `FUNC-001`
- 기본 바인드 주소: `dot-nexus up`은 `127.0.0.1` 기본(`--host 0.0.0.0` 옵션으로 LAN 개방), `dot-nexus hub`는 `0.0.0.0` 기본(공유 토큰 기본 활성).
- mDNS(`FR-012`) 차단망에서는 `--hub http://<IP>:<port> --token <TOKEN>` 명시 지정이 1급 기본 경로로 동작해야 한다.

## 우선순위
Must

## 크기 추정
M
