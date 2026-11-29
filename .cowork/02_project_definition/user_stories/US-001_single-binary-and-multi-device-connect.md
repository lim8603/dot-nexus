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

- [ ] AC-1: `dot-nexus up`은 기본 `127.0.0.1` 바인딩(`--host 0.0.0.0`으로 명시 변경 가능), `dot-nexus hub`는 기본 `0.0.0.0` 바인딩으로 10초 이내 기동되며, 브라우저·허브·데몬 전 프로세스의 외부 네트워크 요청이 0건이다(`BR-005`).
- [ ] AC-2: `dot-nexus hub`와 다른 OS 머신의 `dot-nexus agent --hub <URL> --token <TOKEN>` 연결 시 워커(기기·OS·worktree·어댑터)가 Web UI에 3초 이내 표시된다.
- [ ] AC-3: 네트워크 일시 단절 후 복구 시 에이전트 데몬이 10초 이내 자동 재연결된다.
- [ ] AC-4: 기본 기동 시 최초 방문 브라우저에 공개 정적 UI 로그인 화면이 열리고 유효 토큰 인증 후 대시보드에 진입하며, 로그인 경로·공개 정적 자산을 제외한 미인증 보호 API·미디어·WS 요청은 100% 차단(`401`/거부)된다. `--no-auth` 명시 시에만 인증이 해제되되 워커 채널의 Human 전용 명령 거부는 유지된다(`NFR-005`, `BR-007`).
- [ ] AC-5: mDNS 차단망에서도 `--hub http://<IP>:<port> --token <TOKEN>` 명시 폴백으로 정상 연결되고 허브가 동시 워커 20대 이상을 안정 처리하며(`NFR-003`), Windows(`x64`), Linux(`x64`/`arm64`), macOS(`aarch64-apple-darwin` 네이티브 빌드·테스트 / `x86_64-apple-darwin` 교차 빌드, `macos-latest`) 빌드·릴리즈 산출물이 생성된다(`NFR-004`, `DEC-020`, `Linux arm64`·`macOS x86_64` 실기기 스모크 선택).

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
