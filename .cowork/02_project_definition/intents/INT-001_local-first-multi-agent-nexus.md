# INT-001: 폐쇄망·로컬 퍼스트 병렬 멀티-에이전트 협업 허브 (dot-nexus)

> 프로젝트 고수준 목적 선언 — "무엇을 왜 만드는가"

---

## Intent ID
`INT-001`

## 상태
`Approved` *(2026-11-24 Human 승인)*

## 관계
없음

## 제목
폐쇄망·로컬 퍼스트 환경에서 여러 AI 에이전트와 사람이 단일 바이너리로 대화·자원 조율·동적 지휘·컨텍스트 핸드오프를 수행하는 멀티-에이전트 협업 허브(`dot-nexus`) 구축

## 배경 (Why)
- `dot-cowork`를 통해 Claude, Codex, Gemini를 순차 교대하며 컨텍스트를 이어가는 기반은 마련되었으나, 실제 개발은 `git worktree`와 멀티 디바이스(Windows 노트북·Windows 데스크탑·Linux 미니PC)에서 여러 AI 에이전트를 **병렬 실행**하는 방식으로 진화했다.
- 병렬 멀티-에이전트 작업에는 다섯 가지 구조적 문제가 존재한다:
  1. **공유 자원 경쟁:** 동일 머신·공유 환경의 Docker, DB, 포트, 빌드·로봇 장비 자원을 두고 충돌 발생.
  2. **크로스 디바이스·OS 협업 단절:** Linux 세션에서 Windows 테스트나 다른 기기 작업을 직접 요청하고 결과를 받기 어려움.
  3. **벤더 장벽과 대화 맥락 단절:** 서로 다른 AI 벤더·로컬 LLM·사람이 한 공간에서 100% 대화 맥락을 공유하기 어려움.
  4. **컨텍스트 한계와 수동 리셋 피로:** 세션 컨텍스트가 찰 때마다 사람이 새 창을 열거나 수동 핸드오프해야 함.
  5. **고정 지휘자 종속:** 특정 모델을 영구 지휘자로 고정하면 상황·모델 역량에 맞는 유연한 역할 교대가 불가능.
- 주 사용처가 개인 개발 환경뿐 아니라 **로봇 현장 로컬망(태블릿·모바일 휴대 이동 포함)**과 **회사 폐쇄망(외부 인터넷 단절)**이므로, 외부 클라우드·외부 계정·Docker/DB 스택 없이 자립 동작하는 로컬-퍼스트 구조가 필수적이다.

## 목표 (What)
1. **단일 바이너리 자립 아키텍처:** Rust 단일 바이너리(`dot-nexus`)에 허브(`dot-nexus-core`), 로컬 에이전트 데몬(`dot-nexus-agent`), MCP 서버(`dot-nexus-mcp`), 내장 SQLite, 로컬 파일/미디어 스토리지, 내장 초경량 Web UI(`rust-embed` / PWA)를 통합 배포한다.
2. **전 멤버 대화 맥락 공유 & 미디어 전송:** 방(Room) 기반 HTTP/WebSocket 메시징으로 사람과 모든 에이전트가 100% 대화 맥락을 공유하고, LAN 직통으로 이미지·영상·로그 파일을 무제한 공유한다.
3. **공유 자원 락 & 동적 지휘자 프로토콜:** Docker·DB·포트·장비 등의 공유 자원 락(FIFO 대기 큐·TTL·하트비트·강제 해제 포함)과 사람·에이전트 간 동적 지휘자(Leader-Agnostic) 위임/인수, 무한 루프 방지 가드레일을 제공한다.
4. **2계층 하이브리드 에이전트 연동:** 작업 중인 세션을 위한 능동 참여(`dot-nexus-mcp`)와, 유휴 상태에서 멘션 시 깨워 작업하는 경량 상시 데몬(`dot-nexus-agent`) + 교체 가능한 CLI 어댑터(Claude/Codex/Gemini + 범용 명령어 어댑터)를 제공한다.
5. **컨텍스트 자동 로테이션/핸드오프:** 고정 에이전트 정체성(`@worker-id`)과 일회용 LLM 세션을 분리해 작업 경계·임계치·수동 트리거(`/handoff`, UI 버튼)로 끊김 없이 세션을 교체한다. 기본은 `.nexus/` 독립 포맷이며, 워크트리에 `.cowork/`가 감지되면 선택 연계를 지원한다.
6. **오픈소스 공개 준비:** 외부 의존성 없이 단일 바이너리 실행만으로 누구나 10초 안에 시작할 수 있는 영문 공식 문서와 오픈소스 배포 기반을 갖춘다.

## 비목표 (What Not)
- **외부망·클라우드 경유 푸시 알림 게이트웨이(APNs/FCM 등):** 외부 인터넷과 벤더 계정 종속을 유발하므로 영구 비목표로 제외한다.
- **외부 클라우드·SaaS·멀티 테넌트 호스팅:** 외부 계정 가입, 도메인, PostgreSQL/Redis/Nginx/Docker 필수 구성은 도입하지 않는다.
- **범용 소비자 메신저 기능 복제:** 음성·영상 통화, 스티커, 읽음 카운트, 복잡한 조직도/SSO 권한 체계 등은 MVP 범위에서 제외한다.
- **특정 AI 벤더 영구 종속:** 특정 LLM을 고정 지휘자나 유일한 워커로 강제하지 않는다.
- **MVP 이후(Post-MVP) 확장 클라이언트:** 아래 클라이언트는 MVP 구현 범위에서 제외하되, 추후 자연스럽게 붙일 수 있도록 허브 HTTP/WS 프로토콜과 이벤트 스키마의 확장성을 열어둔다.
  - VS Code 확장 패널(Webview), SSH 관제용 `dot-nexus tui`
  - 사내 메신저(Mattermost/Zulip/Matrix) 선택형 브리지 어댑터
  - **동일 LAN 기반 모바일/태블릿 네이티브 앱 및 로컬 알림** *(폐쇄망 현장에서 태블릿 등을 휴대하며 협업하는 시나리오를 위한 후속 확장 후보; MVP에서는 반응형 Web UI/PWA로 LAN 접속 대응)*

## 성공 기준
- [ ] 외부 인터넷과 외부 DB/Docker 없이 단일 바이너리(`dot-nexus up`) 실행 후 10초 이내에 내장 Web UI와 로컬 에이전트가 기동된다.
- [ ] Windows와 Linux 멀티 디바이스 간 `dot-nexus hub` + `dot-nexus agent` 연결(공유 토큰 인증 포함)로 방 내 전 멤버(사람 + 2종 이상 AI 에이전트)가 실시간 대화 및 대용량 파일/이미지를 공유한다.
- [ ] 공유 자원 락 획득·FIFO 대기 큐 승격·TTL 만료·하트비트 연장·Human 강제 해제가 검증된다.
- [ ] 사람과 AI 에이전트 간 지휘자 위임/인수 및 턴 예산·긴급 중단(Kill Switch)에 의한 루프 차단이 검증된다.
- [ ] 에이전트 정체성(`@worker-id`)을 유지한 채 컨텍스트 핸드오프(임계치 또는 `/handoff`) 후 새 LLM 세션이 이전 맥락을 이어받아 작업을 수행한다.
- [ ] 오픈소스 공개를 위한 영문 공식 산출물(`README`, 사용자 가이드, 운영서 등 확정 대상)이 기준 문서로부터 일관되게 생성 가능하다.

## 제약 조건
- **기술·배포:** Rust 단일 바이너리 + 내장 SQLite + 로컬 파일 스토리지 + 내장 Web UI(`rust-embed`), 프로젝트 로컬 상태 폴더 `.nexus/`.
- **네트워크·보안:** 외부 인터넷 100% 차단(Air-Gapped LAN) 환경에서 CDN·외부 폰트·외부 API 호출 없이 완전 동작. 허브 최초 기동 시 공유 토큰 기본 활성화(`--no-auth`로 개인 신뢰 LAN 해제 허용).
- **플랫폼:** Windows(x64) 및 Linux(x64/arm64) 크로스 플랫폼 지원.
- **언어 및 라이선스:** 대화 및 `.cowork/` 작업 문서는 한국어, 공식 산출물(`docs/`, `README` 등)·소스코드·주석·커밋 메시지는 영어. 라이선스는 `dot-logger`와 동일한 `MIT OR Apache-2.0` 듀얼 라이선스(`LICENSE-MIT`, `LICENSE-APACHE`)를 적용한다.
- **개발 운영:** 1인(`lim8603`, `solo` 모드) 개발 + 메인 AI 세션과 독립 리뷰 AI 세션 병행 운영.

## 관련 문서
- 목록 문서: [intent_registry.md](../intent_registry.md)
- 요구사항 명세: [requirement_spec.md](../requirement_spec.md)
- 기능 명세: [functional_spec.md](../functional_spec.md)
- 도메인 용어집: [domain_glossary.md](../domain_glossary.md)
- 사용자 스토리 목록: [user_story_registry.md](../user_story_registry.md)
- 리스크 등록부: [risk_register.md](../risk_register.md)
- 산출물 계획: [deliverable_plan.md](../deliverable_plan.md)
- 보조 출처: [dot-nexus-idea-sketch.md](../../06_evolution/imported_context/dot-nexus-idea-sketch.md), [dot-nexus-ui-comparison.html](../../06_evolution/imported_context/dot-nexus-ui-comparison.html)
