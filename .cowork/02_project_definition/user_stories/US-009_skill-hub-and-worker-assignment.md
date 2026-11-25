# US-009: 스킬 공유 저장소 및 워커별 스킬 할당·자동 주입

---

## User Story ID
`US-009`

## 관련 Intent
`INT-001`

## 관련 Milestone
`MS-6`

---

## User Story

**As a** 역할별 전문 지침(리뷰어, 로보틱스 디버거, 아키텍트 등)을 여러 AI 워커에 일관되게 적용하려는 개발자,
**I want** `.nexus/skills/`에 공용 스킬을 저장·공유하고 개별 워커별로 스킬을 할당해 어댑터 실행과 핸드오프 시 자동 주입되도록 하고,
**So that** CLI 종류나 세션 교체와 무관하게 각 워커가 일관된 역할 규칙과 작업 기준을 유지할 수 있다.

---

## Acceptance Criteria

```gherkin
Given `.nexus/skills/<slug>/SKILL.md`에 공용 스킬이 등록되어 있을 때
When  Human이 특정 워커에 해당 스킬을 할당하면
Then  다음 어댑터 호출과 핸드오프 부트스트랩 프롬프트에 스킬 지침이 크기 상한 내에서 결정론적으로 자동 주입된다.
```

- [ ] AC-1: Human Admin API/CLI로 등록·SQLite `sha256` 고정된 `.nexus/skills/<slug>/SKILL.md` 스킬을 워커에 할당·해제하면 다음 턴과 핸드오프 부트스트랩 프롬프트에 자동 주입된다.
- [ ] AC-2: 디스크 스킬 파일이 무단 변조되어 SQLite `sha256`과 불일치하면 로드가 거부(`ERR_SKILL_INTEGRITY_MISMATCH`)·경고되며, 스킬 단건(`32 KiB`)·워커 합산(`64 KiB`) 초과 및 `slug` 경로 이탈 시도는 `400`으로 차단된다.
- [ ] AC-3: 스킬 생성·수정·삭제·리로드 및 워커 할당 변경은 기본/`--no-auth` 모드 모두에서 워커 채널 호출 시 `403 Forbidden`으로 차단된다(`BR-007`).

---

## 기술 노트
- 관련 요구사항: `FR-017`, `FR-008`, `FR-009`, `BR-007`, `RSK-008`
- 관련 기능 명세: `FUNC-009`

## 우선순위
Must

## 크기 추정
M
