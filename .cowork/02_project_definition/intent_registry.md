# Intent Registry

> 프로젝트 Intent 인덱스 — 어떤 Intent가 활성인지, 우선순위와 상태가 무엇인지 관리한다

---

## 목적

- 세션 시작 시 우선 로드한다
- 활성 Intent와 우선순위를 빠르게 확인한다
- 상세 내용은 `intents/INT-*.md`에서 관리한다

---

## 기록 규칙

- registry는 **실제 활성/이력 데이터 인덱스**이며, 더미 ID를 기록하지 않는다.
- 항목이 없을 때는 표에 예시 행을 넣지 않고 `현재 등록 Intent 없음`만 남긴다.
- `문서 경로`는 상세 문서가 있을 때만 채우며, 상세 문서를 만들지 않은 경량 운영에서는 비워둘 수 있다.
- `관련 Milestone`에는 실제 연결된 `MS-*`만 적고, 연결이 없으면 `없음`으로 적는다.

---

## Intent 목록

| Intent ID | 제목 | 상태 | 우선순위 | 현재 초점 Phase | 관련 Milestone | 문서 경로 | 비고 |
|-----------|------|------|----------|-----------------|----------------|----------|------|
| INT-001 | 폐쇄망·로컬 퍼스트 병렬 멀티-에이전트 협업 허브(`dot-nexus`) 구축 | Approved | Must | Define | 없음 | `02_project_definition/intents/INT-001_local-first-multi-agent-nexus.md` | 2026-11-24 Human 승인 (LAN 모바일/태블릿 확장성 보완 반영) |

- `상태`: `Draft` / `Approved` / `Superseded` / `Split` / `Closed`
- `우선순위`: `Must` / `Should` / `Could`
- `현재 초점 Phase`: `Define` / `Design` / `Build` / `Verify` / `Evolve` / `Deliver`

---

## 활성 Intent 요약

- 현재 활성 Intent: `INT-001` (Approved)
- 다음 승인 대상: `US-001`~`US-006` 승인 및 Define Gate 2 통과 판정
- Human 확인 필요 사항: `US-001`~`US-006` 승인 및 독립 리뷰 AI 세션 교차 감사 여부 확인 (`OQ-001`~`OQ-005` 전부 해소)

---

## 운영 규칙

- 새 Intent가 필요하면 `intents/INT-*.md`를 생성하고 이 문서에 등록한다.
- 활성 상태 변경 시 `project_state.md`와 함께 갱신한다.
- 종료된 Intent도 삭제하지 않고 상태만 갱신한다.
