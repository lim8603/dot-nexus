# Knowledge Base

> 축적된 인사이트 — 프로젝트 진행 중 습득한 지식과 패턴의 영구 저장소

---

## 목적

세션이 리셋되어도 **프로젝트에서 축적된 지식이 보존**되도록
핵심 인사이트, 패턴, 안티패턴을 기록한다.

- 복사한 대화 원문, 회의 메모, 외부 자료 전문은 `imported_context/`에 보관한다
- 이 문서에는 재사용 가치가 있는 요약된 인사이트만 승격해 기록한다
- 항목이 과도하게 늘어나면 주제별 통합 요약을 우선하고, 상세 근거는 로그/아카이브에 남긴다
- 특정 인사이트가 특정 Intent 또는 Milestone에서 나왔다면 관련 ID를 함께 기록한다

---

## 누적 / 분리 기준

- 각 항목은 **적용 조건 → 재사용 규칙 → 근거 링크**로 1~3문장만 쓴다. 800자를 넘는 행/문단은 항목 수와 무관하게 분리 검토한다. 디버깅 경위·대화·완료 서사는 원본 로그/아카이브로 연결하고, 이미 기준 문서에 반영된 규칙은 그 위치를 가리킨다.
- 이 문서는 **재사용 가능한 요약**만 남기는 곳이다. 같은 주제의 반복 발견은 새 행을 계속 추가하기보다 기존 행을 갱신하거나 통합 요약으로 압축한다.
- 길이 트리거: 실질 항목이 **총 15개를 넘기면** 주제별 통합 요약 또는 분리 검토를 시작한다.

---

## 기술적 인사이트

| # | 주제 | 관련 Intent | 관련 Milestone | 내용 | 출처 | 발견 날짜 |
|---|---|---|---|---|---|---|
| 1 | Claude Code CLI (`2.1.330`) 비대화형·`resume`·컨텍스트 실측 | `INT-001` | 없음 | `claude -p --output-format stream-json --verbose` (또는 `json`) + `--resume <session_id>`로 비대화형 세션 이어받기와 실시간 진행·토큰 추적이 동작한다. 현재 컨텍스트 점유율은 `usage.iterations[-1]`의 `input_tokens + cache_creation_input_tokens + cache_read_input_tokens`를 `modelUsage.<model>.contextWindow`로 나누어 계산한다. | `session_2026-11-25_001.md` (`B1`) | 2026-11-25 |
| 2 | Codex / Gemini / Antigravity(`agy`) CLI 공통 추상화 계약 | `INT-001` | 없음 | 4종 CLI 모두 `비대화형 실행 + NDJSON(stream-json/json) + 세션 ID resume` 공통 패턴을 갖는다(`codex exec --json` / `exec resume <ID>`, `gemini -p --output-format stream-json --resume <ID>`, `agy -p --output-format stream-json --conversation <ID>`). 공통 어댑터 트레이트는 `spawn(prompt, session_id?) -> Stream<AdapterEvent> + UsageSnapshot`으로 단일화할 수 있다(미설치 3종은 설치 환경 확보 시 실측 보완). | `session_2026-11-25_001.md` (`B1`) | 2026-11-25 |
| 3 | 로컬 LLM(Qwen/DeepSeek) 폐쇄망 1급 연동 경로 | `INT-001` | 없음 | Ollama·vLLM·llama-server·LM Studio 등 로컬 LLM 엔진 대부분이 OpenAI-Compatible HTTP(`/v1/chat/completions`)를 제공한다. `OpenAiCompatibleAdapter`를 공통 어댑터 트레이트 아래 두면 Qwen/DeepSeek를 외부 CLI 없이 URL+모델명만으로 연동하고 `usage.prompt_tokens / context_window` 및 `.nexus/` 히스토리로 결정론적 핸드오프와 Mock HTTP 자동 테스트가 가능하다(`DeepSeek-R1`/`Qwen3` `<think>`·`reasoning_content` 분리 파싱 고려). | `session_2026-11-25_001.md` (`B1`) | 2026-11-25 |
| 4 | Orca 오픈소스 멀티-에이전트 오케스트레이션 벤치마크 참고 | `INT-001` | `MS-1`~`MS-6` | 로컬 Orca CLI(`orca --help`, `orca skills get orca-cli`)는 멀티 에이전트 세션 생명주기(`agent list/show/read`), 메일박스·디스패치·펜싱·게이트(`orchestration send/check/reply/worker-stop/gate-create`), 멱등 재시도(`--retry-request`), Windows 멀티라인 안전 전달(`--body-file`, `orca.exe` 직호출), 로컬 우선 원격 페어링(`orca serve`) 등 `dot-nexus`와 매우 유사한 설계 패턴을 제공한다. 구현·UX·프로토콜 설계 시 개념과 엣지 케이스를 상시 참고하되, `dot-nexus`(`MIT OR Apache-2.0`)는 코드 복사 없이 독립 구현한다. | 2026-11-29 Human 지시 | 2026-11-29 |

---

## 효과적이었던 패턴

| # | 패턴 | 적용 맥락 | 관련 Intent | 관련 Milestone | 결과 | 출처 |
|---|---|---|---|---|---|---|
| 1 | 별도 클론(`../dot-nexus-review`) + `REVIEWER.md` + `review.py` 왕복 | 다른 회사 모델(`Sage`)로 게이트 전 교차 감사 수행 | `INT-001` | 없음 | Define `REQ-001`에서 질문·오염 0건, 오탐 0건으로 R1~R7 실결함 7건을 설계 진입 전 사전 차단 | `review_2026-11-25_001.md` |

---

## 안티패턴 / 함정

| # | 안티패턴 | 발생 맥락 | 관련 Intent | 관련 Milestone | 교훈 | 출처 |
|---|---|---|---|---|---|---|
| 1 | `claude -p` 실행 시 stdin 미닫기 | Windows에서 인자로만 프롬프트를 넘기고 stdin을 열어 둔 채 실행 | `INT-001` | 없음 | 3초간 `Warning: no stdin data received in 3s` 지연이 발생한다. 어댑터는 항상 프롬프트를 stdin 파이프로 전송 후 EOF를 닫거나 `Stdio::null()`로 실행한다. | `session_2026-11-25_001.md` (`B1`) |
| 2 | `modelUsage` 누적 토큰으로 컨텍스트 % 계산 | Claude Code `--output-format json`에서 `modelUsage` 필드를 그대로 분자로 사용 | `INT-001` | 없음 | `modelUsage`는 세션 누적 합계여서 멀티 턴 시 컨텍스트 점유율이 수 배 과대 계산된다. 반드시 마지막 LLM 호출(`usage.iterations[-1]` 또는 직전 턴 `usage`)의 입력+캐시 합계를 사용한다. | `session_2026-11-25_001.md` (`B1`) |
| 3 | Windows Store `python.exe` 스텁 | Windows 기본 `PATH`에서 `python` 명령 직접 호출 | `INT-001` | 없음 | `WindowsApps\python.exe` 스토어 스텁에 걸려 무출력 실패할 수 있다. `uv run --no-project python`으로 실행한다. | `session_2026-11-25_001.md` |

---

## 외부 참고 자료

| # | 제목 | 출처 | 요약 |
|---|---|---|---|
| 1 | AWS AI-DLC | [link](https://prod.d13rzhkk8cj2z0.amplifyapp.com/) | AI-Driven Development Lifecycle 방법론 |
| 2 | Antigravity CLI Reference | [link](https://antigravity.google/docs/cli/reference) | `agy` 비대화형(`-p`, `--output-format stream-json`), `--conversation <id>`, `/context` 사양 |
| 3 | Orca (오픈소스 멀티-에이전트 워크스페이스·오케스트레이션) | 로컬 설치 CLI (`orca --help`, `orca skills get orca-cli`) | 에이전트 세션 관리, 메일박스/디스패치/펜싱/게이트, 멱등 재시도, 원격 페어링, Windows CLI 전달 패턴 참고 (`dot-nexus` 핵심 기능 설계 시 상시 참고, 코드는 독립 구현) |

---
