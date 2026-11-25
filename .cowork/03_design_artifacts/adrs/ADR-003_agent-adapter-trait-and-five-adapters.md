# ADR-003: 공통 `AgentAdapter` 트레이트 및 5종 어댑터 구성

---

## ADR ID
`ADR-003`

## 제목
공통 `AgentAdapter` 트레이트 추상화 및 MVP 5종 어댑터(`ClaudeCode`, `Codex`, `Gemini`, `OpenAiCompatible`, `GenericCommand`) 채택

## 상태
Accepted *(2026-11-25 Human 확정 `D4`, `OQ-001`, `B1` 스파이크 근거)*

## 날짜
2026-11-25

---

## ADR 필요성 판단
- [x] 확장성: Claude/Codex/Gemini 외 사내 폐쇄망 로컬 LLM(Qwen/DeepSeek) 및 향후 `agy` CLI 어댑터를 플러그인처럼 추가할 경계를 정의한다.
- [x] 제약: 비대화형 호출, 세션 `resume`, 컨텍스트 사용률 계산 방식의 벤더 차이를 단일 인터페이스로 흡수한다.
- [x] 비용: CI와 폐쇄망 종단 검증(`NFR-002`)을 외부 유료 API 없이 결정론적으로 자동화할 수 있게 한다.

---

## Context (맥락)
`B1` CLI 연동 스파이크([knowledge_base.md](file:///c:/Users/lim86/Sources/dot-nexus/.cowork/06_evolution/knowledge_base.md)) 결과, Claude Code(`2.1.330` 실측)와 Codex·Gemini·`agy`(공식 사양)는 모두 `비대화형 실행 + NDJSON(stream-json/json) + 세션 ID resume` 패턴을 공유하며, 폐쇄망 로컬 LLM(Ollama·vLLM·llama-server·LM Studio)은 대부분 OpenAI-Compatible HTTP(`/v1/chat/completions`)를 제공한다. 또한 Claude Code 실측에서 두 가지 결정적 함정(① stdin 미닫기 시 3초 경고 지연, ② 누적 `modelUsage` 대신 `usage.iterations[-1]` 기반 컨텍스트 % 산출)을 확인했다.

## Decision Drivers (결정 요인)
- 벤더 비종속성: 새 CLI/로컬 LLM 추가 시 허브·데몬 코어 수정 0건.
- 폐쇄망 1급 지원: Qwen/DeepSeek 등 로컬 LLM을 별도 셸 래퍼 없이 URL+모델명만으로 연동.
- 결정론적 검증: 외부 API 키나 인터넷 없이 Mock HTTP 서버 및 범용 명령어로 CI 100% 종단 검증.
- 정확한 컨텍스트 추적: 누적 토큰 과대 계산 함정 회피 및 미제공 CLI 폴백(`ASM-003`).

## Options Considered (검토한 옵션)

### Option A: 공통 `AgentAdapter` 트레이트 + MVP 5종(`ClaudeCode`, `Codex`, `Gemini`, `OpenAiCompatible`, `GenericCommand`), `AgyAdapter`는 `T1` 실측 직후 추가
- 장점:
  - 폐쇄망 로컬 LLM(`OpenAiCompatibleAdapter`)과 진단/커스텀 스크립트(`GenericCommandAdapter`) 2트랙으로 오프라인 종단 검증 및 실무 활용성 극대화.
  - Claude 실측 기반(`2.1.330`)과 Codex/Gemini 공식 스펙을 동일 트레이트에 통합하고, 미설치 CLI(`codex`, `gemini`, `agy`) 실기기 검증은 `T1` 트리거로 명확히 분리.
- 단점: `agy` 네이티브 어댑터는 `T1` 환경 확보 후 추가(단, `GenericCommandAdapter`로 즉시 대체 호출 가능).

### Option B: 6종 전부 MVP 포함 (`AgyAdapter` 선구현)
- 장점: `agy`까지 1차 바이너리에 기본 내장.
- 단점: 실측 없는 어댑터가 3종으로 늘어나 유지보수 부담 증가.

### Option C: 원안 4종만 MVP 포함 (`OpenAiCompatibleAdapter` 제외)
- 장점: 초기 HTTP 클라이언트 코드 절감.
- 단점: 폐쇄망 Qwen/DeepSeek 사용자가 매번 셸 래퍼를 작성해야 하고, 컨텍스트 토큰 추적 정확도가 떨어짐.

## Decision (결정)
**Option A**를 채택한다. `nexus-agent`에 아래 단일 트레이트와 MVP 5종 어댑터를 구현한다.
- **`AgentAdapter` 핵심 계약:**
  - `invoke(ctx: AdapterInvokeRequest, cancel: CancellationToken, tx: mpsc::Sender<AdapterEvent>) -> Result<AdapterInvokeResult, AdapterError>`
  - 모든 CLI 프로세스 어댑터는 **프롬프트를 stdin 파이프로 기록 후 즉시 EOF 닫기(또는 `Stdio::null()`)**를 의무화하고, 취소 시 프로세스 그룹 단위 종료(Windows Job Object / Unix process group `SIGTERM`→`SIGKILL`)로 고아 자식 프로세스를 방지한다.
  - **컨텍스트 사용률 정규화 규칙(`ContextMetric`):**
    1. `Exact` (Claude Code `usage.iterations[-1]` 입력+캐시 생성+캐시 읽기 / `contextWindow`, OpenAI-Compatible `usage.prompt_tokens / configured_context_window`, Gemini/Codex 마지막 턴 입력 토큰 이벤트).
    2. `Estimated` (토큰 미노출 시 누적 프롬프트·응답 바이트 기반 추정 + 턴 카운트).
- **MVP 5종 어댑터:**
  1. `ClaudeCodeAdapter`: `claude -p --output-format stream-json --verbose [--resume <id>]`, `iterations[-1]` 컨텍스트 계산.
  2. `CodexAdapter`: `codex exec --json` / `codex exec resume <id> --json` (스펙 기반 구현 + 픽스처 단위 테스트, 실기기 검증 `T1`).
  3. `GeminiAdapter`: `gemini -p --output-format stream-json [--resume <id>]` (스펙 기반 구현 + 픽스처 단위 테스트, 실기기 검증 `T1`).
  4. `OpenAiCompatibleAdapter`: `POST <base_url>/v1/chat/completions` (스트리밍 SSE + `usage` 파싱, `DeepSeek-R1`/`Qwen3` `<think>`·`reasoning_content` 분리, `.nexus/` 기반 세션 히스토리 관리).
  5. `GenericCommandAdapter`: 사용자 지정 명령 템플릿 + stdin JSON/프롬프트 전달 + stdout 텍스트/선택적 JSON 메타 파싱(폐쇄망 `NFR-002` 종단 테스트 및 임의 CLI/스크립트 연동).

## Consequences (결과)

### 긍정적
- 폐쇄망 환경에서 Ollama/vLLM/llama-server와 커스텀 스크립트를 1급 시민으로 즉시 연동 가능.
- `OpenAiCompatibleAdapter`(Mock HTTP)와 `GenericCommandAdapter`(로컬 모의 바이너리/스크립트)로 CI에서 핸드오프·취소·스트리밍·오류 복구를 100% 결정론적으로 검증 가능.

### 부정적 / Trade-off
- `CodexAdapter`와 `GeminiAdapter`는 `T1` 실기기 확보 전까지 공식 사양 기반 JSON 픽스처 테스트로 검증되며, 실제 CLI 버전 업데이트 시 플래그/스키마 드리프트 모니터링이 필요하다(`RSK-001`).

## 관련 문서
| 항목 | 참조 |
|------|------|
| 관련 Intent | `INT-001` |
| 관련 Milestone | `MS-3` |
| 관련 Requirement / User Story | `FR-006`, `FR-008`, `FR-009`, `NFR-002`, `DEP-001`, `OQ-001`, `US-005`, `US-006` |
| 관련 ADR | `ADR-001`, `ADR-005` |
