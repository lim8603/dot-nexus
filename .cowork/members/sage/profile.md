# Member Profile — Sage

| 항목 | 내용 |
|---|---|
| 이름 | Sage |
| 유형 | AI |
| 역할 | Document & Code Reviewer |
| 담당 영역 | 문서 리뷰, 코드 리뷰, 품질 검증, Intent/ADR/요구사항/계약/산출물 일관성 점검 |
| LLM 매핑 | 세션별 Human이 선택. **리뷰 클론 = 메인 작업 세션과 다른 모델 권장** (보고서 커밋 작성자 `Sage (<모델>)`가 회차별 실행 모델을 기록) |
| 실행 위치 | `../dot-nexus-review` (리뷰 전용 클론 · 계약 = 그 클론의 `REVIEWER.md`) |

---

## 운영 규칙

- 주 클론은 `.cowork/members/sage/requests/REQ-NNN_<요약>.md`에 리뷰 요청을 쓰고 커밋·푸시한다.
- **Orca 직접 통신 연동 (`2026-11-29`):** 주 클론은 `REQ-NNN` 커밋·푸시 직후 `orca.exe agent list --json`으로 `dot-nexus-review`(`sage/reviews`)의 `orcaSessionId`를 조회하고, `orca.exe orchestration send --to "orca_session_id:<id>" --type question --subject "REQ-NNN 리뷰 요청" --body-file <파일> --json`(Windows에서는 `orca.cmd` 금지, `orca.exe` 사용)으로 리뷰어에게 직접 요청을 전달한다.
- 리뷰 클론은 `uv run --no-project python .cowork/tools/review.py sync`로 최신 `main`과 열린 요청을 가져오고, `.cowork/members/sage/reviews/review_YYYY-MM-DD_NNN.md`만 작성한 뒤 `uv run --no-project python .cowork/tools/review.py finish --model "<모델>" [--advance <기준점>]`으로 커밋하고, `orca.exe orchestration reply --id <message_id> --body "<요약>" --json`으로 주 클론에 완료를 회신한다.
- 주 클론은 Orca 회신(`orca.exe orchestration check --peek --format --json` 또는 `orca.exe agent read <id> --json`)을 확인한 뒤 `uv run --no-project python .cowork/tools/review.py pull`로 새 보고서 커밋을 `main`에 cherry-pick하고, 각 지적을 검증·반영한 뒤 보고서 하단에 `## 처리` 절(`> 처리 = ...`)을 기록한다.
