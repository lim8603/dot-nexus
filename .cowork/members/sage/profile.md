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

- 주 클론은 `.cowork/members/sage/requests/REQ-NNN_<요약>.md`에 리뷰 요청을 쓰고 커밋한다.
- 리뷰 클론은 `uv run --no-project python .cowork/tools/review.py sync`로 최신 `main`과 열린 요청을 가져오고, `.cowork/members/sage/reviews/review_YYYY-MM-DD_NNN.md`만 작성한 뒤 `uv run --no-project python .cowork/tools/review.py finish --model "<모델>"`로 커밋한다.
- 주 클론은 `uv run --no-project python .cowork/tools/review.py pull`로 새 보고서 커밋을 `main`에 cherry-pick하고, 각 지적을 검증·반영한 뒤 보고서 하단에 `## 처리` 절(`> 처리 = ...`)을 기록한다.
