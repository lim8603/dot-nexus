# 리뷰 요청 (Sage)

> 주 세션이나 Master가 독립 리뷰 클론(`../dot-nexus-review`)에 리뷰를 요청하는 자리다.

---

## 운영 규칙

- **쓰는 쪽은 주 클론뿐이다.** 요청 파일은 한 번 작성·커밋하면 고치지 않는다(범위를 바꾸려면 새 요청을 발행한다).
- 파일 이름: `REQ-NNN_<요약>.md` (`NNN`은 이 폴더의 다음 순번).
- **상태 칸을 두지 않는다.** `.cowork/members/sage/reviews/`의 보고서 중 하나가 `REQ-NNN`을 명시하면 자동으로 닫힌 요청으로 간주된다. 리뷰 클론의 `uv run --no-project python .cowork/tools/review.py sync`가 열린 요청을 출력한다.
- **기준점(선택):** 요청서에 `기준점` 커밋을 적으면 "그 커밋 앞의 변경은 모두 요청으로 보냈다"는 뜻이다. 해당 요청을 닫는 회차가 `review.py finish --advance <기준점>`으로 `refs/review/last`를 갱신한다.
- 요청이 없으면 리뷰 클론은 기본 범위(`refs/review/last..main/main`)를 검토한다. Master가 리뷰 세션에서 직접 지시하면 그 지시가 우선하며, 보고서 머리에 실제로 본 범위를 적는다.
- 보고서 반입: 주 클론(`main` 브랜치)에서 `uv run --no-project python .cowork/tools/review.py pull`을 실행하면 리뷰 클론의 새 보고서 커밋을 cherry-pick한다. 주 세션은 지적을 검증·반영한 뒤 보고서 하단에 `## 처리` 절(`> 처리 = ...` 시작 줄 포함)을 기록한다.
- **Orca 직접 요청·응답 (`2026-11-29`):** 같은 Orca 호스트에서 `dot-nexus-review`(`sage/reviews`) 리뷰어 세션이 열려 있을 때, 주 세션은 `REQ-NNN` 커밋·푸시 후 `orca.exe agent list --json`으로 리뷰어의 `orcaSessionId`를 찾아 `orca.exe orchestration send --to "orca_session_id:<id>" --type question --subject "REQ-NNN 리뷰 요청" --body-file <파일> --json`으로 직접 리뷰를 요청하고(Windows는 `orca.exe` 사용, `orca.cmd` 금지), 리뷰어 회신 확인 후 `review.py pull`을 실행한다.

---

## 서식

```markdown
# REQ-NNN <한 줄 제목>

| 항목 | 내용 |
|---|---|
| 요청자 | `Main (lim8603)` 또는 `Master` |
| 범위 | 커밋 범위 또는 대상 경로·문서 목록 |
| 렌즈 | 정확성 · 보안 · 추적성 · Gate 기준 · 계약 일관성 등 |
| 배경 | 왜 지금 보는가, 중점 점검할 지점 |
| 기준점 | (선택) `<커밋 해시>` |
```
