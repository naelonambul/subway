# 변경 산출물

변경 하나마다 `intent/<change-slug>/`를 만들고 `intent.md`, `spec.md`, `plan.md`를 함께 둔다. 각 단계의 산출물과 검증 결과를 커밋에 남겨 다음 단계에서 읽을 수 있게 한다.

| 단계 | 다음 단계에 넘길 산출물 |
|---|---|
| Plan | `intent.md`에 문제, 목표, 대상, 제약, 열린 질문을 기록한다. |
| Design | `spec.md`에 요구사항, 설계, 정책 충돌과 우려 사항을 기록한다. |
| Build | `plan.md`와 루트 `CLAUDE.md`, 적용할 스킬을 기준으로 구현하고 변경을 커밋한다. |
| Test | `plan.md`의 `Proof`에 테스트와 화면 확인 결과를 남긴다. |
| Deploy | 루트 `REVIEW.md` 기준으로 검토하고 리뷰·배포 결과를 남긴다. |
| Maintain | 장애 회고에서 후속 변경의 문제와 목표를 정리해 새 `intent.md`로 시작한다. |
