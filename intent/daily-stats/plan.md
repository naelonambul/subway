# Plan: 역별 통계를 당일 운행일 기준으로 (from intent.md 2026-12-05)

## Files that change

- `spark/spark_batch.py`, `app/batch_aggregator.py`, `app/schemas.py`, `app/main.py`
- `static/index.html`, `static/app.js`
- `tests/test_batch_today_only.py`

## Order of work

1. Spark 배치와 로컬 집계에 운행일 필터를 넣고 `service_date`를 JSON에 추가한다.
2. `/api/stats` 응답과 화면 문구를 바꾼다.
3. 테스트를 추가하고 전체 테스트를 실행한다.
4. gw VM에 `spark_batch.py`를, service VM에 `app/`·`static/` 변경 파일을 배포한다.

## Risks

- 운행일이 바뀐 직후(04시대)에는 통계가 거의 비어 있다.

## Proof

- `python -m unittest discover -s tests` 통과. 새 테스트는 전날 이벤트가 집계에서 빠지는지 확인한다.
- 배포 후 `/api/stats`의 `service_date`가 오늘 운행일이고, 값이 당일 데이터 계산(평균 약 5분)과 비슷한지 확인한다.
