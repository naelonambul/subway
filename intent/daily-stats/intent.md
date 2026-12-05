# Intent

Author: 미기재
Status: draft

## Problem

역별 통계가 수집을 시작한 뒤의 모든 날짜를 합쳐서 계산했다. 그래서 2026-12-04 금요일 밤 준법투쟁 시간대 데이터(중앙값 약 20분 연착)가 주말 통계에도 섞여, 평균이 10–13분으로 크게 보였다.

## Proposed outcome

통계는 당일 운행일(04:00 KST 기준) 데이터만으로 계산한다. 화면에 어느 운행일의 통계인지 표시한다.

## Affected users and systems

- Spark 배치(`spark/spark_batch.py`), 로컬 집계(`app/batch_aggregator.py`)
- `/api/stats` 응답과 화면의 역별 통계 섹션

## Constraints

- 운행일 기준은 스트리밍과 같은 04:00 KST를 쓴다.
- 과거 이벤트는 HDFS에 그대로 남긴다. 집계에서만 뺀다.

## Open questions

- 04:00 직후에는 당일 데이터가 거의 없어 통계가 비어 보인다. 전날 통계를 함께 보여 줄지는 정하지 않았다.
