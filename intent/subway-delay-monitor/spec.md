# Spec

이 명세는 [intent.md](intent.md)의 5개 역 모니터링 목표와 운영 제약을 요구사항으로 구체화한다. 작업 순서와 검증 방법은 [plan.md](plan.md)에 기록한다.

## 범위

- 대상 역: 구로, 가산디지털단지, 독산, 금천구청, 석수 (1호선)
- 데이터 소스: 서울시 실시간 지하철 도착 API, 코레일 1호선 시간표(`deploy/cluster/timetable-korail.csv`)

## 데이터 흐름

서울시 API → 소켓 프로듀서(`:7777`) → Spark Structured Streaming(YARN) → HDFS 이벤트(`/subway/curated/spark_events`)와 실시간 JSON(`/subway/serving/realtime_latest.json`). Spark 배치는 HDFS 이벤트에서 역별 통계를 집계해 `/subway/serving/stats_latest.json`에 쓴다. 읽기 전용 FastAPI는 두 서빙 JSON을 읽어 브라우저에 제공한다.

## 기능 요구사항

1. 실시간 도착 정보를 주기적으로 수집한다.
2. 실시간 열차번호(`btrainNo`)를 시간표 열차번호와 매칭해 예상 도착 시각과 정규 도착 시각의 차이로 지연을 분류한다. Spark와 FastAPI는 동일한 도착 시각 추정 규칙과 지연 등급 경계값을 적용한다.
   시간표 매칭 실패 시 `NO_TIMETABLE_MATCH`로 표시한다.
3. 역별 지연 통계를 배치로 집계한다.
4. API는 역 목록, 실시간 현황, 통계, 지도 개요, 헬스체크를 제공한다.
5. UI는 만화풍 5개 역 노선 지도에 열차 위치와 지연 상태를 표시하고 역별 통계를 보여 준다.

## 비기능 요구사항

- 서빙 계층은 읽기 전용(`SERVING_READ_ONLY`)으로 운영할 수 있어야 한다. 이 모드에서 수동 수집·집계 API는 `409`를 반환한다.
- HDFS 서빙 JSON 쓰기는 원자적으로(`rename`) 반영해야 한다.
- 팀 클러스터의 수집 간격은 출퇴근 150초, 그 외 360초, 01–05시 수집 없음([bulk-arrival-polling](../bulk-arrival-polling/spec.md)), Spark 스트리밍 처리 트리거는 10초, 배치 실행 시도는 10분 간격으로 설정한다.
- 브라우저는 기본 30초 간격으로 결과를 다시 조회한다(수동·10초·60초 선택 가능). `AbortSignal.timeout`을 지원하면 요청당 10초 제한을 적용한다.
- 도착 정보의 수신 시각(`recptnDt`)이 처리 시점보다 360초 넘게 오래되면 기본 설정에서 `STALE_DATA`(확인 불가)로 분류한다.

## 정책 충돌 및 우려 사항

- 원자적 교체 요구사항과 현재 구현이 충돌한다. Spark 배치는 `stats_latest.json`을 직접 덮어쓰고, 스트리밍은 기존 `realtime_latest.json`을 삭제한 뒤 `rename`한다. 동시에 읽는 FastAPI가 언제나 이전 또는 새 결과 전체를 받도록 교체 방식을 정해야 한다 (가정).
  - 변경 문서 [HDFS 서빙 JSON 원자적 교체](../atomic-serving-writes/)
- 수집 대기 간격 480초는 `STALE_DATA` 판정 기준 360초보다 길다. 수집 간격과 수신 시각 기준이 확인 불가 표시에 미치는 영향을 팀 클러스터에서 확인해야 한다 (가정).

## 미정 사항

- 팀 클러스터에서 API 응답 시간 목표(예: p95)와 측정 시 동시 요청 수, 수집부터 화면 반영까지의 지연 상한을 정해야 한다 (가정).
- 실측 도착 시각을 확보할 방법과 예상 연착 오차의 허용 기준을 정해야 한다 (가정).
