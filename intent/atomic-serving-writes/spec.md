# Spec

두 Spark 작업은 UTF-8 JSON을 HDFS의 `_staging` 아래 고유한 임시 파일에 쓰고 닫는다. 기존 대상 파일이 있으면 삭제한 뒤 임시 파일을 대상 경로로 옮긴다. 이 순서로 서빙 경로에 불완전한 JSON이 노출되는 것을 막는다.

두 작업은 동시에 실행되지 않으며 서로 다른 파일에 쓴다. 스트리밍은 `realtime_latest.json`, 배치는 `stats_latest.json`을 갱신한다. 클러스터의 FastAPI는 `SERVING_READ_ONLY=true`로 실행되므로 HDFS에 쓰지 않는다.
