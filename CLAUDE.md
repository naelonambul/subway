# CLAUDE.md

## Commands

저장소 루트에서 실행한다. 환경 변수나 `.env`로 재정의하지 않으면 앱은 목 데이터와 로컬 저장소를 사용한다.

```bash
python -m pip install -r requirements.txt
python -m uvicorn app.main:app --host 127.0.0.1 --port 8000
python -m unittest discover -s tests
```

팀 클러스터의 gw VM에서는 `bash deploy/cluster/spark-submit.sh streaming`으로 스트리밍을 제출하고, `bash deploy/cluster/spark-submit.sh batch`로 배치를 한 번 실행한다. 사전 조건은 [클러스터 배포 문서](deploy/cluster/README.md)를 따른다.

## Conventions

- 변경의 범위와 순서는 `intent/<change-slug>/`의 `intent.md`, `spec.md`, `plan.md`에서 확인한다.
- `app/delay_engine.py`와 `spark/delay_rules.py`의 도착 시간 추정 규칙과 지연 등급 경계값을 일치시킨다.
- 클러스터의 `SERVING_READ_ONLY=true` 모드에서 FastAPI는 HDFS 서빙 결과를 읽는다. 수동 수집과 배치 요청은 `409`를 반환한다.

## Architecture

팀 클러스터에서는 서울시 실시간 도착 API → 소켓 프로듀서 → Spark Structured Streaming(YARN) 순서로 수집한다. 스트리밍은 코레일 정규 시간표와 비교한 결과를 HDFS 이벤트와 실시간 JSON에 쓴다. Spark 배치는 이벤트에서 역별 통계 JSON을 만든다. FastAPI는 두 JSON을 읽어 5개 역 지도와 통계를 브라우저에 제공한다. 로컬 목 모드에서는 FastAPI의 수집·집계 코드가 로컬 저장소를 사용한다.

## Things Claude gets wrong

같은 실수를 두 번 하면 여기에 추가한다.

## Verifying your work

- 저장소에 정의된 빌드·테스트·린트 명령을 실행하고 종료 상태와 출력을 확인한 뒤 완료를 보고한다. 현재 저장소에서 확인된 검증 명령은 `python -m unittest discover -s tests`이며 별도 빌드·린트 명령은 확인되지 않았다.
- 테스트가 실패하면 원인을 확인하고 구현 코드를 고친 뒤 다시 실행한다. 테스트를 바꿔 실패를 숨기지 않는다.
- 해당 `plan.md`의 `Proof`에 따라 앱을 실행하고 화면과 API 응답을 확인한다. 완료 보고에 확인한 결과와 실행하지 못한 검증을 기록한다.
