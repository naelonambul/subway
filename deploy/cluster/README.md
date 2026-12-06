# 팀 클러스터 배포 (VMware Bridged, 192.168.0.0/24)

| VM | IP | 역할 |
|---|---|---|
| gw | 192.168.0.226 | Spark 클라이언트 — `spark-submit.sh` 실행 |
| master | 192.168.0.227 | HDFS NameNode (`:8020`, WebHDFS `:9870`) + YARN ResourceManager (`:8088`) |
| worker01 / worker02 | 192.168.0.228 / .229 | HDFS DataNode + YARN NodeManager |
| service | 192.168.0.235 | FastAPI 웹·API (`:8000`) + 소켓 프로듀서 (`:7777`) |

데이터 흐름: 서울시 API → 소켓 프로듀서(service `:7777`) → Spark 스트리밍(YARN) →
HDFS `/subway/curated/spark_events`, `/subway/serving/realtime_latest.json` → Spark 배치 →
`/subway/serving/stats_latest.json` → FastAPI(읽기 전용) → 브라우저.

![팀 클러스터 아키텍처](../../docs/architecture.svg)

원본은 [`docs/architecture.excalidraw`](../../docs/architecture.excalidraw)입니다(excalidraw.com에서 열어 수정).

## 사전 조건

- 클러스터 VM의 `/etc/hosts`는 FQDN과 짧은 이름을 함께 가져야 합니다. YARN이 NodeManager를
  `worker01` 같은 짧은 이름으로 등록하므로, 없으면 ResourceManager가
  `UnknownHostException: worker01`을 내고 AM 컨테이너를 띄우지 못합니다.

  ```
  192.168.0.226 subway-gw.lan gw
  192.168.0.227 subway-master.lan master
  192.168.0.228 subway-worker01.lan worker01
  192.168.0.229 subway-worker02.lan worker02
  ```

## service VM

```bash
cd /home/lab/subway
cp deploy/cluster/env.cluster.example .env   # SEOUL_API_KEYS=키1,키2 입력
sudo /opt/lab-runtime/venv/bin/pip install -r requirements.txt
sudo cp deploy/cluster/subway-api.service deploy/cluster/subway-producer.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now subway-producer subway-api
```

정규 시간표를 HDFS `/subway/ref/timetable.csv`에 올립니다. 시간표가 없으면 모든 열차가 `NO_TIMETABLE_MATCH`(확인 불가)가 됩니다.

### 저장소에 포함된 시간표 (`deploy/cluster/timetable-korail.csv`)

| 항목 | 내용 |
|---|---|
| 출처 | 코레일 수도권 전철 1호선 시간표 XLSX (평일·휴일), korail.com |
| 평일 원본 | <https://www.korail.com/file/cubedata/COMMON/jfile/202608/28/202608281a045c6bb40560.xlsx> |
| 기준일 | 2026-08-28 게시본 (파일 제목 '조정안') |
| 내용 | 구로·가산디지털단지·독산·금천구청·석수 5,618행 (WEEKDAY 1,968 / SAT·SUN 각 1,825) |

원본 XLSX는 저장소에 넣지 않습니다. 코레일이 시간표를 개정하면 새 XLSX로 다시 변환해 이 CSV를 갱신하세요.
실시간 `btrainNo`(예: `0670`)는 시간표 열차번호(`K670`, `S474`)의 숫자를 4자리로 맞춘 값과 같습니다.

포함된 CSV를 그대로 올리기 (gw VM, Hadoop 클라이언트 사용):

```bash
cd /home/lab/subway
/opt/hadoop-3.5.0/bin/hdfs dfs -mkdir -p /subway/ref
/opt/hadoop-3.5.0/bin/hdfs dfs -put -f deploy/cluster/timetable-korail.csv /subway/ref/timetable.csv
```

새 XLSX로 변환해 바로 올리기 (service VM, `.env`의 WebHDFS 설정 사용):

```bash
/opt/lab-runtime/venv/bin/dotenv -f .env run -- \
  /opt/lab-runtime/venv/bin/python scripts/convert_korail_timetable.py korail-weekday.xlsx korail-weekend.xlsx
# 저장소의 CSV도 갱신
/opt/lab-runtime/venv/bin/python scripts/convert_korail_timetable.py --csv-only \
  deploy/cluster/timetable-korail.csv korail-weekday.xlsx korail-weekend.xlsx
```

FastAPI는 시작할 때 시간표를 읽으므로 올린 뒤 `sudo systemctl restart subway-api`가 필요합니다.

KRIC 표준데이터 XLSX가 있으면 기존 변환기를 쓸 수도 있습니다:

```bash
/opt/lab-runtime/venv/bin/dotenv -f .env run -- \
  /opt/lab-runtime/venv/bin/python scripts/convert_timetable.py /path/to/kric.xlsx
```

스트리밍 작업은 `TIMETABLE_REFRESH_SEC`(기본 300초)마다 시간표를 다시 읽으므로 재제출할 필요가 없습니다.

## gw VM

```bash
cd /home/lab/subway
bash deploy/cluster/spark-submit.sh streaming   # 상시 실행
bash deploy/cluster/spark-submit.sh batch       # 통계 집계 1회
```

배치는 cron으로 10분마다 돌립니다. `run-batch.sh`는 이전 배치가 아직 실행 중이면 그 회차를 건너뛰고,
마지막 실행 로그(`~/subway-spark/batch-last.log`)와 회차별 요약 한 줄(`~/subway-spark/batch-cron.log`)을 남깁니다.

```bash
crontab -l 2>/dev/null | cat - deploy/cluster/subway-batch.cron | crontab -
tail ~/subway-spark/batch-cron.log
```

소켓 프로듀서를 재시작하면 스트리밍의 소켓 연결이 끊겨 작업이 종료됩니다. 프로듀서를 재시작했다면 스트리밍도 다시 제출하세요.

소켓 소스는 체크포인트로 이어받기를 지원하지 않으므로 `spark-submit.sh`는 제출할 때마다
`/subway/checkpoint/socket-<시각>` 새 폴더를 씁니다. 오래된 체크포인트 폴더는 필요에 따라 정리하세요.

## 읽기 전용 모드 (`SERVING_READ_ONLY=true`)

FastAPI는 HDFS의 `serving/*.json`을 읽기만 합니다. `POST /api/pipeline/collect`와
`/api/pipeline/batch`는 Spark 결과를 덮어쓰지 않도록 409를 반환하고, 화면의 수동 수집·집계 버튼은 비활성화됩니다.
지연 판정 규칙은 `spark/delay_rules.py`(Spark)와 `app/delay_engine.py`(FastAPI)에 같은 규칙으로 들어 있으며,
`tests/test_delay_rules.py`가 두 구현이 같은 결과를 내는지 검사합니다.
