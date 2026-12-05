# Plan: 수도권 전철 1호선 구로–석수 지연 모니터링 (from intent.md 2026-12-05)

범위와 요구사항은 [intent.md](intent.md)와 [spec.md](spec.md)를 따른다.

## Files that change

아래 경로는 지연 모니터링 기능의 구현 범위다. 검증 결과에 따라 후속 변경 범위를 정한다 (가정).

| 경로 | 역할 |
|---|---|
| `app/`, `static/` | FastAPI 백엔드, 목 서버, WebHDFS 연동, 만화풍 지도 UI |
| `spark/socket_producer.py`, `spark/spark_streaming.py`, `spark/spark_batch.py` | 서울시 API 수집, 소켓 기반 Spark Structured Streaming, 배치 집계, 서빙 JSON 발행 |
| `scripts/convert_korail_timetable.py`, `scripts/convert_timetable.py`, `deploy/cluster/timetable-korail.csv` | 시간표 변환과 배포용 코레일 시간표 |
| `deploy/cluster/` | service·gw VM 배포 절차, systemd 서비스, 배치 cron |
| `tests/` | 지연 판정 일치, 읽기 전용 서빙, 시간표 변환 검증 |

## Order of work

- [x] FastAPI 백엔드, 목 서버, 만화풍 지도 UI
- [x] WebHDFS 연동, Spark Streaming/Batch 잡
- [x] 소켓 프로듀서 기반 Spark Structured Streaming
- [x] 서울시 실시간 API 연동, 시간표 변환기
- [x] 팀 클러스터 배포(service/gw VM, systemd, cron)

- [ ] 팀 클러스터에서 실시간·통계 JSON 갱신을 확인하고, `/api/health`의 최근 수집·배치 시각과 브라우저의 5개 역 지도·통계를 대조한다 (가정).
- [ ] Spark 스트리밍·배치가 서빙 JSON을 교체할 때 FastAPI가 동시에 읽어도 이전 또는 새 결과 전체를 받을 수 있도록 교체 방식을 검증한다 (가정).
- [ ] 팀 클러스터에서 `/api/map`, `/api/realtime`, `/api/stats`의 응답 시간과 운영 중 수집부터 화면 반영까지의 지연을 측정한다 (가정).

### 마일스톤

| 단계 | 내용 | 목표일 | 상태 |
|---|---|---|---|
| M1 | 팀 클러스터 배포 절차, 코레일 시간표 CSV, 배치 cron을 저장소에 반영 | — | 완료(2026-12-04, `244ad70`·`e99c0cb`·`bc179c8`) |
| M2 | 클러스터 데모와 서빙 JSON 교체·응답 시간 검증 (가정) | 미정 | 예정 (가정) |

## Risks

- 코레일 시간표 개정 시 CSV 재변환 필요 → `scripts/convert_korail_timetable.py`로 갱신
- 서울시 API 일일 호출 한도 초과 시 `ERROR-337`이 발생할 수 있다. 일괄 API와 시간대별 간격으로 하루 약 930회에 맞추고, 한도에 닿으면 다음 날까지 멈춘다([bulk-arrival-polling](../bulk-arrival-polling/plan.md)).
- 소켓 프로듀서 재시작 시 스트리밍 종료, 기존 체크포인트에서 재개 불가 → 프로듀서를 재시작한 뒤 새 체크포인트로 스트리밍을 다시 제출한다.
- 이전 배치가 끝나지 않으면 cron이 다음 회차를 건너뜀 → `batch-cron.log`의 `skip` 기록과 `batch-last.log`를 확인한다.
- Spark 배치는 통계 JSON을 직접 덮어쓰고, 스트리밍은 기존 실시간 JSON을 지운 뒤 `rename`한다 → 교체 중에도 조회할 수 있는지 검증하고 교체 방식을 보완한다 (가정).

## Proof

- `python -m unittest discover -s tests`의 결과를 확인한다. `test_delay_rules.py`는 Spark·FastAPI의 도착 시간 추정과 지연 등급 경계값 일치를, `test_read_only.py`는 읽기 전용 모드의 쓰기 차단과 로컬 모드의 수집·집계를, `test_convert_korail_timetable.py`는 코레일 시간표 변환을 확인한다.
- 로컬 목 모드에서 브라우저로 `/`를 열고, 구로부터 석수까지 5개 역, 열차 위치·지연 상태, 역 선택 시 통계, 새로고침 동작을 확인한다.
- 팀 클러스터에서 `/api/health`의 `last_collected_at`, `last_batch_at`을 HDFS JSON 갱신 시각과 대조한다. 브라우저에서 5개 역의 지도·통계 갱신, 확인 불가 표시, 읽기 전용 모드의 수동 수집·집계 버튼 비활성화를 확인한다 (가정).
- 팀 클러스터에서 JSON 교체 중에도 `/api/map`, `/api/realtime`, `/api/stats`를 반복 조회해 각 서빙 결과가 이전 또는 새 스냅샷 전체인지 확인한다. 같은 경로의 응답 시간과 수집부터 화면 반영까지 걸린 시간도 기록한다 (가정).

### 참고 문서

- 클러스터 배포 절차는 [deploy/cluster/README.md](../../deploy/cluster/README.md)를 참고한다.
- 추가 설계·회의 문서 위치는 [docs/](../../docs/)다.
