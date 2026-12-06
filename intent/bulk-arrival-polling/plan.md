# Plan: 일괄 도착정보 API와 시간대별 수집 간격 (from intent.md 2026-12-05)

## Files that change

- `spark/socket_producer.py`
- `deploy/cluster/env.cluster.example`
- `tests/test_socket_producer.py`

## Order of work

1. 일괄 API 페이지 읽기(`fetch_live_all`)와 한도 초과 예외를 넣는다.
2. 시간대별 간격(`poll_interval_for`)과 하루 호출 수 제한을 넣는다.
3. 테스트를 추가하고 설정 예시를 바꾼다.
4. service VM에 `spark/socket_producer.py`를 올리고 `.env`에 새 설정을 넣은 뒤 `subway-producer`를 재시작한다.

## Risks

- 한도 초기화 시각이 00:00이 아니면 00:05 재시작 직후 `ERROR-337`이 다시 날 수 있다. 이때도 다음 날까지 멈추므로 호출이 쌓이지는 않는다.

## Proof

- `python -m unittest discover -s tests` 통과(페이지 읽기, 역 필터, 시간대별 간격, 한도 초과).
- 배포 후 프로듀서 로그에서 수집 1회의 호출 수와 하루 누적 호출 수를 확인하고, 화면의 실시간 열차 목록에 상행·하행이 모두 나오는지 본다.
