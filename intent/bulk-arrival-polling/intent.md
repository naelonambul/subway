# Intent

Author: 미기재
Status: draft

## Problem

소켓 프로듀서는 역별 도착정보 API를 5개 역에 한 번씩 호출해서, 하루 1,000회 한도 때문에 480초 간격으로만 수집할 수 있었다. 출퇴근 시간에도 간격이 같고, 열차가 없는 새벽에도 호출했다. 한도를 넘으면(`ERROR-337`) 오류를 내며 계속 다시 호출했다.

## Proposed outcome

일괄 도착정보 API(`realtimeStationArrival/{start}/{end}/ALL`)로 모든 역을 한 번에 받는다. 출퇴근 시간에는 더 자주, 새벽에는 수집하지 않는다. 한도에 닿으면 다음 날까지 멈춘다.

## Affected users and systems

- `spark/socket_producer.py`, service VM의 `.env`
- Spark 스트리밍은 받는 레코드 형식이 같아서 바뀌지 않는다.

## Constraints

- 키는 지금 키 하나를 쓴다. 두 번째 키는 예비로 둔다.
- 하루 호출 수는 1,000회를 넘지 않는다.

## Open questions

- 한도가 정확히 몇 시에 초기화되는지 확인하지 않았다. 지금은 00:05에 다시 시작한다.
