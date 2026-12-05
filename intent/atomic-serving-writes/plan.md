# Plan

Author: 미기재
Status: draft

- 스트리밍의 기존 `write_hdfs_text`와 제출 스크립트를 HEAD에서 복원한다.
- 배치의 `write_hdfs_text`에도 같은 방식으로 임시 파일을 쓰고 닫은 뒤 기존 파일을 삭제하고 이름을 바꾼다.
- `python -m unittest discover -s tests`로 기존 테스트를 실행한다.
