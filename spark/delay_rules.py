"""
Pure-Python delay rules shared by the Spark jobs (no pyspark import).

Mirrors `app/delay_engine.py` so that Spark (SERVING_READ_ONLY cluster mode) and
FastAPI (standalone mode) classify the same record the same way.
`tests/test_delay_rules.py` checks the two stay in sync.

Ship it next to the job with `spark-submit --py-files spark/delay_rules.py ...`.
"""
from __future__ import annotations

import re
from datetime import datetime, timedelta

STALE_THRESHOLD_SEC_DEFAULT = 360
# How long a train's first "도착" time is kept at a station
ARRIVAL_HOLD_SEC = 1800


class ArrivalMemo:
    """Keeps the expected arrival fixed once a train was seen arriving (arvlCd 1) at a station.

    The API keeps sending "도착" while a train stands at the platform (광명 shuttles at 금천구청
    wait 20+ min) and sometimes after it left; each repeat has a later recptnDt, so
    recptnDt + 0 kept pushing the delay up (2026-12-06: median +6.9 min, up to +28.8 min).
    Later observations of the same train at that station within ARRIVAL_HOLD_SEC reuse the first
    arrival time. key = (service_date, statn_nm, updn_line, btrain_no).
    """

    def __init__(self, hold_sec: int = ARRIVAL_HOLD_SEC) -> None:
        self.hold = timedelta(seconds=hold_sec)
        self._first: dict[tuple, datetime] = {}

    def expected(self, key: tuple, recptn_dt: datetime, barvl_dt: int, arvl_cd: str) -> datetime:
        first = self._first.get(key)
        if first is not None and recptn_dt - first <= self.hold:
            return first
        expected = recptn_dt + timedelta(seconds=barvl_dt)
        if arvl_cd == "1":
            self._first[key] = expected
        return expected

    def prune(self, now: datetime) -> None:
        self._first = {k: t for k, t in self._first.items() if now - t <= self.hold}


def parse_barvl_dt(raw: str | None) -> int:
    """Seoul API sends barvlDt as a string; anything non-numeric is treated as invalid (-1)."""
    s = (raw or "").strip()
    return int(s) if s.isdigit() else -1


def estimate_korail_barvl_dt(barvl_dt: int, arvl_cd: str, arvl_msg: str) -> int | None:
    """
    Korail Line 1 (e.g. 독산/구로/가산디지털단지) often returns barvlDt=0 with
    station-hop messages like '[2]번째 전역 (석수)' or '전역 도착'.
    Use explicit barvlDt when >0; otherwise estimate from arvlCd / arvlMsg2.
    """
    if barvl_dt > 0:
        return barvl_dt
    if barvl_dt < 0:
        return None
    if arvl_cd == "1":
        return 0
    if arvl_cd == "0":
        return 30
    m = re.search(r"\[(\d+)\]\s*번째\s*전역", arvl_msg)
    if m:
        return int(m.group(1)) * 120
    m_min = re.search(r"(\d+)\s*분", arvl_msg)
    if m_min:
        return int(m_min.group(1)) * 60
    if arvl_cd == "3" or "전역 출발" in arvl_msg:
        return 60
    if arvl_cd == "5" or "전역 도착" in arvl_msg:
        return 90
    if arvl_cd == "4" or "전역 진입" in arvl_msg:
        return 120
    return None


def classify(delay_sec: int) -> tuple[str, str, str]:
    if delay_sec < 60:
        return "NORMAL", "정상", "green"
    if delay_sec < 180:
        return "SLIGHT_DELAY", "소폭 연착", "yellow"
    if delay_sec < 300:
        return "DELAYED", "연착", "orange"
    return "SEVERE_DELAY", "심한 연착", "red"
