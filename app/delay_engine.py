from __future__ import annotations

from datetime import datetime, timedelta
import re
from typing import Any
from zoneinfo import ZoneInfo

from app.config import settings
from app.schemas import DelayColor, DelayStatus, RealtimeArrivalItem, UnknownReason
from app.timetable import (
    TimetableStore,
    get_day_type,
    normalize_direction,
    normalize_train_no,
)

KST = ZoneInfo("Asia/Seoul")


def get_service_date(dt: datetime) -> str:
    """Return service date (YYYY-MM-DD), rolling over at SERVICE_DAY_CUTOFF_HOUR."""
    adjusted = dt - timedelta(hours=settings.SERVICE_DAY_CUTOFF_HOUR)
    return adjusted.strftime("%Y-%m-%d")


def parse_recptn_dt(raw: str) -> datetime | None:
    if not raw:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%dT%H:%M:%S"):
        try:
            dt = datetime.strptime(raw.strip(), fmt)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=KST)
            return dt.astimezone(KST)
        except ValueError:
            continue
    return None


def resolve_scheduled_dt(service_date_str: str, scheduled_hms: str) -> datetime:
    """Resolve HH:MM:SS (supporting 24:xx:xx / 25:xx:xx) relative to service_date."""
    base = datetime.strptime(service_date_str, "%Y-%m-%d").replace(tzinfo=KST)
    hh, mm, ss = (int(x) for x in scheduled_hms.split(":"))
    return base + timedelta(hours=hh, minutes=mm, seconds=ss)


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
    # Explicit arrived / entering current station
    if arvl_cd == "1":
        return 0
    if arvl_cd == "0":
        return 30
    # "[N]번째 전역" pattern (approx 120s per station on Line 1)
    m = re.search(r"\[(\d+)\]\s*번째\s*전역", arvl_msg)
    if m:
        return int(m.group(1)) * 120
    # "N분 후" pattern
    m_min = re.search(r"(\d+)\s*분", arvl_msg)
    if m_min:
        return int(m_min.group(1)) * 60
    # Previous station codes: 3=전역출발, 5=전역도착, 4=전역진입
    if arvl_cd == "3" or "전역 출발" in arvl_msg:
        return 60
    if arvl_cd == "5" or "전역 도착" in arvl_msg:
        return 90
    if arvl_cd == "4" or "전역 진입" in arvl_msg:
        return 120
    return None


ARRIVAL_HOLD_SEC = 1800


class ArrivalMemo:
    """Same as spark/delay_rules.py ArrivalMemo: once a train was seen arriving (arvlCd 1) at a
    station, later observations of it there within ARRIVAL_HOLD_SEC keep that first arrival time,
    so a "도착" message that lingers does not keep pushing the delay up.
    key = (service_date, statn_nm, updn_line, btrain_no)."""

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


def classify_delay(delay_sec: int) -> tuple[DelayStatus, str, DelayColor]:
    if delay_sec < 60:
        return "NORMAL", "정상", "green"
    if delay_sec < 180:
        return "SLIGHT_DELAY", "소폭 연착", "yellow"
    if delay_sec < 300:
        return "DELAYED", "연착", "orange"
    return "SEVERE_DELAY", "심한 연착", "red"


def evaluate_arrival_record(
    raw: dict[str, Any],
    timetable: TimetableStore,
    now: datetime | None = None,
    memo: ArrivalMemo | None = None,
) -> RealtimeArrivalItem:
    """Match a single raw Seoul API arrival record against timetable and compute expected delay.
    With `memo`, a train already seen arriving at this station keeps its first arrival time."""
    now = now or datetime.now(KST)

    statn_id = str(raw.get("statnId", "")).strip()
    statn_nm = str(raw.get("statnNm", "")).strip()
    subway_id = str(raw.get("subwayId", "1001")).strip()
    btrain_no = normalize_train_no(str(raw.get("btrainNo", "")))
    updn_line = normalize_direction(str(raw.get("updnLine", "")))
    bstatn_nm = str(raw.get("bstatnNm", "")).strip()
    arvl_cd = str(raw.get("arvlCd", "")).strip()
    arvl_msg = str(raw.get("arvlMsg2", "")).strip()
    recptn_raw = str(raw.get("recptnDt", "")).strip()

    try:
        barvl_dt = int(str(raw.get("barvlDt", "0")).strip())
    except ValueError:
        barvl_dt = -1

    def make_unknown(reason: UnknownReason, recptn_iso: str) -> RealtimeArrivalItem:
        return RealtimeArrivalItem(
            statn_id=statn_id,
            statn_nm=statn_nm,
            subway_id=subway_id,
            btrain_no=btrain_no,
            updn_line=updn_line,
            bstatn_nm=bstatn_nm,
            arvl_cd=arvl_cd,
            arvl_msg=arvl_msg,
            recptn_dt=recptn_iso,
            barvl_dt=max(0, barvl_dt),
            status="UNKNOWN",
            status_label="확인 불가",
            status_color="gray",
            unknown_reason=reason,
        )

    recptn_dt = parse_recptn_dt(recptn_raw)
    if recptn_dt is None:
        return make_unknown("INVALID_RECPTN_DT", recptn_raw)

    recptn_iso = recptn_dt.isoformat()

    # Check staleness
    if (now - recptn_dt).total_seconds() > settings.STALE_THRESHOLD_SEC:
        return make_unknown("STALE_DATA", recptn_iso)

    # Check barvlDt validity (with Korail Line 1 arvlMsg2/arvlCd fallback when barvlDt=0)
    effective_barvl_dt = estimate_korail_barvl_dt(barvl_dt, arvl_cd, arvl_msg)
    if effective_barvl_dt is None:
        return make_unknown("INVALID_BARVL_DT", recptn_iso)

    # Match timetable using service_date (so 00:00~03:59 uses previous day's day_type)
    service_date = get_service_date(recptn_dt)
    service_dt = datetime.strptime(service_date, "%Y-%m-%d").replace(tzinfo=KST)
    day_type = get_day_type(service_dt)
    entry = timetable.lookup(
        subway_id=subway_id,
        statn_nm=statn_nm,
        updn_line=updn_line,
        btrain_no=btrain_no,
        day_type=day_type,
    )
    if entry is None:
        return make_unknown("NO_TIMETABLE_MATCH", recptn_iso)

    scheduled_dt = resolve_scheduled_dt(service_date, entry.scheduled_arrival)
    if memo is not None:
        key = (service_date, statn_nm, updn_line, btrain_no)
        expected_dt = memo.expected(key, recptn_dt, effective_barvl_dt, arvl_cd)
    else:
        expected_dt = recptn_dt + timedelta(seconds=effective_barvl_dt)

    raw_delay_sec = int(round((expected_dt - scheduled_dt).total_seconds()))
    delay_sec = max(0, raw_delay_sec)
    delay_min = round(delay_sec / 60.0, 1)
    status, status_label, status_color = classify_delay(delay_sec)

    return RealtimeArrivalItem(
        statn_id=statn_id,
        statn_nm=statn_nm,
        subway_id=subway_id,
        btrain_no=btrain_no,
        updn_line=updn_line,
        bstatn_nm=bstatn_nm or entry.bstatn_nm,
        arvl_cd=arvl_cd,
        arvl_msg=arvl_msg,
        recptn_dt=recptn_iso,
        barvl_dt=effective_barvl_dt,
        scheduled_arrival=entry.scheduled_arrival,
        expected_arrival=expected_dt.strftime("%H:%M:%S"),
        expected_delay_sec=delay_sec,
        expected_delay_min=delay_min,
        status=status,
        status_label=status_label,
        status_color=status_color,
        unknown_reason=None,
    )
