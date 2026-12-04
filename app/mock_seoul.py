from __future__ import annotations

import random
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from app.config import STATION_BY_NAME
from app.timetable import TimetableStore, get_day_type

KST = ZoneInfo("Asia/Seoul")


def build_mock_seoul_arrival_response(
    station_name: str,
    timetable: TimetableStore,
    now: datetime | None = None,
) -> dict[str, Any]:
    """
    Return a payload matching Seoul Open Data Plaza `realtimeStationArrival` API format.
    Includes normal, slight delay, delayed, severe delay, early arrival (negative -> 0),
    and unknown/unmatched/stale edge cases for thorough testing.
    """
    now = now or datetime.now(KST)
    station = STATION_BY_NAME.get(station_name)
    if station is None:
        return {
            "errorMessage": {
                "status": 404,
                "code": "INFO-200",
                "message": f"해당 역({station_name}) 정보가 없습니다.",
                "total": 0,
            },
            "realtimeArrivalList": [],
        }

    timetable.ensure_mock_timetable(now)
    day_type = get_day_type(now)

    # Station-specific base delay offsets around center station 독산:
    # 구로(정상) - 가산디지털단지(소폭 연착) - ★독산(심한 연착) - 금천구청(연착) - 석수(정상)
    station_scenarios: dict[str, list[tuple[str, str, str, int, str, int, str | None]]] = {
        "구로": [
            ("0412", "상행", "청량리", 40, "99", 0, None),    # ~0.7분 정상 (NORMAL)
            ("0414", "상행", "광운대", 20, "99", 0, None),
            ("0416", "상행", "의정부", -15, "99", 0, None),
            ("0411", "하행", "수원", 25, "99", 0, None),
            ("0413", "하행", "병점", 35, "99", 0, None),
            ("0415", "하행", "신창", 15, "99", 0, None),
            ("9998", "상행", "용산급행", 0, "99", 0, "2분 후 (가디)"),
        ],
        "가산디지털단지": [
            ("0412", "상행", "청량리", 145, "99", 0, None),   # ~2.4분 소폭 연착 (SLIGHT_DELAY)
            ("0414", "상행", "광운대", 95, "99", 0, None),
            ("0416", "상행", "의정부", 40, "99", 0, None),
            ("0411", "하행", "수원", 15, "99", 0, None),
            ("0413", "하행", "병점", 120, "99", 0, None),
            ("0415", "하행", "신창", 30, "5", 0, "전역 도착"),
            ("9998", "상행", "용산급행", 0, "99", 0, "3분 후 (독산)"),
        ],
        "독산": [
            ("0412", "상행", "청량리", 360, "99", 0, None),   # ~6분 심한 연착 (SEVERE_DELAY)
            ("0414", "상행", "광운대", 210, "99", 0, None),   # ~3.5분 연착 (DELAYED)
            ("0416", "상행", "의정부", 110, "99", 0, None),   # ~1.8분 소폭 연착 (SLIGHT_DELAY)
            ("0411", "하행", "수원", -20, "99", 0, None),     # 조기 도착 -> 0분 정상
            ("0413", "하행", "병점", 30, "99", 0, None),      # 0.5분 정상
            ("0415", "하행", "신창", 240, "5", 0, "전역 도착"),
            ("9998", "상행", "용산급행", 0, "99", 0, "4분 후 (안양)"),   # 미매칭 -> UNKNOWN
            ("0412", "하행", "천안", 120, "99", 240, "오래된 도착 정보"), # Stale -> UNKNOWN
        ],
        "금천구청": [
            ("0412", "상행", "청량리", 230, "99", 0, None),   # ~3.8분 연착 (DELAYED)
            ("0414", "상행", "광운대", 150, "99", 0, None),
            ("0416", "상행", "의정부", 95, "99", 0, None),
            ("0411", "하행", "수원", 25, "99", 0, None),
            ("0413", "하행", "병점", 195, "99", 0, None),
            ("0415", "하행", "신창", 45, "5", 0, "전역 도착"),
            ("9998", "상행", "용산급행", 0, "99", 0, "2분 후 (석수)"),
        ],
        "석수": [
            ("0412", "상행", "청량리", 45, "99", 0, None),    # ~0.8분 정상 (NORMAL)
            ("0414", "상행", "광운대", 20, "99", 0, None),
            ("0416", "상행", "의정부", -10, "99", 0, None),
            ("0411", "하행", "수원", 30, "99", 0, None),
            ("0413", "하행", "병점", 40, "99", 0, None),
            ("0415", "하행", "신창", 15, "99", 0, None),
            ("9998", "상행", "용산급행", 0, "99", 0, "3분 후 (관악)"),
        ],
    }

    scenarios = station_scenarios.get(station_name, station_scenarios["독산"])

    arrival_list: list[dict[str, Any]] = []
    for train_no, updn, dest, base_delay, arvl_cd, stale_sec, custom_msg in scenarios:
        entry = timetable.lookup(
            subway_id=station.subway_id,
            statn_nm=station.statn_nm,
            updn_line=updn,
            btrain_no=train_no,
            day_type=day_type,
        )
        recptn_dt = now - timedelta(seconds=stale_sec)

        if entry is not None:
            hh, mm, ss = (int(x) for x in entry.scheduled_arrival.split(":"))
            sched_dt = now.replace(hour=hh % 24, minute=mm, second=ss, microsecond=0)
            jitter = random.randint(-15, 15)
            expected_dt = sched_dt + timedelta(seconds=base_delay + jitter)
            remaining_sec = int((expected_dt - recptn_dt).total_seconds())
            # Just like the real Seoul API, skip trains that already departed this station
            if remaining_sec < 20:
                continue
        else:
            remaining_sec = 240

        mins = max(1, round(remaining_sec / 60))
        arvl_msg = custom_msg or f"{mins}분 후"

        arrival_list.append(
            {
                "subwayId": station.subway_id,
                "updnLine": updn,
                "trainLineNm": f"{dest}행 - {station.statn_nm}방면",
                "statnId": station.statn_id,
                "statnNm": station.statn_nm,
                "btrainNo": train_no,
                "bstatnNm": dest,
                "recptnDt": recptn_dt.strftime("%Y-%m-%d %H:%M:%S"),
                "arvlCd": arvl_cd,
                "barvlDt": str(remaining_sec),
                "arvlMsg2": arvl_msg,
                "arvlMsg3": station.statn_nm,
            }
        )

    return {
        "errorMessage": {
            "status": 200,
            "code": "INFO-000",
            "message": "정상 처리되었습니다.",
            "total": len(arrival_list),
        },
        "realtimeArrivalList": arrival_list,
    }
