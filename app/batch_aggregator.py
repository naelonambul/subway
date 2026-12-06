from __future__ import annotations

import json
from collections import defaultdict
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

from app.config import TARGET_STATIONS
from app.delay_engine import get_service_date, parse_recptn_dt
from app.schemas import BatchRunResponse, StationStatItem
from app.storage import StorageBackend

KST = ZoneInfo("Asia/Seoul")
EVENTS_DIR = "curated/events"
STATS_SERVING_PATH = "serving/stats_latest.json"


def run_batch_aggregation(storage: StorageBackend) -> BatchRunResponse:
    """
    Aggregate today's curated events per station (service day rolls over at 04:00 KST):
    - Exclude unmatched/invalid (UNKNOWN) records
    - Deduplicate repeated observations of the same train by taking the latest valid observation
      keyed by (service_date, statn_nm, updn_line, btrain_no)
    - Compute average/max expected delay and delayed ratio per station
    """
    now = datetime.now(KST)
    today = get_service_date(now)
    event_files = storage.list_files(EVENTS_DIR, suffix=".jsonl")

    # key: (service_date, statn_nm, updn_line, btrain_no) -> (recptn_dt_iso, record)
    latest_valid_by_train: dict[tuple[str, str, str, str], tuple[str, dict[str, Any]]] = {}
    excluded_by_station: dict[str, int] = defaultdict(int)

    for rel_path in event_files:
        text = storage.read_text(rel_path)
        if not text:
            continue
        for line in text.splitlines():
            line = line.strip()
            if not line:
                continue
            rec = json.loads(line)
            statn_nm = rec.get("statn_nm", "")
            recptn_iso = rec.get("recptn_dt", "")
            recptn_dt = parse_recptn_dt(recptn_iso)
            service_date = get_service_date(recptn_dt) if recptn_dt else today
            if service_date != today:
                continue
            if rec.get("status") == "UNKNOWN" or rec.get("expected_delay_sec") is None:
                excluded_by_station[statn_nm] += 1
                continue

            key = (
                service_date,
                statn_nm,
                rec.get("updn_line", ""),
                rec.get("btrain_no", ""),
            )
            prev = latest_valid_by_train.get(key)
            if prev is None or recptn_iso >= prev[0]:
                latest_valid_by_train[key] = (recptn_iso, rec)

    delays_by_station: dict[str, list[int]] = defaultdict(list)
    for (_, statn_nm, _, _), (_, rec) in latest_valid_by_train.items():
        delays_by_station[statn_nm].append(int(rec["expected_delay_sec"]))

    items: list[StationStatItem] = []
    total_valid = 0
    total_excluded = 0

    for station in TARGET_STATIONS:
        name = station.statn_nm
        delays = delays_by_station.get(name, [])
        excluded = excluded_by_station.get(name, 0)
        total_valid += len(delays)
        total_excluded += excluded

        if delays:
            avg_min = round((sum(delays) / len(delays)) / 60.0, 1)
            max_min = round(max(delays) / 60.0, 1)
            delayed_cnt = sum(1 for d in delays if d >= 60)
            delayed_ratio = round(delayed_cnt / len(delays), 2)
        else:
            avg_min = None
            max_min = None
            delayed_ratio = None

        items.append(
            StationStatItem(
                statn_nm=name,
                valid_train_count=len(delays),
                excluded_count=excluded,
                avg_delay_min=avg_min,
                max_delay_min=max_min,
                delayed_ratio=delayed_ratio,
            )
        )

    generated_at = now.isoformat()
    payload = {
        "generated_at": generated_at,
        "service_date": today,
        "items": [item.model_dump() for item in items],
    }
    stats_path = storage.write_json(STATS_SERVING_PATH, payload)

    return BatchRunResponse(
        generated_at=generated_at,
        stats_path=stats_path,
        stations_aggregated=len(items),
        total_valid_trains=total_valid,
        total_excluded_records=total_excluded,
        items=items,
    )
