from __future__ import annotations

import json
import uuid
from datetime import datetime
from typing import Any
from urllib.parse import quote
from zoneinfo import ZoneInfo

import httpx

from app.config import TARGET_STATIONS, settings
from app.delay_engine import ArrivalMemo, evaluate_arrival_record
from app.mock_seoul import build_mock_seoul_arrival_response
from app.schemas import CollectResponse, RealtimeArrivalItem
from app.storage import StorageBackend
from app.timetable import TimetableStore

KST = ZoneInfo("Asia/Seoul")
REALTIME_SERVING_PATH = "serving/realtime_latest.json"


async def fetch_station_raw(
    station_name: str,
    timetable: TimetableStore,
    now: datetime,
) -> dict[str, Any]:
    """Fetch raw arrival JSON from either Mock generator or live Seoul Open Data API."""
    if settings.DATA_SOURCE == "live" and settings.SEOUL_API_KEY:
        encoded = quote(station_name)
        url = (
            f"{settings.SEOUL_API_BASE_URL}/{settings.SEOUL_API_KEY}"
            f"/json/realtimeStationArrival/0/20/{encoded}"
        )
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(url)
            resp.raise_for_status()
            return resp.json()

    return build_mock_seoul_arrival_response(station_name, timetable, now=now)


# First "도착" time per train and station, kept across collections (process lifetime)
ARRIVALS = ArrivalMemo()


async def collect_once(
    storage: StorageBackend,
    timetable: TimetableStore,
) -> CollectResponse:
    """
    Collect one snapshot for all target stations:
    1. Write raw JSON to raw/realtime/arrival_{ts}.json (Spark Streaming File Source input)
    2. Evaluate expected delay per record and write curated/events/events_{ts}.jsonl
    3. Update serving/realtime_latest.json for immediate FastAPI serving
    """
    now = datetime.now(KST)
    ts_slug = f"{now.strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
    collected_at = now.isoformat()
    effective_source = "live" if (settings.DATA_SOURCE == "live" and settings.SEOUL_API_KEY) else "mock"

    raw_by_station: dict[str, Any] = {}
    all_items: list[RealtimeArrivalItem] = []
    stations_collected: list[str] = []

    ARRIVALS.prune(now)
    for station in TARGET_STATIONS:
        payload = await fetch_station_raw(station.statn_nm, timetable, now=now)
        raw_by_station[station.statn_nm] = payload
        stations_collected.append(station.statn_nm)

        arrivals = payload.get("realtimeArrivalList") or []
        for raw_rec in arrivals:
            # Filter to Line 1 (1001) only
            if str(raw_rec.get("subwayId", "")) != station.subway_id:
                continue
            item = evaluate_arrival_record(raw_rec, timetable, now=now, memo=ARRIVALS)
            all_items.append(item)

    # 1. Raw landing file (HDFS/Spark Streaming compatible)
    raw_rel_path = f"raw/realtime/arrival_{ts_slug}.json"
    raw_path = storage.write_json(
        raw_rel_path,
        {
            "collected_at": collected_at,
            "data_source": effective_source,
            "stations": raw_by_station,
        },
    )

    # 2. Curated events JSONL (for Spark Batch / local batch aggregator)
    event_rel_path = f"curated/events/events_{ts_slug}.jsonl"
    jsonl_body = "\n".join(
        json.dumps(item.model_dump(), ensure_ascii=False) for item in all_items
    )
    event_path = storage.write_text(event_rel_path, jsonl_body + ("\n" if jsonl_body else ""))

    # 3. Latest serving snapshot
    by_station: dict[str, list[dict[str, Any]]] = {s.statn_nm: [] for s in TARGET_STATIONS}
    for item in all_items:
        by_station.setdefault(item.statn_nm, []).append(item.model_dump())

    storage.write_json(
        REALTIME_SERVING_PATH,
        {
            "updated_at": collected_at,
            "data_source": effective_source,
            "stations": by_station,
        },
    )

    valid_count = sum(1 for i in all_items if i.status != "UNKNOWN")
    unknown_count = len(all_items) - valid_count

    return CollectResponse(
        collected_at=collected_at,
        data_source=effective_source,
        raw_path=raw_path,
        event_path=event_path,
        stations_collected=stations_collected,
        total_records=len(all_items),
        valid_records=valid_count,
        unknown_records=unknown_count,
    )
