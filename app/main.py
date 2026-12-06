from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, suppress
from datetime import datetime
from pathlib import Path
from statistics import median
from typing import Any
from zoneinfo import ZoneInfo

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from app.batch_aggregator import STATS_SERVING_PATH, run_batch_aggregation
from app.collector import REALTIME_SERVING_PATH, collect_once
from app.config import BASE_DIR, DEFAULT_STATION, STATION_BY_NAME, TARGET_STATIONS, settings
from app.delay_engine import classify_delay
from app.mock_seoul import build_mock_seoul_arrival_response
from app.schemas import (
    ActiveTrainTrack,
    BatchRunResponse,
    CollectResponse,
    HealthResponse,
    MapOverviewResponse,
    RealtimeArrivalItem,
    RealtimeResponse,
    RealtimeSummary,
    StationInfo,
    StationMapNode,
    StationStatItem,
    StationsResponse,
    StatsResponse,
)
from app.storage import create_storage
from app.timetable import TimetableStore, normalize_direction

storage = create_storage()
timetable = TimetableStore(storage)
collect_lock = asyncio.Lock()


async def safe_collect_once() -> CollectResponse:
    async with collect_lock:
        return await collect_once(storage, timetable)


async def _background_collector_loop() -> None:
    interval = settings.AUTO_COLLECT_INTERVAL_SEC
    while True:
        await asyncio.sleep(interval)
        try:
            await safe_collect_once()
            run_batch_aggregation(storage)
        except Exception as exc:
            print(f"[auto-collector] error: {exc}", flush=True)


@asynccontextmanager
async def lifespan(_: FastAPI):
    if settings.DATA_SOURCE == "mock" and not settings.SERVING_READ_ONLY:
        timetable.ensure_mock_timetable()
    else:
        timetable.load()
    if not settings.SERVING_READ_ONLY:
        if storage.read_json(REALTIME_SERVING_PATH) is None:
            await safe_collect_once()
        if storage.read_json(STATS_SERVING_PATH) is None:
            run_batch_aggregation(storage)

    bg_task: asyncio.Task | None = None
    if not settings.SERVING_READ_ONLY and settings.AUTO_COLLECT_INTERVAL_SEC > 0:
        bg_task = asyncio.create_task(_background_collector_loop())
    try:
        yield
    finally:
        if bg_task is not None:
            bg_task.cancel()
            with suppress(asyncio.CancelledError):
                await bg_task


app = FastAPI(
    title="지하철 연착 모니터링 서비스 API",
    description=(
        "1호선(독산·가산디지털단지·구로·신도림) 실시간 도착정보와 정규 시간표를 비교해 "
        "예상 연착 시간 및 역별 통계를 제공하는 DB-less(HDFS/파일 기반) API"
    ),
    version="0.1.0",
    lifespan=lifespan,
)

STATIC_DIR = BASE_DIR / "static"
STATIC_DIR.mkdir(parents=True, exist_ok=True)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

KST = ZoneInfo("Asia/Seoul")


# Trains the API lists at a station they never stop at: 광명 shuttles leave the line at 금천구청,
# yet the API lists them in 석수 하행 (no timetable match there, so they showed as 확인 불가)
NOT_STOPPING: dict[tuple[str, str], set[str]] = {("석수", "하행"): {"광명"}}


def stopping_items(stations: dict[str, list[dict[str, Any]]], station: str) -> list[dict[str, Any]]:
    """Snapshot rows of `station`, without trains that do not stop there."""
    return [
        row
        for row in stations.get(station, [])
        if row.get("bstatn_nm") not in NOT_STOPPING.get((station, row.get("updn_line", "")), ())
    ]


def station_face_summary(valid_secs: list[int]) -> dict[str, Any]:
    """Delay fields of a map node. The face (worst_* and anger_score) follows the median train:
    with 5-8 trains listed per station, one very late train moved the max and the mean too much."""
    if not valid_secs:
        return {
            "avg_delay_min": None,
            "max_delay_min": None,
            "median_delay_min": None,
            "worst_status": "UNKNOWN",
            "worst_status_label": "확인 불가",
            "worst_status_color": "gray",
            "anger_score": 0,
        }
    median_sec = median(valid_secs)
    status, label, color = classify_delay(int(median_sec))
    return {
        "avg_delay_min": round((sum(valid_secs) / len(valid_secs)) / 60.0, 1),
        "max_delay_min": round(max(valid_secs) / 60.0, 1),
        "median_delay_min": round(median_sec / 60.0, 1),
        "worst_status": status,
        "worst_status_label": label,
        "worst_status_color": color,
        "anger_score": min(100, int(round((median_sec / 360.0) * 100))),
    }

SPEECH_AM = {
    "NORMAL": "오늘은 출근 순조롭네~",
    "SLIGHT_DELAY": "어... 출근 슬슬 늦는데?",
    "DELAYED": "1호선 또 시작이네...",
    "SEVERE_DELAY": "지각 확정!! 문 좀 열어!!",
    "UNKNOWN": "열차 어디 갔어...?",
}

SPEECH_PM = {
    "NORMAL": "칼퇴하고 바로 간다~",
    "SLIGHT_DELAY": "어... 집 언제 가냐?",
    "DELAYED": "퇴근길에 또 이러네...",
    "SEVERE_DELAY": "집에 좀 가자!! 문 좀 열어!!",
    "UNKNOWN": "열차 어디 갔어...?",
}


def get_speech_bubble(status: str, now: datetime | None = None) -> str:
    now = now or datetime.now(KST)
    table = SPEECH_AM if now.hour < 12 else SPEECH_PM
    return table.get(status, table["UNKNOWN"])


@app.get("/", include_in_schema=False)
async def serve_dashboard() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/map", response_model=MapOverviewResponse, tags=["realtime"])
async def get_map_overview() -> MapOverviewResponse:
    snapshot = storage.read_json(REALTIME_SERVING_PATH)
    if snapshot is None:
        if not settings.SERVING_READ_ONLY:
            await collect_once(storage, timetable)
            snapshot = storage.read_json(REALTIME_SERVING_PATH) or {}
        else:
            snapshot = {}

    raw_stations: dict[str, list[dict[str, Any]]] = snapshot.get("stations", {})
    stations_data = {st: stopping_items(raw_stations, st) for st in raw_stations}
    nodes: list[StationMapNode] = []

    for station in TARGET_STATIONS:
        raw_items = stations_data.get(station.statn_nm, [])
        items = [RealtimeArrivalItem(**row) for row in raw_items]
        valid_secs = [
            i.expected_delay_sec
            for i in items
            if i.status != "UNKNOWN" and i.expected_delay_sec is not None
        ]
        summary = station_face_summary(valid_secs)
        nodes.append(
            StationMapNode(
                statn_id=station.statn_id,
                statn_nm=station.statn_nm,
                is_primary=station.is_primary,
                total_trains=len(items),
                valid_trains=len(valid_secs),
                speech_bubble=get_speech_bubble(summary["worst_status"]),
                **summary,
            )
        )

    # Build real-time active train positions along the 5-station corridor
    # Order south -> north: 석수(0) -> 금천구청(1) -> 독산(2) -> 가산디지털단지(3) -> 구로(4)
    corridor_index = {
        "석수": 0,
        "금천구청": 1,
        "독산": 2,
        "가산디지털단지": 3,
        "구로": 4,
    }
    best_obs_by_train: dict[tuple[str, str], RealtimeArrivalItem] = {}
    for st_name, raw_list in stations_data.items():
        if st_name not in corridor_index:
            continue
        for row in raw_list:
            item = RealtimeArrivalItem(**row)
            if item.status == "UNKNOWN" or item.barvl_dt < 15:
                continue
            key = (item.btrain_no, item.updn_line)
            prev = best_obs_by_train.get(key)
            # Prefer the next upcoming station ahead of the train (smallest barvl_dt > 30s)
            if prev is None or (item.barvl_dt > 30 and (prev.barvl_dt <= 30 or item.barvl_dt < prev.barvl_dt)):
                best_obs_by_train[key] = item

    active_trains: list[ActiveTrainTrack] = []
    for (_, _), obs in sorted(best_obs_by_train.items(), key=lambda kv: (kv[1].updn_line, kv[1].barvl_dt)):
        st_idx = corridor_index[obs.statn_nm]
        # Keep the train in the half of the segment next to the station it is heading to, so it
        # reads as that station's train: 0.1 segment per minute, at most 0.45
        hops_away = min(0.45, obs.barvl_dt / 600.0)
        if obs.updn_line == "상행":
            progress = st_idx - hops_away
        else:
            progress = st_idx + hops_away
        progress = max(0.15, min(3.85, round(progress, 2)))

        active_trains.append(
            ActiveTrainTrack(
                btrain_no=obs.btrain_no,
                updn_line=obs.updn_line,
                bstatn_nm=obs.bstatn_nm,
                next_station=obs.statn_nm,
                barvl_dt=obs.barvl_dt,
                progress_index=progress,
                expected_delay_min=obs.expected_delay_min,
                status=obs.status,
                status_color=obs.status_color,
            )
        )

    return MapOverviewResponse(
        updated_at=snapshot.get("updated_at"),
        data_source=snapshot.get("data_source", settings.DATA_SOURCE),
        stations=nodes,
        active_trains=active_trains[:6],
    )


@app.get("/api/health", response_model=HealthResponse, tags=["system"])
async def health() -> HealthResponse:
    rt = storage.read_json(REALTIME_SERVING_PATH) or {}
    st = storage.read_json(STATS_SERVING_PATH) or {}
    return HealthResponse(
        status="ok",
        data_source=settings.DATA_SOURCE,
        storage_backend=settings.STORAGE_BACKEND,
        last_collected_at=rt.get("updated_at"),
        last_batch_at=st.get("generated_at"),
        timetable_rows=timetable.row_count,
        serving_read_only=settings.SERVING_READ_ONLY,
    )


@app.get("/api/stations", response_model=StationsResponse, tags=["stations"])
async def get_stations() -> StationsResponse:
    return StationsResponse(
        default_station=DEFAULT_STATION,
        stations=[
            StationInfo(
                statn_id=s.statn_id,
                statn_nm=s.statn_nm,
                subway_id=s.subway_id,
                line_name=s.line_name,
                is_primary=s.is_primary,
            )
            for s in TARGET_STATIONS
        ],
    )


@app.get("/api/realtime", response_model=RealtimeResponse, tags=["realtime"])
async def get_realtime(
    station: str = Query(default=DEFAULT_STATION, description="조회할 역명 (예: 독산)"),
    direction: str = Query(default="ALL", description="방향 필터: ALL | 상행 | 하행"),
) -> RealtimeResponse:
    if station not in STATION_BY_NAME:
        raise HTTPException(
            status_code=404,
            detail=f"지원하지 않는 역입니다: {station}. 가능 역: {list(STATION_BY_NAME.keys())}",
        )

    snapshot = storage.read_json(REALTIME_SERVING_PATH)
    if snapshot is None:
        if not settings.SERVING_READ_ONLY:
            await collect_once(storage, timetable)
            snapshot = storage.read_json(REALTIME_SERVING_PATH) or {}
        else:
            snapshot = {}

    raw_items = stopping_items(snapshot.get("stations", {}), station)
    items = [RealtimeArrivalItem(**row) for row in raw_items]

    if direction.upper() != "ALL":
        norm_dir = normalize_direction(direction)
        items = [i for i in items if i.updn_line == norm_dir]

    valid_delays = [
        i.expected_delay_min
        for i in items
        if i.status != "UNKNOWN" and i.expected_delay_min is not None
    ]
    summary = RealtimeSummary(
        total_trains=len(items),
        valid_trains=len(valid_delays),
        unknown_trains=len(items) - len(valid_delays),
        avg_delay_min=round(sum(valid_delays) / len(valid_delays), 1) if valid_delays else None,
        max_delay_min=max(valid_delays) if valid_delays else None,
    )

    return RealtimeResponse(
        station=station,
        subway_id=STATION_BY_NAME[station].subway_id,
        data_source=snapshot.get("data_source", settings.DATA_SOURCE),
        updated_at=snapshot.get("updated_at"),
        summary=summary,
        items=items,
    )


@app.get("/api/stats", response_model=StatsResponse, tags=["stats"])
async def get_stats(
    station: str | None = Query(default=None, description="특정 역만 조회 (생략 시 전체)"),
) -> StatsResponse:
    if station is not None and station not in STATION_BY_NAME:
        raise HTTPException(
            status_code=404,
            detail=f"지원하지 않는 역입니다: {station}. 가능 역: {list(STATION_BY_NAME.keys())}",
        )

    snapshot = storage.read_json(STATS_SERVING_PATH)
    if snapshot is None:
        if not settings.SERVING_READ_ONLY:
            run_batch_aggregation(storage)
            snapshot = storage.read_json(STATS_SERVING_PATH) or {}
        else:
            snapshot = {}

    items = [StationStatItem(**row) for row in snapshot.get("items", [])]
    if station is not None:
        items = [i for i in items if i.statn_nm == station]

    return StatsResponse(
        generated_at=snapshot.get("generated_at"),
        service_date=snapshot.get("service_date"),
        items=items,
    )


def _reject_if_read_only() -> None:
    # In cluster mode Spark owns serving/*.json; a FastAPI write would overwrite Spark's results.
    if settings.SERVING_READ_ONLY:
        raise HTTPException(
            status_code=409,
            detail="SERVING_READ_ONLY=true: 수집·집계는 Spark 스트리밍/배치 작업이 담당합니다.",
        )


@app.post("/api/pipeline/collect", response_model=CollectResponse, tags=["pipeline"])
async def trigger_collect() -> CollectResponse:
    _reject_if_read_only()
    return await safe_collect_once()


@app.post("/api/pipeline/batch", response_model=BatchRunResponse, tags=["pipeline"])
async def trigger_batch() -> BatchRunResponse:
    _reject_if_read_only()
    return run_batch_aggregation(storage)


@app.get(
    "/mock/realtimeStationArrival/{station_name}",
    tags=["mock"],
    summary="서울 열린데이터광장 실시간 도착 API 목 서버",
)
async def mock_seoul_realtime(station_name: str) -> dict[str, Any]:
    return build_mock_seoul_arrival_response(station_name, timetable)
