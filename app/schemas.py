from __future__ import annotations

from typing import Literal
from pydantic import BaseModel, Field

DelayStatus = Literal["NORMAL", "SLIGHT_DELAY", "DELAYED", "SEVERE_DELAY", "UNKNOWN"]
DelayColor = Literal["green", "yellow", "orange", "red", "gray"]
UnknownReason = Literal[
    "NO_TIMETABLE_MATCH",
    "STALE_DATA",
    "INVALID_BARVL_DT",
    "INVALID_RECPTN_DT",
]


class StationInfo(BaseModel):
    statn_id: str
    statn_nm: str
    subway_id: str
    line_name: str
    is_primary: bool = False


class StationsResponse(BaseModel):
    default_station: str
    stations: list[StationInfo]


class HealthResponse(BaseModel):
    status: str = "ok"
    data_source: str
    storage_backend: str
    last_collected_at: str | None = None
    last_batch_at: str | None = None
    timetable_rows: int = 0
    serving_read_only: bool = False


class RealtimeArrivalItem(BaseModel):
    statn_id: str
    statn_nm: str
    subway_id: str
    btrain_no: str
    updn_line: str
    bstatn_nm: str
    arvl_cd: str
    arvl_msg: str
    recptn_dt: str
    barvl_dt: int
    scheduled_arrival: str | None = None
    expected_arrival: str | None = None
    expected_delay_sec: int | None = None
    expected_delay_min: float | None = None
    status: DelayStatus
    status_label: str
    status_color: DelayColor
    unknown_reason: UnknownReason | None = None


class RealtimeSummary(BaseModel):
    total_trains: int
    valid_trains: int
    unknown_trains: int
    avg_delay_min: float | None = None
    max_delay_min: float | None = None


class RealtimeResponse(BaseModel):
    station: str
    subway_id: str = "1001"
    data_source: str
    updated_at: str | None = None
    summary: RealtimeSummary
    items: list[RealtimeArrivalItem] = Field(default_factory=list)


class StationStatItem(BaseModel):
    statn_nm: str
    valid_train_count: int
    excluded_count: int
    avg_delay_min: float | None = None
    max_delay_min: float | None = None
    delayed_ratio: float | None = None


class StatsResponse(BaseModel):
    generated_at: str | None = None
    service_date: str | None = None
    items: list[StationStatItem] = Field(default_factory=list)


class CollectResponse(BaseModel):
    collected_at: str
    data_source: str
    raw_path: str
    event_path: str
    stations_collected: list[str]
    total_records: int
    valid_records: int
    unknown_records: int


class BatchRunResponse(BaseModel):
    generated_at: str
    stats_path: str
    stations_aggregated: int
    total_valid_trains: int
    total_excluded_records: int
    items: list[StationStatItem]


class StationMapNode(BaseModel):
    statn_id: str
    statn_nm: str
    is_primary: bool = False
    total_trains: int
    valid_trains: int
    avg_delay_min: float | None = None
    max_delay_min: float | None = None
    # worst_* and anger_score follow the median train's delay (one late train no longer sets the face)
    median_delay_min: float | None = None
    worst_status: DelayStatus
    worst_status_label: str
    worst_status_color: DelayColor
    anger_score: int  # 0 ~ 100
    speech_bubble: str


class ActiveTrainTrack(BaseModel):
    btrain_no: str
    updn_line: str
    bstatn_nm: str
    next_station: str
    barvl_dt: int
    progress_index: float  # 0.0(석수) ~ 4.0(구로)
    expected_delay_min: float | None = None
    status: DelayStatus
    status_color: DelayColor


class MapOverviewResponse(BaseModel):
    updated_at: str | None = None
    data_source: str
    stations: list[StationMapNode]
    active_trains: list[ActiveTrainTrack] = Field(default_factory=list)
