from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

BASE_DIR = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class StationMeta:
    statn_id: str
    statn_nm: str
    subway_id: str = "1001"
    line_name: str = "1호선"
    is_primary: bool = False


TARGET_STATIONS: tuple[StationMeta, ...] = (
    StationMeta(statn_id="1001000141", statn_nm="구로"),
    StationMeta(statn_id="1001000142", statn_nm="가산디지털단지"),
    StationMeta(statn_id="1001000143", statn_nm="독산", is_primary=True),
    StationMeta(statn_id="1001000144", statn_nm="금천구청"),
    StationMeta(statn_id="1001000145", statn_nm="석수"),
)

STATION_BY_NAME: dict[str, StationMeta] = {s.statn_nm: s for s in TARGET_STATIONS}
DEFAULT_STATION = "독산"


class Settings:
    DATA_SOURCE: str = os.getenv("DATA_SOURCE", "mock").lower()  # "mock" | "live"
    STORAGE_BACKEND: str = os.getenv("STORAGE_BACKEND", "local").lower()  # "local" | "hdfs"
    DATA_LAKE_ROOT: Path = Path(os.getenv("DATA_LAKE_ROOT", str(BASE_DIR / "data_lake")))
    HDFS_DEFAULT_FS: str = os.getenv("HDFS_DEFAULT_FS", "hdfs://lake").rstrip("/")
    HDFS_BASE_PATH: str = os.getenv("HDFS_BASE_PATH", "/subway")
    SERVING_READ_ONLY: bool = os.getenv("SERVING_READ_ONLY", "false").lower() in ("1", "true", "yes")
    # Comma-separated HA WebHDFS URLs (active/standby auto-failover)
    WEBHDFS_URLS: list[str] = [
        u.strip().rstrip("/")
        for u in os.getenv(
            "WEBHDFS_URLS",
            os.getenv("WEBHDFS_URL", "http://127.0.0.1:19870/webhdfs/v1,http://127.0.0.1:19871/webhdfs/v1"),
        ).split(",")
        if u.strip()
    ]
    # Optional DataNode redirect host rewrite for tunneled WebHDFS
    # e.g. "worker-01:9864=127.0.0.1:19864,worker-02:9864=127.0.0.1:19865"
    WEBHDFS_HOST_MAP: dict[str, str] = dict(
        pair.split("=", 1)
        for pair in os.getenv(
            "WEBHDFS_HOST_MAP",
            "worker-01:9864=127.0.0.1:19864,worker-02:9864=127.0.0.1:19865,192.168.100.78:9864=127.0.0.1:19864,192.168.100.79:9864=127.0.0.1:19865",
        ).split(",")
        if "=" in pair
    )
    HDFS_USER: str = os.getenv("HDFS_USER", "root")

    SEOUL_API_KEY: str = os.getenv("SEOUL_API_KEY", "")
    SEOUL_API_BASE_URL: str = os.getenv(
        "SEOUL_API_BASE_URL",
        "http://swopenAPI.seoul.go.kr/api/subway",
    )

    # Freshness threshold for recptnDt (seconds; Korail Line 1 refreshes every 2~4 min)
    STALE_THRESHOLD_SEC: int = int(os.getenv("STALE_THRESHOLD_SEC", "360"))
    # Server-side background collection interval in seconds (0 = disabled; 60s for demo, 480s for 24h quota safety)
    AUTO_COLLECT_INTERVAL_SEC: int = int(os.getenv("AUTO_COLLECT_INTERVAL_SEC", "60"))
    # Service day boundary hour (04:00 KST)
    SERVICE_DAY_CUTOFF_HOUR: int = int(os.getenv("SERVICE_DAY_CUTOFF_HOUR", "4"))


settings = Settings()
