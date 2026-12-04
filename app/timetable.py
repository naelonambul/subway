from __future__ import annotations

import csv
import io
import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from app.config import TARGET_STATIONS
from app.storage import StorageBackend

KST = ZoneInfo("Asia/Seoul")


def normalize_train_no(raw: str) -> str:
    """Normalize train number (e.g. 'K412', 'S0412', '412' -> '0412')."""
    cleaned = raw.strip().upper()
    digits = re.sub(r"[^0-9]", "", cleaned)
    if not digits:
        return cleaned
    return digits.zfill(4)


def normalize_direction(raw: str) -> str:
    val = raw.strip()
    if val in ("상행", "상", "0", "UP", "내선"):
        return "상행"
    if val in ("하행", "하", "1", "DOWN", "외선"):
        return "하행"
    return val


def get_day_type(dt: datetime) -> str:
    """Return WEEKDAY / SAT / SUN (extendable with Korean holiday calendar)."""
    wd = dt.weekday()
    if wd == 5:
        return "SAT"
    if wd == 6:
        return "SUN"
    return "WEEKDAY"


@dataclass(frozen=True)
class TimetableEntry:
    subway_id: str
    statn_nm: str
    updn_line: str
    btrain_no: str
    bstatn_nm: str
    day_type: str
    scheduled_arrival: str  # HH:MM:SS (may be 24:xx:xx for post-midnight)


class TimetableStore:
    """In-memory index backed by CSV in storage (ref/timetable.csv)."""

    REF_PATH = "ref/timetable.csv"

    def __init__(self, storage: StorageBackend) -> None:
        self.storage = storage
        self._index: dict[tuple[str, str, str, str, str], TimetableEntry] = {}
        self.row_count: int = 0

    def load(self) -> int:
        content = self.storage.read_text(self.REF_PATH)
        if not content:
            self._index = {}
            self.row_count = 0
            return 0
        reader = csv.DictReader(io.StringIO(content))
        idx: dict[tuple[str, str, str, str, str], TimetableEntry] = {}
        count = 0
        for row in reader:
            subway_id = row["subway_id"].strip()
            statn_nm = row["statn_nm"].strip()
            updn_line = normalize_direction(row["updn_line"])
            btrain_no = normalize_train_no(row["btrain_no"])
            day_type = row["day_type"].strip().upper()
            entry = TimetableEntry(
                subway_id=subway_id,
                statn_nm=statn_nm,
                updn_line=updn_line,
                btrain_no=btrain_no,
                bstatn_nm=row["bstatn_nm"].strip(),
                day_type=day_type,
                scheduled_arrival=row["scheduled_arrival"].strip(),
            )
            idx[(subway_id, statn_nm, updn_line, btrain_no, day_type)] = entry
            count += 1
        self._index = idx
        self.row_count = count
        return count

    def ensure_mock_timetable(self, now: datetime | None = None, force: bool = False) -> int:
        """Generate a realistic sample timetable anchored around current time."""
        now = now or datetime.now(KST)
        if not force and self.load() > 0:
            # Re-anchor automatically if existing mock timetable is stale (>3 min behind now)
            sample_times = sorted(e.scheduled_arrival for e in self._index.values())
            if sample_times:
                hh, mm, ss = (int(x) for x in sample_times[0].split(":"))
                earliest = now.replace(hour=hh % 24, minute=mm, second=ss, microsecond=0)
                if (now - earliest).total_seconds() <= 180:
                    return self.row_count

        day_type = get_day_type(now)

        # Anchor schedules ahead of current time so mock tests always match
        # cleanly at any hour of the day.
        mock_templates = [
            # (train_no, direction, destination, offset_min_from_now)
            # Staggered so trains are actively distributed across all 5 stations
            ("0412", "상행", "청량리", -6),
            ("0414", "상행", "광운대", -4),
            ("0416", "상행", "의정부", -1),
            ("0411", "하행", "수원", -6),
            ("0413", "하행", "병점", -4),
            ("0415", "하행", "신창", -1),
        ]

        station_offset = {
            "석수": 0,
            "금천구청": 2,
            "독산": 4,
            "가산디지털단지": 6,
            "구로": 8,
        }

        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(
            [
                "subway_id",
                "statn_nm",
                "updn_line",
                "btrain_no",
                "bstatn_nm",
                "day_type",
                "scheduled_arrival",
            ]
        )

        for station in TARGET_STATIONS:
            st_off = station_offset.get(station.statn_nm, 4)
            for train_no, updn, dest, base_off in mock_templates:
                delta_min = base_off + (st_off if updn == "상행" else (8 - st_off))
                sched_dt = (now + timedelta(minutes=delta_min)).replace(second=0, microsecond=0)
                writer.writerow(
                    [
                        station.subway_id,
                        station.statn_nm,
                        updn,
                        train_no,
                        dest,
                        day_type,
                        sched_dt.strftime("%H:%M:%S"),
                    ]
                )

        self.storage.write_text(self.REF_PATH, buf.getvalue())
        return self.load()

    def lookup(
        self,
        *,
        subway_id: str,
        statn_nm: str,
        updn_line: str,
        btrain_no: str,
        day_type: str,
    ) -> TimetableEntry | None:
        key = (
            subway_id.strip(),
            statn_nm.strip(),
            normalize_direction(updn_line),
            normalize_train_no(btrain_no),
            day_type.strip().upper(),
        )
        return self._index.get(key)
