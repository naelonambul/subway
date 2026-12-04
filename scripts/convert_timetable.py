"""
Convert official KRIC 전국도시철도운행정보표준데이터 XLSX into our ref/timetable.csv format
for the 5 target Line 1 stations (구로, 가산디지털단지, 독산, 금천구청, 석수).

Usage:
  .venv/bin/python scripts/convert_timetable.py /tmp/seoul-subway-timetable-20260630.xlsx
"""
from __future__ import annotations

import csv
import io
import re
import sys
from datetime import time as dt_time
from pathlib import Path

import openpyxl

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from app.storage import LocalStorageBackend, create_storage
from app.config import settings

# KRIC XLSX truncates some station names to 3 chars
STATION_ALIAS = {
    "구로": "구로",
    "가산디": "가산디지털단지",
    "가산디지털단지": "가산디지털단지",
    "독산": "독산",
    "금천구": "금천구청",
    "금천구청": "금천구청",
    "석수": "석수",
}

LINE_FILTER = {"경부선", "경인선", "1호선"}


def format_hms(val) -> str | None:
    if val is None:
        return None
    if isinstance(val, dt_time):
        return val.strftime("%H:%M:%S")
    s = str(val).strip()
    if not s:
        return None
    parts = s.split(":")
    if len(parts) == 2:
        return f"{parts[0].zfill(2)}:{parts[1].zfill(2)}:00"
    if len(parts) == 3:
        return f"{parts[0].zfill(2)}:{parts[1].zfill(2)}:{parts[2].zfill(2)}"
    return None


def main() -> None:
    if len(sys.argv) < 2:
        print("Usage: convert_timetable.py <path-to-xlsx>")
        sys.exit(1)

    xlsx_path = Path(sys.argv[1])
    wb = openpyxl.load_workbook(xlsx_path, read_only=True)
    ws = wb[wb.sheetnames[0]]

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

    seen: set[tuple[str, str, str, str]] = set()
    counts_by_station: dict[str, int] = {}
    total = 0

    for i, row in enumerate(ws.iter_rows(values_only=True)):
        if i == 0:
            continue
        tno, _line_no, line_nm, _orig, dest, _tr_type, day_raw, stn_raw, arr, dep = row[:10]
        if not stn_raw or not tno:
            continue
        if str(line_nm).strip() not in LINE_FILTER:
            continue

        statn_nm = STATION_ALIAS.get(str(stn_raw).strip())
        if not statn_nm:
            continue

        hms = format_hms(arr) or format_hms(dep)
        if not hms:
            continue

        digits = re.sub(r"[^0-9]", "", str(tno))
        if not digits:
            continue
        btrain_no = digits.zfill(4)
        # Korea Line 1 parity rule: even = 상행, odd = 하행
        updn_line = "상행" if int(digits) % 2 == 0 else "하행"
        bstatn_nm = str(dest or "").strip()

        day_s = str(day_raw or "").strip()
        day_types = ["WEEKDAY"] if day_s == "평일" else ["SAT", "SUN"]

        for dt_code in day_types:
            key = (statn_nm, updn_line, btrain_no, dt_code)
            if key in seen:
                continue
            seen.add(key)
            writer.writerow(["1001", statn_nm, updn_line, btrain_no, bstatn_nm, dt_code, hms])
            counts_by_station[statn_nm] = counts_by_station.get(statn_nm, 0) + 1
            total += 1

    csv_text = buf.getvalue()

    # Save to configured storage (HDFS or local) AND also mirror to local data_lake
    storage = create_storage()
    out_path = storage.write_text("ref/timetable.csv", csv_text)
    print(f"Wrote {total} rows -> {out_path}")

    if not isinstance(storage, LocalStorageBackend):
        local = LocalStorageBackend(settings.DATA_LAKE_ROOT, settings.HDFS_BASE_PATH)
        local_path = local.write_text("ref/timetable.csv", csv_text)
        print(f"Mirrored {total} rows -> {local_path}")

    print("Counts by station:", counts_by_station)


if __name__ == "__main__":
    main()
