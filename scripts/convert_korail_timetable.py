"""
Convert Korail's official Line 1 timetable XLSX (korail.com 시간표, 평일/휴일 workbooks)
into ref/timetable.csv for the 5 target stations (구로, 가산디지털단지, 독산, 금천구청, 석수).

Workbook layout (one sheet per line/direction, e.g. '경부장항_평일_상'):
  - column A row '종착역' / '열차번호' -> destination and train number per column (K670, S474, ...)
  - each station takes two rows: name row = arrival time, next row = departure time
  - station names are truncated to 3 chars ('가산디', '금천구')

Realtime `btrainNo` (e.g. '0670') equals the digits of the Korail train number zero-padded to 4.

Usage (writes to the configured storage — HDFS in cluster mode — and mirrors to local data_lake):
  python scripts/convert_korail_timetable.py korail-weekday.xlsx korail-weekend.xlsx
  python scripts/convert_korail_timetable.py --csv-only out.csv korail-weekday.xlsx korail-weekend.xlsx
"""
from __future__ import annotations

import csv
import io
import re
import sys
from datetime import time as dt_time
from pathlib import Path

import openpyxl

STATION_ALIAS = {
    "구로": "구로",
    "가산디": "가산디지털단지",
    "가산디지털단지": "가산디지털단지",
    "독산": "독산",
    "금천구": "금천구청",
    "금천구청": "금천구청",
    "석수": "석수",
}
HEADER = ["subway_id", "statn_nm", "updn_line", "btrain_no", "bstatn_nm", "day_type", "scheduled_arrival"]
# Service day starts at 04:00 (SERVICE_DAY_CUTOFF_HOUR); earlier times belong to the previous day
SERVICE_DAY_CUTOFF_HOUR = 4


def cell_text(v) -> str:
    if v is None:
        return ""
    if isinstance(v, dt_time):
        return v.strftime("%H:%M:%S")
    return str(v).strip()


def normalize_hms(raw: str) -> str | None:
    m = re.fullmatch(r"(\d{1,2}):(\d{2})(?::(\d{2}))?", raw)
    if not m:
        return None
    hh, mm, ss = int(m.group(1)), int(m.group(2)), int(m.group(3) or 0)
    if hh < SERVICE_DAY_CUTOFF_HOUR:
        hh += 24
    return f"{hh:02d}:{mm:02d}:{ss:02d}"


def sheet_direction(title: str, train_digits: str) -> str:
    if "_상" in title:
        return "상행"
    if "_하" in title:
        return "하행"
    # Korail Line 1 parity rule: even = 상행, odd = 하행
    return "상행" if int(train_digits) % 2 == 0 else "하행"


def day_types_for(workbook_path: Path, first_sheet_title: str) -> list[str]:
    if "휴일" in first_sheet_title or "weekend" in workbook_path.name.lower():
        return ["SAT", "SUN"]
    return ["WEEKDAY"]


def convert(paths: list[Path]) -> tuple[str, dict[str, int], int]:
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(HEADER)
    seen: set[tuple[str, str, str, str]] = set()
    counts: dict[str, int] = {}
    duplicates = 0

    for path in paths:
        wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
        day_types = day_types_for(path, wb.sheetnames[0])
        for ws in wb.worksheets:
            rows = [list(r) for r in ws.iter_rows(values_only=True)]
            label_row = {cell_text(r[0]): i for i, r in enumerate(rows[:10]) if r and cell_text(r[0])}
            if "열차번호" not in label_row:
                continue
            train_row = rows[label_row["열차번호"]]
            dest_row = rows[label_row["종착역"]] if "종착역" in label_row else [None] * len(train_row)

            for i, row in enumerate(rows):
                statn_nm = STATION_ALIAS.get(cell_text(row[0]) if row else "")
                if not statn_nm:
                    continue
                next_row = rows[i + 1] if i + 1 < len(rows) else []
                for c in range(1, len(train_row)):
                    digits = re.sub(r"\D", "", cell_text(train_row[c]))
                    if not digits:
                        continue
                    arr = normalize_hms(cell_text(row[c]) if c < len(row) else "")
                    dep = normalize_hms(cell_text(next_row[c]) if c < len(next_row) else "")
                    hms = arr or dep
                    if not hms:
                        continue  # train passes or does not stop here
                    btrain_no = digits.zfill(4)
                    updn = sheet_direction(ws.title, digits)
                    dest = cell_text(dest_row[c]) if c < len(dest_row) else ""
                    for day_type in day_types:
                        key = (statn_nm, updn, btrain_no, day_type)
                        if key in seen:
                            duplicates += 1
                            continue
                        seen.add(key)
                        writer.writerow(["1001", statn_nm, updn, btrain_no, dest, day_type, hms])
                        counts[statn_nm] = counts.get(statn_nm, 0) + 1
        wb.close()  # read_only workbooks keep the file handle open until closed

    return buf.getvalue(), counts, duplicates


def main(argv: list[str]) -> None:
    csv_only: Path | None = None
    if len(argv) >= 2 and argv[0] == "--csv-only":
        csv_only, argv = Path(argv[1]), argv[2:]
    if not argv:
        print(__doc__)
        sys.exit(1)

    csv_text, counts, duplicates = convert([Path(p) for p in argv])
    total = sum(counts.values())
    print(f"Converted {total} rows (skipped {duplicates} duplicate keys). By station: {counts}")

    if csv_only:
        csv_only.write_text(csv_text, encoding="utf-8", newline="")  # keep LF on Windows too
        print(f"Wrote {csv_only}")
        return

    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from app.config import settings
    from app.storage import LocalStorageBackend, create_storage

    storage = create_storage()
    print(f"Wrote -> {storage.write_text('ref/timetable.csv', csv_text)}")
    if not isinstance(storage, LocalStorageBackend):
        local = LocalStorageBackend(settings.DATA_LAKE_ROOT, settings.HDFS_BASE_PATH)
        print(f"Mirrored -> {local.write_text('ref/timetable.csv', csv_text)}")


if __name__ == "__main__":
    main(sys.argv[1:])
