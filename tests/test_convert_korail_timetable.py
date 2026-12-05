"""scripts/convert_korail_timetable.py: Korail workbook layout -> ref/timetable.csv rows.

Run: python -m unittest discover -s tests
"""
from __future__ import annotations

import csv
import io
import sys
import tempfile
import unittest
from pathlib import Path

import openpyxl

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import convert_korail_timetable as conv  # noqa: E402


def make_workbook(path: Path, sheet: str, rows: list[list]) -> None:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = sheet
    for r in rows:
        ws.append(r)
    wb.save(path)


class ConvertKorailTimetableTest(unittest.TestCase):
    def test_normalize_hms(self) -> None:
        self.assertEqual(conv.normalize_hms("05:00"), "05:00:00")
        self.assertEqual(conv.normalize_hms("18:06:30"), "18:06:30")
        self.assertEqual(conv.normalize_hms("00:07:00"), "24:07:00")  # previous service day
        self.assertIsNone(conv.normalize_hms("        "))

    def test_direction(self) -> None:
        self.assertEqual(conv.sheet_direction("경부장항_평일_상", "603"), "상행")
        self.assertEqual(conv.sheet_direction("경부장항_평일_하", "602"), "하행")
        self.assertEqual(conv.sheet_direction("서울급행", "1902"), "상행")
        self.assertEqual(conv.sheet_direction("서울급행", "1901"), "하행")

    def test_convert_sheet(self) -> None:
        rows = [
            ["조정안"],
            ["시발역", "천안", "병점"],
            ["종착역", "1지청", "광운대"],
            ["열차번호", "K670", "S474"],
            ["금정  ", "18:00:00", None],
            [None, "18:00:30", None],
            ["가산디", "18:06:30", None],  # S474 passes without stopping
            [None, "18:07:00", None],
            ["구로  ", None, "18:20:00"],  # K670 has only a departure time here
            [None, "18:09:30", "18:20:30"],
        ]
        with tempfile.TemporaryDirectory() as tmp:
            wd = Path(tmp) / "korail-weekday.xlsx"
            we = Path(tmp) / "korail-weekend.xlsx"
            make_workbook(wd, "경부장항_평일_상", rows)
            make_workbook(we, "경부장항_휴일_상", rows)
            text, counts, dups = conv.convert([wd, we])

        got = list(csv.DictReader(io.StringIO(text)))
        keys = {(r["statn_nm"], r["btrain_no"], r["day_type"], r["scheduled_arrival"]) for r in got}
        self.assertEqual(dups, 0)
        self.assertEqual(counts, {"가산디지털단지": 3, "구로": 6})
        self.assertIn(("가산디지털단지", "0670", "WEEKDAY", "18:06:30"), keys)
        self.assertIn(("구로", "0670", "SAT", "18:09:30"), keys)
        self.assertIn(("구로", "0474", "SUN", "18:20:00"), keys)
        self.assertTrue(all(r["updn_line"] == "상행" and r["subway_id"] == "1001" for r in got))


if __name__ == "__main__":
    unittest.main()
