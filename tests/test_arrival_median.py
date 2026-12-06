"""Lingering "도착" messages keep the first arrival time; the station face follows the median train.

Run: python -m unittest discover -s tests
"""
from __future__ import annotations

import os
import sys
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "spark"))
os.environ.setdefault("AUTO_COLLECT_INTERVAL_SEC", "0")

import delay_rules  # noqa: E402
from app import delay_engine  # noqa: E402
from app.main import station_face_summary, stopping_items  # noqa: E402
from app.timetable import TimetableStore  # noqa: E402

KST = ZoneInfo("Asia/Seoul")
KEY = ("2026-12-06", "구로", "하행", "0157")


def t(h: int, m: int, s: int = 0) -> datetime:
    return datetime(2026, 12, 6, h, m, s, tzinfo=KST)


# (recptn, barvl_dt, arvl_cd) for train 0157 at 구로 on 2026-12-06, plus a lingering 도착
SEQUENCE = [
    (t(18, 52, 55), 240, "99"),  # [2]번째 전역 (영등포)
    (t(18, 55, 36), 90, "5"),  # 전역 도착
    (t(18, 58, 13), 0, "1"),  # 구로 도착 -> first arrival 18:58:13
    (t(19, 1, 0), 0, "1"),  # still listed as 구로 도착
    (t(19, 3, 56), 90, "5"),  # 전역 도착 again after it arrived
]
EXPECTED = [t(18, 56, 55), t(18, 57, 6), t(18, 58, 13), t(18, 58, 13), t(18, 58, 13)]


class ArrivalMemoTest(unittest.TestCase):
    def test_first_arrival_is_kept(self) -> None:
        for memo in (delay_rules.ArrivalMemo(), delay_engine.ArrivalMemo()):
            with self.subTest(memo=type(memo).__module__):
                got = [memo.expected(KEY, r, b, c) for r, b, c in SEQUENCE]
                self.assertEqual(got, EXPECTED)

    def test_other_train_or_station_is_separate(self) -> None:
        memo = delay_rules.ArrivalMemo()
        memo.expected(KEY, t(18, 58), 0, "1")
        other = ("2026-12-06", "가산디지털단지", "하행", "0157")
        self.assertEqual(memo.expected(other, t(19, 0), 120, "99"), t(19, 2))

    def test_hold_runs_out_and_prune(self) -> None:
        memo = delay_rules.ArrivalMemo(hold_sec=1800)
        memo.expected(KEY, t(18, 0), 0, "1")
        self.assertEqual(memo.expected(KEY, t(18, 30), 0, "1"), t(18, 0))
        self.assertEqual(memo.expected(KEY, t(18, 31), 120, "99"), t(18, 33))  # older than 30 min
        memo.prune(t(20, 0))
        self.assertEqual(memo._first, {})

    def test_evaluate_record_uses_memo(self) -> None:
        class Storage:
            def read_text(self, path):
                return (
                    "subway_id,statn_nm,updn_line,btrain_no,bstatn_nm,day_type,scheduled_arrival\n"
                    "1001,구로,하행,0157,인천,SUN,18:51:30\n"
                )

        tt = TimetableStore(Storage())
        tt.load()
        memo = delay_engine.ArrivalMemo()

        def raw(recptn: datetime) -> dict:
            return {
                "statnNm": "구로", "subwayId": "1001", "btrainNo": "0157", "updnLine": "하행",
                "bstatnNm": "인천", "arvlCd": "1", "arvlMsg2": "구로 도착", "barvlDt": "0",
                "recptnDt": recptn.strftime("%Y-%m-%d %H:%M:%S"),
            }

        first = delay_engine.evaluate_arrival_record(raw(t(18, 52, 30)), tt, now=t(18, 52, 30), memo=memo)
        later = delay_engine.evaluate_arrival_record(raw(t(18, 56)), tt, now=t(18, 56), memo=memo)
        self.assertEqual(first.expected_delay_sec, 60)
        self.assertEqual(later.expected_delay_sec, 60)  # 210 s without the memo
        plain = delay_engine.evaluate_arrival_record(raw(t(18, 56)), tt, now=t(18, 56))
        self.assertEqual(plain.expected_delay_sec, 270)


class StationFaceTest(unittest.TestCase):
    def test_one_late_train_does_not_set_the_face(self) -> None:
        # 구로 on 2026-12-06 18:59: seven trains on time or 1.6 min late, one 6.7 min late
        secs = [0, 0, 0, 0, 0, 0, 96, 402]
        s = station_face_summary(secs)
        self.assertEqual(s["worst_status"], "NORMAL")
        self.assertEqual(s["median_delay_min"], 0.0)
        self.assertEqual(s["max_delay_min"], 6.7)
        self.assertEqual(s["anger_score"], 0)

    def test_most_trains_late_sets_the_face(self) -> None:
        s = station_face_summary([200, 240, 400, 600, 30])
        self.assertEqual(s["worst_status"], "DELAYED")  # median 240 s
        self.assertEqual(s["anger_score"], 67)

    def test_no_valid_train_is_unknown(self) -> None:
        self.assertEqual(station_face_summary([])["worst_status"], "UNKNOWN")


class StoppingItemsTest(unittest.TestCase):
    def test_gwangmyeong_trains_are_dropped_at_seoksu_only(self) -> None:
        # 2026-12-06 19:22: the API listed 7031 광명행 in 석수 하행
        stations = {
            "석수": [
                {"btrain_no": "7031", "updn_line": "하행", "bstatn_nm": "광명"},
                {"btrain_no": "0695", "updn_line": "하행", "bstatn_nm": "천안"},
                {"btrain_no": "0472", "updn_line": "상행", "bstatn_nm": "광운대"},
            ],
            "금천구청": [{"btrain_no": "7031", "updn_line": "하행", "bstatn_nm": "광명"}],
        }
        self.assertEqual([r["btrain_no"] for r in stopping_items(stations, "석수")], ["0695", "0472"])
        self.assertEqual([r["btrain_no"] for r in stopping_items(stations, "금천구청")], ["7031"])
        self.assertEqual(stopping_items(stations, "독산"), [])


if __name__ == "__main__":
    unittest.main()
