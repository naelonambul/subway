"""Spark (spark/delay_rules.py) and FastAPI (app/delay_engine.py) must classify identically.

Run: python -m unittest discover -s tests
"""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "spark"))

import delay_rules  # noqa: E402
from app import delay_engine  # noqa: E402
from app.config import settings  # noqa: E402

CASES = [
    # (barvl_dt, arvl_cd, arvl_msg)
    (120, "99", "독산 도착"),
    (0, "1", "독산 도착"),
    (0, "0", "독산 진입"),
    (0, "99", "[2]번째 전역 (석수)"),
    (0, "99", "[5]번째 전역 (안양)"),
    (0, "99", "3분 후 (금천구청)"),
    (0, "3", "전역 출발"),
    (0, "5", "전역 도착"),
    (0, "4", "전역 진입"),
    (0, "99", "운행 중"),
    (-1, "99", "[2]번째 전역 (석수)"),
]


class DelayRulesParityTest(unittest.TestCase):
    def test_barvl_estimate_matches_app(self) -> None:
        for barvl, cd, msg in CASES:
            with self.subTest(barvl=barvl, cd=cd, msg=msg):
                self.assertEqual(
                    delay_rules.estimate_korail_barvl_dt(barvl, cd, msg),
                    delay_engine.estimate_korail_barvl_dt(barvl, cd, msg),
                )

    def test_classify_matches_app(self) -> None:
        for sec in (0, 59, 60, 179, 180, 299, 300, 1200):
            with self.subTest(sec=sec):
                self.assertEqual(delay_rules.classify(sec), delay_engine.classify_delay(sec))

    def test_stale_threshold_default_matches_app(self) -> None:
        self.assertEqual(delay_rules.STALE_THRESHOLD_SEC_DEFAULT, settings.STALE_THRESHOLD_SEC)

    def test_parse_barvl_dt(self) -> None:
        self.assertEqual(delay_rules.parse_barvl_dt("0"), 0)
        self.assertEqual(delay_rules.parse_barvl_dt(" 120 "), 120)
        self.assertEqual(delay_rules.parse_barvl_dt(""), -1)
        self.assertEqual(delay_rules.parse_barvl_dt(None), -1)
        self.assertEqual(delay_rules.parse_barvl_dt("-5"), -1)


if __name__ == "__main__":
    unittest.main()
