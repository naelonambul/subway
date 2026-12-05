"""Batch stats must only count the current service day (rolls over at 04:00 KST).

Run: python -m unittest discover -s tests
"""
from __future__ import annotations

import json
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path

from app.batch_aggregator import run_batch_aggregation
from app.delay_engine import KST, get_service_date
from app.storage import LocalStorageBackend


def event(recptn: datetime, train: str, delay_sec: int | None, status: str = "SEVERE_DELAY") -> dict:
    return {
        "statn_nm": "독산",
        "updn_line": "상행",
        "btrain_no": train,
        "recptn_dt": recptn.isoformat(),
        "expected_delay_sec": delay_sec,
        "status": status,
    }


class BatchTodayOnlyTest(unittest.TestCase):
    def test_previous_service_day_is_ignored(self) -> None:
        # recptnDt has whole seconds, like the Seoul API value
        now = datetime.now(KST).replace(microsecond=0)
        today = get_service_date(now)
        yesterday = now - timedelta(days=1)
        lines = [
            event(yesterday, "0101", 3000),  # 50 min late yesterday: must not count
            event(yesterday, "0102", None, status="UNKNOWN"),  # yesterday's excluded record
            event(now, "0201", 120),
            event(now, "0202", 0, status="NORMAL"),
        ]
        with tempfile.TemporaryDirectory() as lake:
            storage = LocalStorageBackend(Path(lake))
            storage.write_text(
                "curated/events/events.jsonl",
                "\n".join(json.dumps(x, ensure_ascii=False) for x in lines) + "\n",
            )
            result = run_batch_aggregation(storage)
            payload = storage.read_json("serving/stats_latest.json")

        doksan = next(i for i in result.items if i.statn_nm == "독산")
        self.assertEqual(doksan.valid_train_count, 2)
        self.assertEqual(doksan.excluded_count, 0)
        self.assertEqual(doksan.avg_delay_min, 1.0)
        self.assertEqual(doksan.max_delay_min, 2.0)
        self.assertEqual(payload["service_date"], today)


if __name__ == "__main__":
    unittest.main()
