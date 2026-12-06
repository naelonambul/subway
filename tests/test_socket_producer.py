"""Socket producer: bulk API paging and time-of-day polling schedule.

Run: python -m unittest discover -s tests
"""
from __future__ import annotations

import sys
import unittest
from datetime import datetime
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "spark"))

import socket_producer as sp  # noqa: E402


def at(hh: int, mm: int) -> datetime:
    return datetime(2026, 12, 5, hh, mm, tzinfo=sp.KST)


def row(station: str, subway_id: str = "1001") -> dict:
    return {"subwayId": subway_id, "statnNm": station, "btrainNo": "0470"}


class ScheduleTest(unittest.TestCase):
    def test_interval_by_time_of_day(self) -> None:
        self.assertEqual(sp.poll_interval_for(at(8, 0)), sp.POLL_INTERVAL_PEAK)
        self.assertEqual(sp.poll_interval_for(at(18, 0)), sp.POLL_INTERVAL_PEAK)
        self.assertEqual(sp.poll_interval_for(at(9, 30)), sp.POLL_INTERVAL_OFFPEAK)
        self.assertEqual(sp.poll_interval_for(at(13, 0)), sp.POLL_INTERVAL_OFFPEAK)
        self.assertIsNone(sp.poll_interval_for(at(1, 0)))
        self.assertIsNone(sp.poll_interval_for(at(4, 59)))
        self.assertEqual(sp.poll_interval_for(at(5, 0)), sp.POLL_INTERVAL_OFFPEAK)

    def test_seconds_until_next_time(self) -> None:
        self.assertEqual(sp.seconds_until(at(4, 0), "05:00"), 3600)
        self.assertEqual(sp.seconds_until(at(23, 0), "00:05"), 65 * 60)


class BulkFetchTest(unittest.TestCase):
    def test_reads_every_page_and_keeps_our_stations(self) -> None:
        full = [row("서울역")] * (sp.BULK_PAGE_SIZE - 2) + [row("독산"), row("독산", "1004")]
        pages = {
            1: (full, 2500),
            1001: ([row("석수")] + [row("서울역")] * (sp.BULK_PAGE_SIZE - 1), 2500),
            2001: ([row("구로")] * 500, 2500),
        }
        with mock.patch.object(sp, "_fetch_bulk_page", side_effect=lambda s, e, k=None: pages[s]) as fetch:
            records, calls = sp.fetch_live_all("KEY_A")
        self.assertEqual(calls, 3)
        self.assertEqual(
            [c.args for c in fetch.call_args_list],
            [(1, 1000, "KEY_A"), (1001, 2000, "KEY_A"), (2001, 3000, "KEY_A")],
        )
        self.assertEqual(sorted(r["statnNm"] for r in records), ["구로"] * 500 + ["독산", "석수"])

    def test_short_first_page_still_reads_the_rest(self) -> None:
        # Real API: the first page came back one row short, so page size alone cannot end the loop.
        pages = {1: ([row("서울역")] * 999, 1800), 1001: ([row("독산")] * 800, 1800)}
        with mock.patch.object(sp, "_fetch_bulk_page", side_effect=lambda s, e, k=None: pages[s]):
            records, calls = sp.fetch_live_all()
        self.assertEqual(calls, 2)
        self.assertEqual(len(records), 800)

    def test_quota_error_is_raised(self) -> None:
        body = b'{"status": 500, "code": "ERROR-337", "message": "limit"}'
        resp = mock.MagicMock()
        resp.__enter__.return_value.read.return_value = body
        with mock.patch.object(sp.urllib.request, "urlopen", return_value=resp):
            with self.assertRaises(sp.QuotaExceeded):
                sp.fetch_live_all()


    def test_invalid_key_is_raised_as_unusable(self) -> None:
        body = b'{"status": 500, "code": "INFO-100", "message": "invalid key"}'
        resp = mock.MagicMock()
        resp.__enter__.return_value.read.return_value = body
        with mock.patch.object(sp.urllib.request, "urlopen", return_value=resp):
            with self.assertRaises(sp.QuotaExceeded):
                sp.fetch_live_all("bad")

    def test_given_key_goes_into_the_url(self) -> None:
        resp = mock.MagicMock()
        resp.__enter__.return_value.read.return_value = b'{"code": "INFO-200"}'
        with mock.patch.object(sp.urllib.request, "urlopen", return_value=resp) as urlopen:
            sp.fetch_live_all("KEY_B")
        self.assertIn("/KEY_B/json/", urlopen.call_args[0][0])


class KeyBudgetTest(unittest.TestCase):
    def test_alternates_between_keys(self) -> None:
        b = sp.KeyBudget(["a", "b"], 1000)
        day = at(8, 0).date()
        picked = []
        for _ in range(4):
            k = b.pick(day)
            picked.append(k)
            b.spend(day, k, 3)
        self.assertEqual(picked, ["a", "b", "a", "b"])
        self.assertEqual(b.total(), 12)

    def test_switches_when_a_key_is_used_up_and_resets_next_day(self) -> None:
        b = sp.KeyBudget(["a", "b"], 1000)
        day = at(8, 0).date()
        b.exhaust(day, "a")
        self.assertEqual(b.pick(day), "b")
        b.exhaust(day, "b")
        self.assertIsNone(b.pick(day))
        self.assertEqual(b.pick(at(8, 0).replace(day=6).date()), "a")

    def test_label_never_shows_the_key(self) -> None:
        b = sp.KeyBudget(["secret1", "secret2"], 1000)
        self.assertEqual(b.label("secret2"), "key #2")


if __name__ == "__main__":
    unittest.main()
