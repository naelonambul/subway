"""
TCP Socket Producer for Spark Structured Streaming (`format("socket")`).

Streams one JSON line per subway arrival record to connected Spark clients.

- live mode: one poll reads the Seoul bulk arrival API (`realtimeStationArrival/{start}/{end}/ALL`,
  at most 1000 rows per call, about 3 calls for all stations) and keeps our 5 Line 1 stations.
  The interval depends on the time of day (rush hour / other service hours / no polling at night)
  so the daily quota (1000 calls per key) is not used up. With several keys (SEOUL_API_KEYS, one
  per team member) each poll uses the key with the fewest calls today and the default intervals
  shrink in proportion.
- mock mode: synthetic records every POLL_INTERVAL seconds.

Usage (service VM, see deploy/cluster/subway-producer.service):
  python3 spark/socket_producer.py
"""
from __future__ import annotations

import json
import os
import random
import socket
import threading
import urllib.request
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

HOST = os.getenv("SOCKET_HOST", "0.0.0.0")
PORT = int(os.getenv("SOCKET_PORT", "7777"))
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL", "15"))  # mock mode only
DATA_SOURCE = os.getenv("DATA_SOURCE", "mock").lower()
SEOUL_API_KEY = os.getenv("SEOUL_API_KEY", "")
# Comma-separated keys (each with its own daily quota); falls back to SEOUL_API_KEY
SEOUL_API_KEYS = [k.strip() for k in (os.getenv("SEOUL_API_KEYS") or SEOUL_API_KEY).split(",") if k.strip()]
SEOUL_API_BASE = os.getenv("SEOUL_API_BASE_URL", "http://swopenAPI.seoul.go.kr/api/subway")

KST = ZoneInfo("Asia/Seoul")

# live mode polling schedule (KST). One poll costs about 3 calls (4 when over 3000 rows).
# Per key: rush hour 5h at 150s ~= 120 polls, other service hours 15h at 360s ~= 150 polls
# -> ~930 calls/day. With N keys the defaults are divided by N (2 keys: 75s / 180s).
_KEY_COUNT = max(1, len(SEOUL_API_KEYS))
POLL_INTERVAL_PEAK = int(os.getenv("POLL_INTERVAL_PEAK") or 150 // _KEY_COUNT)
POLL_INTERVAL_OFFPEAK = int(os.getenv("POLL_INTERVAL_OFFPEAK") or 360 // _KEY_COUNT)
PEAK_WINDOWS = os.getenv("PEAK_WINDOWS", "07:00-09:30,17:30-20:00")
QUIET_WINDOW = os.getenv("QUIET_WINDOW", "01:00-05:00")  # no trains, no calls
DAILY_CALL_LIMIT = int(os.getenv("DAILY_CALL_LIMIT", "1000"))
BULK_PAGE_SIZE = 1000  # the API rejects bigger ranges

STATIONS = [
    ("1001000141", "구로"),
    ("1001000142", "가산디지털단지"),
    ("1001000143", "독산"),
    ("1001000144", "금천구청"),
    ("1001000145", "석수"),
]

# Base mock delay scenarios (seconds) per station matching our 5-station Line 1 map
MOCK_SCENARIOS = {
    "구로": [
        ("0412", "상행", "청량리", 40, "99", 0),
        ("0414", "상행", "광운대", 20, "99", 0),
        ("0411", "하행", "수원", 25, "99", 0),
        ("0415", "하행", "신창", 15, "99", 0),
    ],
    "가산디지털단지": [
        ("0412", "상행", "청량리", 145, "99", 0),
        ("0414", "상행", "광운대", 95, "99", 0),
        ("0413", "하행", "병점", 120, "99", 0),
        ("0415", "하행", "신창", 30, "5", 0),
    ],
    "독산": [
        ("0412", "상행", "청량리", 360, "99", 0),
        ("0414", "상행", "광운대", 210, "99", 0),
        ("0416", "상행", "의정부", 110, "99", 0),
        ("0411", "하행", "수원", -20, "99", 0),
        ("0413", "하행", "병점", 30, "99", 0),
        ("9998", "상행", "용산급행", 0, "99", 0),     # unmatched -> UNKNOWN
        ("0412", "하행", "천안", 120, "99", 240),      # stale -> UNKNOWN
    ],
    "금천구청": [
        ("0412", "상행", "청량리", 230, "99", 0),
        ("0414", "상행", "광운대", 150, "99", 0),
        ("0413", "하행", "병점", 195, "99", 0),
        ("0415", "하행", "신창", 45, "5", 0),
    ],
    "석수": [
        ("0412", "상행", "청량리", 45, "99", 0),
        ("0414", "상행", "광운대", 20, "99", 0),
        ("0411", "하행", "수원", 30, "99", 0),
        ("0413", "하행", "병점", 40, "99", 0),
    ],
}

clients: list[socket.socket] = []
clients_lock = threading.Lock()
# Set when a Spark client connects so the main loop polls right away instead of
# waiting out a long POLL_INTERVAL (e.g. 480s) after a (re)submission.
client_connected = threading.Event()


class QuotaExceeded(RuntimeError):
    """This key can't be used today: ERROR-337 (daily quota used up) or INFO-100 (key invalid/expired)."""


class KeyBudget:
    """Calls per key today (KST). pick() gives the key with the fewest calls still under the limit."""

    def __init__(self, keys: list[str], limit: int) -> None:
        self.keys = list(keys)
        self.limit = limit
        self.day = None
        self.used: dict[str, int] = {}

    def _roll(self, today) -> None:
        if today != self.day:
            self.day = today
            self.used = {k: 0 for k in self.keys}

    def pick(self, today) -> str | None:
        self._roll(today)
        open_keys = [k for k in self.keys if self.used[k] < self.limit]
        return min(open_keys, key=lambda k: self.used[k]) if open_keys else None

    def spend(self, today, key: str, calls: int) -> None:
        self._roll(today)
        self.used[key] += calls

    def exhaust(self, today, key: str) -> None:
        self._roll(today)
        self.used[key] = self.limit

    def total(self) -> int:
        return sum(self.used.values())

    def label(self, key: str) -> str:
        """Never print a key: key #1, #2, ..."""
        return f"key #{self.keys.index(key) + 1}"


def _parse_windows(spec: str) -> list[tuple[int, int]]:
    """'07:00-09:30,17:30-20:00' -> [(420, 570), (1050, 1200)] in minutes of the day."""
    windows = []
    for part in spec.split(","):
        part = part.strip()
        if not part:
            continue
        start, end = part.split("-")
        h1, m1 = (int(x) for x in start.split(":"))
        h2, m2 = (int(x) for x in end.split(":"))
        windows.append((h1 * 60 + m1, h2 * 60 + m2))
    return windows


def _in_windows(now: datetime, windows: list[tuple[int, int]]) -> bool:
    minute = now.hour * 60 + now.minute
    return any(start <= minute < end for start, end in windows)


def poll_interval_for(now: datetime) -> int | None:
    """Seconds to wait after a live poll at `now`; None means quiet hours (do not call the API)."""
    if _in_windows(now, _parse_windows(QUIET_WINDOW)):
        return None
    if _in_windows(now, _parse_windows(PEAK_WINDOWS)):
        return POLL_INTERVAL_PEAK
    return POLL_INTERVAL_OFFPEAK


def seconds_until(now: datetime, hhmm: str) -> int:
    """Seconds from `now` to the next HH:MM (KST), at least 60."""
    h, m = (int(x) for x in hhmm.split(":"))
    target = now.replace(hour=h, minute=m, second=0, microsecond=0)
    if target <= now:
        target += timedelta(days=1)
    return max(60, int((target - now).total_seconds()))


def _fetch_bulk_page(start: int, end: int, key: str | None = None) -> tuple[list[dict], int]:
    key = key if key is not None else (SEOUL_API_KEYS[0] if SEOUL_API_KEYS else "")
    url = f"{SEOUL_API_BASE}/{key}/json/realtimeStationArrival/{start}/{end}/ALL"
    with urllib.request.urlopen(url, timeout=30) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    # Errors come back as HTTP 200 with a code instead of realtimeArrivalList,
    # e.g. {"code": "ERROR-337", ...} when the 1000 calls/day quota is used up.
    err = data.get("errorMessage") or data
    code = str(err.get("code") or "")
    if code == "INFO-200":  # no arrivals right now (e.g. late night) — not an error
        return [], 0
    if code in ("ERROR-337", "INFO-100"):
        raise QuotaExceeded(f"Seoul API {code}: {err.get('message', '').strip()}")
    if "realtimeArrivalList" not in data and code and code != "INFO-000":
        raise RuntimeError(f"Seoul API {code}: {err.get('message', '').strip()}")
    rows = data.get("realtimeArrivalList") or []
    return rows, int(err.get("total") or len(rows))


def fetch_live_all(key: str | None = None) -> tuple[list[dict], int]:
    """Read every page of the bulk arrival API with one key; return (our 5 stations' Line 1 rows, API calls used)."""
    station_names = {name for _, name in STATIONS}
    rows: list[dict] = []
    calls = 0
    start = 1  # row numbers start at 1 (0/999 returns only 999 rows)
    while True:
        page, total = _fetch_bulk_page(start, start + BULK_PAGE_SIZE - 1, key)
        calls += 1
        rows.extend(page)
        start += BULK_PAGE_SIZE
        if not page or start > total or calls >= 5:
            break
    keep = [
        r for r in rows
        if str(r.get("subwayId")) == "1001" and (r.get("statnNm") or "").strip() in station_names
    ]
    return keep, calls


def build_mock_batch(now: datetime) -> list[dict]:
    records = []
    batch_ts = now.isoformat()
    for statn_id, statn_nm in STATIONS:
        for train_no, updn, dest, base_delay, arvl_cd, stale_sec in MOCK_SCENARIOS.get(statn_nm, []):
            recptn_dt = now - timedelta(seconds=stale_sec)
            jitter = random.randint(-15, 15)
            # Dynamic countdown moving smoothly with wall clock
            remaining = max(35, 180 - (int(now.timestamp()) % 120) + random.randint(0, 40))
            sched_dt = (recptn_dt + timedelta(seconds=remaining)) - timedelta(
                seconds=base_delay + jitter
            )
            mins = max(1, round(remaining / 60))
            records.append(
                {
                    "collected_at": batch_ts,
                    "data_source": "mock",
                    "subwayId": "1001",
                    "statnId": statn_id,
                    "statnNm": statn_nm,
                    "btrainNo": train_no,
                    "updnLine": updn,
                    "bstatnNm": dest,
                    "recptnDt": recptn_dt.strftime("%Y-%m-%d %H:%M:%S"),
                    "arvlCd": arvl_cd,
                    "barvlDt": str(remaining),
                    "arvlMsg2": "오래된 도착 정보" if stale_sec > 0 else f"{mins}분 후",
                    # Hint for mock timetable alignment when no static timetable entry exists
                    "mockScheduledArrival": None if train_no == "9998" else sched_dt.strftime("%H:%M:%S"),
                }
            )
    return records


def accept_loop(server_sock: socket.socket) -> None:
    while True:
        conn, addr = server_sock.accept()
        print(f"[socket-producer] Spark client connected: {addr}", flush=True)
        with clients_lock:
            clients.append(conn)
        client_connected.set()


def broadcast_lines(records: list[dict]) -> None:
    if not records:
        return
    payload = ("\n".join(json.dumps(r, ensure_ascii=False) for r in records) + "\n").encode("utf-8")
    dead: list[socket.socket] = []
    with clients_lock:
        for c in clients:
            try:
                c.sendall(payload)
            except OSError:
                dead.append(c)
        for c in dead:
            clients.remove(c)
            try:
                c.close()
            except OSError:
                pass
    print(f"[socket-producer] Sent {len(records)} records to {len(clients)} client(s)", flush=True)


def main() -> None:
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((HOST, PORT))
    server.listen(5)
    live = DATA_SOURCE == "live" and bool(SEOUL_API_KEYS)
    schedule = (
        f"{len(SEOUL_API_KEYS)} key(s), peak={POLL_INTERVAL_PEAK}s {PEAK_WINDOWS}, "
        f"offpeak={POLL_INTERVAL_OFFPEAK}s, quiet {QUIET_WINDOW}"
        if live
        else f"interval={POLL_INTERVAL}s"
    )
    print(f"[socket-producer] Listening on {HOST}:{PORT} (mode={DATA_SOURCE}, {schedule})", flush=True)

    threading.Thread(target=accept_loop, args=(server,), daemon=True).start()

    budget = KeyBudget(SEOUL_API_KEYS, DAILY_CALL_LIMIT)
    while True:
        now = datetime.now(KST)
        today = now.date()
        with clients_lock:
            has_clients = len(clients) > 0

        wait = POLL_INTERVAL
        if live:
            wait = poll_interval_for(now)
            if wait is None:
                wait = seconds_until(now, QUIET_WINDOW.split("-")[1])
                print(f"[socket-producer] Quiet hours, next poll in {wait}s", flush=True)
            elif budget.pick(today) is None:
                wait = seconds_until(now, "00:05")
                print(f"[socket-producer] {budget.total()} calls today, all keys used up, pausing {wait}s until tomorrow", flush=True)
            elif has_clients:
                key = budget.pick(today)
                try:
                    records, calls = fetch_live_all(key)
                    budget.spend(today, key, calls)
                    for rec in records:
                        rec["collected_at"] = now.isoformat()
                        rec["data_source"] = "live"
                    print(
                        f"[socket-producer] {calls} API calls with {budget.label(key)} "
                        f"({budget.used[key]} on it, {budget.total()} today)",
                        flush=True,
                    )
                    broadcast_lines(records)
                except QuotaExceeded as exc:
                    # Skip this key until tomorrow; retry right away with another one if any is left
                    budget.exhaust(today, key)
                    wait = 1 if budget.pick(today) is not None else seconds_until(now, "00:05")
                    print(f"[socket-producer] {budget.label(key)}: {exc}; next wait {wait}s", flush=True)
                except Exception as exc:
                    print(f"[socket-producer] Error: {exc}", flush=True)
        elif has_clients:
            try:
                broadcast_lines(build_mock_batch(now))
            except Exception as exc:
                print(f"[socket-producer] Error: {exc}", flush=True)
        client_connected.wait(wait)
        client_connected.clear()


if __name__ == "__main__":
    main()
