"""
TCP Socket Producer for Spark Structured Streaming (`format("socket")`).

Runs on gw-01 (192.168.100.71:7777) and streams one JSON line per subway arrival record
every POLL_INTERVAL seconds (supports both Mock mode and live Seoul Open Data API).

Usage on gw-01:
  python3 ~/subway-spark/socket_producer.py
"""
from __future__ import annotations

import json
import os
import random
import socket
import threading
import urllib.parse
import urllib.request
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

HOST = os.getenv("SOCKET_HOST", "0.0.0.0")
PORT = int(os.getenv("SOCKET_PORT", "7777"))
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL", "15"))
DATA_SOURCE = os.getenv("DATA_SOURCE", "mock").lower()
SEOUL_API_KEY = os.getenv("SEOUL_API_KEY", "")
SEOUL_API_BASE = os.getenv("SEOUL_API_BASE_URL", "http://swopenAPI.seoul.go.kr/api/subway")

KST = ZoneInfo("Asia/Seoul")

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


def fetch_live_station(station_name: str) -> list[dict]:
    encoded = urllib.parse.quote(station_name)
    url = f"{SEOUL_API_BASE}/{SEOUL_API_KEY}/json/realtimeStationArrival/0/20/{encoded}"
    with urllib.request.urlopen(url, timeout=8) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    # Errors come back as HTTP 200 with a code instead of realtimeArrivalList,
    # e.g. {"code": "ERROR-337", ...} when the 1000 calls/day quota is used up.
    err = data.get("errorMessage") or data
    code = str(err.get("code") or "")
    if code == "INFO-200":  # no arrivals right now (e.g. late night) — not an error
        return []
    if "realtimeArrivalList" not in data and code and code != "INFO-000":
        raise RuntimeError(f"Seoul API {code} ({station_name}): {err.get('message', '').strip()}")
    return [r for r in (data.get("realtimeArrivalList") or []) if str(r.get("subwayId")) == "1001"]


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
    print(f"[socket-producer] Listening on {HOST}:{PORT} (mode={DATA_SOURCE}, interval={POLL_INTERVAL}s)", flush=True)

    threading.Thread(target=accept_loop, args=(server,), daemon=True).start()

    while True:
        now = datetime.now(KST)
        with clients_lock:
            has_clients = len(clients) > 0
        if has_clients:
            try:
                if DATA_SOURCE == "live" and SEOUL_API_KEY:
                    batch = []
                    for _, st_nm in STATIONS:
                        for rec in fetch_live_station(st_nm):
                            rec["collected_at"] = now.isoformat()
                            rec["data_source"] = "live"
                            batch.append(rec)
                else:
                    batch = build_mock_batch(now)
                broadcast_lines(batch)
            except Exception as exc:
                print(f"[socket-producer] Error: {exc}", flush=True)
        client_connected.wait(POLL_INTERVAL)
        client_connected.clear()


if __name__ == "__main__":
    main()
