"""SERVING_READ_ONLY=true must keep FastAPI from writing Spark-owned serving files.

Run: python -m unittest discover -s tests
"""
from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# Settings are read at import time, so each mode runs in its own interpreter.
PROBE = r"""
import json
from fastapi.testclient import TestClient
from app.main import app
with TestClient(app) as c:
    out = {
        "health": c.get("/api/health").json(),
        "collect": c.post("/api/pipeline/collect").status_code,
        "batch": c.post("/api/pipeline/batch").status_code,
        "map": c.get("/api/map").status_code,
    }
print(json.dumps(out))
"""


def run_probe(read_only: bool) -> dict:
    with tempfile.TemporaryDirectory() as lake:
        env = {
            **os.environ,
            "DATA_SOURCE": "mock",
            "SEOUL_API_KEY": "",
            "STORAGE_BACKEND": "local",
            "DATA_LAKE_ROOT": lake,
            "SERVING_READ_ONLY": "true" if read_only else "false",
            "AUTO_COLLECT_INTERVAL_SEC": "0",
        }
        res = subprocess.run(
            [sys.executable, "-c", PROBE], cwd=ROOT, env=env, capture_output=True, text=True, timeout=120
        )
        if res.returncode != 0:
            raise AssertionError(res.stderr)
        import json

        data = json.loads(res.stdout.strip().splitlines()[-1])
        data["files"] = sorted(str(p.relative_to(lake)) for p in Path(lake).rglob("*.json"))
        return data


class ReadOnlyModeTest(unittest.TestCase):
    def test_read_only_rejects_pipeline_writes(self) -> None:
        data = run_probe(read_only=True)
        self.assertTrue(data["health"]["serving_read_only"])
        self.assertEqual(data["collect"], 409)
        self.assertEqual(data["batch"], 409)
        self.assertEqual(data["map"], 200)
        self.assertEqual(data["files"], [], "read-only mode must not write serving files")

    def test_standalone_mode_still_collects(self) -> None:
        data = run_probe(read_only=False)
        self.assertFalse(data["health"]["serving_read_only"])
        self.assertEqual(data["collect"], 200)
        self.assertEqual(data["batch"], 200)
        self.assertTrue(any(f.endswith("realtime_latest.json") for f in data["files"]))


if __name__ == "__main__":
    unittest.main()
