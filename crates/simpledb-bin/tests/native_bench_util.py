"""Shared HTTP and latency utilities for native Multi-Raft benchmarks."""

import json
import math

HEADERS = {
    "Content-Type": "application/json",
    "X-DB-Read-Preference": "primary",
    "X-DB-Durability": "sync",
}
PAYLOAD = "s" * 240
STRIDE = 1_000_000_000


def save(path, data):
    path.write_text(json.dumps(data, default=str, indent=2))


def percentiles(times):
    if not times:
        return {}
    times.sort()
    return {
        f"p{p}": round(times[math.ceil(len(times) * p / 100) - 1] / 1000, 3)
        for p in (50, 95, 99)
    }
