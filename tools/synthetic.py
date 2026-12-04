"""Synthetic forecast.v1 events (no data needed): used in CI and for the throughput measurement."""
import json
import sys
from datetime import datetime, timedelta, timezone

runs, path = int(sys.argv[1]), sys.argv[2]
start = datetime(2026, 9, 30, 22, tzinfo=timezone.utc)
with open(path, "w", newline="\n") as out:
    for r in range(runs):
        for h in range(24):
            for k, tech in enumerate(("offshore", "onshore", "solar")):
                out.write(json.dumps({
                    "schema": "forecast.v1", "run_id": f"synthetic-{r:06d}",
                    "run_created_at": "2026-09-30T08:00:00+00:00", "delivery_date": "2026-10-01", "status": "ok",
                    "ts_utc": (start + timedelta(hours=h)).isoformat(), "tech": tech,
                    "forecast_mw": 1000.0 * (k + 1) + 7.25 * h, "capacity_mw": 90000.0}, sort_keys=True) + "\n")
