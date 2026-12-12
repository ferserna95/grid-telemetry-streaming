"""Measure the stream processor's delay on a live run: from the end of a 1-minute window to its alert in Kafka.

Run inside the spark container while the streaming job is running:
    docker compose --profile spark run --rm --no-deps spark python scripts/measure_latency.py --label 30s
"""

from __future__ import annotations

import argparse
import json
import statistics
import time
import uuid
from datetime import datetime
from pathlib import Path

import confluent_kafka as ck

from gridtelemetry.config import Settings
from gridtelemetry.grid import COLOMBIA_TZ
from gridtelemetry.producer import publish


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--label", required=True, help="name of this configuration, e.g. the trigger interval")
    ap.add_argument("--minutes", type=float, default=6)
    ap.add_argument("--warmup", type=float, default=60, help="seconds to let the job catch up first")
    ap.add_argument("--out", default="docs/evaluation/latency.json")
    a = ap.parse_args()
    s = Settings.from_env()

    time.sleep(a.warmup)
    t0 = datetime.now(COLOMBIA_TZ).replace(microsecond=0)
    summary = publish(minutes=a.minutes, speed=1, start=t0, seed=61, events_per_hour=40)
    run_id = summary["run_id"]

    c = ck.Consumer({"bootstrap.servers": s.bootstrap_servers, "group.id": f"latency-{uuid.uuid4()}",
                     "auto.offset.reset": "earliest"})
    c.subscribe([s.topics.alerts])
    delays, deadline = {}, time.time() + 150
    while time.time() < deadline:
        for m in c.consume(500, 1.0):
            if m.error():
                continue
            body = json.loads(m.value())
            if body.get("run_id") == run_id:
                end = datetime.fromisoformat(body["window_end"]).timestamp()
                delays.setdefault(body["alert_id"], m.timestamp()[1] / 1000 - end)   # first copy only
    c.close()

    d = sorted(delays.values())
    result = {"label": a.label, "measured": t0.isoformat(), "alerts": len(d),
              "delay_s_min": round(d[0], 1), "delay_s_median": round(statistics.median(d), 1),
              "delay_s_max": round(d[-1], 1)} if d else {"label": a.label, "alerts": 0}
    out = Path(a.out)
    runs = json.loads(out.read_text()) if out.exists() else []
    runs = [r for r in runs if r["label"] != a.label] + [result]
    out.write_text(json.dumps(runs, indent=2))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
