"""Run the whole pipeline once and export what the public dashboard shows.

    python -m gridtelemetry.streaming.snapshot --minutes 60 --out docs/snapshot/run.json

Simulator -> Kafka -> Spark Structured Streaming (available-now, reading only this run's offsets)
-> Iceberg tables -> one JSON file: per-minute frequency, per-substation extremes, the injected events
with whether and when they were detected, and the alerts.
"""

from __future__ import annotations

import argparse
import json
import os
import tempfile
import time
import uuid
from datetime import datetime, timedelta
from pathlib import Path

from gridtelemetry import Settings
from gridtelemetry import events as ev
from gridtelemetry.grid import COLOMBIA_TZ


def end_offsets(topic: str, settings: Settings | None = None) -> str:
    """Current end of every partition, as Spark's startingOffsets JSON."""
    import confluent_kafka as ck

    s = settings or Settings.from_env()
    c = ck.Consumer({"bootstrap.servers": s.bootstrap_servers, "group.id": f"offsets-{uuid.uuid4()}"})
    parts = c.list_topics(topic, timeout=10).topics[topic].partitions
    ends = {str(p): c.get_watermark_offsets(ck.TopicPartition(topic, p), timeout=10)[1] for p in parts}
    c.close()
    return json.dumps({topic: ends})


def provenance() -> dict:
    """Where this run was produced: a GitHub Actions run (public logs) or a local machine."""
    env = os.environ
    if env.get("GITHUB_RUN_ID"):
        repo = f"{env['GITHUB_SERVER_URL']}/{env['GITHUB_REPOSITORY']}"
        return {"where": "github-actions", "run_number": int(env.get("GITHUB_RUN_NUMBER", 0)),
                "run_url": f"{repo}/actions/runs/{env['GITHUB_RUN_ID']}", "event": env.get("GITHUB_EVENT_NAME"),
                "commit": env.get("GITHUB_SHA", "")[:7], "commit_url": f"{repo}/commit/{env.get('GITHUB_SHA', '')}"}
    return {"where": "local"}


def _iso(t: datetime) -> str:
    return t.replace(tzinfo=COLOMBIA_TZ).isoformat(timespec="seconds")


def export(spark, run_id: str, t0: datetime, minutes: float, readings: int) -> dict:
    from gridtelemetry.streaming.job import NS

    q = lambda name: spark.table(f"{NS}.{name}").where(f"run_id = '{run_id}'")  # noqa: E731
    mins = [r.asDict() for r in q("telemetry_1min").collect()]
    alerts = [r.asDict() for r in q("alerts").orderBy("window_start").collect()]
    labels = [r.asDict(recursive=True) for r in q("ground_truth").orderBy("start_ts").collect()]
    horizon = max((m["window_end"] for m in mins), default=t0.replace(tzinfo=None))

    freq: dict[datetime, list] = {}
    for m in mins:
        f = freq.setdefault(m["window_end"], [m["freq_hz_min"], m["freq_hz_max"]])
        f[0], f[1] = min(f[0], m["freq_hz_min"]), max(f[1], m["freq_hz_max"])

    subs = {}
    for m in mins:
        s = subs.setdefault(m["substation"], {"id": m["substation"], "kv": int(m["nominal_kv"]), "v_min": 9.0,
                                              "v_max": 0.0, "loading_max": 0.0})
        s["v_min"] = min(s["v_min"], m["v_pu_min"])
        s["v_max"] = max(s["v_max"], m["v_pu_max"])
        s["loading_max"] = max(s["loading_max"], m["loading_pct_max"])

    def label_end(e):
        return e["start_ts"] + timedelta(seconds=ev.TRIP_LABEL_S) if e["event_type"] == ev.GENERATION_TRIP else e["end_ts"]

    def hit(a, e):
        return (a["alert_type"] == e["event_type"] and a["scope"] == e["scope"]
                and a["window_start"] < label_end(e) and e["start_ts"] < a["window_end"])

    events = []
    for e in labels:
        hits = [a for a in alerts if hit(a, e)]
        closed = label_end(e) <= horizon
        events.append({
            "type": e["event_type"], "scope": e["scope"], "start": _iso(e["start_ts"]), "end": _iso(e["end_ts"]),
            "magnitude": e["magnitude"], "status": "detected" if hits else ("missed" if closed else "open"),
            "time_to_detect_s": (min(a["window_end"] for a in hits) - e["start_ts"]).total_seconds() if hits else None,
        })
    false_alarms = sum(not any(hit(a, e) for e in labels) for a in alerts)
    return {
        "generated": datetime.now(COLOMBIA_TZ).isoformat(timespec="seconds"), "run_id": run_id,
        "provenance": provenance(),
        "start": t0.isoformat(timespec="seconds"), "minutes": minutes, "readings": readings,
        "frequency": [[_iso(t), round(v[0], 4), round(v[1], 4)] for t, v in sorted(freq.items())],
        "substations": [dict(s, v_min=round(s["v_min"], 4), v_max=round(s["v_max"], 4),
                             loading_max=round(s["loading_max"], 1)) for _, s in sorted(subs.items())],
        "events": events,
        "alerts": [{"type": a["alert_type"], "scope": a["scope"], "window_start": _iso(a["window_start"]),
                    "window_end": _iso(a["window_end"]), "observed": round(a["observed"], 4),
                    "threshold": a["threshold"], "seconds": a["seconds"]} for a in alerts],
        "summary": {"events": len(events), "detected": sum(e["status"] == "detected" for e in events),
                    "missed": sum(e["status"] == "missed" for e in events),
                    "open": sum(e["status"] == "open" for e in events),
                    "alerts": len(alerts), "false_alarms": false_alarms},
    }


def run(minutes: float = 60, seed: int = 61, rate: float = 12, root: str | None = None) -> dict:
    from gridtelemetry.producer import publish
    from gridtelemetry.streaming.job import build_spark, start

    root = Path(root or tempfile.mkdtemp(prefix="snapshot-"))
    t0 = datetime.now(COLOMBIA_TZ).replace(second=0, microsecond=0)
    offsets = end_offsets("telemetry")
    summary = publish(minutes=minutes, speed=0, start=t0, seed=seed, events_per_hour=rate)
    spark = build_spark(str(root / "warehouse"))
    spark.sparkContext.setLogLevel("ERROR")
    for q in start(spark, str(root / "checkpoints"), available_now=True, starting_offsets=offsets,
                   max_offsets=1200):
        q.awaitTermination()
    try:
        return export(spark, summary["run_id"], t0, minutes, summary["telemetry_messages"])
    finally:
        spark.stop()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--minutes", type=float, default=60)
    ap.add_argument("--seed", type=int, default=61)
    ap.add_argument("--rate", type=float, default=12, help="events per hour")
    ap.add_argument("--out", default="docs/snapshot/run.json")
    a = ap.parse_args()
    os.environ["TZ"] = "America/Bogota"     # PySpark returns datetimes in the process's local time zone
    time.tzset()
    t = time.monotonic()
    result = run(a.minutes, a.seed, a.rate)
    result["pipeline_seconds"] = round(time.monotonic() - t, 1)
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=1), encoding="utf-8")
    print(json.dumps(result["summary"]), "->", out)


if __name__ == "__main__":
    main()
