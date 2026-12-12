"""Score the detection rules on long simulated runs, in two scenarios, with the same Spark code as the stream.

    python -m gridtelemetry.streaming.evaluate --hours 24 --out docs/evaluation

* ``standard``: clear violations (the events the simulator publishes by default).
* ``hard``: events just past the CREG limits, shorter ones, and smaller trips, to find where detection fails.

Writes ``metrics.json`` and ``evaluation.md`` to ``--out``.
"""

from __future__ import annotations

import argparse
import json
import os
import time
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd

from gridtelemetry import events as ev
from gridtelemetry.evaluation import score
from gridtelemetry.grid import COLOMBIA_TZ
from gridtelemetry.simulator import GridSimulator

START = datetime(2026, 3, 2, 0, 0, tzinfo=COLOMBIA_TZ)   # a Monday: the run covers a full daily cycle
SEEDS = {"standard": 101, "hard": 202}
COLUMNS = ["run_id", "substation", "nominal_kv", "event_time", "v_pu", "p_mw", "q_mvar", "i_a",
           "loading_pct", "freq_hz", "breaker_closed"]


def simulate(profile: str, hours: float, rate: float):
    sim = GridSimulator(seed=SEEDS[profile])
    duration = int(hours * 3600)
    events = sim.schedule(START, duration, rate, profile=profile)
    rows, freq = [], []
    for t, rs in sim.run(START, duration, events):
        local = t.replace(tzinfo=None)
        freq.append((local, rs[0]["freq_hz"]))
        for r in rs:
            rows.append((profile, r["substation"], r["nominal_kv"], local, r["v_pu"], r["p_mw"], r["q_mvar"],
                         r["i_a"], r["loading_pct"], r["freq_hz"], r["breaker_closed"]))
    return events, pd.DataFrame(rows, columns=COLUMNS), pd.Series(dict(freq))


def detect_alerts(spark, readings: pd.DataFrame) -> list[dict]:
    from gridtelemetry.streaming.transforms import detect, window_aggregates

    df = spark.createDataFrame(readings)
    return [r.asDict() for r in detect(window_aggregates(df, "1 minute")).collect()]


def as_dicts(events: list) -> list[dict]:
    return [{"event_type": e.event_type, "scope": e.substation or "SIN", "start": e.start.replace(tzinfo=None),
             "end": e.end.replace(tzinfo=None), "magnitude": e.magnitude,
             "duration_s": (e.end - e.start).total_seconds()} for e in events]


def run(spark, hours: float = 24, rate: float = 8) -> dict:
    result = {"generated": datetime.now(COLOMBIA_TZ).isoformat(timespec="seconds"), "hours": hours,
              "events_per_hour": rate, "scenarios": {}}
    horizon = (START + timedelta(hours=hours) - timedelta(minutes=2)).replace(tzinfo=None)
    for profile in ("standard", "hard"):
        t0 = time.monotonic()
        events, readings, freq = simulate(profile, hours, rate)
        alerts = detect_alerts(spark, readings)
        evs = as_dicts(events)
        scores = score(evs, alerts, horizon)
        missed_ids = {id(e) for e in scores["all"].missed}
        detail = []
        for e in evs:
            if e["end"] > horizon and e["event_type"] != ev.GENERATION_TRIP:
                continue
            d = {"event_type": e["event_type"], "scope": e["scope"], "duration_s": e["duration_s"],
                 "magnitude": e["magnitude"], "detected": id(e) not in missed_ids}
            if e["event_type"] == ev.GENERATION_TRIP:
                d["nadir_hz"] = round(float(freq[e["start"]: e["start"] + timedelta(seconds=60)].min()), 3)
            detail.append(d)
        result["scenarios"][profile] = {
            "readings": len(readings), "alerts": len(alerts), "seconds": round(time.monotonic() - t0, 1),
            "by_type": {k: v.summary() for k, v in sorted(scores.items())},
            "events": detail,
        }
    return result


def _pct(x):
    return "–" if x is None else f"{100 * x:.0f} %"


def markdown(result: dict) -> str:
    lines = [f"# Detection evaluation\n",
             f"{result['hours']:.0f} simulated hours per scenario, about {result['events_per_hour']:.0f} events per hour, "
             f"scored against the ground-truth labels. Generated {result['generated']} by "
             f"`python -m gridtelemetry.streaming.evaluate`.\n"]
    for name, sc in result["scenarios"].items():
        lines += [f"\n## {name}\n", "| Event | Events | Detected | Recall | Alerts | False alarms | Precision "
                  "| Time to detect, median | p95 |", "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
        for k, s in sc["by_type"].items():
            med = "–" if s["time_to_detect_s_median"] is None else f"{s['time_to_detect_s_median']:.0f} s"
            p95 = "–" if s["time_to_detect_s_p95"] is None else f"{s['time_to_detect_s_p95']:.0f} s"
            label = "**all**" if k == "all" else f"`{k}`"
            lines.append(f"| {label} | {s['events']} | {s['detected']} | {_pct(s['recall'])} | {s['alerts']} | "
                         f"{s['false_alarms']} | {_pct(s['precision'])} | {med} | {p95} |")
    lines += where_it_breaks(result["scenarios"]["hard"]["events"])
    return "\n".join(lines) + "\n"


SUSTAINED = (ev.UNDERVOLTAGE, ev.OVERVOLTAGE, ev.OVERLOAD)
DURATION_BINS = [(0, 45), (45, 90), (90, 180), (180, 10**6)]
MW_BINS = [(0, 150), (150, 200), (200, 250), (250, 10**6)]


def _rate(group: list[dict]) -> str:
    return "–" if not group else f"{sum(d['detected'] for d in group)}/{len(group)}"


def _bin(lo, hi, unit):
    return f"≥ {lo} {unit}" if hi >= 10**6 else f"{lo}-{hi} {unit}" if lo else f"< {hi} {unit}"


def where_it_breaks(events: list[dict]) -> list[str]:
    out = ["\n## Where detection breaks (hard scenario)\n",
           "Voltage and loading events, detected / events, by how long the event lasts:\n",
           "| Duration | " + " | ".join(f"`{k}`" for k in SUSTAINED) + " | `breaker_open` |",
           "|---|" + "---:|" * (len(SUSTAINED) + 1)]
    for lo, hi in DURATION_BINS:
        cells = [_rate([d for d in events if d["event_type"] == k and lo <= d["duration_s"] < hi])
                 for k in (*SUSTAINED, ev.BREAKER_OPEN)]
        out.append(f"| {_bin(lo, hi, 's')} | " + " | ".join(cells) + " |")
    out += ["\nGeneration trips, detected / trips, by size:\n", "| Lost generation | Detected | Lowest frequency |",
            "|---|---:|---:|"]
    trips = [d for d in events if d["event_type"] == ev.GENERATION_TRIP]
    for lo, hi in MW_BINS:
        g = [d for d in trips if lo <= d["magnitude"]["mw"] < hi]
        nad = "–" if not g else f"{min(d['nadir_hz'] for d in g):.2f}-{max(d['nadir_hz'] for d in g):.2f} Hz"
        out.append(f"| {_bin(lo, hi, 'MW')} | {_rate(g)} | {nad} |")
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--hours", type=float, default=24)
    ap.add_argument("--rate", type=float, default=8, help="events per hour")
    ap.add_argument("--out", default="docs/evaluation")
    a = ap.parse_args()

    os.environ["TZ"] = "America/Bogota"     # PySpark returns datetimes in the process's local time zone
    time.tzset()
    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.master("local[2]").appName("evaluate")
             .config("spark.sql.session.timeZone", "America/Bogota")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "1g"))
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    result = run(spark, a.hours, a.rate)
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / "metrics.json").write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
    (out / "evaluation.md").write_text(markdown(result), encoding="utf-8")
    print(markdown(result))
    spark.stop()


if __name__ == "__main__":
    main()
