"""Iceberg table maintenance: compact the small files streaming leaves behind, then expire old snapshots.

    python -m gridtelemetry.streaming.maintenance --out run/maintenance.json

Every micro-batch commits new files, so a table written every 10 s collects many small files and
snapshots. Reading it gets slower and storage grows. rewrite_data_files merges them; expire_snapshots
removes the snapshots (and files) no longer needed.
"""

from __future__ import annotations

import argparse
import json
import os
import tempfile
from datetime import datetime
from pathlib import Path

TABLES = ["telemetry_raw", "telemetry_1min", "telemetry_15min", "alerts", "ground_truth"]


def table_stats(spark, table: str) -> dict:
    from gridtelemetry.streaming.job import NS

    f = spark.sql(f"SELECT count(*) AS n, coalesce(sum(file_size_in_bytes), 0) AS b FROM {NS}.{table}.files").first()
    snaps = spark.sql(f"SELECT count(*) FROM {NS}.{table}.snapshots").first()[0]
    return {"files": f.n, "bytes": int(f.b), "snapshots": snaps}


def compact(spark, tables=TABLES) -> dict:
    from gridtelemetry.streaming.job import CATALOG, NS

    ns = NS.split(".", 1)[1]
    out = {}
    for t in tables:
        before = table_stats(spark, t)
        spark.sql(f"CALL {CATALOG}.system.rewrite_data_files(table => '{ns}.{t}', "
                  f"options => map('min-input-files', '2'))")
        # keep only the newest snapshot: this is a demo lake, there is nothing to time-travel to
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")      # CALL arguments must be literals
        spark.sql(f"CALL {CATALOG}.system.expire_snapshots(table => '{ns}.{t}', "
                  f"older_than => TIMESTAMP '{now}', retain_last => 1)")
        out[t] = {"before": before, "after": table_stats(spark, t)}
    return out


def main() -> None:
    from gridtelemetry.streaming.job import build_spark

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--warehouse", default=str(Path(tempfile.gettempdir()) / "warehouse"))
    ap.add_argument("--out", default="run/maintenance.json")
    a = ap.parse_args()
    spark = build_spark(a.warehouse)
    spark.sparkContext.setLogLevel("ERROR")
    try:
        result = compact(spark)
    finally:
        spark.stop()
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    Path(a.out).write_text(json.dumps(result, indent=1), encoding="utf-8")
    for t, r in result.items():
        print(f"{t}: {r['before']['files']} files, {r['before']['snapshots']} snapshots -> "
              f"{r['after']['files']} files, {r['after']['snapshots']} snapshots")


if __name__ == "__main__":
    os.environ.setdefault("TZ", "America/Bogota")
    main()
