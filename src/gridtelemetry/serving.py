"""Upserts into the Postgres serving layer (read by Grafana). Optional: active when POSTGRES_DSN is set."""

from __future__ import annotations

import json
import os
from collections.abc import Iterable

MINUTE_COLUMNS = ["run_id", "substation", "nominal_kv", "window_start", "window_end", "samples", "v_pu_min",
                  "v_pu_avg", "v_pu_max", "p_mw_avg", "q_mvar_avg", "i_a_max", "loading_pct_avg",
                  "loading_pct_max", "freq_hz_min", "freq_hz_max", "s_undervoltage", "s_overvoltage",
                  "s_overload", "s_breaker_open"]
ALERT_COLUMNS = ["alert_id", "run_id", "alert_type", "scope", "window_start", "window_end", "observed",
                 "threshold", "seconds", "rule", "detected_at"]
LABEL_COLUMNS = ["run_id", "event_id", "event_type", "scope", "start_ts", "end_ts", "magnitude"]
KEYS = {"telemetry_1min": ["run_id", "substation", "window_start"], "alerts": ["alert_id"],
        "ground_truth": ["run_id", "event_id"]}


def dsn() -> str | None:
    return os.environ.get("POSTGRES_DSN") or None


def upsert(table: str, columns: list[str], rows: Iterable[dict]) -> int:
    """Insert rows, ignoring ones already there (replayed micro-batches). Returns rows inserted."""
    rows = list(rows)
    if not rows or not dsn():
        return 0
    import psycopg

    cols = ", ".join(columns)
    marks = ", ".join(["%s"] * len(columns))
    sql = (f"INSERT INTO {table} ({cols}) VALUES ({marks}) "
           f"ON CONFLICT ({', '.join(KEYS[table])}) DO NOTHING")
    values = [tuple(json.dumps(r[c]) if isinstance(r[c], dict) else r[c] for c in columns) for r in rows]
    with psycopg.connect(dsn()) as conn, conn.cursor() as cur:
        cur.executemany(sql, values)
        return cur.rowcount
