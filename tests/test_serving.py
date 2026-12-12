"""The Postgres serving layer is optional: without POSTGRES_DSN nothing is written or imported."""

import sys

from gridtelemetry import serving


def test_no_dsn_writes_nothing(monkeypatch):
    monkeypatch.delenv("POSTGRES_DSN", raising=False)
    monkeypatch.setitem(sys.modules, "psycopg", None)     # importing it would fail
    assert serving.dsn() is None
    assert serving.upsert("alerts", serving.ALERT_COLUMNS, [{"alert_id": "x"}]) == 0


def test_every_table_has_a_conflict_key():
    for table, cols in [("telemetry_1min", serving.MINUTE_COLUMNS), ("alerts", serving.ALERT_COLUMNS),
                        ("ground_truth", serving.LABEL_COLUMNS)]:
        assert set(serving.KEYS[table]) <= set(cols)


def test_columns_match_the_postgres_schema():
    from pathlib import Path

    sql = (Path(__file__).resolve().parents[1] / "infra/postgres/init.sql").read_text(encoding="utf-8")
    for table, cols in [("telemetry_1min", serving.MINUTE_COLUMNS), ("alerts", serving.ALERT_COLUMNS),
                        ("ground_truth", serving.LABEL_COLUMNS)]:
        body = sql.split(f"CREATE TABLE IF NOT EXISTS {table} (", 1)[1].split(");", 1)[0]
        declared = [line.split()[0] for line in body.strip().splitlines() if not line.strip().startswith("PRIMARY")]
        assert declared == cols, table
