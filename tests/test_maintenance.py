"""Compaction merges the small files micro-batches leave behind and keeps the data unchanged."""

from datetime import datetime, timedelta

import pytest

pytestmark = pytest.mark.spark


def test_compaction_merges_small_files(spark):
    from gridtelemetry.streaming.job import NS, create_tables
    from gridtelemetry.streaming.maintenance import compact

    create_tables(spark)
    schema = spark.table(f"{NS}.alerts").schema
    t0 = datetime(2026, 3, 4, 10, 0)
    for k in range(4):                                   # four commits, like four micro-batches
        row = {f.name: None for f in schema.fields} | {
            "alert_id": f"a{k}", "run_id": "r1", "alert_type": "overload", "scope": "S01",
            "window_start": t0 + timedelta(minutes=k), "window_end": t0 + timedelta(minutes=k + 1)}
        spark.createDataFrame([row], schema).writeTo(f"{NS}.alerts").append()

    before = sorted(r.alert_id for r in spark.table(f"{NS}.alerts").collect())
    result = compact(spark, ["alerts"])["alerts"]
    assert result["before"]["files"] == 4 and result["before"]["snapshots"] == 4   # one per append
    assert result["after"]["files"] == 1 and result["after"]["snapshots"] == 1
    assert sorted(r.alert_id for r in spark.table(f"{NS}.alerts").collect()) == before
