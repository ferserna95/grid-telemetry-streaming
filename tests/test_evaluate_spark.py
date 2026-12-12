"""The evaluation harness end to end on a short run (Spark, no Kafka)."""

import pytest

pytestmark = pytest.mark.spark


def test_standard_scenario_is_fully_detected_without_false_alarms(spark):
    from gridtelemetry.streaming.evaluate import markdown, run

    result = run(spark, hours=2, rate=12)
    std = result["scenarios"]["standard"]["by_type"]["all"]
    assert std["events"] >= 10
    assert std["recall"] == 1.0 and std["precision"] == 1.0
    hard = result["scenarios"]["hard"]["by_type"]["all"]
    assert hard["false_alarms"] == 0
    assert 0 < hard["recall"] < 1.0          # the hard scenario is meant to find misses
    md = markdown(result)
    assert "## Where detection breaks" in md and "| **all** |" in md
