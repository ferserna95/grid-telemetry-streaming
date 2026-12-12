"""Detection rules on simulated telemetry with known events (batch DataFrames, same code as the stream)."""

import json
from datetime import datetime, timedelta

import pytest

from gridtelemetry import events as ev
from gridtelemetry.events import GridEvent
from gridtelemetry.grid import COLOMBIA_TZ
from gridtelemetry.simulator import GridSimulator

pytestmark = pytest.mark.spark

T0 = datetime(2026, 3, 4, 10, 0, tzinfo=COLOMBIA_TZ)


def at(minutes, seconds=0):
    return T0 + timedelta(minutes=minutes, seconds=seconds)


EVENTS = [
    GridEvent("U", ev.UNDERVOLTAGE, at(3, 20), at(8, 20), "S03", {"v_pu": 0.87}),
    GridEvent("O", ev.OVERVOLTAGE, at(4), at(7, 30), "S01", {"v_pu": 1.07}),        # 500 kV: limit 1.05
    GridEvent("L", ev.OVERLOAD, at(10, 10), at(22, 40), "S05", {"loading_pct": 112.0}),
    GridEvent("B", ev.BREAKER_OPEN, at(14, 45), at(16, 15), "S08", {}),
    GridEvent("G", ev.GENERATION_TRIP, at(25, 30), at(30, 30), None, {"mw": 300.0}),
]


def kafka_frame(spark, events, minutes=35, seed=5):
    from pyspark.sql import types as T

    sim = GridSimulator(seed=seed)
    rows = [(json.dumps(r | {"run_id": "run1"}).encode(), 0, i, t.replace(tzinfo=None))
            for i, (t, rs) in enumerate(sim.run(T0, minutes * 60, events)) for r in rs]
    schema = T.StructType([T.StructField("value", T.BinaryType()), T.StructField("partition", T.IntegerType()),
                           T.StructField("offset", T.LongType()), T.StructField("timestamp", T.TimestampType())])
    return spark.createDataFrame(rows, schema)


@pytest.fixture(scope="module")
def result(spark):
    from gridtelemetry.streaming.transforms import detect, parse, window_aggregates

    readings = parse(kafka_frame(spark, EVENTS)).cache()
    minutes = window_aggregates(readings, "1 minute").cache()
    alerts = [r.asDict() for r in detect(minutes).collect()]
    return readings, minutes, alerts


def test_parse_keeps_every_reading_with_event_time(result):
    readings, _, _ = result
    assert readings.count() == 35 * 60 * 10
    first = readings.orderBy("epoch_ms").first()
    assert first.event_time == datetime(2026, 3, 4, 10, 0)   # session time zone: America/Bogota


def test_parse_drops_malformed_messages(spark):
    from gridtelemetry.streaming.transforms import parse

    bad = spark.createDataFrame([(b"{oops", 0, 0, datetime(2026, 1, 1)), (b'{"substation": "S01"}', 0, 1, datetime(2026, 1, 1))],
                                "value binary, partition int, offset long, timestamp timestamp")
    assert parse(bad).count() == 0


def test_minute_aggregates_have_sixty_samples(result):
    _, minutes, _ = result
    assert minutes.count() == 35 * 10
    assert {r.samples for r in minutes.select("samples").distinct().collect()} == {60}


def _alerts(alerts, kind, scope):
    return sorted(a["window_start"] for a in alerts if a["alert_type"] == kind and a["scope"] == scope)


@pytest.mark.parametrize("event", EVENTS, ids=lambda e: e.event_type)
def test_every_event_is_detected_inside_its_window(result, event):
    _, _, alerts = result
    scope = event.substation or "SIN"
    hits = _alerts(alerts, event.event_type, scope)
    assert hits, f"{event.event_type} at {scope} not detected"
    start, end = event.start.replace(tzinfo=None), event.end.replace(tzinfo=None)
    for w in hits:
        assert start - timedelta(minutes=1) < w < end, f"alert at {w} outside the event"


def test_sustained_events_fire_once_per_full_minute(result):
    _, _, alerts = result
    # undervoltage 10:03:20-10:08:20: full minutes 10:04..10:07 for sure, the partial ones may not fire
    hits = _alerts(alerts, ev.UNDERVOLTAGE, "S03")
    assert {datetime(2026, 3, 4, 10, m) for m in range(4, 8)} <= set(hits)
    assert len(hits) <= 5


def test_no_false_alarms(result):
    _, _, alerts = result
    expected = {(e.event_type, e.substation or "SIN") for e in EVENTS}
    assert {(a["alert_type"], a["scope"]) for a in alerts} == expected


def test_alert_ids_are_unique_and_deterministic(spark, result):
    from gridtelemetry.streaming.transforms import detect

    _, minutes, alerts = result
    again = {r.alert_id for r in detect(minutes).collect()}
    ids = [a["alert_id"] for a in alerts]
    assert len(ids) == len(set(ids)) and set(ids) == again


def test_quiet_hour_raises_nothing(spark):
    from gridtelemetry.streaming.transforms import detect, parse, window_aggregates

    minutes = window_aggregates(parse(kafka_frame(spark, [], minutes=60, seed=9)), "1 minute")
    assert detect(minutes).count() == 0


def test_alert_kafka_record(result, spark):
    from gridtelemetry.streaming.transforms import to_kafka

    _, _, alerts = result
    df = spark.createDataFrame(alerts[:1])
    rec = to_kafka(df).first()
    body = json.loads(rec.value)
    assert rec.key == body["scope"] and body["window_start"].endswith("-05:00")


def test_labels_parse_ground_truth_records(spark):
    from pyspark.sql import types as T

    from gridtelemetry.streaming.transforms import parse_labels

    recs = [e.to_record() | {"run_id": "run1"} for e in EVENTS]
    rows = [(json.dumps(r).encode(),) for r in recs] + [(b"not json",)]
    df = spark.createDataFrame(rows, T.StructType([T.StructField("value", T.BinaryType())]))
    out = {r.event_id: r for r in parse_labels(df).collect()}
    assert set(out) == {e.event_id for e in EVENTS}           # the malformed message is dropped
    assert out["G"].scope == "SIN" and out["G"].magnitude == {"mw": 300.0}
    assert out["U"].start_ts == at(3, 20).replace(tzinfo=None) and out["U"].scope == "S03"
