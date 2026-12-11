"""End to end against the real broker: simulator -> Kafka -> Spark Structured Streaming -> Iceberg + alerts.

Run inside the spark container (needs Kafka up):
    docker compose --profile spark run --rm spark pytest -m "integration and spark"
"""

import json
import uuid
from datetime import datetime, timedelta

import pytest

pytestmark = [pytest.mark.integration, pytest.mark.spark]

pyspark = pytest.importorskip("pyspark")
try:
    import confluent_kafka as ck
except ImportError as exc:
    pytest.skip(f"confluent-kafka unavailable: {exc}", allow_module_level=True)

from gridtelemetry import Settings  # noqa: E402
from gridtelemetry import events as ev  # noqa: E402
from gridtelemetry.grid import COLOMBIA_TZ  # noqa: E402
from gridtelemetry.producer import publish  # noqa: E402

MINUTES = 20


def consume(topic, run_id, timeout_s=20):
    s = Settings.from_env()
    c = ck.Consumer({"bootstrap.servers": s.bootstrap_servers, "group.id": f"e2e-{uuid.uuid4()}",
                     "auto.offset.reset": "earliest"})
    c.subscribe([topic])
    out, idle = [], 0
    try:
        while idle < 5 and timeout_s > 0:
            msgs = c.consume(num_messages=5000, timeout=1.0)
            timeout_s -= 1
            idle = 0 if msgs else idle + 1
            for m in msgs:
                if m.error():
                    continue
                try:
                    body = json.loads(m.value())
                except ValueError:
                    continue
                if isinstance(body, dict) and body.get("run_id") == run_id:
                    out.append(body)
    finally:
        c.close()
    return out


def end_offsets(topic):
    """Current end of every partition, as Spark's startingOffsets JSON."""
    s = Settings.from_env()
    c = ck.Consumer({"bootstrap.servers": s.bootstrap_servers, "group.id": f"offsets-{uuid.uuid4()}"})
    parts = c.list_topics(topic, timeout=10).topics[topic].partitions
    ends = {str(p): c.get_watermark_offsets(ck.TopicPartition(topic, p), timeout=10)[1] for p in parts}
    c.close()
    return json.dumps({topic: ends})


def overlaps(alert, event):
    a0 = alert.window_start
    end = event["end"] if event["event_type"] != ev.GENERATION_TRIP else event["start"] + timedelta(minutes=5)
    return (alert.alert_type == event["event_type"] and alert.scope == event["scope"]
            and event["start"] - timedelta(minutes=1) < a0 < end)


@pytest.fixture(scope="module")
def pipeline(tmp_path_factory):
    from pyspark.sql import SparkSession

    from gridtelemetry.streaming.job import NS, build_spark, start

    if SparkSession.getActiveSession():
        SparkSession.getActiveSession().stop()
    root = tmp_path_factory.mktemp("lake")
    # start "now" so this run's event times are later than anything already in the topic
    t0 = datetime.now(COLOMBIA_TZ).replace(second=0, microsecond=0)
    offsets = end_offsets("telemetry")   # read only this run: earlier runs may hold later event times
    summary = publish(minutes=MINUTES, speed=0, start=t0, seed=61, events_per_hour=15)  # 10 events, 5 closed in time
    run_id = summary["run_id"]

    spark = build_spark(str(root / "warehouse"), master="local[2]")
    spark.sparkContext.setLogLevel("ERROR")
    # 2 simulated minutes per micro-batch, so the watermark advances and closed windows are emitted
    for q in start(spark, str(root / "checkpoints"), available_now=True, starting_offsets=offsets,
                   max_offsets=1200):
        q.awaitTermination()
    tables = {n: spark.table(f"{NS}.{n}").where(f"run_id = '{run_id}'")
              for n in ("telemetry_raw", "telemetry_1min", "telemetry_15min", "alerts")}
    counts = {n: df.count() for n, df in tables.items()}
    print("\ncounts:", counts)
    labels = consume("ground-truth", run_id)
    for e in labels:
        e["start"] = datetime.fromisoformat(e["start"]).replace(tzinfo=None)
        e["end"] = datetime.fromisoformat(e["end"]).replace(tzinfo=None)
    yield dict(spark=spark, root=root, run_id=run_id, t0=t0.replace(tzinfo=None), summary=summary,
               tables=tables, counts=counts, labels=labels, alerts=tables["alerts"].collect())
    spark.stop()


def test_every_reading_lands_in_the_raw_table(pipeline):
    assert pipeline["counts"]["telemetry_raw"] == pipeline["summary"]["telemetry_messages"] == MINUTES * 600


def test_minute_windows_are_complete(pipeline):
    m = pipeline["tables"]["telemetry_1min"]
    # every closed minute is there (the last one stays open: the watermark has not passed it)
    assert pipeline["counts"]["telemetry_1min"] >= (MINUTES - 1) * 10
    assert {r.samples for r in m.select("samples").distinct().collect()} == {60}


def test_quarter_hour_windows_are_written(pipeline):
    assert pipeline["counts"]["telemetry_15min"] >= 10


def test_events_are_detected_without_false_alarms(pipeline):
    labels, alerts = pipeline["labels"], pipeline["alerts"]
    assert len(labels) == pipeline["summary"]["events"] > 0
    cutoff = pipeline["t0"] + timedelta(minutes=MINUTES - 2)     # events still open at the end may be partial
    checked = [e for e in labels if e["end"] <= cutoff]
    assert len(checked) >= 2, "too few closed events to say anything"
    for e in checked:
        assert any(overlaps(a, e) for a in alerts), f"missed {e['event_type']} at {e['scope']} {e['start']}"
    for a in alerts:
        assert any(overlaps(a, e) for e in labels), f"false alarm {a.alert_type} at {a.scope} {a.window_start}"
    print(f"\n{len(checked)} closed events, all detected; {len(alerts)} alerts, none false:",
          sorted({(e['event_type'], e['scope']) for e in checked}))


def test_alerts_are_published_to_kafka(pipeline):
    published = consume("alerts", pipeline["run_id"])
    assert {a["alert_id"] for a in published} == {a.alert_id for a in pipeline["alerts"]}


def test_restart_from_checkpoints_writes_nothing_twice(pipeline):
    from gridtelemetry.streaming.job import start

    for q in start(pipeline["spark"], str(pipeline["root"] / "checkpoints"), available_now=True,
                   starting_offsets="earliest"):   # ignored: the checkpoint already holds the offsets
        q.awaitTermination()
    again = {n: df.count() for n, df in pipeline["tables"].items()}
    assert again == pipeline["counts"]
