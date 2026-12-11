"""Round trip through the real broker. Run with: pytest -m integration (stack must be up)."""

import json
import uuid

import pytest

from gridtelemetry import Settings

pytestmark = pytest.mark.integration

try:
    import confluent_kafka as ck
    import confluent_kafka.admin  # noqa: F401
except ImportError as exc:  # not installed, or its native library failed to load
    pytest.skip(f"confluent-kafka unavailable: {exc}", allow_module_level=True)

def _json(m) -> dict:
    """Body of a message as a dict; {} for errors and for messages other tests left on purpose."""
    if m.error():
        return {}
    try:
        body = json.loads(m.value())
    except ValueError:
        return {}
    return body if isinstance(body, dict) else {}


EXPECTED_TOPICS = {"telemetry": 6, "alerts": 3, "ground-truth": 1, "telemetry-dlq": 1}


def test_topics_exist_with_expected_partitions():
    admin = ck.admin.AdminClient({"bootstrap.servers": Settings.from_env().bootstrap_servers})
    meta = admin.list_topics(timeout=10)
    for name, partitions in EXPECTED_TOPICS.items():
        assert name in meta.topics, f"missing topic {name}"
        assert len(meta.topics[name].partitions) == partitions


def test_produce_and_consume_round_trip():
    s = Settings.from_env()
    run = str(uuid.uuid4())
    sent = [{"run": run, "substation": f"SE{i:02d}", "seq": i} for i in range(20)]

    producer = ck.Producer({"bootstrap.servers": s.bootstrap_servers,
                            "enable.idempotence": True, "acks": "all"})
    for msg in sent:
        producer.produce(s.topics.telemetry, key=msg["substation"], value=json.dumps(msg))
    assert producer.flush(15) == 0, "messages left undelivered"

    consumer = ck.Consumer({"bootstrap.servers": s.bootstrap_servers,
                            "group.id": f"smoke-{run}", "auto.offset.reset": "earliest"})
    consumer.subscribe([s.topics.telemetry])
    received = []
    try:
        for _ in range(60):
            for m in consumer.consume(num_messages=5000, timeout=1.0):
                body = _json(m)
                if body.get("run") == run:
                    received.append(body)
                    assert m.key().decode() == body["substation"]
            if len(received) == len(sent):
                break
    finally:
        consumer.close()

    assert sorted(r["seq"] for r in received) == list(range(20))


def _consume_run(topic, run_id, expected, timeout_s=60):
    s = Settings.from_env()
    consumer = ck.Consumer({"bootstrap.servers": s.bootstrap_servers,
                            "group.id": f"check-{uuid.uuid4()}", "auto.offset.reset": "earliest"})
    consumer.subscribe([topic])
    got = []
    try:
        for _ in range(timeout_s):
            for m in consumer.consume(num_messages=5000, timeout=1.0):
                body = _json(m)
                if body.get("run_id") == run_id:
                    got.append((m.key().decode(), m.partition(), body))
            if len(got) >= expected:
                break
    finally:
        consumer.close()
    return got


def test_simulator_stream_round_trip():
    from datetime import datetime

    from gridtelemetry.grid import COLOMBIA_TZ
    from gridtelemetry.producer import publish

    start = datetime(2026, 3, 4, 10, 0, tzinfo=COLOMBIA_TZ)
    summary = publish(minutes=3, speed=0, start=start, seed=21, events_per_hour=60)
    tele = _consume_run("telemetry", summary["run_id"], summary["telemetry_messages"])
    assert len(tele) == summary["telemetry_messages"] == 3 * 60 * 10

    # each substation lives in exactly one partition, and its readings arrive in time order
    parts = {}
    for key, part, body in tele:
        parts.setdefault(key, set()).add(part)
    assert all(len(p) == 1 for p in parts.values())
    for sub in parts:
        ts = [b["epoch_ms"] for k, _, b in tele if k == sub]
        assert ts == sorted(ts)

    labels = _consume_run("ground-truth", summary["run_id"], summary["events"], timeout_s=20)
    assert len(labels) == summary["events"]
