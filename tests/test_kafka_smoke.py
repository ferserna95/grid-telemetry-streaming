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

EXPECTED_TOPICS = {"telemetry": 6, "alerts": 3, "ground-truth": 1}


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
            m = consumer.poll(1.0)
            if m is None or m.error():
                if len(received) == len(sent):
                    break
                continue
            body = json.loads(m.value())
            if body.get("run") == run:
                received.append(body)
                assert m.key().decode() == body["substation"]
            if len(received) == len(sent):
                break
    finally:
        consumer.close()

    assert sorted(r["seq"] for r in received) == list(range(20))
