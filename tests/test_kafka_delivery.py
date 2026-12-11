"""No-loss check against the real broker: the archiver crashes mid-stream and is restarted.

Run with: pytest -m integration (stack must be up).
"""

import time
import uuid
from datetime import datetime

import pytest

from gridtelemetry import Settings

pytestmark = pytest.mark.integration

try:
    import confluent_kafka as ck
except ImportError as exc:
    pytest.skip(f"confluent-kafka unavailable: {exc}", allow_module_level=True)

from gridtelemetry.consumer import SqliteSink, make_archiver  # noqa: E402
from gridtelemetry.grid import COLOMBIA_TZ  # noqa: E402
from gridtelemetry.producer import publish  # noqa: E402


class Crash(Exception):
    pass


def lag(group, topic):
    s = Settings.from_env()
    c = ck.Consumer({"bootstrap.servers": s.bootstrap_servers, "group.id": group})
    meta = c.list_topics(topic, timeout=10)
    parts = [ck.TopicPartition(topic, p) for p in meta.topics[topic].partitions]
    total = 0
    for tp in c.committed(parts, timeout=10):
        _, high = c.get_watermark_offsets(tp, timeout=10)
        total += high - max(tp.offset, 0)
    c.close()
    return total


def test_archiver_crash_and_restart_loses_and_duplicates_nothing(tmp_path):
    s = Settings.from_env()
    run_tag = uuid.uuid4().hex[:8]
    summary = publish(minutes=5, speed=0, start=datetime(2026, 3, 4, 10, 0, tzinfo=COLOMBIA_TZ),
                      seed=31, events_per_hour=20)
    run_id = summary["run_id"]

    # three messages that break the contract, tagged so this test can find them in the DLQ
    p = ck.Producer({"bootstrap.servers": s.bootstrap_servers})
    for body in (b"{truncated", b'{"substation": "S01"}', b"[1, 2, 3]"):
        p.produce(s.topics.telemetry, key=b"S01", value=body, headers=[("test", run_tag.encode())])
    assert p.flush(15) == 0

    db, group = tmp_path / "archive.sqlite", f"archiver-{run_tag}"

    # 1st archiver: dies right after writing its 3rd batch, before committing it
    a = make_archiver(str(db), group, batch_size=400)
    real_write, calls = a.sink.write, {"n": 0}

    def write_then_crash(rows):
        n = real_write(rows)
        calls["n"] += 1
        if calls["n"] == 3:
            raise Crash
        return n
    a.sink.write = write_then_crash
    deadline = time.monotonic() + 60
    with pytest.raises(Crash):
        while time.monotonic() < deadline:
            a.process_batch()
    a.consumer.close()
    assert SqliteSink(db).count() > 0

    # 2nd archiver, same group and same database: picks up from the last committed offset
    b = make_archiver(str(db), group, batch_size=400)
    stats = b.run(idle_stop_s=8)

    assert SqliteSink(db).count(run_id) == summary["telemetry_messages"] == 5 * 60 * 10
    assert stats.duplicates > 0                       # the uncommitted batch was read twice ...
    assert lag(group, s.topics.telemetry) == 0        # ... and everything is committed now

    # the three broken messages are in the dead-letter topic, with a reason
    c = ck.Consumer({"bootstrap.servers": s.bootstrap_servers, "group.id": f"dlq-{run_tag}",
                     "auto.offset.reset": "earliest"})
    c.subscribe([s.topics.dead_letter])
    found = []
    for _ in range(20):
        for m in c.consume(num_messages=1000, timeout=1.0):
            h = dict(m.headers() or [])
            if not m.error() and h.get("test") == run_tag.encode():
                found.append(h["dlq.reason"].decode())
        if len(found) >= 3:
            break
    c.close()
    assert len(found) == 3
    assert any(r.startswith("not JSON") for r in found)
