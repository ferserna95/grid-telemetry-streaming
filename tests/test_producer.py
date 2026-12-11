"""The producer's logic, checked with an in-memory stand-in for Kafka."""

import json
from datetime import datetime

from gridtelemetry.config import Settings
from gridtelemetry.grid import COLOMBIA_TZ
from gridtelemetry.producer import publish


class FakeProducer:
    def __init__(self):
        self.messages = []

    def produce(self, topic, key, value, on_delivery=None):
        self.messages.append((topic, key, json.loads(value)))
        if on_delivery:
            on_delivery(None, None)

    def poll(self, _):
        return 0

    def flush(self, _):
        return 0


START = datetime(2026, 3, 4, 10, 0, tzinfo=COLOMBIA_TZ)


def run(**kw):
    fake = FakeProducer()
    summary = publish(minutes=20, speed=0, start=START, seed=7, events_per_hour=30,
                      settings=Settings(), producer=fake, **kw)
    return summary, fake.messages


def test_one_message_per_substation_per_second_keyed_by_substation():
    summary, msgs = run()
    tele = [m for m in msgs if m[0] == "telemetry"]
    assert len(tele) == summary["telemetry_messages"] == 20 * 60 * 10
    assert all(key == body["substation"] for _, key, body in tele)
    assert {body["run_id"] for _, _, body in tele} == {summary["run_id"]}


def test_ground_truth_published_when_each_event_starts():
    summary, msgs = run()
    labels = [(i, m) for i, m in enumerate(msgs) if m[0] == "ground-truth"]
    assert len(labels) == summary["events"] > 0
    for i, (_, key, body) in labels:
        assert key == body["scope"]
        # the label goes out just before the first reading at or after the event start
        next_reading = next(m for m in msgs[i:] if m[0] == "telemetry")[2]
        assert next_reading["ts"] >= body["start"][:19]


def test_same_seed_same_stream():
    _, a = run()
    _, b = run()
    strip = lambda ms: [(t, k, {x: y for x, y in v.items() if x != "run_id"}) for t, k, v in ms]  # noqa: E731
    assert strip(a) == strip(b)
