"""Delivery logic of the archiver, checked against in-memory stand-ins for Kafka."""

import json
from datetime import datetime

import pytest

from gridtelemetry.config import Settings
from gridtelemetry.consumer import SqliteSink, TelemetryArchiver
from gridtelemetry.grid import COLOMBIA_TZ
from gridtelemetry.simulator import GridSimulator

T0 = datetime(2026, 3, 4, 10, 0, tzinfo=COLOMBIA_TZ)


class Msg:
    def __init__(self, value, key=None, offset=0, partition=0, headers=None):
        self._v, self._k, self._o, self._p, self._h = value, key, offset, partition, headers

    def value(self): return self._v
    def key(self): return self._k
    def offset(self): return self._o
    def partition(self): return self._p
    def topic(self): return "telemetry"
    def headers(self): return self._h
    def error(self): return None


class FakeLog:
    """One partition with a committed offset, like a consumer group would see it."""

    def __init__(self, values):
        self.msgs = [Msg(v, k, i) for i, (k, v) in enumerate(values)]
        self.committed = 0

    def consumer(self):
        log = self

        class C:
            pos = log.committed

            def consume(self, num_messages, timeout):
                out = log.msgs[self.pos:self.pos + num_messages]
                self.pos += len(out)
                self.pending = self.pos
                return out

            def commit(self, asynchronous):
                log.committed = self.pending

            def close(self):
                pass
        return C()


class FakeProducer:
    def __init__(self):
        self.sent = []

    def produce(self, topic, key=None, value=None, headers=None):
        self.sent.append((topic, key, value, dict(headers or [])))

    def flush(self, _):
        return 0


def readings(seconds=30):
    rows = [r | {"run_id": "r1"} for _, rs in GridSimulator(seed=3).run(T0, seconds) for r in rs]
    return [(r["substation"].encode(), json.dumps(r).encode()) for r in rows]


def test_valid_stream_is_archived_once_and_committed():
    log, sink, dlq = FakeLog(readings()), SqliteSink(), FakeProducer()
    a = TelemetryArchiver(log.consumer(), dlq, sink, Settings(), batch_size=64)
    while a.process_batch():
        pass
    assert sink.count("r1") == 300 and log.committed == 300
    assert a.stats.duplicates == 0 and dlq.sent == []


def test_bad_messages_go_to_the_dead_letter_topic_with_the_reason():
    good = readings(1)
    k, v = good[0]
    bad_contract = json.dumps(json.loads(v) | {"freq_hz": 99.0}).encode()
    wrong_key = json.dumps(json.loads(v) | {"substation": "S09"}).encode()
    log = FakeLog(good + [(b"S01", b"{not json"), (k, bad_contract), (b"S01", wrong_key)])
    sink, dlq = SqliteSink(), FakeProducer()
    a = TelemetryArchiver(log.consumer(), dlq, sink, Settings())
    a.process_batch()
    assert sink.count() == 10 and log.committed == 13
    assert [t for t, *_ in dlq.sent] == ["telemetry-dlq"] * 3
    reasons = [h["dlq.reason"].decode() for *_, h in dlq.sent]
    assert reasons[0].startswith("not JSON") and reasons[1].startswith("freq_hz") and "does not match" in reasons[2]
    assert dlq.sent[1][3]["dlq.source"] == b"telemetry/0/11"


class CrashingSink(SqliteSink):
    """Writes the batch, then dies before the offsets can be committed."""

    def __init__(self, db, crash_on_batch):
        self.db, self.n, self.crash_on = db.db, 0, crash_on_batch

    def write(self, rows):
        new = super().write(rows)
        self.n += 1
        if self.n == self.crash_on:
            raise SystemExit("simulated crash")
        return new


def test_crash_between_write_and_commit_loses_nothing_and_duplicates_nothing():
    log, store = FakeLog(readings(60)), SqliteSink()
    a = TelemetryArchiver(log.consumer(), FakeProducer(), CrashingSink(store, 3), Settings(), batch_size=100)
    with pytest.raises(SystemExit):
        while a.process_batch():
            pass
    assert log.committed == 200 and store.count() == 300   # batch 3 stored but not committed

    b = TelemetryArchiver(log.consumer(), FakeProducer(), store, Settings(), batch_size=100)
    while b.process_batch():
        pass
    assert store.count("r1") == 600 and log.committed == 600
    assert b.stats.duplicates == 100                        # the replayed batch, absorbed by the key
