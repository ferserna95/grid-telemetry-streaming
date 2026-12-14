"""The Kinesis transport, against moto (an AWS emulator): not real Kinesis, which the Free plan excludes."""

import json
from collections import defaultdict
from datetime import datetime

import pytest

boto3 = pytest.importorskip("boto3")
moto = pytest.importorskip("moto")

from gridtelemetry import Settings  # noqa: E402
from gridtelemetry.contracts import errors  # noqa: E402
from gridtelemetry.grid import COLOMBIA_TZ  # noqa: E402
from gridtelemetry.kinesis import KinesisProducer, read_stream, stream_name  # noqa: E402
from gridtelemetry.producer import publish  # noqa: E402

START = datetime(2026, 3, 4, 10, 0, tzinfo=COLOMBIA_TZ)


@pytest.fixture
def kinesis(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    with moto.mock_aws():
        client = boto3.client("kinesis", region_name="us-east-1")
        topics = Settings.from_env().topics
        for topic, shards in [(topics.telemetry, 4), (topics.ground_truth, 1)]:
            client.create_stream(StreamName=stream_name(topic), ShardCount=shards)
        yield client


def test_publish_through_kinesis(kinesis):
    topics = Settings.from_env().topics
    summary = publish(minutes=3, speed=0, start=START, seed=61, events_per_hour=40,
                      producer=KinesisProducer(kinesis))
    records = list(read_stream(kinesis, topics.telemetry))
    assert len(records) == summary["telemetry_messages"] == 3 * 60 * 10

    by_key = defaultdict(list)
    for key, data in records:
        r = json.loads(data)
        assert errors("telemetry", r) == [] and r["substation"] == key and r["run_id"] == summary["run_id"]
        by_key[key].append(r["epoch_ms"])
    assert len(by_key) == 10
    assert all(ts == sorted(ts) for ts in by_key.values())      # one key -> one shard -> in order

    labels = [json.loads(d) for _, d in read_stream(kinesis, topics.ground_truth)]
    assert len(labels) == summary["events"]


def test_throttled_records_are_retried(kinesis):
    real = kinesis.put_records
    calls = []

    def flaky(**kw):                 # first call: Kinesis throttles every other record (and does not write it)
        recs = kw["Records"]
        if not calls:
            written = iter(real(StreamName=kw["StreamName"], Records=recs[0::2])["Records"])
            resp = {"FailedRecordCount": len(recs) // 2,
                    "Records": [next(written) if i % 2 == 0 else
                                {"ErrorCode": "ProvisionedThroughputExceededException"} for i in range(len(recs))]}
        else:
            resp = real(**kw)
        calls.append(len(recs))
        return resp

    kinesis.put_records = flaky
    p = KinesisProducer(kinesis, sleep=lambda s: None)
    for i in range(10):
        p.produce("telemetry", key=f"S{i:02d}", value=json.dumps({"i": i}))
    assert p.flush() == 0
    assert calls == [10, 5] and p.retried == 5
    ids = sorted(json.loads(d)["i"] for _, d in read_stream(kinesis, "telemetry"))
    assert ids == list(range(10))                     # each record exactly once


def test_undeliverable_records_are_reported(kinesis):
    kinesis.put_records = lambda **kw: {"FailedRecordCount": len(kw["Records"]),
                                        "Records": [{"ErrorCode": "InternalFailure"}] * len(kw["Records"])}
    errs = []
    p = KinesisProducer(kinesis, retries=2, sleep=lambda s: None)
    p.produce("telemetry", key="S01", value="{}", on_delivery=lambda err, _: errs.append(err))
    assert p.flush() == 1 and len(errs) == 1 and "after 2 retries" in errs[0]


def test_batches_stay_within_put_records_limits(kinesis):
    sizes = []
    real = kinesis.put_records
    kinesis.put_records = lambda **kw: (sizes.append(len(kw["Records"])), real(**kw))[1]
    p = KinesisProducer(kinesis)
    for i in range(1200):
        p.produce("telemetry", key=f"S{i % 10:02d}", value=json.dumps({"i": i}))
    p.flush()
    assert sizes == [500, 500, 200]
