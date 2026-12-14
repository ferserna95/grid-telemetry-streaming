"""Amazon Kinesis Data Streams transport: the same messages, keys and contracts as the Kafka topics.

    from gridtelemetry.kinesis import KinesisProducer
    publish(minutes=10, producer=KinesisProducer())     # producer.publish() is transport-agnostic

Each Kafka topic maps to a stream (``grid-telemetry-<topic>``) and the Kafka key becomes the partition
key, so one substation's readings land on one shard, in order. Records go out with PutRecords in
batches (at most 500 records or 5 MB); records Kinesis rejects (throttling) are retried with backoff.

Kinesis is not available on the AWS Free plan used for this project; this module is tested against
moto, an open-source AWS emulator (tests/test_kinesis.py), not against real Kinesis.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator

MAX_RECORDS = 500
MAX_BYTES = 5 * 1024 * 1024
PREFIX = "grid-telemetry-"


def stream_name(topic: str) -> str:
    return PREFIX + topic


class KinesisProducer:
    """Duck-types the parts of confluent_kafka.Producer that producer.publish() uses."""

    def __init__(self, client=None, region: str = "us-east-1", retries: int = 5, backoff_s: float = 0.2,
                 sleep: Callable[[float], None] = time.sleep):
        if client is None:
            import boto3
            client = boto3.client("kinesis", region_name=region)
        self.client, self.retries, self.backoff_s, self.sleep = client, retries, backoff_s, sleep
        self.buffers: dict[str, list] = {}
        self.sizes: dict[str, int] = {}
        self.sent = 0
        self.retried = 0

    def produce(self, topic: str, key: str, value: str, on_delivery=None) -> None:
        data = value.encode() if isinstance(value, str) else value
        size = len(data) + len(key.encode())
        if self.buffers.get(topic) and (len(self.buffers[topic]) >= MAX_RECORDS
                                        or self.sizes[topic] + size > MAX_BYTES):
            self._send(topic)
        self.buffers.setdefault(topic, []).append(({"Data": data, "PartitionKey": key}, on_delivery))
        self.sizes[topic] = self.sizes.get(topic, 0) + size

    def poll(self, timeout: float = 0) -> int:
        return 0

    def flush(self, timeout: float | None = None) -> int:
        """Send everything buffered. Returns the number of records not delivered (like Kafka's flush)."""
        return sum(self._send(t) for t in list(self.buffers))

    def _send(self, topic: str) -> int:
        batch, self.buffers[topic], self.sizes[topic] = self.buffers.get(topic, []), [], 0
        for attempt in range(self.retries + 1):
            if not batch:
                return 0
            resp = self.client.put_records(StreamName=stream_name(topic), Records=[r for r, _ in batch])
            failed = []
            for (rec, cb), res in zip(batch, resp["Records"]):
                if "ErrorCode" in res:
                    failed.append((rec, cb))
                else:
                    self.sent += 1
                    if cb:
                        cb(None, res)
            if failed and attempt < self.retries:
                self.retried += len(failed)
                self.sleep(self.backoff_s * 2 ** attempt)
            batch = failed
        for _, cb in batch:
            if cb:
                cb(f"not delivered to {stream_name(topic)} after {self.retries} retries", None)
        return len(batch)


def read_stream(client, topic: str, limit: int = 10_000) -> Iterator[tuple[str, bytes]]:
    """Every record in the stream from the oldest one, shard by shard: (partition key, data)."""
    name = stream_name(topic)
    for shard in client.list_shards(StreamName=name)["Shards"]:
        it = client.get_shard_iterator(StreamName=name, ShardId=shard["ShardId"],
                                       ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
        while it:
            resp = client.get_records(ShardIterator=it, Limit=limit)
            for r in resp["Records"]:
                yield r["PartitionKey"], r["Data"]
            if not resp["Records"] and resp.get("MillisBehindLatest", 0) == 0:
                break
            it = resp.get("NextShardIterator")
