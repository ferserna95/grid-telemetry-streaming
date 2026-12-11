"""Archive the telemetry stream into SQLite with at-least-once delivery and an idempotent sink.

    python -m gridtelemetry.consumer --db data/telemetry.sqlite

Delivery guarantee, step by step, for every batch:

1. read up to ``batch_size`` messages (auto-commit is off, so reading commits nothing);
2. parse and validate each one against the telemetry contract; anything that fails goes to the
   dead-letter topic with the reason and its original topic/partition/offset in the headers;
3. write the valid readings to the sink in one transaction;
4. only then commit the batch's offsets to Kafka.

If the process dies between 3 and 4, the batch is read again after restart. The sink's primary key
(run_id, substation, epoch_ms) turns that replay into a no-op, so the archive ends up with every
reading exactly once.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import time
from dataclasses import dataclass, field
from pathlib import Path

from gridtelemetry.config import Settings
from gridtelemetry.contracts import errors

COLUMNS = ("run_id", "substation", "epoch_ms", "ts", "nominal_kv", "v_kv", "v_pu", "p_mw", "q_mvar",
           "i_a", "loading_pct", "freq_hz", "breaker_closed")


class SqliteSink:
    """Idempotent store: writing the same reading twice keeps one row."""

    def __init__(self, path: str | Path = ":memory:"):
        if str(path) != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(str(path))
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS telemetry ("
            "run_id TEXT, substation TEXT, epoch_ms INTEGER, ts TEXT, nominal_kv REAL, v_kv REAL,"
            " v_pu REAL, p_mw REAL, q_mvar REAL, i_a REAL, loading_pct REAL, freq_hz REAL,"
            " breaker_closed INTEGER, PRIMARY KEY (run_id, substation, epoch_ms))")

    def write(self, rows: list[dict]) -> int:
        """Insert ``rows`` in one transaction; return how many were new."""
        with self.db:
            before = self.db.total_changes
            self.db.executemany(
                f"INSERT OR IGNORE INTO telemetry ({', '.join(COLUMNS)}) "
                f"VALUES ({', '.join('?' * len(COLUMNS))})",
                [tuple(r[c] for c in COLUMNS) for r in rows])
            return self.db.total_changes - before

    def count(self, run_id: str | None = None) -> int:
        if run_id is None:
            return self.db.execute("SELECT COUNT(*) FROM telemetry").fetchone()[0]
        return self.db.execute("SELECT COUNT(*) FROM telemetry WHERE run_id = ?", (run_id,)).fetchone()[0]


@dataclass
class Stats:
    read: int = 0          # messages taken from Kafka (replays included)
    written: int = 0       # new rows in the sink
    duplicates: int = 0    # valid readings the sink already had (replays after a crash)
    dead_letters: int = 0  # messages sent to the dead-letter topic
    batches: int = 0
    reasons: dict = field(default_factory=dict)


def parse(msg) -> tuple[dict | None, str | None]:
    """Return (reading, None) if the message is a valid reading, else (None, reason)."""
    try:
        body = json.loads(msg.value())
    except (TypeError, ValueError) as exc:
        return None, f"not JSON: {exc}"
    if not isinstance(body, dict):
        return None, "not a JSON object"
    problems = errors("telemetry", body)
    if problems:
        return None, "; ".join(problems[:3])
    if msg.key() is not None and msg.key().decode() != body["substation"]:
        return None, f"key {msg.key().decode()!r} does not match substation {body['substation']!r}"
    return body, None


class TelemetryArchiver:
    def __init__(self, consumer, dlq_producer, sink: SqliteSink, settings: Settings | None = None,
                 batch_size: int = 500):
        self.consumer = consumer
        self.dlq = dlq_producer
        self.sink = sink
        self.settings = settings or Settings.from_env()
        self.batch_size = batch_size
        self.stats = Stats()

    def _dead_letter(self, msg, reason: str) -> None:
        headers = list(msg.headers() or []) + [
            ("dlq.reason", reason.encode()[:1000]),
            ("dlq.source", f"{msg.topic()}/{msg.partition()}/{msg.offset()}".encode()),
        ]
        self.dlq.produce(self.settings.topics.dead_letter, key=msg.key(), value=msg.value(), headers=headers)
        self.stats.dead_letters += 1
        kind = reason.split(":")[0]
        self.stats.reasons[kind] = self.stats.reasons.get(kind, 0) + 1

    def process_batch(self, timeout_s: float = 1.0) -> int:
        """Run steps 1-4 once. Returns the number of messages read (0 when the topic is idle)."""
        msgs = [m for m in self.consumer.consume(num_messages=self.batch_size, timeout=timeout_s)
                if m.error() is None]
        if not msgs:
            return 0
        good = []
        for m in msgs:
            reading, reason = parse(m)
            if reading is None:
                self._dead_letter(m, reason)
            else:
                good.append(reading)
        if self.dlq.flush(30):
            raise RuntimeError("dead-letter messages undelivered; not committing")
        new = self.sink.write(good)
        self.consumer.commit(asynchronous=False)   # only after the sink and the DLQ have the batch
        self.stats.read += len(msgs)
        self.stats.written += new
        self.stats.duplicates += len(good) - new
        self.stats.batches += 1
        return len(msgs)

    def run(self, idle_stop_s: float | None = None) -> Stats:
        """Process until stopped, or until nothing arrives for ``idle_stop_s`` seconds."""
        idle_since = time.monotonic()
        try:
            while True:
                if self.process_batch():
                    idle_since = time.monotonic()
                elif idle_stop_s is not None and time.monotonic() - idle_since > idle_stop_s:
                    return self.stats
        finally:
            self.consumer.close()


def make_archiver(db: str, group: str = "archiver", settings: Settings | None = None,
                  batch_size: int = 500) -> TelemetryArchiver:
    from confluent_kafka import Consumer, Producer

    settings = settings or Settings.from_env()
    consumer = Consumer({
        "bootstrap.servers": settings.bootstrap_servers,
        "group.id": group,
        "enable.auto.commit": False,        # offsets are committed by hand, after the sink write
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",
    })
    consumer.subscribe([settings.topics.telemetry])
    dlq = Producer({"bootstrap.servers": settings.bootstrap_servers, "enable.idempotence": True, "acks": "all"})
    return TelemetryArchiver(consumer, dlq, SqliteSink(db), settings, batch_size)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", default="data/telemetry.sqlite")
    ap.add_argument("--group", default="archiver")
    ap.add_argument("--idle-stop", type=float, default=None, help="stop after this many idle seconds")
    a = ap.parse_args()
    stats = make_archiver(a.db, a.group).run(a.idle_stop)
    print(json.dumps(stats.__dict__, indent=2))


if __name__ == "__main__":
    main()
