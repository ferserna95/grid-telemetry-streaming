"""Publish simulated telemetry and ground-truth labels to Kafka.

    python -m gridtelemetry.producer --minutes 10 --speed 10
    python -m gridtelemetry.producer --minutes 60 --speed 0      # as fast as possible

* ``telemetry``: one message per substation per simulated second, keyed by substation
  (so each substation's readings stay ordered within one partition).
* ``ground-truth``: one message per injected event, published when the event starts.

Every message is checked against its JSON Schema (``schemas/``) before it is sent.
"""

from __future__ import annotations

import argparse
import json
import time
import uuid
from datetime import datetime

from gridtelemetry.config import Settings
from gridtelemetry.contracts import check
from gridtelemetry.grid import COLOMBIA_TZ
from gridtelemetry.simulator import GridSimulator


def make_producer(settings: Settings):
    from confluent_kafka import Producer

    return Producer({
        "bootstrap.servers": settings.bootstrap_servers,
        "enable.idempotence": True,  # no duplicates on retries, per-partition order kept
        "acks": "all",
        "linger.ms": 20,
        "compression.type": "lz4",
    })


def publish(
    minutes: float,
    speed: float = 1.0,
    start: datetime | None = None,
    seed: int = 42,
    events_per_hour: float = 6.0,
    settings: Settings | None = None,
    producer=None,
    validate: bool = True,
) -> dict:
    """Run the simulator and publish everything. Returns a summary of what was sent."""
    settings = settings or Settings.from_env()
    producer = producer or make_producer(settings)
    start = start or datetime.now(COLOMBIA_TZ).replace(microsecond=0)
    duration_s = int(minutes * 60)
    run_id = uuid.uuid4().hex[:12]

    sim = GridSimulator(seed=seed)
    events = sim.schedule(start, duration_s, events_per_hour)
    pending = list(events)
    failures: list[str] = []

    def on_delivery(err, _msg):
        if err is not None:
            failures.append(str(err))

    sent = 0
    wall0 = time.monotonic()
    for k, (t, readings) in enumerate(sim.run(start, duration_s, events)):
        while pending and pending[0].start <= t:
            e = pending.pop(0)
            rec = e.to_record() | {"run_id": run_id}
            if validate:
                check("ground-truth", rec)
            producer.produce(settings.topics.ground_truth, key=rec["scope"], value=json.dumps(rec),
                             on_delivery=on_delivery)
        for r in readings:
            r = r | {"run_id": run_id}
            if validate:  # never publish a message that breaks the contract
                check("telemetry", r)
            producer.produce(settings.topics.telemetry, key=r["substation"],
                             value=json.dumps(r), on_delivery=on_delivery)
            sent += 1
        producer.poll(0)
        if speed > 0:  # pace the stream: ``speed`` simulated seconds per real second
            wait = (k + 1) / speed - (time.monotonic() - wall0)
            if wait > 0:
                time.sleep(wait)

    left = producer.flush(30)
    if failures or left:
        raise RuntimeError(f"{len(failures)} failed and {left} undelivered messages; first error: "
                           f"{failures[:1]}")
    return {"run_id": run_id, "start": start.isoformat(), "seconds": duration_s,
            "telemetry_messages": sent, "events": len(events)}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--minutes", type=float, default=10)
    ap.add_argument("--speed", type=float, default=1.0, help="simulated seconds per real second; 0 = no pacing")
    ap.add_argument("--start", type=datetime.fromisoformat, default=None,
                    help="simulated start time, ISO 8601 with offset (default: now, Colombia time)")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--events-per-hour", type=float, default=6.0)
    ap.add_argument("--transport", choices=["kafka", "kinesis"], default="kafka",
                    help="kinesis: streams grid-telemetry-<topic>, AWS credentials from the environment")
    a = ap.parse_args()
    producer = None
    if a.transport == "kinesis":
        from gridtelemetry.kinesis import KinesisProducer
        producer = KinesisProducer()
    summary = publish(a.minutes, a.speed, a.start, a.seed, a.events_per_hour, producer=producer)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
