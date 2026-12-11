"""Runtime settings, read from environment variables (see .env.example)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field


@dataclass(frozen=True)
class Topics:
    telemetry: str = "telemetry"        # one reading per device per second, keyed by substation
    alerts: str = "alerts"              # detections emitted by the stream processor
    ground_truth: str = "ground-truth"  # labels of the events the simulator injected
    dead_letter: str = "telemetry-dlq"  # messages a consumer could not parse or validate


@dataclass(frozen=True)
class Settings:
    bootstrap_servers: str = "localhost:9092"
    topics: Topics = field(default_factory=Topics)

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", cls.bootstrap_servers),
            topics=Topics(
                telemetry=os.environ.get("TOPIC_TELEMETRY", Topics.telemetry),
                alerts=os.environ.get("TOPIC_ALERTS", Topics.alerts),
                ground_truth=os.environ.get("TOPIC_GROUND_TRUTH", Topics.ground_truth),
                dead_letter=os.environ.get("TOPIC_DEAD_LETTER", Topics.dead_letter),
            ),
        )
