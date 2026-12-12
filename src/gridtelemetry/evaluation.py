"""Score detection against the injected events (ground truth).

Definitions
-----------
* An alert **matches** an event when type and scope are the same and the alert's minute overlaps the
  event (for a generation trip, the 5 minutes labelled after it).
* **Recall** = events with at least one matching alert / events.
* **Precision** = alerts that match some event / alerts. An alert in a quiet minute is a false alarm.
* **Time to detect** (event time) = end of the first matching alert's minute - event start: the earliest
  moment the pipeline can know. Processing delay (watermark, trigger, batch) comes on top and is measured
  separately on a live run.

Only events that end before ``horizon`` are scored, so an event cut off by the end of a run does not
count as missed.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from gridtelemetry import events as ev


def _end(e: dict) -> datetime:
    if e["event_type"] == ev.GENERATION_TRIP:
        return e["start"] + timedelta(seconds=ev.TRIP_LABEL_S)
    return e["end"]


def matches(alert: dict, event: dict) -> bool:
    return (alert["alert_type"] == event["event_type"] and alert["scope"] == event["scope"]
            and alert["window_start"] < _end(event) and event["start"] < alert["window_end"])


@dataclass
class TypeScore:
    events: int = 0
    detected: int = 0
    alerts: int = 0
    true_alerts: int = 0
    time_to_detect_s: list = field(default_factory=list)
    missed: list = field(default_factory=list)

    @property
    def recall(self) -> float | None:
        return self.detected / self.events if self.events else None

    @property
    def precision(self) -> float | None:
        return self.true_alerts / self.alerts if self.alerts else None

    def summary(self) -> dict:
        t = sorted(self.time_to_detect_s)
        pct = (lambda q: t[min(len(t) - 1, int(q * len(t)))]) if t else (lambda q: None)
        return {"events": self.events, "detected": self.detected, "recall": self.recall,
                "alerts": self.alerts, "false_alarms": self.alerts - self.true_alerts,
                "precision": self.precision, "time_to_detect_s_median": pct(0.5),
                "time_to_detect_s_p95": pct(0.95), "time_to_detect_s_max": t[-1] if t else None}


def score(events: list[dict], alerts: list[dict], horizon: datetime) -> dict[str, TypeScore]:
    """Per event type, plus "all". ``events`` and ``alerts`` use naive or aware datetimes, consistently."""
    out: dict[str, TypeScore] = defaultdict(TypeScore)
    scored = [e for e in events if _end(e) <= horizon]
    for e in scored:
        hits = [a for a in alerts if matches(a, e)]
        for key in (e["event_type"], "all"):
            s = out[key]
            s.events += 1
            if hits:
                s.detected += 1
                s.time_to_detect_s.append(
                    (min(a["window_end"] for a in hits) - e["start"]).total_seconds())
            else:
                s.missed.append(e)
    for a in alerts:
        if a["window_end"] > horizon:      # minutes after the horizon belong to unscored events
            continue
        ok = any(matches(a, e) for e in events)
        for key in (a["alert_type"], "all"):
            out[key].alerts += 1
            out[key].true_alerts += ok
    return dict(out)
