"""Grid events the simulator injects. Each one is also published as a ground-truth label."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta

import numpy as np

GENERATION_TRIP = "generation_trip"  # system-wide: a generating unit disconnects
UNDERVOLTAGE = "undervoltage"        # substation voltage below the CREG minimum
OVERVOLTAGE = "overvoltage"          # substation voltage above the CREG maximum
OVERLOAD = "overload"                # transformer loading above 100 % of rating
BREAKER_OPEN = "breaker_open"        # transformer breaker opens, load is lost

SUBSTATION_EVENTS = (UNDERVOLTAGE, OVERVOLTAGE, OVERLOAD, BREAKER_OPEN)
ALL_EVENTS = (GENERATION_TRIP, *SUBSTATION_EVENTS)

# How long the frequency disturbance of a trip is labelled as an event (nadir and AGC recovery).
TRIP_LABEL_S = 300


@dataclass(frozen=True)
class GridEvent:
    event_id: str
    event_type: str
    start: datetime
    end: datetime
    substation: str | None = None          # None for system-wide events
    magnitude: dict = field(default_factory=dict)

    def active(self, t: datetime) -> bool:
        return self.start <= t < self.end

    def to_record(self) -> dict:
        rec = asdict(self)
        rec["start"] = self.start.isoformat()
        rec["end"] = self.end.isoformat()
        rec["scope"] = self.substation or "SIN"
        return rec


def random_schedule(
    start: datetime,
    duration_s: int,
    substations: list,
    rng: np.random.Generator,
    events_per_hour: float = 6.0,
    warmup_s: int = 60,
) -> list[GridEvent]:
    """Random, non-overlapping events (per scope) after a warm-up period."""
    n = rng.poisson(events_per_hour * duration_s / 3600)
    busy: dict[str, list[tuple[datetime, datetime]]] = {}
    events: list[GridEvent] = []
    for k in range(n * 5):  # extra attempts to place events without overlap
        if len(events) == n:
            break
        etype = rng.choice(ALL_EVENTS, p=[0.25, 0.2, 0.15, 0.25, 0.15])
        t0 = start + timedelta(seconds=int(rng.integers(warmup_s, max(warmup_s + 1, duration_s - 60))))
        if etype == GENERATION_TRIP:
            sub, dur = None, TRIP_LABEL_S
            mag = {"mw": round(float(rng.uniform(250, 600)), 1)}
        else:
            # a transformer outage is only modelled at 115 kV: larger substations are meshed (N-1),
            # so opening one transformer there would not disconnect load
            pool = [x for x in substations if x.nominal_kv == 115] if etype == BREAKER_OPEN else substations
            s = pool[int(rng.integers(len(pool)))]
            sub = s.id
            if etype == UNDERVOLTAGE:
                dur, mag = int(rng.integers(120, 601)), {"v_pu": round(float(rng.uniform(0.85, 0.885)), 3)}
            elif etype == OVERVOLTAGE:
                hi = 1.05 if s.nominal_kv == 500 else 1.10
                dur, mag = int(rng.integers(120, 601)), {"v_pu": round(hi + float(rng.uniform(0.015, 0.04)), 3)}
            elif etype == OVERLOAD:
                dur, mag = int(rng.integers(600, 1801)), {"loading_pct": round(float(rng.uniform(105, 125)), 1)}
            else:
                dur, mag = int(rng.integers(60, 601)), {}
        t1 = t0 + timedelta(seconds=dur)
        scope = sub or "SIN"
        if any(a < t1 and t0 < b for a, b in busy.get(scope, [])):
            continue
        busy.setdefault(scope, []).append((t0, t1))
        events.append(GridEvent(f"E{k:04d}", str(etype), t0, t1, sub, mag))
    return sorted(events, key=lambda e: e.start)
