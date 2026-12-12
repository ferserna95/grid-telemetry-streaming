"""Second-by-second telemetry for the simulated substations.

Every second each substation reports one reading: voltage, active and reactive power, current,
transformer loading, local frequency and breaker state. Demand and inertia follow the average
Colombian week built from XM data; frequency follows the aggregated model in ``frequency.py``.
"""

from __future__ import annotations

import math
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta

import numpy as np

from gridtelemetry import events as ev
from gridtelemetry.events import GridEvent
from gridtelemetry.frequency import FrequencyModel, FrequencyParams
from gridtelemetry.grid import Substation, SystemProfile, default_substations

VOLTAGE_SLOPE_PU = 0.04   # voltage drop from light load to full load, per unit
EVENT_RAMP_S = 10         # voltage and loading events build up over this many seconds


@dataclass
class _State:
    load_noise: float = 0.0   # relative AR(1) deviation of the substation's demand
    v_noise: float = 0.0      # AR(1) voltage deviation (pu)


class GridSimulator:
    def __init__(
        self,
        substations: list[Substation] | None = None,
        profile: SystemProfile | None = None,
        seed: int = 42,
        frequency_params: FrequencyParams = FrequencyParams(),
    ):
        self.substations = substations or default_substations()
        self.profile = profile or SystemProfile()
        self.rng = np.random.default_rng(seed)
        self.freq = FrequencyModel(frequency_params, self.rng)
        self._state = {s.id: _State() for s in self.substations}

    # ------------------------------------------------------------------ #
    def schedule(self, start: datetime, duration_s: int, events_per_hour: float = 6.0,
                 profile: str = "standard") -> list[GridEvent]:
        return ev.random_schedule(start, duration_s, self.substations, self.rng, events_per_hour,
                                  profile=profile)

    def run(self, start: datetime, duration_s: int, events: list[GridEvent] | None = None
            ) -> Iterator[tuple[datetime, list[dict]]]:
        """Yield (time, readings for every substation) once per simulated second."""
        if start.tzinfo is None:
            raise ValueError("start must be timezone-aware")
        events = list(events or [])
        tripped = set()
        shed: dict[str, float] = {}   # breaker events in progress -> MW disconnected
        share = {s.id: s.demand_share for s in self.substations}
        for k in range(duration_s):
            t = start + timedelta(seconds=k)
            demand = self.profile.demand_mw(t)
            for e in events:
                if e.event_type == ev.GENERATION_TRIP and e.event_id not in tripped and t >= e.start:
                    self.freq.trip(e.magnitude["mw"])
                    tripped.add(e.event_id)
                elif e.event_type == ev.BREAKER_OPEN:
                    # the substation's load disconnects (frequency rises) and reconnects at the end
                    if e.active(t) and e.event_id not in shed:
                        shed[e.event_id] = share[e.substation] * demand
                        self.freq.load_step(-shed[e.event_id])
                    elif not e.active(t) and shed.get(e.event_id):
                        self.freq.load_step(shed[e.event_id])
                        shed[e.event_id] = 0.0
            f_sys = self.freq.step(self.profile.kinetic_energy_mws(t), demand)
            active = [e for e in events if e.substation and e.active(t)]
            yield t, [self._reading(s, t, demand, f_sys, active) for s in self.substations]

    # ------------------------------------------------------------------ #
    def _reading(self, s: Substation, t: datetime, demand: float, f_sys: float,
                 active: list[GridEvent]) -> dict:
        st = self._state[s.id]
        st.load_noise = 0.98 * st.load_noise + 0.004 * self.rng.standard_normal()
        st.v_noise = 0.95 * st.v_noise + 0.0015 * self.rng.standard_normal()

        p = s.demand_share * demand * (1 + st.load_noise)
        mine = {e.event_type: e for e in active if e.substation == s.id}
        breaker_closed = ev.BREAKER_OPEN not in mine

        if ev.OVERLOAD in mine:
            e = mine[ev.OVERLOAD]
            target_p = e.magnitude["loading_pct"] / 100 * s.rated_mva * s.power_factor
            p = _ramp(p, target_p, t, e)
        loading = p / s.power_factor / s.rated_mva

        v = s.v_setpoint_pu - VOLTAGE_SLOPE_PU * (loading - 0.5) + st.v_noise
        for kind in (ev.UNDERVOLTAGE, ev.OVERVOLTAGE):
            if kind in mine:
                v = _ramp(v, mine[kind].magnitude["v_pu"] + 0.3 * st.v_noise, t, mine[kind])

        if not breaker_closed:
            p, loading = 0.0, 0.0
        q = p * math.tan(math.acos(s.power_factor))
        v_kv = v * s.nominal_kv
        i_a = math.hypot(p, q) * 1e6 / (math.sqrt(3) * v_kv * 1e3) if v_kv > 0 else 0.0
        return {
            "ts": t.isoformat(timespec="seconds"),
            "epoch_ms": int(t.timestamp() * 1000),
            "substation": s.id,
            "nominal_kv": s.nominal_kv,
            "v_kv": round(v_kv, 3),
            "v_pu": round(v, 5),
            "p_mw": round(p, 3),
            "q_mvar": round(q, 3),
            "i_a": round(i_a, 2),
            "loading_pct": round(100 * loading, 2),
            "freq_hz": round(f_sys + 0.0015 * self.rng.standard_normal(), 4),
            "breaker_closed": breaker_closed,
        }


def _ramp(normal: float, target: float, t: datetime, e: GridEvent) -> float:
    """Move from the normal value to the event value over EVENT_RAMP_S, and back at the end."""
    into = (t - e.start).total_seconds()
    left = (e.end - t).total_seconds()
    w = min(1.0, into / EVENT_RAMP_S, left / EVENT_RAMP_S)
    return normal + max(w, 0.0) * (target - normal)
