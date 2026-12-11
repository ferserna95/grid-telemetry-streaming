"""Simulated substations and the hourly system conditions they follow."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

COLOMBIA_TZ = timezone(timedelta(hours=-5))  # no daylight saving time
PROFILE_PATH = Path(__file__).resolve().parents[2] / "data" / "xm_week_profile.csv"


@dataclass(frozen=True)
class Substation:
    """A transmission substation feeding load through one equivalent transformer."""

    id: str
    nominal_kv: float          # 500, 230 or 115 kV
    rated_mva: float           # transformer rating
    demand_share: float        # fraction of system demand served
    power_factor: float = 0.95
    v_setpoint_pu: float = 1.0  # voltage at light load


def default_substations(reference_peak_mw: float = 11_300.0) -> list[Substation]:
    """Ten synthetic substations sized so their peak loading lands between 70 % and 88 %."""
    spec = [  # id, kV, share of system demand, target peak loading, setpoint
        ("S01", 500.0, 0.060, 0.82, 1.00),
        ("S02", 500.0, 0.050, 0.78, 1.01),
        ("S03", 230.0, 0.040, 0.85, 1.02),
        ("S04", 230.0, 0.035, 0.80, 1.01),
        ("S05", 230.0, 0.030, 0.88, 1.02),
        ("S06", 230.0, 0.030, 0.75, 1.00),
        ("S07", 115.0, 0.015, 0.84, 1.02),
        ("S08", 115.0, 0.012, 0.79, 1.01),
        ("S09", 115.0, 0.010, 0.86, 1.02),
        ("S10", 115.0, 0.008, 0.70, 1.00),
    ]
    out = []
    for sid, kv, share, peak_loading, vset in spec:
        pf = 0.95
        rated = share * reference_peak_mw / pf / peak_loading
        out.append(Substation(sid, kv, round(rated, -1), share, pf, vset))
    return out


class SystemProfile:
    """Average Colombian week (168 hours) of demand and kinetic energy, interpolated to any instant."""

    def __init__(self, path: Path | str = PROFILE_PATH):
        df = pd.read_csv(path, index_col="hour_of_week")
        if len(df) != 168:
            raise ValueError("profile must have 168 hourly rows")
        # append hour 168 = hour 0 so interpolation wraps from Sunday night to Monday
        self._demand = np.append(df["demand_mw"].to_numpy(), df["demand_mw"].iloc[0])
        self._ek = np.append(df["ek_gws"].to_numpy(), df["ek_gws"].iloc[0])

    @staticmethod
    def _hour_of_week(t: datetime) -> float:
        local = t.astimezone(COLOMBIA_TZ)
        return local.weekday() * 24 + local.hour + local.minute / 60 + local.second / 3600

    def _interp(self, values: np.ndarray, t: datetime) -> float:
        h = self._hour_of_week(t)
        i = int(h)
        frac = h - i
        return float(values[i] * (1 - frac) + values[i + 1] * frac)

    def demand_mw(self, t: datetime) -> float:
        return self._interp(self._demand, t)

    def kinetic_energy_mws(self, t: datetime) -> float:
        return self._interp(self._ek, t) * 1000.0  # GW·s -> MW·s
