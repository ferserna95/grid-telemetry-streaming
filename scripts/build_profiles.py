"""Build data/xm_week_profile.csv: an average week (168 hours) of Colombian grid conditions.

Source: XM hourly generation by plant and system demand, Jan 2024 - Nov 2026, as downloaded by
https://github.com/ferserna95/power-system-stability (scripts/fetch_xm.py). Kinetic energy is the
midpoint estimate of that project's inertia model (gridstab.inertia).

    python scripts/build_profiles.py path/to/xm_hourly_by_technology.csv
"""

import sys
from pathlib import Path

import pandas as pd
from gridstab.inertia import build_indicators

OUT = Path(__file__).resolve().parents[1] / "data" / "xm_week_profile.csv"

df = pd.read_csv(sys.argv[1], parse_dates=["timestamp"], index_col="timestamp")
ind = build_indicators(df)
ind["hour_of_week"] = ind.index.day_of_week * 24 + ind.index.hour  # 0 = Monday 00:00
prof = ind.groupby("hour_of_week").agg(
    demand_mw=("demand", "mean"),
    ek_gws=("ek_mid", "mean"),
    ek_gws_p05=("ek_mid", lambda s: s.quantile(0.05)),
    solar_share=("solar_share", "mean"),
).round(3)
OUT.parent.mkdir(exist_ok=True)
prof.to_csv(OUT)
print(prof.describe().round(2))
