"""Plot one simulated hour with every event type (light and dark versions).

    python scripts/plot_run.py
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import pandas as pd
from matplotlib import font_manager

from gridtelemetry import events as ev
from gridtelemetry.grid import COLOMBIA_TZ
from gridtelemetry.limits import F_NORMAL_MAX_HZ, F_NORMAL_MIN_HZ, voltage_limits
from gridtelemetry.simulator import GridSimulator

OUT = Path(__file__).resolve().parents[1] / "docs" / "figures"
START = datetime(2026, 3, 4, 9, 0, tzinfo=COLOMBIA_TZ)
MINUTES, SEED, RATE = 75, 26, 7

THEMES = {
    "light": dict(bg="#ffffff", ink="#191919", ink2="#666666", grid="#e8e8e8", band="#fdeee3",
                  c1="#257de0", c2="#f47230", muted="#c9c9c9", limit="#999999"),
    "dark": dict(bg="#0d1117", ink="#efefef", ink2="#9c9c9c", grid="#262c36", band="#3a2417",
                 c1="#338ced", c2="#e76624", muted="#3d444d", limit="#7d8590"),
}
FONT = next((f for f in ("Segoe UI", "Inter", "Arial")
             if any(e.name == f for e in font_manager.fontManager.ttflist)), "DejaVu Sans")


def simulate():
    sim = GridSimulator(seed=SEED)
    events = sim.schedule(START, 3600, RATE)
    rows = [r for _, rs in sim.run(START, MINUTES * 60, events) for r in rs]
    df = pd.DataFrame(rows)
    df["t"] = pd.to_datetime(df.ts).dt.tz_convert(COLOMBIA_TZ).dt.tz_localize(None)
    return df, events


def shade(ax, events, t, kinds, subs=None):
    for e in events:
        if e.event_type in kinds and (subs is None or e.substation in subs):
            ax.axvspan(e.start.replace(tzinfo=None), e.end.replace(tzinfo=None), color=t["band"], lw=0, zorder=0)


def draw(df, events, name):
    t = THEMES[name]
    plt.rcParams.update({
        "font.family": FONT, "font.size": 9.5, "figure.facecolor": t["bg"], "axes.facecolor": t["bg"],
        "savefig.facecolor": t["bg"], "axes.edgecolor": t["grid"], "axes.labelcolor": t["ink2"],
        "axes.titlecolor": t["ink"], "axes.titleweight": "semibold", "axes.titlelocation": "left",
        "axes.titlesize": 10.5, "axes.grid": True, "axes.axisbelow": True, "grid.color": t["grid"],
        "axes.spines.top": False, "axes.spines.right": False, "axes.spines.left": False,
        "xtick.color": t["ink2"], "ytick.color": t["ink2"], "xtick.major.size": 0, "ytick.major.size": 0,
        "legend.frameon": False, "legend.labelcolor": t["ink"], "savefig.dpi": 200,
    })
    fig, axes = plt.subplots(4, 1, figsize=(11, 11.5), sharex=True)
    fig.subplots_adjust(left=0.08, right=0.86, top=0.885, bottom=0.07, hspace=0.5)
    fig.text(0.035, 0.965, "One simulated hour of Colombian substation telemetry", color=t["ink"],
             fontsize=14, fontweight="semibold", va="top")
    fig.text(0.035, 0.93, "Wednesday 09:00-10:15, demand and inertia from XM data, limits from CREG "
             "Resolution 025/1995. Shaded: injected events.", color=t["ink2"], fontsize=10, va="top")
    by = {s: g.set_index("t") for s, g in df.groupby("substation")}
    trip = next(e for e in events if e.event_type == ev.GENERATION_TRIP)

    # 1) frequency
    ax = axes[0]
    shade(ax, events, t, {ev.GENERATION_TRIP, ev.BREAKER_OPEN})
    f = by["S01"].freq_hz
    ax.axhspan(F_NORMAL_MIN_HZ, F_NORMAL_MAX_HZ, color=t["grid"], alpha=0.5, lw=0, zorder=0)
    ax.plot(f.index, f, color=t["c1"], lw=1.1)
    ax.set_title("System frequency (Hz)")
    ax.set_ylim(59.2, 60.3)
    ax.text(1.01, F_NORMAL_MAX_HZ, "60.20", transform=ax.get_yaxis_transform(), color=t["ink2"], va="center", fontsize=8.5)
    ax.text(1.01, F_NORMAL_MIN_HZ, "59.80\nCREG band", transform=ax.get_yaxis_transform(), color=t["ink2"], va="top", fontsize=8.5)
    ts = trip.start.replace(tzinfo=None)
    near = f[ts: ts + pd.Timedelta(seconds=20)]
    ax.annotate(f"{trip.magnitude['mw']:.0f} MW unit trips\nnadir {near.min():.2f} Hz",
                xy=(near.idxmin(), near.min()), xytext=(ts - pd.Timedelta(minutes=16), 59.32),
                color=t["ink"], fontsize=9, arrowprops=dict(arrowstyle="-", color=t["ink2"], lw=0.8))

    # 2) voltage
    ax = axes[1]
    shade(ax, events, t, {ev.UNDERVOLTAGE, ev.OVERVOLTAGE})
    hot = {e.substation: e for e in events if e.event_type in (ev.UNDERVOLTAGE, ev.OVERVOLTAGE)}
    for s, g in by.items():
        if s not in hot:
            ax.plot(g.index, g.v_pu, color=t["muted"], lw=0.7)
    for (s, e), c in zip(sorted(hot.items()), (t["c1"], t["c2"])):
        ax.plot(by[s].index, by[s].v_pu, color=c, lw=1.3)
        lo, hi = voltage_limits(by[s].nominal_kv.iloc[0])
        lim = lo if e.event_type == ev.UNDERVOLTAGE else hi
        ax.axhline(lim, color=c, lw=0.9, ls=(0, (4, 3)))
        ax.text(1.01, lim, f"{s} {by[s].nominal_kv.iloc[0]:.0f} kV\nlimit {lim:.2f}", transform=ax.get_yaxis_transform(),
                color=t["ink"], va="center", fontsize=8.5)
    ax.set_title("Voltage (per unit) — highlighted: substations with a voltage event")
    ax.set_ylim(0.84, 1.10)

    # 3) loading
    ax = axes[2]
    shade(ax, events, t, {ev.OVERLOAD})
    over = sorted({e.substation for e in events if e.event_type == ev.OVERLOAD})
    breaker = {e.substation for e in events if e.event_type == ev.BREAKER_OPEN}  # shown in panel 4
    for s, g in by.items():
        if s not in over and s not in breaker:
            ax.plot(g.index, g.loading_pct, color=t["muted"], lw=0.7)
    for s, c in zip(over, (t["c1"], t["c2"])):
        ax.plot(by[s].index, by[s].loading_pct, color=c, lw=1.3)
        ax.text(1.01, by[s].loading_pct.max(), s, transform=ax.get_yaxis_transform(), color=t["ink"], va="center", fontsize=8.5)
    ax.axhline(100, color=t["limit"], lw=0.9, ls=(0, (4, 3)))
    ax.text(1.01, 100, "100 % rating", transform=ax.get_yaxis_transform(), color=t["ink2"], va="center", fontsize=8.5)
    ax.set_title("Transformer loading (%)")
    ax.set_ylim(40, 130)

    # 4) breaker events: power at the 115 kV substations that lose their transformer
    ax = axes[3]
    shade(ax, events, t, {ev.BREAKER_OPEN})
    opened = sorted({e.substation for e in events if e.event_type == ev.BREAKER_OPEN})
    for s, c in zip(opened, (t["c1"], t["c2"])):
        ax.plot(by[s].index, by[s].p_mw, color=c, lw=1.3)
        ax.text(1.01, by[s].p_mw.max(), s, transform=ax.get_yaxis_transform(), color=t["ink"], va="center", fontsize=8.5)
    ax.set_title("Active power (MW) at substations whose breaker opens")
    ax.set_ylim(bottom=-10)
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))
    ax.set_xlabel("Colombia time")
    for a in axes:
        a.grid(axis="x", visible=False)
        a.margins(x=0)
    fig.text(0.035, 0.02, "Simulated telemetry (substations S01-S10 are synthetic). Source: gridtelemetry, seed 26.",
             color=t["ink2"], fontsize=8)
    OUT.mkdir(parents=True, exist_ok=True)
    fig.savefig(OUT / f"simulated_hour_{name}.png")
    plt.close(fig)


if __name__ == "__main__":
    df, events = simulate()
    for name in THEMES:
        draw(df, events, name)
    for e in events:
        print(e.event_type, e.substation or "SIN", e.start.strftime("%H:%M:%S"), e.end.strftime("%H:%M:%S"), e.magnitude)
