"""Plot where detection breaks, from docs/evaluation/metrics.json.

    python scripts/plot_evaluation.py
"""

from __future__ import annotations

import json
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
from matplotlib import font_manager

ROOT = Path(__file__).resolve().parents[1]
METRICS = ROOT / "docs" / "evaluation" / "metrics.json"
OUT = ROOT / "docs" / "figures" / "detection_limits.png"

INK, INK2, GRID = "#191919", "#666666", "#e8e8e8"
HIT, MISS = "#257de0", "#f47230"
FONT = next((f for f in ("Segoe UI", "Inter", "Arial")
             if any(e.name == f for e in font_manager.fontManager.ttflist)), "DejaVu Sans")
TYPES = [("undervoltage", "Undervoltage"), ("overvoltage", "Overvoltage"), ("overload", "Overload"),
         ("breaker_open", "Breaker open")]


def main() -> None:
    m = json.loads(METRICS.read_text(encoding="utf-8"))
    events = m["scenarios"]["hard"]["events"]
    plt.rcParams.update({
        "font.family": FONT, "font.size": 9.5, "axes.edgecolor": GRID, "axes.labelcolor": INK2,
        "axes.titlecolor": INK, "axes.titleweight": "semibold", "axes.titlelocation": "left",
        "axes.titlesize": 10.5, "axes.grid": True, "axes.axisbelow": True, "grid.color": GRID,
        "axes.spines.top": False, "axes.spines.right": False, "axes.spines.left": False,
        "xtick.color": INK2, "ytick.color": INK2, "xtick.major.size": 0, "ytick.major.size": 0,
        "legend.frameon": False, "savefig.dpi": 200,
    })
    fig, (a, b) = plt.subplots(1, 2, figsize=(12, 5.2), gridspec_kw={"width_ratios": [1.15, 1]})
    fig.subplots_adjust(left=0.1, right=0.97, top=0.78, bottom=0.13, wspace=0.28)
    fig.text(0.035, 0.96, "Where detection breaks", color=INK, fontsize=14, fontweight="semibold", va="top")
    fig.text(0.035, 0.905, f"Hard scenario: {m['hours']:.0f} simulated hours of events just past the CREG limits, "
             "short events and small trips. Each dot is one injected event.", color=INK2, fontsize=10, va="top")

    rng = np.random.default_rng(0)
    for i, (key, label) in enumerate(TYPES):
        g = [d for d in events if d["event_type"] == key]
        for det, color, marker in ((True, HIT, "o"), (False, MISS, "X")):
            x = [d["duration_s"] for d in g if d["detected"] is det]
            y = i + rng.uniform(-0.18, 0.18, len(x))
            a.scatter(x, y, s=34, color=color, marker=marker, linewidths=0, alpha=0.9,
                      label=("detected" if det else "missed") if i == 0 else None)
    a.set_xscale("log")
    a.set_xticks([5, 10, 20, 45, 90, 180, 600], ["5", "10", "20", "45", "90", "180", "600"])
    a.set_yticks(range(len(TYPES)), [t[1] for t in TYPES])
    a.set_ylim(-0.6, len(TYPES) - 0.4)
    a.invert_yaxis()
    a.vlines(45, -0.5, 2.5, color=INK2, lw=0.9, ls=(0, (4, 3)))
    a.text(46, -0.55, "rule: ≥ 45 s inside one minute", color=INK2, fontsize=8.5, va="top")
    a.vlines(10, 2.55, 3.5, color=INK2, lw=0.9, ls=(0, (4, 3)))
    a.text(10.4, 2.6, "rule: ≥ 10 s", color=INK2, fontsize=8.5, va="top")
    a.set_xlabel("Event duration (s, log scale)")
    a.set_title("Voltage, loading and breaker events")
    a.grid(axis="y", visible=False)
    a.legend(loc="lower right", fontsize=9)

    trips = [d for d in events if d["event_type"] == "generation_trip"]
    for det, color, marker, label in ((True, HIT, "o", "detected"), (False, MISS, "X", "missed")):
        g = [d for d in trips if d["detected"] is det]
        b.scatter([d["magnitude"]["mw"] for d in g], [d["nadir_hz"] for d in g], s=40, color=color,
                  marker=marker, linewidths=0, label=label)
    b.axhline(59.80, color=INK2, lw=0.9)
    b.axhline(59.75, color=INK2, lw=0.9, ls=(0, (4, 3)))
    x1 = b.get_xlim()[1]
    b.text(x1, 59.803, "59.80 Hz  CREG normal band", color=INK2, fontsize=8.5, ha="right", va="bottom")
    b.text(x1, 59.747, "59.75 Hz  trip threshold", color=INK2, fontsize=8.5, ha="right", va="top")
    b.set_xlabel("Generation lost (MW)")
    b.set_ylabel("Lowest frequency in the next minute (Hz)")
    b.set_title("Generation trips")
    b.legend(loc="lower left", fontsize=9)
    fig.text(0.035, 0.025, "Simulated telemetry; detection by the Spark rules in gridtelemetry.streaming. "
             "Source: docs/evaluation/metrics.json.", color=INK2, fontsize=8)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(OUT)
    print(OUT)


if __name__ == "__main__":
    main()
