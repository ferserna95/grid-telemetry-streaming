"""System frequency: one aggregated machine with primary and secondary control.

    M dΔf/dt = -ΔP_lost + P_primary + P_secondary - D·Δf + ΔP_noise,   M = 2·E_k / f0

* E_k: kinetic energy of the synchronous machines online (MW·s), from the XM-based profile.
* Primary control (governors): first-order response towards -K·Δf with time constant T_g.
* Secondary control (AGC): integral action that returns frequency to 60 Hz in a few minutes.
* D: load damping, demand changes with frequency.
* ΔP_noise: random load fluctuations (Ornstein-Uhlenbeck process).

Parameter values are typical textbook figures (Kundur, 1994), not regulatory values.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from gridtelemetry.limits import F_NOMINAL_HZ


@dataclass(frozen=True)
class FrequencyParams:
    droop: float = 0.05                 # governor droop R (5 %)
    primary_fraction: float = 0.3       # share of load-equivalent capacity providing primary response
    governor_time_s: float = 5.0        # T_g
    load_damping_pct: float = 2.0       # % load change per % frequency change
    agc_restore_time_s: float = 90.0    # secondary control time scale
    noise_mw: float = 15.0              # std of random load fluctuations
    noise_time_s: float = 30.0          # correlation time of those fluctuations
    substeps: int = 10                  # integration steps per second
    redispatch_time_s: float = 900.0    # tripped inertia is replaced by other units over ~15 min


class FrequencyModel:
    def __init__(self, params: FrequencyParams = FrequencyParams(), rng: np.random.Generator | None = None):
        self.p = params
        self.rng = rng or np.random.default_rng()
        self.df = 0.0          # deviation from 60 Hz
        self.p_primary = 0.0
        self.p_secondary = 0.0
        self.p_noise = 0.0
        self.p_lost = 0.0      # generation lost and not yet replaced (MW)
        self.ek_lost = 0.0     # kinetic energy removed with tripped units (MW·s)

    def trip(self, mw: float, h_s: float = 4.0, power_factor: float = 0.9) -> None:
        """Lose ``mw`` of generation, and the kinetic energy of that unit (H·S)."""
        self.p_lost += mw
        self.ek_lost += h_s * mw / power_factor

    def load_step(self, mw: float) -> None:
        """Demand changes by ``mw`` (negative = load disconnected, which pushes frequency up)."""
        self.p_lost += mw

    def gains(self, load_mw: float) -> tuple[float, float]:
        k_primary = self.p.primary_fraction * load_mw / (self.p.droop * F_NOMINAL_HZ)  # MW/Hz
        damping = self.p.load_damping_pct / 100 * load_mw / (0.01 * F_NOMINAL_HZ)     # MW/Hz
        return k_primary, damping

    def step(self, ek_mws: float, load_mw: float, dt: float = 1.0) -> float:
        """Advance ``dt`` seconds and return the frequency (Hz)."""
        p = self.p
        k_primary, damping = self.gains(load_mw)
        ki = (k_primary + damping) / p.agc_restore_time_s
        m = 2 * max(ek_mws - self.ek_lost, 1.0) / F_NOMINAL_HZ  # MW·s/Hz
        h = dt / p.substeps
        sigma = p.noise_mw * np.sqrt(2 * h / p.noise_time_s)
        for _ in range(p.substeps):
            self.p_noise += -self.p_noise * h / p.noise_time_s + sigma * self.rng.standard_normal()
            imbalance = -self.p_lost + self.p_primary + self.p_secondary - damping * self.df + self.p_noise
            self.df += h * imbalance / m
            self.p_primary += h * (-k_primary * self.df - self.p_primary) / p.governor_time_s
            self.p_secondary += h * (-ki * self.df)
        self.ek_lost *= float(np.exp(-dt / p.redispatch_time_s))
        return F_NOMINAL_HZ + self.df

    def initial_rocof(self, mw: float, ek_mws: float) -> float:
        """Rate of change of frequency right after losing ``mw`` (Hz/s, negative)."""
        return -mw * F_NOMINAL_HZ / (2 * ek_mws)
