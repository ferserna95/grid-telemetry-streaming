import math
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import pytest

from gridtelemetry import events as ev
from gridtelemetry.events import GridEvent
from gridtelemetry.frequency import FrequencyModel, FrequencyParams
from gridtelemetry.grid import COLOMBIA_TZ, SystemProfile, default_substations
from gridtelemetry.limits import (F_NORMAL_MAX_HZ, F_NORMAL_MIN_HZ, F_TRANSIENT_MIN_HZ,
                                  MAX_LOADING_PCT, voltage_limits)
from gridtelemetry.simulator import GridSimulator

T0 = datetime(2026, 3, 4, 10, 0, tzinfo=COLOMBIA_TZ)  # a Wednesday morning


def frame(sim, duration_s, events=(), start=T0):
    return pd.DataFrame([r for _, rs in sim.run(start, duration_s, list(events)) for r in rs])


# ---------------------------------------------------------------- profile
def test_profile_follows_xm_data():
    prof = SystemProfile()
    night = prof.demand_mw(T0.replace(hour=3))
    evening = prof.demand_mw(T0.replace(hour=19))
    assert 7_000 < night < evening < 12_500
    assert 25_000 < prof.kinetic_energy_mws(T0) < 55_000


def test_profile_wraps_from_sunday_to_monday():
    prof = SystemProfile()
    sunday_late = datetime(2026, 3, 8, 23, 59, 59, tzinfo=COLOMBIA_TZ)
    monday = datetime(2026, 3, 9, 0, 0, 0, tzinfo=COLOMBIA_TZ)
    assert prof.demand_mw(sunday_late) == pytest.approx(prof.demand_mw(monday), rel=1e-3)


# ---------------------------------------------------------------- frequency physics
def quiet_model(**kw):
    return FrequencyModel(FrequencyParams(noise_mw=0.0, **kw), np.random.default_rng(0))


def test_initial_rocof_matches_swing_equation():
    ek, mw = 40_000.0, 450.0
    m = quiet_model(substeps=1000)
    m.trip(mw)
    f1 = m.step(ek, 10_000, dt=0.01)
    measured = (f1 - 60.0) / 0.01
    expected = -mw * 60.0 / (2 * (ek - m.ek_lost))
    assert measured == pytest.approx(expected, rel=0.02)


def test_quasi_steady_deviation_before_agc():
    # Without secondary control the frequency settles where primary response and damping cover the loss.
    m = quiet_model(agc_restore_time_s=1e12)
    m.trip(400.0)
    for _ in range(300):
        f = m.step(40_000, 10_000)
    k, d = m.gains(10_000)
    assert f - 60.0 == pytest.approx(-400.0 / (k + d), rel=0.01)


def test_agc_brings_frequency_back_to_normal_band():
    m = quiet_model()
    m.trip(450.0)
    trace = [m.step(40_000, 10_000) for _ in range(300)]
    assert min(trace) < F_NORMAL_MIN_HZ
    assert F_NORMAL_MIN_HZ <= trace[-1] <= F_NORMAL_MAX_HZ
    assert abs(trace[-1] - 60.0) < 0.02


def test_worst_trip_at_lowest_inertia_respects_transient_minimum():
    prof = pd.read_csv("data/xm_week_profile.csv")
    ek_low = prof["ek_gws_p05"].min() * 1000
    m = quiet_model()
    m.trip(600.0)
    nadir = min(m.step(ek_low, 8_000) for _ in range(120))
    assert F_TRANSIENT_MIN_HZ < nadir < F_NORMAL_MIN_HZ


def test_less_inertia_means_faster_and_deeper_drop():
    def nadir(ek):
        m = quiet_model()
        m.trip(450.0)
        return min(m.step(ek, 10_000) for _ in range(60))
    assert nadir(30_000) < nadir(45_000)


def test_normal_operation_stays_in_creg_band():
    df = frame(GridSimulator(seed=3), 3600)
    assert df.freq_hz.between(F_NORMAL_MIN_HZ, F_NORMAL_MAX_HZ).all()


# ---------------------------------------------------------------- substation readings
def test_readings_are_electrically_consistent():
    df = frame(GridSimulator(seed=4), 120)
    apparent = np.hypot(df.p_mw, df.q_mvar)
    current = apparent * 1e6 / (np.sqrt(3) * df.v_kv * 1e3)
    assert np.allclose(current, df.i_a, rtol=1e-3)
    assert np.allclose(df.v_kv, df.v_pu * df.nominal_kv, rtol=1e-4)
    assert np.allclose(df.q_mvar / df.p_mw, math.tan(math.acos(0.95)), rtol=1e-3)


def test_normal_operation_has_no_violations():
    df = frame(GridSimulator(seed=5), 1800)
    for kv, g in df.groupby("nominal_kv"):
        lo, hi = voltage_limits(kv)
        assert g.v_pu.between(lo, hi).all()
    assert (df.loading_pct < MAX_LOADING_PCT).all()
    assert df.breaker_closed.all()


def test_every_substation_reports_every_second():
    df = frame(GridSimulator(seed=6), 30)
    assert len(df) == 30 * len(default_substations())
    assert df.groupby("ts").substation.nunique().eq(10).all()


# ---------------------------------------------------------------- events
def substation_event(kind, sub="S03", start_s=60, dur_s=180, **mag):
    return GridEvent("T1", kind, T0 + timedelta(seconds=start_s),
                     T0 + timedelta(seconds=start_s + dur_s), sub, mag)


def window(df, e, sub):
    t = pd.to_datetime(df.ts)
    # inside: the event at full strength (after the ramp-in, before the ramp-out); outside: no event at all
    inside = (t >= e.start + timedelta(seconds=10)) & (t <= e.end - timedelta(seconds=10))
    outside = (t < e.start) | (t >= e.end)
    return df[inside & (df.substation == sub)], df[outside & (df.substation == sub)]


def test_undervoltage_event_breaks_the_creg_minimum_for_over_a_minute():
    e = substation_event(ev.UNDERVOLTAGE, v_pu=0.87)
    df = frame(GridSimulator(seed=7), 300, [e])
    inside, outside = window(df, e, "S03")
    assert (inside.v_pu < 0.90).all() and len(inside) > 60
    assert (outside.v_pu >= 0.90).all()


def test_overvoltage_uses_the_500kv_limit():
    e = substation_event(ev.OVERVOLTAGE, sub="S01", v_pu=1.075)
    df = frame(GridSimulator(seed=8), 300, [e])
    inside, _ = window(df, e, "S01")
    assert (inside.v_pu > voltage_limits(500)[1]).all()


def test_overload_event_exceeds_rating():
    e = substation_event(ev.OVERLOAD, loading_pct=115.0)
    df = frame(GridSimulator(seed=9), 300, [e])
    inside, outside = window(df, e, "S03")
    assert inside.loading_pct.between(110, 120).all()
    assert (outside.loading_pct < 100).all()


def test_breaker_open_drops_the_load():
    e = substation_event(ev.BREAKER_OPEN)
    df = frame(GridSimulator(seed=10), 300, [e])
    t = pd.to_datetime(df.ts)
    sub = df[(df.substation == "S03") & (t >= e.start) & (t < e.end)]
    assert (~sub.breaker_closed).all() and (sub.p_mw == 0).all() and (sub.i_a == 0).all()


def test_generation_trip_drops_frequency_at_the_right_time():
    e = GridEvent("T2", ev.GENERATION_TRIP, T0 + timedelta(seconds=60), T0 + timedelta(seconds=360),
                  None, {"mw": 450.0})
    df = frame(GridSimulator(seed=11), 400, [e])
    f = df[df.substation == "S01"].freq_hz.to_numpy()
    assert f[:60].min() > F_NORMAL_MIN_HZ
    assert f[60:70].min() < 59.6


def test_random_schedule_is_reproducible_and_non_overlapping():
    a = GridSimulator(seed=12).schedule(T0, 6 * 3600, events_per_hour=10)
    b = GridSimulator(seed=12).schedule(T0, 6 * 3600, events_per_hour=10)
    assert [x.to_record() for x in a] == [x.to_record() for x in b]
    assert len(a) > 20
    by_scope = {}
    for x in a:
        by_scope.setdefault(x.substation or "SIN", []).append(x)
    for xs in by_scope.values():
        for p, q in zip(xs, xs[1:]):
            assert p.end <= q.start
    assert {x.event_type for x in a} == set(ev.ALL_EVENTS)


def test_ground_truth_record_is_serialisable():
    import json
    rec = substation_event(ev.OVERLOAD, loading_pct=110.0).to_record()
    assert json.loads(json.dumps(rec))["scope"] == "S03"


def test_breaker_open_raises_frequency_and_reconnection_restores_it():
    e = substation_event(ev.BREAKER_OPEN, sub="S07", start_s=60, dur_s=180)
    f = frame(GridSimulator(seed=13, frequency_params=FrequencyParams(noise_mw=0.0)), 500, [e])
    f = f[f.substation == "S01"].freq_hz.to_numpy()
    lost = 0.015 * SystemProfile().demand_mw(T0)
    assert f[60:75].max() > 60.0 + 0.5 * lost / sum(FrequencyModel().gains(10_000))
    assert f[60:240].max() < F_NORMAL_MAX_HZ          # ~150 MW: a small, in-band rise
    assert f[240:255].min() < 60.0                    # load comes back: frequency dips
    assert abs(f[-1] - 60.0) < 0.01


def test_breaker_events_only_at_115kv():
    sched = GridSimulator(seed=14).schedule(T0, 24 * 3600, events_per_hour=12)
    subs = {s.id: s.nominal_kv for s in default_substations()}
    assert {subs[x.substation] for x in sched if x.event_type == ev.BREAKER_OPEN} == {115.0}


def test_tripped_inertia_is_redispatched():
    m = FrequencyModel(FrequencyParams(noise_mw=0.0), np.random.default_rng(0))
    m.trip(450.0)
    lost0 = m.ek_lost
    for _ in range(3600):
        m.step(40_000, 10_000)
    assert m.ek_lost < 0.05 * lost0
