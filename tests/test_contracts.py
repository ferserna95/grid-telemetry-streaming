from datetime import datetime

import pytest

from gridtelemetry.contracts import ContractError, check, errors
from gridtelemetry.events import GridEvent
from gridtelemetry.grid import COLOMBIA_TZ
from gridtelemetry.simulator import GridSimulator

T0 = datetime(2026, 3, 4, 10, 0, tzinfo=COLOMBIA_TZ)


def reading():
    _, rs = next(GridSimulator(seed=1).run(T0, 1))
    return rs[0] | {"run_id": "r1"}


def test_every_simulated_reading_meets_the_contract():
    sim = GridSimulator(seed=2)
    evs = sim.schedule(T0, 1800, events_per_hour=30)
    for _, rs in sim.run(T0, 1800, evs):
        for r in rs:
            assert errors("telemetry", r | {"run_id": "r"}) == []
    for e in evs:
        assert errors("ground-truth", e.to_record() | {"run_id": "r"}) == []


@pytest.mark.parametrize("change, where", [
    ({"freq_hz": "60.0"}, "freq_hz"),             # wrong type
    ({"nominal_kv": 220}, "nominal_kv"),          # not a Colombian transmission level used here
    ({"substation": "BOG1"}, "substation"),       # bad id
    ({"ts": "2026-03-04T15:00:00Z"}, "ts"),       # not Colombia local time
    ({"extra": 1}, "(root)"),                     # unknown field
])
def test_broken_readings_are_rejected(change, where):
    problems = errors("telemetry", reading() | change)
    assert problems and problems[0].startswith(where)


def test_missing_field_is_rejected():
    r = reading()
    del r["p_mw"]
    with pytest.raises(ContractError, match="p_mw"):
        check("telemetry", r)


def test_unknown_event_type_is_rejected():
    e = GridEvent("E1", "earthquake", T0, T0, None, {}).to_record() | {"run_id": "r"}
    assert errors("ground-truth", e)
