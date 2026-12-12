from datetime import datetime, timedelta

from gridtelemetry.evaluation import matches, score

T = datetime(2026, 3, 4, 10, 0)


def m(minute):
    return T + timedelta(minutes=minute)


def event(kind, scope, start, end):
    return {"event_type": kind, "scope": scope, "start": start, "end": end}


def alert(kind, scope, minute):
    return {"alert_type": kind, "scope": scope, "window_start": m(minute), "window_end": m(minute + 1)}


def test_match_needs_same_type_scope_and_overlap():
    e = event("overload", "S03", m(2) + timedelta(seconds=30), m(5))
    assert matches(alert("overload", "S03", 2), e)
    assert not matches(alert("overload", "S03", 5), e)        # starts when the event ends
    assert not matches(alert("overload", "S04", 3), e)
    assert not matches(alert("undervoltage", "S03", 3), e)


def test_trip_is_matched_over_its_five_labelled_minutes():
    e = event("generation_trip", "SIN", m(10), m(10))
    assert matches(alert("generation_trip", "SIN", 14), e)
    assert not matches(alert("generation_trip", "SIN", 15), e)


def test_recall_precision_and_time_to_detect():
    events = [event("overload", "S03", m(2) + timedelta(seconds=30), m(6)),
              event("undervoltage", "S01", m(8), m(9)),                     # missed
              event("overload", "S05", m(30), m(40))]                      # after the horizon: not scored
    alerts = [alert("overload", "S03", 3), alert("overload", "S03", 4),
              alert("breaker_open", "S08", 12)]                              # false alarm
    s = score(events, alerts, horizon=m(20))
    assert (s["all"].events, s["all"].detected) == (2, 1)
    assert s["all"].recall == 0.5
    assert (s["all"].alerts, s["all"].true_alerts) == (3, 2)
    assert s["overload"].time_to_detect_s == [90.0]      # 10:04:00 - 10:02:30
    assert s["breaker_open"].precision == 0.0
    assert s["undervoltage"].missed[0]["scope"] == "S01"
    assert s["all"].summary()["false_alarms"] == 1


def test_alerts_after_the_horizon_are_not_counted():
    s = score([], [alert("overload", "S03", 25)], horizon=m(20))
    assert "all" not in s or s["all"].alerts == 0
