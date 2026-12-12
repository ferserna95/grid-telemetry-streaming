"""Generate the Grafana dashboard JSON (provisioned from infra/grafana/provisioning/dashboards/json).

    python scripts/build_grafana_dashboard.py

Written as code so the panels, queries and CREG limits stay reviewable in one place.
"""

from __future__ import annotations

import json
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "infra/grafana/provisioning/dashboards/json/grid.json"
DS = {"type": "grafana-postgresql-datasource", "uid": "grid-postgres"}
RUN = "run_id = '$run_id'"


def run_of(alias: str) -> str:
    return f"{alias}.run_id = '$run_id'"
BLUE, ORANGE, GREY, RED = "#257de0", "#f47230", "#8e8e8e", "#d92d20"

_id = 0


def pid():
    global _id
    _id += 1
    return _id


def target(sql, fmt="time_series", ref="A"):
    return {"refId": ref, "datasource": DS, "rawQuery": True, "editorMode": "code", "format": fmt, "rawSql": sql}


def thresholds(*steps):
    return {"mode": "absolute", "steps": [{"color": c, "value": v} for v, c in steps]}


def timeseries(title, x, y, w, h, targets, unit=None, limits=(), minv=None, maxv=None, desc=""):
    """``limits``: values drawn as dashed grey lines (the CREG limits)."""
    defaults = {"custom": {"lineWidth": 2, "fillOpacity": 0, "showPoints": "never", "spanNulls": False,
                           "thresholdsStyle": {"mode": "dashed" if limits else "off"}},
                "color": {"mode": "palette-classic"}}
    if unit:
        defaults["unit"] = unit
    if limits:
        defaults["thresholds"] = thresholds((None, "transparent"), *[(v, GREY) for v in limits])
    if minv is not None:
        defaults["min"] = minv
    if maxv is not None:
        defaults["max"] = maxv
    return {"id": pid(), "type": "timeseries", "title": title, "description": desc, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": targets,
            "fieldConfig": {"defaults": defaults, "overrides": []},
            "options": {"legend": {"displayMode": "list", "placement": "bottom"},
                        "tooltip": {"mode": "multi", "sort": "none"}}}


def stat(title, x, y, w, h, sql, unit=None, desc="", decimals=None, color="text"):
    d = {"color": {"mode": "fixed", "fixedColor": color}}
    if unit:
        d["unit"] = unit
    if decimals is not None:
        d["decimals"] = decimals
    return {"id": pid(), "type": "stat", "title": title, "description": desc, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [target(sql, "table")],
            "fieldConfig": {"defaults": d, "overrides": []},
            "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                        "colorMode": "value", "graphMode": "none", "textMode": "value", "justifyMode": "center"}}


def table(title, x, y, w, h, sql, desc="", overrides=()):
    return {"id": pid(), "type": "table", "title": title, "description": desc, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [target(sql, "table")],
            "fieldConfig": {"defaults": {"custom": {"align": "auto"}}, "overrides": list(overrides)},
            "options": {"showHeader": True, "cellHeight": "sm"}}


MATCH = """a.alert_type = g.event_type AND a.scope = g.scope AND a.run_id = g.run_id
           AND a.window_start < CASE WHEN g.event_type = 'generation_trip'
                                     THEN g.start_ts + interval '5 minutes' ELSE g.end_ts END
           AND g.start_ts < a.window_end"""

panels = [
    stat("Events", 0, 0, 4, 4,
         f"SELECT count(*) FROM ground_truth g WHERE {run_of('g')} AND $__timeFilter(g.start_ts)",
         desc="Events the simulator injected (ground-truth topic) in the time range."),
    stat("Detected", 4, 0, 4, 4,
         f"""SELECT count(*) FROM ground_truth g WHERE {run_of('g')} AND $__timeFilter(g.start_ts)
             AND EXISTS (SELECT 1 FROM alerts a WHERE {MATCH})""", color=BLUE,
         desc="Injected events with at least one matching alert (same type, same scope, overlapping minute)."),
    stat("Alerts", 8, 0, 4, 4,
         f"SELECT count(*) FROM alerts WHERE {RUN} AND $__timeFilter(window_end)",
         desc="Alerts the stream processor raised (one per rule, scope and minute)."),
    stat("False alarms", 12, 0, 4, 4,
         f"""SELECT count(*) FROM alerts a WHERE {run_of('a')} AND $__timeFilter(a.window_end)
             AND NOT EXISTS (SELECT 1 FROM ground_truth g WHERE {MATCH})""", color=ORANGE,
         desc="Alerts that match no injected event. Labels of an event arrive when it starts, so this stays exact."),
    stat("Delay, median", 16, 0, 4, 4,
         f"""SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM detected_at - window_end))
             FROM alerts WHERE {RUN} AND $__timeFilter(window_end)""", unit="s", decimals=0,
         desc="From the end of a 1-minute window to the alert (watermark 30 s plus micro-batches)."),
    stat("Substations", 20, 0, 4, 4,
         f"""SELECT count(DISTINCT substation) FROM telemetry_1min
             WHERE {RUN} AND window_end > (SELECT max(window_end) FROM telemetry_1min WHERE {RUN}) - interval '2 minutes'""",
         desc="Substations with a closed minute in the last two minutes of data."),

    timeseries("System frequency, lowest and highest each minute (Hz)", 0, 4, 24, 8, [
        target(f"""SELECT window_end AS time, min(freq_hz_min) AS "lowest", max(freq_hz_max) AS "highest"
                   FROM telemetry_1min WHERE {RUN} AND $__timeFilter(window_end) GROUP BY 1 ORDER BY 1""")],
        unit="hertz", minv=59.3, maxv=60.3, limits=(59.75, 59.8, 60.2),
        desc="CREG Resolution 025/1995: 59.80-60.20 Hz in normal operation. Trip alerts fire below 59.75 Hz."),

    timeseries("Voltage by substation, per unit (minute average)", 0, 12, 12, 9, [
        target(f"""SELECT window_end AS time, substation || ' ' || nominal_kv::int || ' kV' AS metric, v_pu_avg AS value
                   FROM telemetry_1min WHERE {RUN} AND $__timeFilter(window_end) ORDER BY 1""")],
        minv=0.84, maxv=1.16, limits=(0.90, 1.05, 1.10),
        desc="CREG limits: 0.90-1.10 pu at 115/230 kV, 0.90-1.05 pu at 500 kV."),
    timeseries("Transformer loading by substation (% of rating, minute maximum)", 12, 12, 12, 9, [
        target(f"""SELECT window_end AS time, substation AS metric, loading_pct_max AS value
                   FROM telemetry_1min WHERE {RUN} AND $__timeFilter(window_end) ORDER BY 1""")],
        unit="percent", minv=0, maxv=130, limits=(100,),
        desc="CREG: no transformer overloads (loading above 100 %)."),

    table("Injected events and whether they were detected", 0, 21, 12, 10,
          f"""SELECT to_char(g.start_ts AT TIME ZONE 'America/Bogota', 'HH24:MI:SS') AS "start", g.event_type AS "event", g.scope AS "where",
                     round(extract(epoch FROM g.end_ts - g.start_ts)) AS "duration s",
                     g.magnitude::text AS "magnitude",
                     CASE WHEN EXISTS (SELECT 1 FROM alerts a WHERE {MATCH}) THEN 'detected' ELSE 'not yet / missed' END AS "status",
                     (SELECT round(extract(epoch FROM min(a.detected_at) - g.start_ts)) FROM alerts a WHERE {MATCH}) AS "first alert after, s"
              FROM ground_truth g WHERE {run_of('g')} AND $__timeFilter(g.start_ts)
              ORDER BY g.start_ts DESC""",
          desc="Ground truth from the simulator next to the stream processor's alerts."),
    table("Latest alerts", 12, 21, 12, 10,
          f"""SELECT to_char(window_start AT TIME ZONE 'America/Bogota', 'HH24:MI') AS "minute", alert_type AS "alert", scope AS "where", round(observed::numeric, 3) AS "observed",
                     threshold AS "limit", seconds AS "seconds out", rule
              FROM alerts WHERE {RUN} AND $__timeFilter(window_end) ORDER BY window_start DESC, alert_type LIMIT 200"""),
]

dashboard = {
    "uid": "grid-telemetry", "title": "Grid telemetry: Colombian substations (simulated)", "editable": False,
    "tags": ["grid", "kafka", "spark", "creg"], "timezone": "America/Bogota", "refresh": "10s",
    "time": {"from": "now-20m", "to": "now+2m"}, "schemaVersion": 39, "graphTooltip": 1,
    "templating": {"list": [{
        "name": "run_id", "label": "Run", "type": "query", "datasource": DS, "refresh": 2,
        "query": "SELECT run_id FROM telemetry_1min GROUP BY run_id ORDER BY max(window_end) DESC",
        "definition": "SELECT run_id FROM telemetry_1min GROUP BY run_id ORDER BY max(window_end) DESC",
        "includeAll": False, "multi": False, "sort": 0}]},
    "panels": panels,
}

if __name__ == "__main__":
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(dashboard, indent=2), encoding="utf-8")
    print(OUT, len(panels), "panels")
