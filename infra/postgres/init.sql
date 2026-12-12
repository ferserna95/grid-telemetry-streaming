-- Serving layer for Grafana: the stream processor upserts here; Iceberg keeps the full history.
CREATE TABLE IF NOT EXISTS telemetry_1min (
    run_id          text        NOT NULL,
    substation      text        NOT NULL,
    nominal_kv      double precision,
    window_start    timestamptz NOT NULL,
    window_end      timestamptz NOT NULL,
    samples         integer,
    v_pu_min        double precision,
    v_pu_avg        double precision,
    v_pu_max        double precision,
    p_mw_avg        double precision,
    q_mvar_avg      double precision,
    i_a_max         double precision,
    loading_pct_avg double precision,
    loading_pct_max double precision,
    freq_hz_min     double precision,
    freq_hz_max     double precision,
    s_undervoltage  integer,
    s_overvoltage   integer,
    s_overload      integer,
    s_breaker_open  integer,
    PRIMARY KEY (run_id, substation, window_start)
);
CREATE INDEX IF NOT EXISTS telemetry_1min_time ON telemetry_1min (window_end);

CREATE TABLE IF NOT EXISTS alerts (
    alert_id     text PRIMARY KEY,
    run_id       text NOT NULL,
    alert_type   text NOT NULL,
    scope        text NOT NULL,
    window_start timestamptz NOT NULL,
    window_end   timestamptz NOT NULL,
    observed     double precision,
    threshold    double precision,
    seconds      integer,
    rule         text,
    detected_at  timestamptz
);
CREATE INDEX IF NOT EXISTS alerts_time ON alerts (window_end);

CREATE TABLE IF NOT EXISTS ground_truth (
    run_id      text NOT NULL,
    event_id    text NOT NULL,
    event_type  text NOT NULL,
    scope       text NOT NULL,
    start_ts    timestamptz NOT NULL,
    end_ts      timestamptz NOT NULL,
    magnitude   jsonb,
    PRIMARY KEY (run_id, event_id)
);

-- Read-only role for Grafana.
DO $$ BEGIN
    CREATE ROLE grafana LOGIN PASSWORD 'grafana';
EXCEPTION WHEN duplicate_object THEN NULL; END $$;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO grafana;
