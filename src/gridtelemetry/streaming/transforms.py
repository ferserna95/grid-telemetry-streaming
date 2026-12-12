"""DataFrame logic of the stream processor.

Every function works on both batch and streaming DataFrames, so the same code is unit-tested on
small batches and runs unchanged on the Kafka stream.
"""

from __future__ import annotations

from functools import reduce

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from gridtelemetry import events as ev
from gridtelemetry.limits import MAX_LOADING_PCT, VOLTAGE_LIMITS_PU

TELEMETRY_SCHEMA = T.StructType([
    T.StructField("ts", T.StringType()),
    T.StructField("epoch_ms", T.LongType()),
    T.StructField("substation", T.StringType()),
    T.StructField("nominal_kv", T.DoubleType()),
    T.StructField("v_kv", T.DoubleType()),
    T.StructField("v_pu", T.DoubleType()),
    T.StructField("p_mw", T.DoubleType()),
    T.StructField("q_mvar", T.DoubleType()),
    T.StructField("i_a", T.DoubleType()),
    T.StructField("loading_pct", T.DoubleType()),
    T.StructField("freq_hz", T.DoubleType()),
    T.StructField("breaker_closed", T.BooleanType()),
    T.StructField("run_id", T.StringType()),
])

LABEL_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("start", T.StringType()),
    T.StructField("end", T.StringType()),
    T.StructField("substation", T.StringType()),
    T.StructField("magnitude", T.MapType(T.StringType(), T.DoubleType())),
    T.StructField("scope", T.StringType()),
    T.StructField("run_id", T.StringType()),
])

WATERMARK = "30 seconds"   # readings may arrive up to 30 s late (event time) and still count
SUSTAINED_S = 45           # a voltage or loading violation must last >= 45 s of a minute
BREAKER_S = 10             # breaker open for >= 10 s of a minute
# A generation trip pulls frequency below 59.75 Hz. Calibrated on the simulator over the whole XM week:
# the smallest modelled trip (250 MW at the highest inertia) bottoms out at 59.71 Hz, while reconnecting
# the largest 115 kV load never pulls it below 59.81 Hz. The threshold sits between the two.
TRIP_HZ = 59.75


def parse(kafka_df: DataFrame) -> DataFrame:
    """Kafka rows -> typed readings with an event-time column. Unparseable rows are dropped
    (the archiver already sends them to the dead-letter topic)."""
    return (
        kafka_df
        .select(
            F.from_json(F.col("value").cast("string"), TELEMETRY_SCHEMA).alias("r"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_ts"),
        )
        .where(F.col("r.substation").isNotNull() & F.col("r.epoch_ms").isNotNull()
               & F.col("r.run_id").isNotNull())
        .select("r.*", "kafka_partition", "kafka_offset", "kafka_ts")
        .withColumn("event_time", F.expr("timestamp_millis(epoch_ms)"))
    )


def parse_labels(kafka_df: DataFrame) -> DataFrame:
    """ground-truth Kafka rows -> one row per injected event."""
    return (
        kafka_df.select(F.from_json(F.col("value").cast("string"), LABEL_SCHEMA).alias("e"))
        .where(F.col("e.event_id").isNotNull() & F.col("e.run_id").isNotNull())
        .select("e.run_id", "e.event_id", "e.event_type", "e.scope",
                F.to_timestamp("e.start").alias("start_ts"), F.to_timestamp("e.end").alias("end_ts"),
                "e.magnitude")
    )


def _limit(kv: Column, which: int) -> Column:
    """CREG voltage limit for the row's nominal voltage (which=0: minimum, 1: maximum)."""
    cases = [(kv == level, lims[which]) for level, lims in VOLTAGE_LIMITS_PU.items()]
    return reduce(lambda acc, c: acc.when(c[0], F.lit(c[1])), cases[1:],
                  F.when(cases[0][0], F.lit(cases[0][1])))


def _seconds(cond: Column) -> Column:
    return F.sum(F.when(cond, 1).otherwise(0)).cast("int")


def window_aggregates(readings: DataFrame, length: str) -> DataFrame:
    """Per substation and tumbling window: statistics plus seconds spent outside each CREG limit."""
    kv = F.col("nominal_kv")
    return (
        readings
        .withWatermark("event_time", WATERMARK)
        .groupBy("run_id", "substation", "nominal_kv", F.window("event_time", length).alias("w"))
        .agg(
            F.count(F.lit(1)).cast("int").alias("samples"),
            F.min("v_pu").alias("v_pu_min"), F.avg("v_pu").alias("v_pu_avg"), F.max("v_pu").alias("v_pu_max"),
            F.avg("p_mw").alias("p_mw_avg"), F.avg("q_mvar").alias("q_mvar_avg"),
            F.max("i_a").alias("i_a_max"),
            F.avg("loading_pct").alias("loading_pct_avg"), F.max("loading_pct").alias("loading_pct_max"),
            F.min("freq_hz").alias("freq_hz_min"), F.max("freq_hz").alias("freq_hz_max"),
            _seconds(F.col("v_pu") < _limit(kv, 0)).alias("s_undervoltage"),
            _seconds(F.col("v_pu") > _limit(kv, 1)).alias("s_overvoltage"),
            _seconds(F.col("loading_pct") > MAX_LOADING_PCT).alias("s_overload"),
            _seconds(~F.col("breaker_closed")).alias("s_breaker_open"),
        )
        .select(
            "run_id", "substation", "nominal_kv",
            F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
            "samples", "v_pu_min", "v_pu_avg", "v_pu_max", "p_mw_avg", "q_mvar_avg", "i_a_max",
            "loading_pct_avg", "loading_pct_max", "freq_hz_min", "freq_hz_max",
            "s_undervoltage", "s_overvoltage", "s_overload", "s_breaker_open",
        )
    )


def _substation_rules() -> list[tuple]:
    """(alert type, seconds column, minimum seconds, observed value, threshold, rule text).
    Built on call: Spark columns need an active session."""
    kv = F.col("nominal_kv")
    return [
        (ev.UNDERVOLTAGE, "s_undervoltage", SUSTAINED_S, F.col("v_pu_min"), _limit(kv, 0),
         "voltage below the CREG minimum for >= 45 s of the minute"),
        (ev.OVERVOLTAGE, "s_overvoltage", SUSTAINED_S, F.col("v_pu_max"), _limit(kv, 1),
         "voltage above the CREG maximum for >= 45 s of the minute"),
        (ev.OVERLOAD, "s_overload", SUSTAINED_S, F.col("loading_pct_max"), F.lit(MAX_LOADING_PCT),
         "transformer loading above 100 % for >= 45 s of the minute"),
        (ev.BREAKER_OPEN, "s_breaker_open", BREAKER_S, F.col("p_mw_avg"), F.lit(0.0),
         "breaker open for >= 10 s of the minute"),
    ]


ALERT_COLUMNS = ["alert_id", "run_id", "alert_type", "scope", "window_start", "window_end",
                 "observed", "threshold", "seconds", "rule", "detected_at"]


def detect(minutes: DataFrame) -> DataFrame:
    """One-minute aggregates -> alerts. One alert per rule, scope and minute; alert_id is deterministic,
    so a replayed micro-batch produces the same ids and the sinks can drop the duplicates."""
    parts = []
    for kind, col, min_s, observed, threshold, rule in _substation_rules():
        parts.append(
            minutes.where(F.col(col) >= min_s).select(
                "run_id", F.lit(kind).alias("alert_type"), F.col("substation").alias("scope"),
                "window_start", "window_end", observed.cast("double").alias("observed"),
                threshold.cast("double").alias("threshold"), F.col(col).alias("seconds"),
                F.lit(rule).alias("rule")))
    # system-wide: frequency is common to the whole grid, so look at the lowest reading of any substation
    parts.append(
        minutes.groupBy("run_id", "window_start", "window_end")
        .agg(F.min("freq_hz_min").alias("observed"))
        .where(F.col("observed") < TRIP_HZ)
        .select("run_id", F.lit(ev.GENERATION_TRIP).alias("alert_type"), F.lit("SIN").alias("scope"),
                "window_start", "window_end", "observed", F.lit(TRIP_HZ).alias("threshold"),
                F.lit(None).cast("int").alias("seconds"),
                F.lit("frequency below 59.75 Hz: loss of generation").alias("rule")))
    alerts = reduce(DataFrame.unionByName, parts)
    key = F.concat_ws("|", "run_id", "alert_type", "scope", F.col("window_start").cast("string"))
    return (alerts
            .withColumn("alert_id", F.substring(F.sha2(key, 256), 1, 20))
            .withColumn("detected_at", F.current_timestamp())
            .select(*ALERT_COLUMNS))


def to_kafka(alerts: DataFrame) -> DataFrame:
    """Alerts as Kafka records keyed by scope (same key as ground-truth labels)."""
    return alerts.select(F.col("scope").alias("key"),
                         F.to_json(F.struct(*ALERT_COLUMNS)).alias("value"))
