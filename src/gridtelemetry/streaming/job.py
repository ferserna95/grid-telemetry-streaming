"""The stream processor: Kafka -> windowed aggregates and alerts -> Iceberg tables and the alerts topic.

    python -m gridtelemetry.streaming.job                    # keep running, a micro-batch every 10 s
    python -m gridtelemetry.streaming.job --available-now    # process what is in Kafka, then stop

Three streaming queries, each with its own checkpoint (so a restart resumes where it stopped):

* ``raw``     every reading            -> lake.grid.telemetry_raw   (Iceberg streaming sink, exactly once)
* ``minute``  1-minute aggregates      -> lake.grid.telemetry_1min  (MERGE on the key, idempotent)
              and the alerts they fire -> lake.grid.alerts + Kafka topic ``alerts``
* ``quarter`` 15-minute aggregates     -> lake.grid.telemetry_15min (Iceberg streaming sink)

Windows are on event time with a 30 s watermark: a 1-minute window is final, and its alerts go out,
once readings 30 s past its end have arrived.
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from gridtelemetry.config import Settings
from gridtelemetry.streaming.transforms import detect, parse, to_kafka, window_aggregates

SPARK_VERSION = "3.5.3"
PACKAGES = ",".join([
    f"org.apache.spark:spark-sql-kafka-0-10_2.12:{SPARK_VERSION}",
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1",
])
REPO = Path(__file__).resolve().parents[3]
CATALOG = "lake"
NS = f"{CATALOG}.grid"

DDL = {
    "telemetry_raw": """
        run_id STRING, substation STRING, nominal_kv DOUBLE, ts STRING, epoch_ms BIGINT,
        event_time TIMESTAMP, v_kv DOUBLE, v_pu DOUBLE, p_mw DOUBLE, q_mvar DOUBLE, i_a DOUBLE,
        loading_pct DOUBLE, freq_hz DOUBLE, breaker_closed BOOLEAN,
        kafka_partition INT, kafka_offset BIGINT, kafka_ts TIMESTAMP
    """,
    "telemetry_1min": None,   # same columns as telemetry_15min
    "telemetry_15min": """
        run_id STRING, substation STRING, nominal_kv DOUBLE, window_start TIMESTAMP, window_end TIMESTAMP,
        samples INT, v_pu_min DOUBLE, v_pu_avg DOUBLE, v_pu_max DOUBLE, p_mw_avg DOUBLE, q_mvar_avg DOUBLE,
        i_a_max DOUBLE, loading_pct_avg DOUBLE, loading_pct_max DOUBLE, freq_hz_min DOUBLE, freq_hz_max DOUBLE,
        s_undervoltage INT, s_overvoltage INT, s_overload INT, s_breaker_open INT
    """,
    "alerts": """
        alert_id STRING, run_id STRING, alert_type STRING, scope STRING, window_start TIMESTAMP,
        window_end TIMESTAMP, observed DOUBLE, threshold DOUBLE, seconds INT, rule STRING,
        detected_at TIMESTAMP
    """,
}
DDL["telemetry_1min"] = DDL["telemetry_15min"]
PARTITION = {"telemetry_raw": "days(event_time)", "telemetry_1min": "days(window_start)",
             "telemetry_15min": "days(window_start)", "alerts": "days(window_start)"}


def build_spark(warehouse: str, master: str | None = None) -> SparkSession:
    return (
        SparkSession.builder.appName("grid-telemetry-detector")
        .master(master or os.environ.get("SPARK_MASTER", "local[2]"))
        .config("spark.jars.packages", PACKAGES)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", warehouse)
        # foreachBatch runs on a cloned session; with the catalog cache on (30 s), the main session
        # keeps reading the table version it loaded before the MERGE commits.
        .config(f"spark.sql.catalog.{CATALOG}.cache-enabled", "false")
        .config("spark.sql.session.timeZone", "America/Bogota")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "768m"))
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def create_tables(spark: SparkSession) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NS}")
    for name, cols in DDL.items():
        spark.sql(f"CREATE TABLE IF NOT EXISTS {NS}.{name} ({cols}) USING iceberg "
                  f"PARTITIONED BY ({PARTITION[name]})")


def _merge(df: DataFrame, table: str, keys: list[str]) -> None:
    view = f"src_{table}"
    df.createOrReplaceTempView(view)
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    df.sparkSession.sql(f"MERGE INTO {NS}.{table} t USING {view} s ON {on} WHEN NOT MATCHED THEN INSERT *")


def minute_sink(settings: Settings):
    def write(batch: DataFrame, batch_id: int) -> None:
        batch.persist()
        try:
            if batch.isEmpty():
                return
            _merge(batch.select(*batch.sparkSession.table(f"{NS}.telemetry_1min").columns),
                   "telemetry_1min", ["run_id", "substation", "window_start"])
            alerts = detect(batch).persist()
            if not alerts.isEmpty():
                _merge(alerts, "alerts", ["alert_id"])
                (to_kafka(alerts).write.format("kafka")
                 .option("kafka.bootstrap.servers", settings.bootstrap_servers)
                 .option("kafka.enable.idempotence", "true")
                 .option("topic", settings.topics.alerts).save())
            alerts.unpersist()
        finally:
            batch.unpersist()
    return write


def start(spark: SparkSession, checkpoints: str, settings: Settings | None = None,
          available_now: bool = False, interval: str = "10 seconds", max_offsets: int | None = None,
          starting_offsets: str = "earliest"):
    settings = settings or Settings.from_env()
    create_tables(spark)

    def readings() -> DataFrame:
        reader = (spark.readStream.format("kafka")
                  .option("kafka.bootstrap.servers", settings.bootstrap_servers)
                  .option("subscribe", settings.topics.telemetry)
                  .option("startingOffsets", starting_offsets)
                  .option("failOnDataLoss", "false"))
        # No per-batch cap by default. When catching up, a cap is split between partitions by backlog,
        # not by event time: one partition can run minutes ahead, push the watermark forward, and make
        # the others' windows "late", so Spark drops them. Reading the backlog in one batch avoids that.
        if max_offsets:
            reader = reader.option("maxOffsetsPerTrigger", max_offsets)
        return parse(reader.load())

    def trigger(w):
        return w.trigger(availableNow=True) if available_now else w.trigger(processingTime=interval)

    def as_table(df: DataFrame, table: str) -> DataFrame:
        """Columns in the table's order (Iceberg's streaming sink matches them by position)."""
        return df.select(*spark.table(f"{NS}.{table}").columns)

    raw = trigger(as_table(readings(), "telemetry_raw").writeStream.queryName("raw").format("iceberg").outputMode("append")
                  .option("checkpointLocation", f"{checkpoints}/raw")).toTable(f"{NS}.telemetry_raw")
    minute = trigger(window_aggregates(readings(), "1 minute").writeStream.queryName("minute")
                     .outputMode("append").foreachBatch(minute_sink(settings))
                     .option("checkpointLocation", f"{checkpoints}/minute")).start()
    quarter = trigger(as_table(window_aggregates(readings(), "15 minutes"), "telemetry_15min")
                      .writeStream.queryName("quarter")
                      .format("iceberg").outputMode("append")
                      .option("checkpointLocation", f"{checkpoints}/quarter")).toTable(f"{NS}.telemetry_15min")
    return [raw, minute, quarter]


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--warehouse", default=str(REPO / "data" / "warehouse"))
    ap.add_argument("--checkpoints", default=str(REPO / "data" / "checkpoints"))
    ap.add_argument("--available-now", action="store_true", help="process what is in Kafka, then stop")
    ap.add_argument("--interval", default="10 seconds")
    a = ap.parse_args()
    spark = build_spark(a.warehouse)
    spark.sparkContext.setLogLevel("WARN")
    queries = start(spark, a.checkpoints, available_now=a.available_now, interval=a.interval)
    for q in queries:
        q.awaitTermination()
    for name in ("telemetry_raw", "telemetry_1min", "telemetry_15min", "alerts"):
        print(name, spark.table(f"{NS}.{name}").count())


if __name__ == "__main__":
    main()
