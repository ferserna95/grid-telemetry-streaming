"""The stream processor: Kafka -> windowed aggregates and alerts -> Iceberg tables and the alerts topic.

    python -m gridtelemetry.streaming.job                    # keep running, a micro-batch every 10 s
    python -m gridtelemetry.streaming.job --available-now    # process what is in Kafka, then stop

Three streaming queries, each with its own checkpoint (so a restart resumes where it stopped):

* ``raw``     every reading            -> lake.grid.telemetry_raw   (Iceberg streaming sink, exactly once)
* ``minute``  1-minute aggregates      -> lake.grid.telemetry_1min  (MERGE on the key, idempotent)
              and the alerts they fire -> lake.grid.alerts + Kafka topic ``alerts``
* ``quarter`` 15-minute aggregates     -> lake.grid.telemetry_15min (Iceberg streaming sink)
* ``labels``  injected-event labels    -> lake.grid.ground_truth (MERGE)

With ``POSTGRES_DSN`` set, 1-minute aggregates, alerts and labels are also upserted into Postgres,
the serving layer Grafana reads.

Windows are on event time with a 30 s watermark: a 1-minute window is final, and its alerts go out,
once readings 30 s past its end have arrived.
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from gridtelemetry import serving
from gridtelemetry.config import Settings
from gridtelemetry.streaming.transforms import detect, parse, parse_labels, to_kafka, window_aggregates

SPARK_VERSION = "3.5.3"
ICEBERG_VERSION = "1.6.1"
# Where the Iceberg catalog lives: "hadoop" (a local folder) or "glue" (AWS Glue Data Catalog, data in S3).
CATALOG_TYPE = os.environ.get("ICEBERG_CATALOG", "hadoop")
PACKAGES = ",".join([
    f"org.apache.spark:spark-sql-kafka-0-10_2.12:{SPARK_VERSION}",
    f"org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:{ICEBERG_VERSION}",
] + ([f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG_VERSION}"] if CATALOG_TYPE == "glue" else []))
REPO = Path(__file__).resolve().parents[3]
CATALOG = "lake"
NS = f"{CATALOG}.{os.environ.get('ICEBERG_NAMESPACE', 'grid')}"   # on Glue: the database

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
DDL["ground_truth"] = """
    run_id STRING, event_id STRING, event_type STRING, scope STRING, start_ts TIMESTAMP, end_ts TIMESTAMP,
    magnitude MAP<STRING, DOUBLE>
"""
PARTITION = {"telemetry_raw": "days(event_time)", "telemetry_1min": "days(window_start)",
             "telemetry_15min": "days(window_start)", "alerts": "days(window_start)",
             "ground_truth": "days(start_ts)"}
ISO = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"


def _serve(df: DataFrame, table: str, columns: list[str], time_columns: list[str]) -> None:
    """Copy a (small) micro-batch result to the Postgres serving layer, if one is configured."""
    if not serving.dsn():
        return
    from pyspark.sql import functions as F

    out = df.select(*[F.date_format(c, ISO).alias(c) if c in time_columns else F.col(c) for c in columns])
    serving.upsert(table, columns, (r.asDict(recursive=True) for r in out.collect()))


def build_spark(warehouse: str, master: str | None = None) -> SparkSession:
    """``warehouse``: a local folder, or with ICEBERG_CATALOG=glue an s3:// path (ICEBERG_WAREHOUSE wins)."""
    builder = (
        SparkSession.builder.appName("grid-telemetry-detector")
        .master(master or os.environ.get("SPARK_MASTER", "local[2]"))
        .config("spark.jars.packages", PACKAGES)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
    )
    if CATALOG_TYPE == "glue":
        # Tables registered in AWS Glue, files written straight to S3 (credentials from the environment).
        builder = (builder
                   .config(f"spark.sql.catalog.{CATALOG}.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
                   .config(f"spark.sql.catalog.{CATALOG}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
                   .config(f"spark.sql.catalog.{CATALOG}.warehouse", os.environ.get("ICEBERG_WAREHOUSE", warehouse)))
    else:
        builder = (builder.config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
                   .config(f"spark.sql.catalog.{CATALOG}.warehouse", warehouse))
    return (
        builder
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
            _serve(batch, "telemetry_1min", serving.MINUTE_COLUMNS, ["window_start", "window_end"])
            alerts = detect(batch).persist()
            if not alerts.isEmpty():
                _merge(alerts, "alerts", ["alert_id"])
                _serve(alerts, "alerts", serving.ALERT_COLUMNS, ["window_start", "window_end", "detected_at"])
                (to_kafka(alerts).write.format("kafka")
                 .option("kafka.bootstrap.servers", settings.bootstrap_servers)
                 .option("kafka.enable.idempotence", "true")
                 .option("topic", settings.topics.alerts).save())
            alerts.unpersist()
        finally:
            batch.unpersist()
    return write


def labels_sink(batch: DataFrame, batch_id: int) -> None:
    if batch.isEmpty():
        return
    _merge(batch.select(*batch.sparkSession.table(f"{NS}.ground_truth").columns), "ground_truth",
           ["run_id", "event_id"])
    _serve(batch, "ground_truth", serving.LABEL_COLUMNS, ["start_ts", "end_ts"])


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
    # the injected-event labels, so dashboards and the lake can put detections next to what happened
    labels_stream = parse_labels(spark.readStream.format("kafka")
                                 .option("kafka.bootstrap.servers", settings.bootstrap_servers)
                                 .option("subscribe", settings.topics.ground_truth)
                                 .option("startingOffsets", "earliest")
                                 .option("failOnDataLoss", "false").load())
    labels = trigger(labels_stream.writeStream.queryName("labels").foreachBatch(labels_sink)
                     .option("checkpointLocation", f"{checkpoints}/labels")).start()
    return [raw, minute, quarter, labels]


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
    for name in ("telemetry_raw", "telemetry_1min", "telemetry_15min", "alerts", "ground_truth"):
        print(name, spark.table(f"{NS}.{name}").count())


if __name__ == "__main__":
    main()
