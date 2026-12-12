# Spark 3.5 in local mode, with the Kafka and Iceberg connectors baked in (no download at run time).
FROM python:3.11-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PYTHONPATH=/app/src \
    PYTHONUNBUFFERED=1

RUN pip install --no-cache-dir "pyspark==3.5.3" "numpy>=1.24" "pandas>=2.0" "jsonschema>=4.18" \
        "confluent-kafka>=2.4" "pytest>=7" "psycopg[binary]>=3.1"

# fetch the connector jars once, into the image's Ivy cache
RUN python -c "from pyspark.sql import SparkSession; \
SparkSession.builder.master('local[1]').config('spark.jars.packages', \
'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1')\
.getOrCreate().stop()"

WORKDIR /app
