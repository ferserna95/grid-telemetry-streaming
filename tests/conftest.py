import os
import shutil
import time

import pytest

# PySpark turns timestamps into Python datetimes in the process's local time zone; make that
# Colombia's, like the Spark session, so tests read the same wall-clock times the stream uses.
os.environ["TZ"] = "America/Bogota"
if hasattr(time, "tzset"):
    time.tzset()


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    pytest.importorskip("pyspark")
    if shutil.which("java") is None:
        pytest.skip("Java not available")
    from gridtelemetry.streaming.job import build_spark

    # Every test session starts the JVM with the Kafka and Iceberg connectors: jars can only be added
    # when the JVM starts, and the end-to-end test needs them even if another module started Spark first.
    s = build_spark(str(tmp_path_factory.mktemp("warehouse")), master="local[2]")
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
