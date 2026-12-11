import os
import shutil
import time

import pytest

# PySpark turns timestamps into Python datetimes in the process's local time zone; make that
# Colombia's, like the Spark session, so tests read the same wall-clock times the stream uses.
os.environ["TZ"] = "America/Bogota"
if hasattr(time, "tzset"):
    time.tzset()


@pytest.fixture(scope="session")
def spark():
    pyspark = pytest.importorskip("pyspark")  # noqa: F841
    if shutil.which("java") is None:
        pytest.skip("Java not available")
    from pyspark.sql import SparkSession

    s = (SparkSession.builder.master("local[2]").appName("tests")
         .config("spark.sql.session.timeZone", "America/Bogota")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
