"""A local SparkSession for the Spark unit tests: local[1], an Iceberg Hadoop catalog on disk.

The catalog is called ``lake`` like the real one, so production code runs unchanged; only the
storage differs (a temp directory instead of MinIO + the REST catalog). The two jars the tests
need are fetched once from stream/jars.lock (sha256 verified) into ~/.cache.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
JAR_CACHE = Path(os.environ.get("LAKE_TEST_JARS", Path.home() / ".cache" / "fd-lakehouse" / "jars"))
TEST_JARS = "iceberg-spark-runtime|spark-avro"


def _jars() -> list[str]:
    subprocess.run(
        [str(ROOT / "stream" / "fetch_jars.sh"), str(JAR_CACHE), TEST_JARS],
        check=True,
        capture_output=True,
    )
    return sorted(
        str(p) for p in JAR_CACHE.glob("*.jar") if any(n in p.name for n in TEST_JARS.split("|"))
    )


@pytest.fixture(scope="session")
def spark(tmp_path_factory) -> Iterator:
    pytest.importorskip("pyspark")
    if shutil.which("java") is None and not os.environ.get("JAVA_HOME"):
        pytest.skip("Spark unit tests need Java 17+")
    from pyspark.sql import SparkSession

    # PySpark turns timestamps into naive datetimes in the *process* time zone: make it UTC.
    os.environ["TZ"] = "UTC"
    time.tzset()
    warehouse = tmp_path_factory.mktemp("warehouse")
    os.environ["PYSPARK_SUBMIT_ARGS"] = (
        f"--master local[1] --driver-memory 1g --jars {','.join(_jars())} pyspark-shell"
    )
    session = (
        SparkSession.builder.appName("lakehouse-unit-tests")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "hadoop")
        .config("spark.sql.catalog.lake.warehouse", f"file://{warehouse}")
        .config("spark.sql.catalog.lake.cache-enabled", "false")
        .config("spark.sql.defaultCatalog", "lake")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def contracts() -> dict:
    from cdc_tools.contracts import load_contracts

    return {c.dataset: c for c in load_contracts(ROOT / "contracts")}
