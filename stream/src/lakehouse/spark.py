"""SparkSession wiring: the Iceberg REST catalog, S3FileIO on MinIO, and S3A for checkpoints."""

from __future__ import annotations

from typing import TYPE_CHECKING

from lakehouse.settings import LakeSettings

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def spark_conf(s: LakeSettings) -> dict[str, str]:
    cat = f"spark.sql.catalog.{s.catalog_name}"
    host = s.s3_endpoint
    return {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        cat: "org.apache.iceberg.spark.SparkCatalog",
        f"{cat}.type": "rest",
        f"{cat}.uri": s.catalog_uri,
        f"{cat}.warehouse": s.warehouse,
        f"{cat}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        f"{cat}.s3.endpoint": host,
        f"{cat}.s3.path-style-access": "true",
        f"{cat}.s3.access-key-id": s.s3_access_key,
        f"{cat}.s3.secret-access-key": s.s3_secret_key,
        f"{cat}.client.region": s.s3_region,
        # Always load the latest table metadata: other jobs (maintenance) commit too.
        f"{cat}.cache-enabled": "false",
        "spark.sql.defaultCatalog": s.catalog_name,
        # Checkpoints go through Hadoop's S3A connector (a different client than Iceberg's).
        "spark.hadoop.fs.s3a.endpoint": host,
        "spark.hadoop.fs.s3a.endpoint.region": s.s3_region,
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.access.key": s.s3_access_key,
        "spark.hadoop.fs.s3a.secret.key": s.s3_secret_key,
        "spark.hadoop.fs.s3a.connection.ssl.enabled": str(host.startswith("https")).lower(),
        # Small data, two cores: a handful of shuffle partitions, not the default 200.
        "spark.sql.shuffle.partitions": "4",
        "spark.sql.session.timeZone": "UTC",
        # Streaming state (dedupe, windows) in RocksDB off the JVM heap, not in the heap.
        "spark.sql.streaming.stateStore.providerClass": (
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
        ),
        # ...and capped, so the container's memory stays predictable.
        "spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage": "true",
        "spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB": "128",
        "spark.ui.showConsoleProgress": "false",
    }


def build_session(s: LakeSettings, app_name: str) -> SparkSession:
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName(app_name)
    for k, v in spark_conf(s).items():
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
