"""Table names and DDL for every Iceberg table the lakehouse writes.

Format version 2 everywhere (row-level deletes). Bronze and quarantine are append-only and
partitioned by ingest day. Silver and the real-time tables are updated in place with MERGE, and
use **merge-on-read**: an update writes the new row plus a small *delete file* that marks the old
row as gone, instead of rewriting the whole data file (copy-on-write). Cheap streaming writes,
slower reads until compaction rewrites them (``maintenance.py``). See docs/adr/0013.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from lakehouse.gate import SPARK_TYPES, column_ddl

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from cdc_tools.contracts import Contract

CATALOG = "lake"
NAMESPACES = ("bronze", "silver", "rt")
QUARANTINE = f"{CATALOG}.bronze.quarantine"
DELETES = f"{CATALOG}.silver.cdc_deletes"
METRICS_1M = f"{CATALOG}.rt.order_metrics_1m"
METRICS_15M = f"{CATALOG}.rt.order_metrics_15m"
PROGRESS = f"{CATALOG}.rt.stream_progress"


def bronze(table: str) -> str:
    return f"{CATALOG}.bronze.{table}"


def silver(table: str) -> str:
    return f"{CATALOG}.silver.{table}"


APPEND_ONLY = "'format-version'='2', 'write.parquet.compression-codec'='zstd'"
MERGE_ON_READ = (
    APPEND_ONLY + ", 'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read', "
    "'write.merge.mode'='merge-on-read'"
)

BRONZE_COLUMNS = """
    kafka_topic STRING, kafka_partition INT, kafka_offset BIGINT, kafka_timestamp TIMESTAMP,
    key_schema_id INT, value_schema_id INT, key_json STRING, is_tombstone BOOLEAN, op STRING,
    before_json STRING, after_json STRING, source_json STRING,
    lsn BIGINT, tx_id BIGINT, source_ts TIMESTAMP, debezium_ts TIMESTAMP,
    ingested_at TIMESTAMP, batch_id BIGINT"""

QUARANTINE_COLUMNS = """
    kafka_topic STRING, kafka_partition INT, kafka_offset BIGINT, kafka_timestamp TIMESTAMP,
    table_name STRING, stage STRING, reasons ARRAY<STRING>, key_json STRING, op STRING,
    lsn BIGINT, after_json STRING, raw_key BINARY, raw_value BINARY,
    ingested_at TIMESTAMP, batch_id BIGINT"""

SILVER_META = {
    "_op": "STRING",
    "_lsn": "BIGINT",
    "_source_ts": "TIMESTAMP",
    "_kafka_partition": "INT",
    "_kafka_offset": "BIGINT",
    "_ingested_at": "TIMESTAMP",
    "_batch_id": "BIGINT",
}

METRICS_COLUMNS = """
    zone_id INT, window_start TIMESTAMP, window_end TIMESTAMP,
    orders_placed BIGINT, orders_delivered BIGINT, orders_cancelled BIGINT, gmv_cents BIGINT,
    delivery_minutes_sum DOUBLE, avg_delivery_minutes DOUBLE, updated_at TIMESTAMP, batch_id BIGINT"""

PROGRESS_COLUMNS = """
    query_name STRING, query_id STRING, run_id STRING, batch_id BIGINT, progress_ts TIMESTAMP,
    input_rows BIGINT, input_rows_per_second DOUBLE, processed_rows_per_second DOUBLE,
    batch_duration_ms BIGINT, watermark TIMESTAMP, state_rows BIGINT,
    rows_dropped_by_watermark BIGINT, progress_json STRING"""


def silver_ddl(contract: Contract) -> str:
    meta = ", ".join(f"{k} {v}" for k, v in SILVER_META.items())
    return (
        f"CREATE TABLE IF NOT EXISTS {silver(contract.dataset)} ({column_ddl(contract)}, {meta}) "
        f"USING iceberg TBLPROPERTIES ({MERGE_ON_READ})"
    )


def ddl_statements(contracts: list[Contract]) -> list[str]:
    stmts = [f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{ns}" for ns in NAMESPACES]
    for c in contracts:
        stmts.append(
            f"CREATE TABLE IF NOT EXISTS {bronze(c.dataset)} ({BRONZE_COLUMNS}) USING iceberg "
            f"PARTITIONED BY (days(ingested_at)) TBLPROPERTIES ({APPEND_ONLY})"
        )
        stmts.append(silver_ddl(c))
    stmts += [
        f"CREATE TABLE IF NOT EXISTS {QUARANTINE} ({QUARANTINE_COLUMNS}) USING iceberg "
        f"PARTITIONED BY (days(ingested_at)) TBLPROPERTIES ({APPEND_ONLY})",
        f"CREATE TABLE IF NOT EXISTS {DELETES} (table_name STRING, key_json STRING, lsn BIGINT, "
        f"deleted_at TIMESTAMP, batch_id BIGINT) USING iceberg TBLPROPERTIES ({APPEND_ONLY})",
        f"CREATE TABLE IF NOT EXISTS {METRICS_1M} ({METRICS_COLUMNS}) USING iceberg "
        f"TBLPROPERTIES ({MERGE_ON_READ})",
        f"CREATE TABLE IF NOT EXISTS {METRICS_15M} ({METRICS_COLUMNS}) USING iceberg "
        f"TBLPROPERTIES ({MERGE_ON_READ})",
        f"CREATE TABLE IF NOT EXISTS {PROGRESS} ({PROGRESS_COLUMNS}) USING iceberg "
        f"TBLPROPERTIES ({APPEND_ONLY})",
    ]
    return stmts


def ensure_tables(spark: SparkSession, contracts: list[Contract]) -> None:
    """Create what is missing, and add columns a newer contract version promises (additive
    schema evolution: Iceberg adds a column as a metadata-only change, no data is rewritten)."""
    for stmt in ddl_statements(contracts):
        spark.sql(stmt)
    for c in contracts:
        existing = {f.name for f in spark.table(silver(c.dataset)).schema.fields}
        for f in c.fields:
            if f.name not in existing:
                spark.sql(
                    f"ALTER TABLE {silver(c.dataset)} ADD COLUMN `{f.name}` {SPARK_TYPES[f.type]}"
                )
