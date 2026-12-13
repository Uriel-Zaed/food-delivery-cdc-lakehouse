"""Silver: the current state of every row, kept by MERGE INTO from the change events.

Per micro-batch and table:

1. **Typed images**: parse ``after`` (or ``before`` for a delete) with the contract's fields.
2. **Latest per key**: a batch can hold several changes of one row (placed, accepted, picked
   up...). MERGE needs at most one source row per target row, and only the last state matters:
   keep the change with the highest LSN (then Kafka offset) per primary key.
3. **No resurrections**: Debezium is at-least-once. After a Connect crash it re-sends events
   from its last committed LSN, so an old ``u`` for a row we already deleted can arrive later.
   The ``cdc_deletes`` ledger remembers the LSN of every delete; an older event is dropped.
4. **MERGE**, guarded by LSN, so applying a batch twice (Spark retried it) or an older event
   after a newer one changes nothing:

       WHEN MATCHED AND s._op = 'd' AND s._lsn > t._lsn THEN DELETE
       WHEN MATCHED AND s._op <> 'd' AND s._lsn > t._lsn THEN UPDATE ...
       WHEN NOT MATCHED AND s._op <> 'd' THEN INSERT ...

   That makes silver idempotent by construction: no batch markers needed. It also makes it
   safe to re-run a MERGE that lost a commit race with compaction (``merge_with_retry``).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from lakehouse.commitlog import merge_with_retry
from lakehouse.gate import parse_image, violations
from lakehouse.tables import SILVER_META

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame, SparkSession

    from cdc_tools.contracts import Contract

# Columns of change_rows() besides the contracted fields and SILVER_META.
CARRY = [
    "kafka_topic",
    "kafka_timestamp",
    "raw_key",
    "raw_value",
    "key_json",
    "after_json",
    "table_name",
]


def change_rows(events: DataFrame, contract: Contract) -> DataFrame:
    """Decoded, non-tombstone events of one table -> typed rows + SILVER_META + checks."""
    from pyspark.sql import functions as F

    image = F.when(F.col("op") == "d", F.col("before_json")).otherwise(F.col("after_json"))
    typed = events.withColumn("_image", image).select(
        *parse_image("_image", contract),
        F.col("op").alias("_op"),
        F.coalesce(F.col("lsn"), F.lit(0)).alias("_lsn"),
        F.timestamp_millis("source_ts_ms").alias("_source_ts"),
        F.col("kafka_partition").alias("_kafka_partition"),
        F.col("kafka_offset").alias("_kafka_offset"),
        F.col("ingested_at").alias("_ingested_at"),
        F.col("batch_id").alias("_batch_id"),
        *CARRY,
    )
    # Deletes are never gated: a GDPR erasure must go through even if the old row was odd.
    return typed.withColumn(
        "_violations",
        F.when(F.col("_op") == "d", F.array().cast("array<string>")).otherwise(
            violations(contract)
        ),
    )


def key_json(pk: list[str]) -> Column:
    from pyspark.sql import functions as F

    return F.to_json(F.struct(*[F.col(k) for k in pk]))


def latest_per_key(changes: DataFrame, pk: list[str]) -> DataFrame:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    w = Window.partitionBy(*pk).orderBy(F.col("_lsn").desc(), F.col("_kafka_offset").desc())
    return changes.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def drop_resurrections(latest: DataFrame, ledger: DataFrame, contract: Contract) -> DataFrame:
    """Drop non-delete changes older than a delete we already applied to the same key."""
    from pyspark.sql import functions as F

    deleted = (
        ledger.where(F.col("table_name") == contract.dataset)
        .groupBy("key_json")
        .agg(F.max("lsn").alias("_deleted_lsn"))
        .withColumnRenamed("key_json", "_key_json")
    )
    return (
        latest.withColumn("_key_json", key_json(contract.primary_key))
        .join(deleted, on="_key_json", how="left")
        .where(
            (F.col("_op") == "d")
            | F.col("_deleted_lsn").isNull()
            | (F.col("_lsn") > F.col("_deleted_lsn"))
        )
        .drop("_key_json", "_deleted_lsn")
    )


def silver_columns(contract: Contract) -> list[str]:
    return [f.name for f in contract.fields] + list(SILVER_META)


def merge_statement(target: str, source_view: str, contract: Contract) -> str:
    cols = [f"`{c}`" for c in silver_columns(contract)]
    on = " AND ".join(f"t.`{k}` = s.`{k}`" for k in contract.primary_key)
    sets = ", ".join(f"t.{c} = s.{c}" for c in cols)
    return (
        f"MERGE INTO {target} t USING {source_view} s ON {on} "
        "WHEN MATCHED AND s._op = 'd' AND s._lsn > t._lsn THEN DELETE "
        f"WHEN MATCHED AND s._op <> 'd' AND s._lsn > t._lsn THEN UPDATE SET {sets} "
        f"WHEN NOT MATCHED AND s._op <> 'd' THEN INSERT ({', '.join(cols)}) "
        f"VALUES ({', '.join('s.' + c for c in cols)})"
    )


def merge_changes(
    spark: SparkSession,
    valid: DataFrame,
    ledger: DataFrame,
    contract: Contract,
    target: str,
) -> DataFrame:
    """MERGE the valid changes of one batch into ``target``; returns this batch's deletes
    (as ledger rows) so the caller can record them."""
    from pyspark.sql import functions as F

    latest = drop_resurrections(latest_per_key(valid, contract.primary_key), ledger, contract)
    source = latest.select(*[F.col(f"`{c}`") for c in silver_columns(contract)]).localCheckpoint()
    view = f"silver_src_{contract.dataset}"
    source.createOrReplaceTempView(view)
    merge_with_retry(spark, merge_statement(target, view, contract))
    return source.where(F.col("_op") == "d").select(
        F.lit(contract.dataset).alias("table_name"),
        key_json(contract.primary_key).alias("key_json"),
        F.col("_lsn").alias("lsn"),
        F.col("_source_ts").alias("deleted_at"),
        F.col("_batch_id").alias("batch_id"),
    )
