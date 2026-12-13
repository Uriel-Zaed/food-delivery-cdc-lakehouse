"""Decode Debezium change events from Kafka: Confluent wire format, Avro, writer schema per id.

Every Kafka message key and value is ``0x00 | 4-byte schema id | Avro binary``. Avro binary has
no field names or types in it, so it can only be read with the exact schema it was WRITTEN with.
``cdc.app.orders-value`` has several versions (``promo_code`` arrived in v2), so one fixed schema
cannot read the whole topic. For each micro-batch we:

1. read the schema id from bytes 2-5 of every message,
2. fetch each distinct id's writer schema from the registry (cached: ids never change),
3. decode each row with ``from_avro`` and the schema of ITS id (one CASE branch per id),
4. turn ``before`` / ``after`` / ``source`` into JSON text, so rows written with different
   schema versions end up with the same columns. Bronze stores that JSON; silver parses it with
   the data contract's field list (see ``gate.py``), which is where types are pinned down.

A row that can't be decoded (wrong magic byte, unknown id, corrupt payload) gets a
``decode_error`` instead of failing the batch: the pipeline sends it to the DLQ.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame

NOT_WIRE_FORMAT = -1

# Columns of the decoded DataFrame, in order.
DECODED_COLUMNS = [
    "table_name",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "kafka_timestamp",
    "raw_key",
    "raw_value",
    "key_schema_id",
    "value_schema_id",
    "key_json",
    "is_tombstone",
    "op",
    "before_json",
    "after_json",
    "source_json",
    "lsn",
    "tx_id",
    "source_ts_ms",
    "event_ts_ms",
    "decode_error",
]


def schema_id(col: str) -> Column:
    """Schema id from the 5-byte Confluent header; -1 if the bytes aren't in that format."""
    from pyspark.sql import functions as F

    return F.expr(
        f"""CASE WHEN {col} IS NULL THEN NULL
                 WHEN length({col}) >= 5 AND substring({col}, 1, 1) = X'00'
                   THEN CAST(conv(hex(substring({col}, 2, 4)), 16, 10) AS INT)
                 ELSE {NOT_WIRE_FORMAT} END"""
    )


def _avro(col: str, schema_json: str) -> Column:
    from pyspark.sql import functions as F
    from pyspark.sql.avro.functions import from_avro

    # PERMISSIVE: a corrupt payload becomes null instead of killing the whole batch.
    return from_avro(F.expr(f"substring({col}, 6)"), schema_json, {"mode": "PERMISSIVE"})


def _envelope_struct(env: Column) -> Column:
    """The parts of a Debezium envelope we keep, with the same types whatever the schema version."""
    from pyspark.sql import functions as F

    return F.struct(
        env["op"].alias("op"),
        F.to_json(env["before"]).alias("before_json"),
        F.to_json(env["after"]).alias("after_json"),
        F.to_json(env["source"]).alias("source_json"),
        env["source"]["lsn"].cast("bigint").alias("lsn"),
        env["source"]["txId"].cast("bigint").alias("tx_id"),
        env["source"]["ts_ms"].cast("bigint").alias("source_ts_ms"),
        env["ts_ms"].cast("bigint").alias("event_ts_ms"),
    )


def _by_schema_id(bytes_col: str, id_col: str, schemas: Mapping[int, str], build) -> Column:
    """CASE id WHEN 1 THEN build(decode with schema 1) WHEN 2 THEN ... ELSE null END."""
    from pyspark.sql import functions as F

    out = None
    for sid, schema_json in sorted(schemas.items()):
        branch = build(_avro(bytes_col, schema_json))
        out = (F.when if out is None else out.when)(F.col(id_col) == sid, branch)
    return out if out is not None else F.lit(None)


def decode_cdc(
    raw: DataFrame, value_schemas: Mapping[int, str], key_schemas: Mapping[int, str]
) -> DataFrame:
    """Kafka rows (key, value, topic, partition, offset, timestamp) -> DECODED_COLUMNS.

    ``value_schemas`` / ``key_schemas`` map every schema id present in this batch that the
    registry knows to its writer schema. Ids missing from them become decode errors.
    """
    from pyspark.sql import functions as F

    df = raw.select(
        F.regexp_extract("topic", r"([^.]+)$", 1).alias("table_name"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").alias("raw_key"),
        F.col("value").alias("raw_value"),
        schema_id("key").alias("key_schema_id"),
        schema_id("value").alias("value_schema_id"),
    )
    env = _by_schema_id("raw_value", "value_schema_id", value_schemas, _envelope_struct)
    key = _by_schema_id("raw_key", "key_schema_id", key_schemas, F.to_json)
    df = df.withColumn("_env", env).withColumn("key_json", key)
    is_tombstone = F.col("raw_value").isNull()
    error = (
        F.when(F.col("raw_key").isNull(), F.lit("message has no key"))
        .when(
            F.col("key_schema_id") == NOT_WIRE_FORMAT, F.lit("key is not in Confluent wire format")
        )
        .when(
            F.col("key_json").isNull(),
            F.concat(
                F.lit("cannot decode key with schema id "), F.col("key_schema_id").cast("string")
            ),
        )
        .when(is_tombstone, F.lit(None))
        .when(
            F.col("value_schema_id") == NOT_WIRE_FORMAT,
            F.lit("value is not in Confluent wire format"),
        )
        .when(
            F.col("_env").isNull() | F.col("_env.op").isNull(),
            F.concat(
                F.lit("cannot decode value with schema id "),
                F.col("value_schema_id").cast("string"),
            ),
        )
    )
    return df.select(
        "table_name",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "raw_key",
        "raw_value",
        "key_schema_id",
        "value_schema_id",
        "key_json",
        is_tombstone.alias("is_tombstone"),
        F.col("_env.op").alias("op"),
        F.col("_env.before_json").alias("before_json"),
        F.col("_env.after_json").alias("after_json"),
        F.col("_env.source_json").alias("source_json"),
        F.col("_env.lsn").alias("lsn"),
        F.col("_env.tx_id").alias("tx_id"),
        F.col("_env.source_ts_ms").alias("source_ts_ms"),
        F.col("_env.event_ts_ms").alias("event_ts_ms"),
        error.alias("decode_error"),
    )
