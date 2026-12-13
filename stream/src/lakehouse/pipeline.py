"""One micro-batch of the CDC stream: Kafka -> bronze -> contract gate -> DLQ/quarantine -> silver.

Order inside a batch, and why:

1. **decode** every message with its writer schema (``decode.py``).
2. **bronze**: append every decodable event, valid or not, as it arrived. Bronze is the raw
   record and can be replayed later, for example after a contract rule is fixed.
3. **gate**: check each change against its contract (``gate.py``).
4. **DLQ, then quarantine**: undecodable or invalid events go to the ``dlq.<table>`` topic (the
   original bytes plus a reason header, so they can be re-sent after a fix) and to the
   ``bronze.quarantine`` table (queryable with SQL). The DLQ goes first: if we crash between
   the two, the batch reruns and the DLQ may get a duplicate (at-least-once, like Kafka itself),
   while the quarantine append is exactly-once (``commitlog.py``).
5. **silver**: MERGE the valid changes (``silver.py``) and record deletes in the ledger.

If anything raises, the batch fails, the query stops, and the restart replays the same offsets.
Each step is idempotent, so the replay converges to the same tables.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from lakehouse import tables
from lakehouse.commitlog import IdempotentWriter
from lakehouse.decode import decode_cdc, schema_id
from lakehouse.registry import SchemaCache
from lakehouse.silver import CARRY, change_rows, merge_changes

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

    from cdc_tools.contracts import Contract

log = logging.getLogger(__name__)


@dataclass
class CdcContext:
    contracts: dict[str, Contract]
    schemas: SchemaCache
    writer: IdempotentWriter
    bootstrap_servers: str
    # How quarantined rows reach the DLQ topics (tests swap in a fake).
    dlq: Callable[[DataFrame], None] | None = None
    stats: dict = field(default_factory=dict)

    def send_to_dlq(self, quarantined: DataFrame) -> None:
        if self.dlq is not None:
            self.dlq(quarantined)
        else:
            send_to_dlq(quarantined, self.bootstrap_servers)


def bronze_rows(decoded: DataFrame) -> DataFrame:
    from pyspark.sql import functions as F

    return decoded.select(
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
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
        F.timestamp_millis("source_ts_ms").alias("source_ts"),
        F.timestamp_millis("event_ts_ms").alias("debezium_ts"),
        "ingested_at",
        "batch_id",
    )


def decode_quarantine(decoded: DataFrame) -> DataFrame:
    from pyspark.sql import functions as F

    return decoded.where(F.col("decode_error").isNotNull()).select(
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "table_name",
        F.lit("decode").alias("stage"),
        F.array("decode_error").alias("reasons"),
        "key_json",
        "op",
        "lsn",
        "after_json",
        "raw_key",
        "raw_value",
        "ingested_at",
        "batch_id",
    )


def contract_quarantine(changes: DataFrame) -> DataFrame:
    from pyspark.sql import functions as F

    return changes.where(F.size("_violations") > 0).select(
        "kafka_topic",
        F.col("_kafka_partition").alias("kafka_partition"),
        F.col("_kafka_offset").alias("kafka_offset"),
        "kafka_timestamp",
        "table_name",
        F.lit("contract").alias("stage"),
        F.col("_violations").alias("reasons"),
        "key_json",
        F.col("_op").alias("op"),
        F.col("_lsn").alias("lsn"),
        "after_json",
        "raw_key",
        "raw_value",
        F.col("_ingested_at").alias("ingested_at"),
        F.col("_batch_id").alias("batch_id"),
    )


def send_to_dlq(quarantined: DataFrame, bootstrap_servers: str) -> None:
    """Original key/value bytes to ``dlq.<table>``, with the reason and origin as headers."""
    from pyspark.sql import functions as F

    def header(name: str, value) -> object:
        return F.struct(F.lit(name).alias("key"), value.cast("binary").alias("value"))

    (
        quarantined.select(
            F.concat(F.lit("dlq."), F.col("table_name")).alias("topic"),
            F.col("raw_key").alias("key"),
            F.col("raw_value").alias("value"),
            F.array(
                header("dlq.stage", F.col("stage")),
                header("dlq.reasons", F.array_join("reasons", "; ")),
                header(
                    "dlq.source",
                    F.format_string("%s/%d/%d", "kafka_topic", "kafka_partition", "kafka_offset"),
                ),
            ).alias("headers"),
        )
        .write.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .save()
    )


def process_cdc_batch(batch: DataFrame, batch_id: int, ctx: CdcContext) -> dict:
    from pyspark.sql import functions as F

    started = time.monotonic()
    spark = batch.sparkSession

    def step(name: str) -> None:
        # Shows up as the job description in the Spark UI (Jobs tab, SQL tab).
        spark.sparkContext.setJobDescription(f"cdc batch {batch_id}: {name}")

    step("decode")
    raw = batch.persist()
    try:
        ids = (
            raw.select(schema_id("key").alias("k"), schema_id("value").alias("v"))
            .distinct()
            .collect()
        )
        if not ids:
            return {}
        value_schemas = ctx.schemas.resolve({r["v"] for r in ids if r["v"] is not None})
        key_schemas = ctx.schemas.resolve({r["k"] for r in ids if r["k"] is not None})

        contracted = list(ctx.contracts)
        decoded = (
            decode_cdc(raw, value_schemas, key_schemas)
            .withColumn(
                "decode_error",
                F.when(
                    F.col("decode_error").isNull() & ~F.col("table_name").isin(contracted),
                    F.lit("no data contract for this topic"),
                ).otherwise(F.col("decode_error")),
            )
            .withColumn("ingested_at", F.lit(datetime.now(UTC)).cast("timestamp"))
            .withColumn("batch_id", F.lit(batch_id).cast("bigint"))
            .persist()
        )
        counts = {
            (r["table_name"], r["op"], r["ok"]): r["n"]
            for r in decoded.groupBy("table_name", "op", F.col("decode_error").isNull().alias("ok"))
            .count()
            .withColumnRenamed("count", "n")
            .collect()
        }
        present = sorted({t for (t, _, ok) in counts if ok})
        good = decoded.where(F.col("decode_error").isNull())

        # 1-2. bronze: every decodable event, tombstones included
        for t in present:
            step(f"bronze append {t}")
            ctx.writer.append(
                bronze_rows(good.where(F.col("table_name") == t)), tables.bronze(t), batch_id
            )

        # 3. gate
        step("contract gate")
        changes = {}
        for t in present:
            ev = good.where((F.col("table_name") == t) & ~F.col("is_tombstone"))
            changes[t] = change_rows(ev, ctx.contracts[t]).persist()
        quarantined = decode_quarantine(decoded)
        for t in present:
            quarantined = quarantined.unionByName(contract_quarantine(changes[t]))
        quarantined = quarantined.persist()
        reasons = {
            (r["table_name"], r["reason"]): r["n"]
            for r in quarantined.select("table_name", F.explode("reasons").alias("reason"))
            .groupBy("table_name", "reason")
            .count()
            .withColumnRenamed("count", "n")
            .collect()
        }

        # 4. DLQ, then quarantine
        if reasons:
            step("dlq + quarantine")
            if ctx.writer.last_batch(tables.QUARANTINE) < batch_id:
                ctx.send_to_dlq(quarantined)
            ctx.writer.append(quarantined, tables.QUARANTINE, batch_id)

        # 5. silver
        ledger = spark.table(tables.DELETES)
        merged, deletes = [], None
        for t in present:
            valid = changes[t].where(F.size("_violations") == 0).drop("_violations", *CARRY)
            if valid.isEmpty():
                continue
            step(f"silver merge {t}")
            d = merge_changes(spark, valid, ledger, ctx.contracts[t], tables.silver(t))
            deletes = d if deletes is None else deletes.unionByName(d)
            merged.append(t)
        # One ledger append per batch (the idempotent writer allows one snapshot per batch).
        if deletes is not None and not deletes.isEmpty():
            step("delete ledger")
            ctx.writer.append(deletes, tables.DELETES, batch_id)
        for df in [*changes.values(), quarantined]:
            df.unpersist()
        decoded.unpersist()

        stats = {
            "batch_id": batch_id,
            "seconds": round(time.monotonic() - started, 1),
            "events": {
                t: {
                    op or "tombstone": n
                    for (tt, op, ok), n in sorted(counts.items(), key=str)
                    if tt == t and ok
                }
                for t in present
            },
            "quarantined": {f"{t}:{r}": n for (t, r), n in sorted(reasons.items())},
            "silver_merged": merged,
        }
        log.info("cdc batch %s", json.dumps(stats))
        ctx.stats = stats
        return stats
    finally:
        raw.unpersist()
        spark.sparkContext.setJobDescription(None)
