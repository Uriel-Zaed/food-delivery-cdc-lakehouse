"""The streaming app: one Spark driver, three streaming queries.

* ``cdc``          Kafka ``cdc.app.*`` -> bronze, quarantine + DLQ, silver (``pipeline.py``)
* ``metrics_1m``   bronze.orders -> rt.order_metrics_1m   (1-minute tumbling windows)
* ``metrics_15m``  bronze.orders -> rt.order_metrics_15m  (15-minute windows, 5-minute slide)

Each query has its own checkpoint on MinIO (``s3a://checkpoints/lakehouse/<query>``): the Kafka
offsets or Iceberg snapshot it has read up to, a commit log of finished batches, and the window
state. Restarting with the same checkpoint continues exactly where it stopped.

The main thread copies every query's progress (rows in, batch duration, watermark, rows dropped
as too late) into ``rt.stream_progress``.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from datetime import datetime
from typing import TYPE_CHECKING

from cdc_tools.contracts import Contract, load_contracts
from cdc_tools.settings import CdcSettings
from lakehouse import tables
from lakehouse.commitlog import IdempotentWriter
from lakehouse.metrics import order_events, upsert_metrics, zone_metrics
from lakehouse.pipeline import CdcContext, process_cdc_batch
from lakehouse.registry import SchemaCache
from lakehouse.settings import LakeSettings
from lakehouse.spark import build_session

if TYPE_CHECKING:
    from pyspark.sql import SparkSession
    from pyspark.sql.streaming import StreamingQuery

log = logging.getLogger(__name__)


def start_cdc_query(
    spark: SparkSession, s: LakeSettings, cdc: CdcSettings, contracts: dict[str, Contract]
) -> StreamingQuery:
    # foreachBatch runs in this Python process, so the function can wait for the query id
    # (known only after start()) and use it as the writer id for idempotent appends.
    holder: dict[str, CdcContext] = {}
    ready = threading.Event()

    def on_batch(df, batch_id: int) -> None:
        if not ready.wait(120):
            raise RuntimeError("query id not available")
        process_cdc_batch(df, batch_id, holder["ctx"])

    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cdc.bootstrap_servers)
        .option("subscribePattern", rf"{cdc.topic_prefix}\.app\..*")
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", s.max_offsets_per_trigger)
        # failOnDataLoss stays true: if Kafka retention deleted events we never read, stop
        # loudly instead of silently skipping them.
        .load()
    )
    query = (
        source.writeStream.queryName("cdc")
        .foreachBatch(on_batch)
        .option("checkpointLocation", f"{s.checkpoint_root}/cdc")
        .trigger(processingTime=f"{s.trigger_seconds} seconds")
        .start()
    )
    holder["ctx"] = CdcContext(
        contracts=contracts,
        schemas=SchemaCache(cdc.schema_registry_url),
        writer=IdempotentWriter(spark, query.id),
        bootstrap_servers=cdc.bootstrap_servers,
    )
    ready.set()
    return query


def start_metrics_query(
    spark: SparkSession,
    s: LakeSettings,
    contract: Contract,
    name: str,
    target: str,
    window: str,
    slide: str | None,
) -> StreamingQuery:
    bronze_orders = (
        spark.readStream.format("iceberg")
        # Compaction commits "replace" snapshots: no new data, skip them.
        .option("streaming-skip-overwrite-snapshots", "true")
        .option("streaming-skip-delete-snapshots", "true")
        .load(tables.bronze("orders"))
    )
    restaurants = spark.table(tables.silver("restaurants"))
    agg = zone_metrics(
        order_events(bronze_orders, contract), restaurants, s.watermark_minutes, window, slide
    )
    return (
        agg.writeStream.queryName(name)
        .outputMode("update")
        .foreachBatch(lambda df, bid: upsert_metrics(df.sparkSession, df, bid, target))
        .option("checkpointLocation", f"{s.checkpoint_root}/{name}")
        .trigger(processingTime=f"{s.metrics_trigger_seconds} seconds")
        .start()
    )


def _ts(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value.replace("Z", "+00:00")) if value else None


def progress_rows(query: StreamingQuery, after_batch: int) -> list[dict]:
    rows = []
    for p in query.recentProgress:
        if p.batchId <= after_batch:
            continue
        ops = p.stateOperators or []
        wm = (p.eventTime or {}).get("watermark")
        rows.append(
            {
                "query_name": p.name,
                "query_id": str(p.id),
                "run_id": str(p.runId),
                "batch_id": p.batchId,
                "progress_ts": _ts(p.timestamp),
                "input_rows": p.numInputRows,
                "input_rows_per_second": float(p.inputRowsPerSecond or 0),
                "processed_rows_per_second": float(p.processedRowsPerSecond or 0),
                "batch_duration_ms": p.batchDuration,
                "watermark": _ts(wm),
                "state_rows": sum(o.numRowsTotal for o in ops),
                "rows_dropped_by_watermark": sum(o.numRowsDroppedByWatermark for o in ops),
                "progress_json": p.json,
            }
        )
    return rows


def record_progress(spark: SparkSession, queries: list[StreamingQuery], seen: dict) -> None:
    rows = []
    for q in queries:
        new = progress_rows(q, seen.get(q.id, -1))
        if new:
            seen[q.id] = max(r["batch_id"] for r in new)
            rows += new
    if not rows:
        return
    for r in rows:
        if r["input_rows"] or r["rows_dropped_by_watermark"]:
            log.info(
                "progress %s",
                json.dumps(
                    {
                        k: r[k]
                        for k in (
                            "query_name",
                            "batch_id",
                            "input_rows",
                            "batch_duration_ms",
                            "watermark",
                            "rows_dropped_by_watermark",
                        )
                    },
                    default=str,
                ),
            )
    spark.createDataFrame(rows, schema=tables.PROGRESS_COLUMNS).writeTo(tables.PROGRESS).append()


def run(s: LakeSettings | None = None) -> None:
    s = s or LakeSettings()
    cdc = CdcSettings()
    contracts = {c.dataset: c for c in load_contracts(cdc.contracts_dir)}
    spark = build_session(s, "fd-lakehouse")
    tables.ensure_tables(spark, list(contracts.values()))

    queries = [start_cdc_query(spark, s, cdc, contracts)]
    for name, target, window, slide in (
        ("metrics_1m", tables.METRICS_1M, "1 minute", None),
        ("metrics_15m", tables.METRICS_15M, "15 minutes", "5 minutes"),
    ):
        queries.append(
            start_metrics_query(spark, s, contracts["orders"], name, target, window, slide)
        )
    log.info("started queries: %s", [q.name for q in queries])

    seen: dict = {}
    while True:
        for q in queries:
            if not q.isActive:
                err = q.exception()
                raise SystemExit(f"query {q.name} stopped: {err}")
        try:
            record_progress(spark, queries, seen)
        except Exception:  # observability must never take the pipeline down
            log.exception("could not record progress")
        time.sleep(15)
