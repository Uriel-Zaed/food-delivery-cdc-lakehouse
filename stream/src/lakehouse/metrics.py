"""Real-time order metrics per zone, in EVENT time, with a watermark.

Source: ``bronze.orders`` read as a stream (Iceberg emits each new append snapshot as input).
Bronze already holds decoded JSON, so this query doesn't care about Avro schema versions.

1. **Order events**: an insert is ``placed``; an update that changes ``status`` is that status
   (accepted, picked_up, delivered, cancelled). Event time is the business timestamp of that
   step (``placed_at``, ``delivered_at``...), not when the row reached Kafka or Spark.
2. **Watermark** (10 minutes): Spark tracks the max event time seen and assumes nothing older
   than ``max - 10 min`` will still arrive. Windows that end before the watermark are final and
   their state is dropped. A row older than the watermark is *too late*: Spark drops it and
   counts it in ``numRowsDroppedByWatermark``, which the app copies to ``rt.stream_progress``
   so late data is measured, never silently lost.
3. **Dedupe** within the watermark on (order_id, event): Debezium may deliver an event twice.
4. **Windows** per zone: 1-minute tumbling and 15-minute windows sliding every 5 minutes.
5. **Output mode update** + ``foreachBatch`` MERGE: every trigger upserts the windows that
   changed, so a dashboard sees counts grow in real time; a window stops changing once the
   watermark passes its end. Upserting absolute values makes a replayed batch harmless.

The zone comes from ``silver.restaurants`` (a stream-static join, re-read every micro-batch).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from lakehouse.commitlog import merge_with_retry
from lakehouse.gate import parse_image

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

    from cdc_tools.contracts import Contract

STEP_TIME = {
    "placed": "placed_at",
    "accepted": "accepted_at",
    "picked_up": "picked_up_at",
    "delivered": "delivered_at",
    "cancelled": "cancelled_at",
}


def order_events(bronze_orders: DataFrame, contract: Contract) -> DataFrame:
    """bronze.orders rows -> one row per lifecycle step: order_id, restaurant_id, event,
    event_time, subtotal_cents, delivery_minutes."""
    from pyspark.sql import functions as F

    typed = bronze_orders.where(F.col("op").isin("c", "u")).select(
        "op",
        F.from_json("before_json", "status STRING")["status"].alias("before_status"),
        *parse_image("after_json", contract),
    )
    event = F.when(F.col("op") == "c", F.lit("placed")).when(
        F.col("status") != F.col("before_status"), F.col("status")
    )
    event_time = F.lit(None).cast("timestamp")
    for step, col in STEP_TIME.items():
        event_time = F.when(F.col("event") == step, F.col(col)).otherwise(event_time)
    minutes = (F.unix_micros("delivered_at") - F.unix_micros("placed_at")) / 60e6
    return (
        typed.withColumn("event", event)
        .where(F.col("event").isNotNull())
        .withColumn("event_time", event_time)
        .where(F.col("event_time").isNotNull())
        .select(
            "order_id",
            "restaurant_id",
            "event",
            "event_time",
            "subtotal_cents",
            F.when(F.col("event") == "delivered", minutes).alias("delivery_minutes"),
        )
    )


def zone_metrics(
    events: DataFrame,
    restaurants: DataFrame,
    watermark_minutes: int,
    window: str,
    slide: str | None = None,
) -> DataFrame:
    """Windowed counts per zone. ``events`` is a stream, ``restaurants`` a static table."""
    from pyspark.sql import functions as F

    def count_of(name: str):
        return F.sum(F.when(F.col("event") == name, 1).otherwise(0)).cast("bigint")

    w = F.window("event_time", window, slide) if slide else F.window("event_time", window)
    # Only the steps the windows count (accepted / picked_up would only add all-zero rows).
    events = events.where(F.col("event").isin("placed", "delivered", "cancelled"))
    events = events.withWatermark("event_time", f"{watermark_minutes} minutes")
    # dropDuplicatesWithinWatermark keeps dedupe state only as long as the watermark needs it.
    # (A batch DataFrame, as in tests and backfills, uses a plain dropDuplicates.)
    keys = ["order_id", "event"]
    events = (
        events.dropDuplicatesWithinWatermark(keys)
        if events.isStreaming
        else events.dropDuplicates(keys)
    )
    return (
        events.join(
            F.broadcast(restaurants.select("restaurant_id", "zone_id")), "restaurant_id", "left"
        )
        .groupBy(w.alias("w"), "zone_id")
        .agg(
            count_of("placed").alias("orders_placed"),
            count_of("delivered").alias("orders_delivered"),
            count_of("cancelled").alias("orders_cancelled"),
            F.sum(F.when(F.col("event") == "placed", F.col("subtotal_cents")).otherwise(0))
            .cast("bigint")
            .alias("gmv_cents"),
            F.coalesce(F.sum("delivery_minutes"), F.lit(0.0)).alias("delivery_minutes_sum"),
        )
        .select(
            "zone_id",
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "orders_placed",
            "orders_delivered",
            "orders_cancelled",
            "gmv_cents",
            "delivery_minutes_sum",
            F.when(
                F.col("orders_delivered") > 0,
                F.col("delivery_minutes_sum") / F.col("orders_delivered"),
            ).alias("avg_delivery_minutes"),
        )
    )


def upsert_metrics(spark: SparkSession, batch: DataFrame, batch_id: int, target: str) -> None:
    """Replace the changed windows in ``target`` (absolute values, so retries are harmless)."""
    from pyspark.sql import functions as F

    rows = (
        batch.withColumn("updated_at", F.current_timestamp())
        .withColumn("batch_id", F.lit(batch_id).cast("bigint"))
        .localCheckpoint()  # a retried MERGE must see the same rows
    )
    view = f"metrics_src_{target.rsplit('.', 1)[-1]}"
    rows.createOrReplaceTempView(view)
    merge_with_retry(
        spark,
        f"MERGE INTO {target} t USING {view} s "
        "ON t.zone_id <=> s.zone_id AND t.window_start = s.window_start "
        "AND t.window_end = s.window_end "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
    )
