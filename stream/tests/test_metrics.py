"""Real-time metrics: order events from CDC rows, event-time windows, and the watermark."""

from __future__ import annotations

import json
from datetime import datetime

import pytest
from cdcfactory import order

from lakehouse.metrics import order_events, zone_metrics

BRONZE = "op STRING, before_json STRING, after_json STRING"


def bronze_rows(spark, rows):
    return spark.createDataFrame(
        [(op, json.dumps(b) if b else None, json.dumps(a) if a else None) for op, b, a in rows],
        BRONZE,
    )


def test_order_events_follow_the_lifecycle(spark, contracts):
    c = contracts["orders"]
    o = order(1)
    t = o["placed_at"]
    accepted = order(1, "accepted", accepted_at="2026-12-13T12:03:00Z")
    courier = dict(accepted, courier_id=5)  # an update that is not a status change
    delivered = dict(
        courier,
        status="delivered",
        picked_up_at="2026-12-13T12:10:00Z",
        delivered_at="2026-12-13T12:31:00Z",
    )
    rows = bronze_rows(
        spark,
        [
            ("r", None, o),
            ("c", None, o),
            ("u", o, accepted),
            ("u", accepted, courier),
            ("u", courier, delivered),
            ("d", delivered, None),
        ],
    )
    got = [
        (r["event"], r["event_time"].isoformat(), r["delivery_minutes"])
        for r in order_events(rows, c).collect()
    ]
    assert got == [
        ("placed", datetime.fromisoformat(t).replace(tzinfo=None).isoformat(), None),
        ("accepted", "2026-12-13T12:03:00", None),
        ("delivered", "2026-12-13T12:31:00", 30.0),
    ]


def test_windows_per_zone(spark, contracts):
    events = spark.createDataFrame(
        [
            (1, 1, "placed", datetime(2026, 12, 13, 12, 0, 10), 2000, None),
            (2, 2, "placed", datetime(2026, 12, 13, 12, 0, 50), 3000, None),
            (1, 1, "delivered", datetime(2026, 12, 13, 12, 1, 5), 2000, 25.0),
            (1, 1, "delivered", datetime(2026, 12, 13, 12, 1, 5), 2000, 25.0),  # duplicate
        ],
        "order_id BIGINT, restaurant_id BIGINT, event STRING, event_time TIMESTAMP, subtotal_cents INT, delivery_minutes DOUBLE",
    )
    restaurants = spark.createDataFrame([(1, 10), (2, 10)], "restaurant_id BIGINT, zone_id INT")
    rows = {
        r["window_start"].strftime("%H:%M"): r
        for r in zone_metrics(events, restaurants, 10, "1 minute").collect()
    }
    assert (rows["12:00"]["orders_placed"], rows["12:00"]["gmv_cents"]) == (2, 5000)
    assert (rows["12:01"]["orders_delivered"], rows["12:01"]["avg_delivery_minutes"]) == (1, 25.0)
    sliding = zone_metrics(events, restaurants, 10, "15 minutes", "5 minutes").collect()
    assert len(sliding) == 3  # each event falls into 15/5 = 3 overlapping windows


@pytest.fixture
def event_stream(spark, tmp_path):
    """A file-backed stream of order events: write a JSON file, then process it."""
    src = tmp_path / "events"
    src.mkdir()
    schema = "order_id BIGINT, restaurant_id BIGINT, event STRING, event_time TIMESTAMP, subtotal_cents INT, delivery_minutes DOUBLE"

    def write(name: str, rows: list[tuple]) -> None:
        with open(src / f"{name}.json", "w") as f:
            for oid, ev, ts in rows:
                f.write(
                    json.dumps(
                        {
                            "order_id": oid,
                            "restaurant_id": 1,
                            "event": ev,
                            "event_time": ts,
                            "subtotal_cents": 1000,
                        }
                    )
                    + "\n"
                )

    return spark.readStream.schema(schema).option("maxFilesPerTrigger", 1).json(str(src)), write


def test_too_late_events_are_counted_not_silently_lost(spark, event_stream, tmp_path):
    stream, write = event_stream
    restaurants = spark.createDataFrame([(1, 10)], "restaurant_id BIGINT, zone_id INT")
    out: dict[tuple, int] = {}

    def sink(df, _bid):
        for r in df.collect():
            out[(r["window_start"].strftime("%H:%M"))] = r["orders_placed"]

    q = (
        zone_metrics(stream, restaurants, 10, "1 minute")
        .writeStream.outputMode("update")
        .foreachBatch(sink)
        .option("checkpointLocation", str(tmp_path / "chk"))
        .start()
    )
    try:
        write("a", [(1, "placed", "2026-12-13T12:00:00Z"), (2, "placed", "2026-12-13T12:30:00Z")])
        q.processAllAvailable()  # max event time 12:30 -> watermark 12:20 from the next batch
        write("b", [(3, "placed", "2026-12-13T12:25:00Z"), (4, "placed", "2026-12-13T12:05:00Z")])
        q.processAllAvailable()
        dropped = sum(
            op["numRowsDroppedByWatermark"] for p in q.recentProgress for op in p["stateOperators"]
        )
        watermark = q.lastProgress["eventTime"]["watermark"]
    finally:
        q.stop()
    assert out.get("12:25") == 1  # 5 min behind the max event time: still on time
    assert "12:05" not in out  # 25 min behind: too late for its window...
    assert dropped == 1  # ...but counted, not silently lost
    assert watermark.startswith("2026-12-13T12:20:00")


def test_stream_static_join_sees_new_rows_in_the_iceberg_table(spark, event_stream, tmp_path):
    """The zone lookup reads silver.restaurants. Does a running stream see rows added later?"""
    stream, write = event_stream
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.test")
    spark.sql("DROP TABLE IF EXISTS lake.test.restaurants")
    spark.sql(
        "CREATE TABLE lake.test.restaurants (restaurant_id BIGINT, zone_id INT) USING iceberg"
    )
    zones: list = []
    q = (
        zone_metrics(stream, spark.table("lake.test.restaurants"), 10, "1 minute")
        .writeStream.outputMode("update")
        .foreachBatch(lambda df, _b: zones.extend(r["zone_id"] for r in df.collect()))
        .option("checkpointLocation", str(tmp_path / "chk2"))
        .start()
    )
    try:
        write("a", [(1, "placed", "2026-12-13T12:00:00Z")])
        q.processAllAvailable()
        spark.sql("INSERT INTO lake.test.restaurants VALUES (1, 42)")
        write("b", [(2, "placed", "2026-12-13T12:00:30Z")])
        q.processAllAvailable()
    finally:
        q.stop()
    assert zones[0] is None  # restaurant unknown at the time
    assert zones[-1] == 42  # the next micro-batch read the table's new snapshot
