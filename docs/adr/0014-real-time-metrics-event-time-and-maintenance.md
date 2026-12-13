# ADR 0014: Real-time metrics in event time from bronze, late data counted; scheduled maintenance

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
Ops wants orders placed, delivered and cancelled per zone, per minute and over the last
15 minutes, while it happens. Deliveries can be written to Postgres minutes after they happened
(`SIM_LATE_SYNC_PCT`: the courier's phone was offline), carrying the true `delivered_at`.
Counting by arrival time would put them in the wrong minute.

## Decision
- **Source: `bronze.orders` as an Iceberg stream**, not Kafka. Bronze is already decoded JSON,
  so the metrics query doesn't deal with Avro schema versions, and it reads exactly what the lake
  holds. Cost: one bronze commit of extra latency (seconds).
- **Events in event time:** an insert is `placed`; an update that changes `status` is that status,
  timed by its business timestamp (`placed_at`, `delivered_at`...).
- **Watermark 10 minutes**, `dropDuplicatesWithinWatermark(order_id, event)`, then windows per
  zone: 1-minute tumbling and 15-minute windows sliding every 5 minutes. The zone comes from a
  stream-static join with `silver.restaurants` (re-read each micro-batch; tested).
- **Output mode update + `foreachBatch` MERGE** into `rt.order_metrics_1m` / `_15m` on
  (zone, window): counts are visible as they grow, and a replayed batch rewrites the same
  absolute values.
- **Late data is counted, not silently dropped:** Spark reports rows older than the watermark as
  `numRowsDroppedByWatermark`. The app copies every query's progress (watermark, input rows,
  dropped rows, duration) into `rt.stream_progress`; `lake verify` prints the totals.
- **Maintenance** (`lake maintain`): `rewrite_data_files` (with deletes applied),
  `rewrite_position_delete_files`, `expire_snapshots` (keep 60 minutes / 20 snapshots), run as a
  separate small Spark job while the stream keeps running. Phase 4 schedules it in Dagster.

## Consequences
- Windows are final 10 minutes after their end (event time). Events later than that are lost
  *to these windows* but remain in bronze and silver, and are counted. A 10-minute delay covers
  most phone-offline cases (2-20 minutes in the simulator) while keeping state small.
- Update mode means a window's numbers can change until the watermark passes it; dashboards
  should show that recent windows are provisional.
- `expire_snapshots` ends time travel before its cutoff, and is what finally erases deleted
  rows' old versions from storage.
- Compaction and the stream's MERGEs commit concurrently, so they can conflict (Iceberg
  refuses a MERGE whose input files were just rewritten). Observed on the first run under
  traffic: the CDC query died and replayed its batch. MERGEs are therefore retried on commit
  conflicts; that is safe only because each MERGE is idempotent and reads a checkpointed source.

## Alternatives considered
- **Read the orders topic directly**: lower latency, but the query would have to resolve Avro
  writer schemas without `foreachBatch`, and a schema registered after start would need a restart.
- **Append output mode**: one final row per window, simplest sink, but nothing visible until
  10+ minutes after the window ends: not "real time".
- **Larger watermark (30 min)**: catches every simulated late delivery, but windows stay open
  three times longer and state grows accordingly.
- **Writing late rows to a side table**: Spark drops them inside the stateful operator, so it
  would need a second query racing the first one's watermark; the exact count from the progress
  metrics is simpler and honest.
