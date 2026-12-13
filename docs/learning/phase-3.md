# Phase 3 learning notes: Spark Structured Streaming into Apache Iceberg

What Phase 3 teaches, why it's built this way, what the drills showed, and the interview
questions it prepares you for. Numbers below come from real runs of this repo on a 16 GB M4
MacBook (Docker Desktop: 8 GB, 10 CPUs; Spark gets `local[2]` and a 1.5 GB heap).

## 1. The lakehouse in one picture
```
Kafka cdc.app.<table>  ──▶  bronze.<table>    every change event, append-only, replayable
        (Avro)          ├─▶  bronze.quarantine + dlq.<table>   what broke a contract
                        └─▶  silver.<table>    current state per key (MERGE INTO, deletes applied)
bronze.orders  ──────────▶  rt.order_metrics_1m / _15m   event-time windows per zone
```
- **Object storage** (MinIO here, S3 on AWS) holds Parquet data files and Iceberg metadata files.
- **Iceberg** turns a folder of files into a *table*: a `metadata.json` lists snapshots, each
  snapshot lists manifest files, each manifest lists data files with column statistics.
  A commit writes new files, then swaps one pointer.
- **The catalog** (the REST catalog, backed by Postgres) is that pointer: table name →
  current `metadata.json`. The swap is atomic, so two writers can't both win.

**Try it:** `make lake-sql Q="SELECT snapshot_id, operation, summary['added-records'] FROM silver.orders.snapshots"`,
then open the MinIO console (http://localhost:9001, `minio` / `minio-dev-secret`) and look at
`warehouse/silver/orders/metadata/` and `.../data/`.

## 2. Structured Streaming: micro-batches, checkpoints, triggers
Spark treats a stream as an unbounded table and runs the same query on each new slice.
Every trigger (20 s for `cdc`, 30 s for the metrics) it:
1. asks the source for the latest offsets and writes "batch N = offsets A..B" to the
   checkpoint's **offset log** *before* processing (write-ahead);
2. runs the batch;
3. writes "batch N done" to the **commit log**.

On restart it reads both logs: if batch N is in the offset log but not the commit log, it
re-runs batch N **with exactly the same offsets**. That is the whole recovery model. Checkpoints
live on MinIO (`s3a://checkpoints/lakehouse/<query>`), next to the data, so a new container (or
a new machine) can pick up where the old one stopped.

`maxOffsetsPerTrigger=20000` bounds a batch after downtime. `failOnDataLoss` stays `true`: if
Kafka's 24 h retention deleted events we never read, the query stops instead of skipping them.

## 3. Decoding Avro with the writer's schema
Every message is `0x00 | schema id (4 bytes) | Avro binary`. Avro binary has no field names:
it is "long, string, union branch 1, ..." in the writer's order. Reading it with a different
schema misreads it (`test_one_fixed_schema_cannot_read_older_messages`). Since
`cdc.app.orders-value` has several versions, each micro-batch collects the distinct schema
ids, fetches each once (ids are immutable, so caching is always safe), and decodes each row with
its own schema (`CASE schema_id WHEN 2 THEN from_avro(..., schema2) ...`, all in the JVM).

Bronze stores `before` / `after` / `source` as **JSON text**: bronze's schema never changes when
the source evolves. Silver parses the JSON with the **data contract's** field list, so the
contract, not the source table, defines silver's columns. See ADR 0011.

## 4. Exactly-once with Spark + Kafka + Iceberg
Every part is at-least-once on its own: Debezium re-sends after a crash, Spark re-runs the
last batch after a crash. Exactly-once *results* come from making each write idempotent:

| Write | Why a replay is harmless |
|---|---|
| bronze / quarantine / ledger append | snapshot properties `fd.writer-id` (query id) + `fd.batch-id`; a batch already committed is skipped. Data and marker are one atomic Iceberg commit |
| silver MERGE | guarded by LSN: `MATCHED AND s._lsn > t._lsn`. Replaying a batch, or an old event, changes nothing |
| deleted rows | `silver.cdc_deletes` remembers each delete's LSN; a stale re-sent insert can't resurrect the row |
| rt windows | MERGE of absolute window values, not increments |
| DLQ topic | **at-least-once** (sent before the quarantine commit); dedupe on the `dlq.source` header |

**Observed (drill, section 9):** `kill -9` on Spark *during* batch 43's silver
MERGE, after its bronze appends had committed. On restart Spark re-ran batch 43 with
the same 49 events: the bronze appends were skipped (markers found), the MERGEs
re-ran harmlessly. `make stream-verify`: 8,380 Kafka offsets, 0 duplicates, 0 gaps.

## 5. CDC into a table: MERGE INTO
```sql
MERGE INTO silver.orders t USING batch s ON t.order_id = s.order_id
WHEN MATCHED     AND s._op = 'd'  AND s._lsn > t._lsn THEN DELETE
WHEN MATCHED     AND s._op <> 'd' AND s._lsn > t._lsn THEN UPDATE SET ...
WHEN NOT MATCHED AND s._op <> 'd'                    THEN INSERT ...
```
Three things must happen before it:
1. **One source row per key.** A 20-second batch can hold `placed`, `accepted` and `picked_up`
   for one order. MERGE fails if two source rows match one target row, and only the last state
   matters anyway: `row_number() OVER (PARTITION BY pk ORDER BY lsn DESC, offset DESC) = 1`.
2. **Gate first.** Rows that break the contract go to quarantine; silver keeps the last *valid*
   state.
3. **No resurrection.** The delete ledger check above.

Deletes come with a **tombstone** (null value) right after them. Silver ignores tombstones (the
`d` event carries the `before` image); bronze keeps them, because every offset must be accounted for.

## 6. Copy-on-write vs merge-on-read
Parquet files are immutable. To change one row:
- **Copy-on-write (CoW):** rewrite the whole data file with the row changed. Reads stay simple
  and fast; writes cost a full file rewrite for each touched file.
- **Merge-on-read (MoR):** write the new row to a new file and a small **delete file** saying
  "row 17 of file X is gone". Writes are cheap; readers merge the delete files on every read
  until compaction rewrites them.

Silver uses **MoR**: `courier_locations` changes every few seconds, and rewriting files for each
batch would dominate the cost. Observed before maintenance: silver held 336
delete files for 471 data files (section 7). Iceberg format v3 replaces
position-delete files with *deletion vectors* (one compact bitmap per data file), the same idea
with less to read; this repo stays on v2 until Trino/Athena support v3 everywhere.

## 7. Small files and table maintenance
A stream that commits every 20 seconds makes small files: one per table per batch, plus a
delete file per MERGE, plus a snapshot per commit. Reads slow down (more files to open, more
deletes to apply) and metadata grows. `make lake-maintain` runs, per table:
1. `rewrite_data_files` (bin-pack, `delete-file-threshold=1`: rewrite files that have deletes, applying them),
2. `rewrite_position_delete_files` (merge leftover delete files, drop dangling ones),
3. `expire_snapshots` (older than 60 minutes, keep at least 20): forget old snapshots and
   delete files nothing references any more.

Observed after 45 minutes of traffic:

| table | data files | delete files | snapshots | avg file |
|---|---|---|---|---|
| bronze.courier_locations | 112 → 1 | 0 → 0 | 112 → 113 | 9 → 296 kB |
| bronze.orders | 114 → 1 | 0 → 0 | 114 → 115 | 9 → 71 kB |
| silver.courier_locations | 112 → 1 | 111 → 0 | 112 → 114 | 5 → 8 kB |
| silver.orders | 114 → 1 | 102 → 0 | 114 → 116 | 7 → 17 kB |
| rt.order_metrics_15m | 76 → 1 | 75 → 0 | 82 → 83 | 4 → 6 kB |
| **all 21 tables** | **1,298 → 21** | **449 → 0** | 1,253 → 1,277 | |

Snapshots *grew*: none was older than the 60-minute cutoff yet, and compaction adds one. A
second run 5 minutes later with `EXPIRE_MINUTES=5` (keep the last 20) took them from 1,427 to
353, and data files from 176 to 22 (41 s for all 21 tables).


Maintenance commits with optimistic concurrency, so it ran while the stream kept writing.
But "concurrently" does not mean "without conflicts". On the first run under traffic a silver
MERGE on `couriers` lost the race: compaction had replaced the file the MERGE was deleting rows
from, Iceberg refused the commit (`ValidationException: Cannot commit, missing data files`), and
the whole CDC query died; the container restarted and replayed the batch. Correct, but heavy.
The fix: retry a MERGE on a commit conflict (`merge_with_retry`). It is safe only because every
MERGE here is idempotent and reads a `localCheckpoint`-ed source, so the second attempt sees the
same input against the new table state. Ten more maintenance runs during traffic: one conflict,
`commit conflict (attempt 1/4), retrying`, and the stream never stopped. The other side can
lose too: compaction with `partial-progress.enabled` commits file groups separately, so a group
that conflicts is skipped and the rest still commits.

**GDPR note:** a deleted customer is gone from `silver.customers` immediately, but every older
snapshot still contains them, and time travel can bring them back (section 8). Only
`expire_snapshots` past the delete actually erases them from storage. Bronze keeps the full
history by design, so an erasure request must also cover bronze (rewrite or delete by key).

## 8. Time travel
Every snapshot is a complete, readable version of the table.
```sql
SELECT * FROM silver.orders TIMESTAMP AS OF '2026-12-13 17:40:00' WHERE order_id = 42;
SELECT * FROM silver.orders VERSION AS OF 8123456789 WHERE order_id = 42;
```
`make lake-time-travel` finds the latest delete in `silver.cdc_deletes`, then reads the row
"as of" the start of the micro-batch that deleted it. Observed:
```
orders order_id=1
  now:                      0 row(s) in lake.silver.orders
  TIMESTAMP AS OF 2026-12-13 17:54:42.471284:
    {"order_id": 1, "status": "delivered", "subtotal_cents": 590, "tip_cents": 0,
     "delivered_at": "2026-12-13 17:25:08.112676", "updated_at": "2026-12-13 17:35:21.173976", ...}
  history in bronze (op, lsn, status, ingested_at):
    c  33015768  placed     2026-12-13 17:01:22
    u  33424800  accepted   2026-12-13 17:05:22
    u  33425456  accepted   2026-12-13 17:05:22
    u  34420544  picked_up  2026-12-13 17:13:20
    u  37663272  delivered  2026-12-13 17:35:42
    d  41046464  None       2026-12-13 17:54:42
```

## 9. Event time, watermarks and late data
- **Event time**: when it happened (`delivered_at`). **Processing time**: when Spark saw it.
  Metrics by processing time put a delivery written 15 minutes late in the wrong minute.
- **Watermark** = max event time seen − allowed delay (10 min). It tells Spark which windows
  can't change any more, so it can emit them as final and **drop their state**. Without a
  watermark, a windowed aggregation keeps state forever.
- An event older than the watermark is **too late**: Spark drops it in the stateful operator
  and counts it (`numRowsDroppedByWatermark`). This repo copies that count into
  `rt.stream_progress`, so late data is measured instead of silently lost (ADR 0014).
- Watermarks move with *event time*, not the wall clock. If no new events arrive, the watermark
  doesn't move and windows stay open.
- **Tumbling** windows (1 min) don't overlap: each event counts once. **Sliding** windows
  (15 min every 5 min) overlap: each event counts in 3 windows.
- **Output modes:** `append` emits a window once, when final (10+ min later); `update` emits
  changed windows every trigger. We use `update` + MERGE, so numbers grow live and settle when
  the watermark passes.
- `dropDuplicatesWithinWatermark(order_id, event)` removes Debezium duplicates with bounded state.

**Observed with `SIM_LATE_SYNC_PCT=0.3`** (30% of deliveries written 2-20 minutes late):
56 deliveries in 55 minutes, 7 of them written late (up to 13 min 16 s after `delivered_at`;
order 1 above is one: delivered 17:25, written 17:35). 6 arrived within the 10-minute
watermark and were counted in their true minute; 1 arrived after the watermark had passed its
window, and `rt.stream_progress` shows `rows_dropped_by_watermark: 1` for both window queries.
Note the watermark lags the wall clock by more than 10 minutes when traffic is thin: it is max
*event* time minus 10 minutes, and event time only advances when orders change status.

## 10. Failure drills
| Drill | What happened | Result |
|---|---|---|
| `kill -9` Spark during batch 43's silver MERGE, down 60 s | batch 43 replayed with the same 49 events, bronze appends skipped by marker; backlog caught up in batch 44 | 8,380 offsets, 0 duplicates, 0 gaps; silver = Postgres |
| `make lake-maintain` under traffic (before the fix) | MERGE on `silver.couriers` conflicted with compaction, query died, container restarted, batch replayed | no loss, but a needless restart |
| 10 × `make lake-maintain ONLY=silver` under traffic (after) | 1 conflict, retried, stream kept running | no restart |
| Stop MinIO 46 s | metrics query failed on `UnknownHostException: minio`; container restarted once; queries resumed 7 s after MinIO returned; backlog in the next batch | no loss |
| Poison tips (`SIM_POISON_PCT=0.1`) | 2 orders broke `tip_is_reasonable`: in `bronze.quarantine`, on `dlq.orders` with headers, not in silver | silver keeps their last valid state |
| `DELETE FROM app.orders WHERE order_id = 1` | `d` + tombstone in one batch; row gone from silver, readable with `TIMESTAMP AS OF` | as designed |

## 11. Sizing on a laptop
Spark is the expensive part, and "driver memory 1.5 GB" is not what the container uses. A JVM
uses heap **plus** Metaspace (classes: Spark, Iceberg, Kafka, AWS SDK), the JIT code cache,
direct buffers (Netty, Parquet), thread stacks, and here RocksDB's native memory for window
state. The first run had only a heap limit and was OOM-killed at 2.5 GB.

| Setting | Why |
|---|---|
| `--driver-memory 1536m` | heap; `local[2]` runs executors inside the driver |
| `MaxMetaspaceSize=384m`, `ReservedCodeCacheSize=128m`, `MaxDirectMemorySize=256m` | cap the off-heap parts |
| RocksDB state store, `boundedMemoryUsage` 128 MB | window state off the heap, with a ceiling |
| `MALLOC_ARENA_MAX=2` | glibc otherwise creates an arena per thread and RSS creeps up |
| `spark.sql.shuffle.partitions=4` | default 200 means 200 tiny tasks per batch on 2 cores |
| `mem_limit: 3g` | the hard stop, about 25% above the observed peak |

Observed (sampled every 30 s for 20 minutes): 0.86 GB at start, 2.1 GB after the first batches,
plateau 2.3-2.4 GB, falling to 1.8 GB after a GC. The whole Phase 3 stack (Postgres, Redpanda,
Connect, Console, MinIO, REST catalog, Spark, simulator) peaked at about 4.2 GB; `make
lake-maintain` adds a second, short-lived Spark (~1.2 GB) while it runs.

## Interview questions this phase prepares you for

**"How do you get exactly-once from Kafka into a lake table with Spark?"**
Spark's checkpoint makes the *source* replayable: offsets are logged before a batch and the
batch is committed after, so a crash replays the same offsets. The *sink* must then be
idempotent: Iceberg's own streaming sink stores the query id and epoch in the snapshot; with
`foreachBatch` you do the same yourself (here: `fd.writer-id` / `fd.batch-id` snapshot
properties), or write with a MERGE keyed on something deterministic (LSN). Kafka's
transactions don't help across systems; idempotent writes do. Mention what stays
at-least-once (side effects like the DLQ) and how you'd detect duplicates (offset
reconciliation: every offset exactly once).

**"What is a watermark, and what happens to late data?"**
Max event time seen minus a tolerance. Windows ending before it are final, their state is
dropped, and older rows are dropped as too late. The tolerance trades completeness for state
size and latency. Never drop silently: count late rows (`numRowsDroppedByWatermark`), keep the
raw events in bronze, and recompute historical windows in batch if needed.

**"How do you apply CDC to a lake table?"**
Land raw events append-only (bronze). Per batch: keep the latest event per key (by LSN), gate
it, and MERGE with deletes applied. Guard with the source position (LSN) so replays and
re-sent events are no-ops; remember deletes so stale events can't resurrect rows. Don't enforce
foreign keys on arrival: CDC has no cross-table order.

**"Copy-on-write or merge-on-read?"**
CoW for read-heavy tables with rare, large updates (rewrite cost paid once, every read fast).
MoR for frequent small updates and streaming (cheap commits) plus scheduled compaction.
Iceberg lets you choose per operation (`write.delete.mode`, `write.update.mode`,
`write.merge.mode`).

**"Your streaming table got slow. Why?"**
Small files and accumulated delete files: a commit every few seconds, each adding files, each
MERGE adding deletes. Fix with compaction (`rewrite_data_files`, delete-file rewrite), snapshot
expiry, and fewer, bigger commits (longer trigger, `maxOffsetsPerTrigger`, partitioning that
matches writes). Show before/after file counts.

**"Where do bad records go?"**
Not into silver, not into `/dev/null`. A DLQ topic with the original bytes and the reason (so
it can be re-sent after a fix) and a quarantine table you can query. Bronze still keeps them,
so a wrong rule never loses data. Undecodable bytes and contract violations are data problems;
a schema registry outage is not, so that fails the batch and retries.

**"Why Iceberg and not just Parquet in a folder?"**
Atomic commits (readers never see half a batch), row-level deletes, schema evolution by column
id, hidden partitioning, snapshots for time travel and incremental reads, and an engine-neutral
catalog: Spark writes, Trino and PyIceberg read (`lake verify` reads with PyIceberg, no JVM).
