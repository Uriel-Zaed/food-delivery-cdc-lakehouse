# ADR 0013: Silver by MERGE INTO in foreachBatch: idempotent by LSN, merge-on-read

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
Silver must mirror the source tables, deletes included, a few seconds behind. The inputs are
at-least-once at two levels: Debezium re-sends events after a Connect crash, and Spark re-runs a
micro-batch whose checkpoint commit didn't happen. One transaction's events arrive in several
topics in no particular order. And the laptop has two cores for Spark.

## Decision
- **One Kafka query, one `foreachBatch`** does decode → bronze → gate → silver for all eight
  tables, so bronze is always written before silver and there is a single checkpoint.
- **Per table and batch:** keep the latest change per primary key (highest LSN, then offset),
  then `MERGE INTO silver.<table>` guarded by LSN:
  `MATCHED AND s._lsn > t._lsn` → `DELETE` for `op = 'd'`, `UPDATE` otherwise;
  `NOT MATCHED AND op <> 'd'` → `INSERT`.
- **Delete ledger** (`silver.cdc_deletes`: table, key, LSN of the delete): a stale re-sent
  insert/update older than a delete we already applied is dropped, so deleted rows can't come
  back. The LSN guard alone can't do this, because a deleted row has no `_lsn` left to compare.
- **Appends** (bronze, quarantine, ledger) carry `fd.writer-id` (the streaming query id) and
  `fd.batch-id` as Iceberg snapshot properties; a batch already present is skipped. The data
  and the marker are one atomic commit.
- **Merge-on-read** for silver and the real-time tables (`write.{delete,update,merge}.mode`):
  updates write position-delete files instead of rewriting data files. Maintenance compacts
  them (ADR 0014 / `lake maintain`). Format version 2.
- No foreign keys between silver tables: `order_items` may land before its `orders` row; joins
  happen downstream (Phase 4).

## Consequences
- Exactly-once *results* end to end, from at-least-once parts: Kafka offsets in the checkpoint,
  idempotent appends, and a MERGE that is a no-op when replayed. Proven by `lake verify`
  after `kill -9` of Spark (runbook) and by unit tests that replay a batch and re-send stale events.
- Every changed row costs a small delete file until compaction: reads slow down between runs.
- A batch MERGEs only tables that have changes; with eight tables a busy batch runs several
  MERGE jobs one after another (seconds each on two cores), which sets the trigger interval (20 s).

## Alternatives considered
- **Copy-on-write**: simpler reads, but rewrites a whole data file to change one row. With
  `courier_locations` updated every few seconds, write amplification dominates.
- **Append-only silver + a "latest" view**: no MERGE, but every query pays for dedup, and
  deletes become filters that last forever.
- **Iceberg's streaming sink (`writeStream.format("iceberg")`)**: exactly-once appends built in,
  but no MERGE and no deletes.
- **Soft deletes (`_is_deleted` flag)**: avoids the ledger, but every consumer must remember the
  filter, and an erased customer's PII would stay in the current table.
