# Phase 2 learning notes: CDC, Kafka and data contracts

What Phase 2 teaches, why it's built this way, what was observed in the failure drills, and the
interview questions it prepares you for. Numbers below come from real runs of this repo.

## 1. Log-based CDC: reading the WAL instead of querying tables
Postgres writes every change to the write-ahead log before applying it. With `wal_level=logical`
a **logical decoding plugin** (`pgoutput`, built into Postgres) turns WAL records back into
"row X in table T changed from A to B". Debezium connects as a replication client and streams them.

Compared with polling (`SELECT ... WHERE updated_at > :last`):

| | Polling | Log-based CDC |
|---|---|---|
| Hard deletes | invisible | `op = d` with the old row |
| Intermediate states (placed → accepted → cancelled between polls) | lost | every one |
| Depends on the app setting `updated_at` | yes | no |
| Load on the source | repeated scans | reads the log the DB writes anyway |
| Ordering | by a timestamp column (ties, clock skew) | commit order (LSN) |
| Cost | nothing to operate | a slot to watch, a connector to run |

**Try it:** `make cdc-tail TABLES="orders"` and watch one order's lifecycle, update by update.

## 2. The pieces on the Postgres side
- **Publication** (`dbz_app`): *which* tables are streamed. We use `FOR TABLES IN SCHEMA app`, so tables added by future migrations are captured automatically.
- **Replication slot** (`dbz_app`): *how far* the consumer has read. Postgres keeps every WAL segment the slot hasn't confirmed. That is what makes CDC lossless across restarts, and what can fill the disk (section 6).
- **Role** `debezium`: `REPLICATION` + `SELECT` only. A connector that can write to the app database is a security incident waiting to happen.
- **REPLICA IDENTITY FULL** (from Phase 1): the e2e test proves a delete event carries the whole old row (`before.email`, `before.zone_id`), not just the key.

## 3. The Debezium envelope
```json
{"before": {...}, "after": {...}, "op": "u",
 "source": {"lsn": 42876320, "txId": 35885, "ts_ms": ..., "table": "orders", "snapshot": "false"},
 "ts_ms": ...}
```
- `op`: `r` = snapshot read, `c` = insert, `u` = update, `d` = delete.
- `source.ts_ms` = commit time in Postgres. `ts_ms` = when Debezium processed it. The difference is the **capture lag**: 70–460 ms here.
- After a delete comes a **tombstone**: same key, value `null`. On a *compacted* topic, Kafka keeps only the latest message per key, and a tombstone eventually removes the key entirely. Our topics use time-based retention (`delete`, 24 h), because Phase 3's bronze layer needs every event, not just the latest.

**Snapshot + stream handoff:** on first start Debezium creates the slot (which pins a WAL position),
reads every table in a consistent snapshot (`op = r`), then streams from the pinned position.
Nothing that happens during the snapshot is lost.

## 4. Kafka concepts that matter for CDC
- **Key = primary key → partition.** All events for `order_id=826` land in the same partition, in order. Replaying a topic reproduces the table, which `make cdc-verify` proves on every run.
- **No ordering across partitions or topics.** One transaction (`tx=35885`) produced `order_items` events *before* its `orders` event. A consumer that enforces foreign keys on arrival will break. Phase 3 lands everything first (bronze), then builds tables.
- **Offsets.** Connect stores "last LSN produced" in `_connect_offsets`. A consumer group stores "last offset read". Both are just positions in a log, and both make restarts safe.
- **At-least-once.** Debezium produces, *then* commits the offset (every 5 s here). A crash in between means re-sending. Our `kill -9` drill produced 0 duplicates this time, but you design for duplicates: idempotent consumers (upsert by key, skip LSN ≤ last seen). The alternative is Kafka Connect's exactly-once source support (KIP-618: transactional producer + offsets in the same transaction), at some throughput cost.

## 5. Schemas, the registry and compatibility
Debezium generates an Avro schema from the table definition and registers it under
`<topic>-value`. Messages carry only a 5-byte schema ID. Every new schema version is checked
against the subject's **compatibility mode**:

| Mode | Guarantees | Allows |
|---|---|---|
| BACKWARD | new readers can read old data | dropping fields, adding fields *with defaults* |
| FORWARD | old readers can read new data | adding fields, dropping fields *with defaults* |
| FULL | both | only add/drop fields that have defaults |
| `*_TRANSITIVE` | against **all** past versions, not just the last | |

We use **FULL_TRANSITIVE**: consumers lag behind producers (FORWARD), bronze is replayed with new
code (BACKWARD), and history goes back to version 1 (TRANSITIVE).

Observed (`make contracts-whatif`): an optional column is **accepted**. A NOT NULL column, a
dropped column, and a type change are **rejected**. And even `int → bigint`, which looks harmless,
was rejected at runtime (HTTP 409), because an old reader can't read a `long` as an `int`.

## 6. The replication slot: the classic CDC incident
A slot that nobody reads keeps WAL forever. Drill: connector paused, retained WAL 29 kB → 252 kB in
2 minutes at demo traffic. Real databases write GBs per hour, so the disk fills and **the app goes
down because of the analytics pipeline**.
Defences:
- Alert on retained WAL and on `active = false` (Phase 5).
- The **heartbeat** (`cdc.heartbeat`, every 10 s), so the slot advances even when captured tables are quiet but others are busy.
- `max_slot_wal_keep_size` in production: Postgres invalidates a runaway slot instead of dying. You lose CDC continuity and must re-snapshot, which beats an outage.

## 7. Data contracts
CDC publishes the producer's *physical* schema, so every migration is an API change for every
consumer. A contract (`contracts/*.yaml`) makes the promise explicit and reviewable. It is enforced:
1. **Before shipping**: CI checks the Postgres schema against the contract. Drop, retype or loosen a contracted column and the build fails.
2. **At runtime**: the registry's compatibility mode. The connector stops rather than publish.
3. **In consumers** (Phase 3): semantic rules (`tip_cents <= 10 * subtotal`), with violations going to a DLQ.

The drill showed why (1) matters: when (2) is what catches a breaking change, the connector is
down and the slot is filling the disk. Catching it in a pull request costs nothing.

## 8. Failure drills (all verified with `make cdc-verify`)
| Drill | Behaviour | Loss |
|---|---|---|
| `kill -9` Connect | slot inactive, WAL retained; resumed from the committed LSN | none |
| Pause 2 min | WAL grew; drained within 15 s of resume | none |
| Postgres down 30 s | retriable error, backoff, auto-reconnect | none |
| `int → bigint` | contract CI violation; registry 409; task FAILED | none (WAL held) |

## Interview questions this phase prepares you for

**"CDC vs a nightly incremental extract: what does each miss?"**
The extract misses hard deletes, intermediate states between runs, and rows whose `updated_at`
wasn't set. It also scans the source. CDC captures every committed change in commit order. The
cost is a replication slot to monitor and a connector to operate.

**"Your Postgres disk filled up because of CDC. What happened?"**
An inactive or stuck replication slot retains WAL. The causes are a connector that's down,
paused, or FAILED on a schema error, or captured tables being quiet while others are busy (no
heartbeat). The fix is to resume or restart the connector, or drop the slot and re-snapshot.
Prevent it with WAL-retention alerts, a heartbeat, and `max_slot_wal_keep_size`.

**"How do you guarantee ordering?"**
Per key, by using the primary key as the message key: one partition per key, and Kafka orders
within a partition. Not across keys or topics. Design consumers to land data first and join later,
or use transaction metadata (`provide.transaction.metadata`) to rebuild transaction boundaries.

**"Is Debezium exactly-once?"**
At-least-once by default: produce, then commit the offset. Duplicates are possible after a crash,
so make consumers idempotent (upsert by key, dedupe by LSN). Kafka Connect 3.3+ supports
exactly-once source connectors (KIP-618), at a throughput cost.

**"What's a data contract, and who owns it?"**
The producer's promise to consumers: schema, semantics, quality rules, SLAs and change policy,
owned by the producing team and versioned in git. Enforced in producer CI, at the schema registry,
and by consumer-side checks.

**"BACKWARD vs FORWARD vs FULL compatibility?"**
See section 5. Mention why the *transitive* variants matter for replayable history, and that
`int → long` is backward-compatible but not forward-compatible.

**"How do you handle a schema change that is truly breaking?"**
Don't edit in place. Add a new column (keep the old one), or publish a new topic version and run
both until consumers have migrated. Relax a subject's compatibility only as a reviewed, temporary
step.

**"What's a tombstone?"**
A null-value message for a key, emitted after a delete, so a log-compacted topic can eventually
drop every message for that key. On a compacted CDC topic it is how deletes, GDPR erasures
included, reach the log itself.
