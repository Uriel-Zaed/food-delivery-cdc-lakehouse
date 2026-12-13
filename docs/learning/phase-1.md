# Phase 1 learning notes: OLTP modeling and the simulator

What Phase 1 teaches, the reasoning behind each choice, things to try, and the interview
questions it prepares you for.

## 1. The source stores current state; history lives in the WAL
`orders` has one row per order. When it moves from `accepted` to `picked_up`, the row is
overwritten. No `order_status_history` table exists, and most real apps don't keep one either.

So where is the history? In Postgres's **write-ahead log (WAL)**. Every change is written to the
WAL *before* it reaches the table files, so that a crash can be recovered. With
`wal_level=logical`, the WAL records enough to decode each change back into "row X changed from
A to B". Debezium (Phase 2) reads exactly this.

**Why it matters:** a nightly `SELECT * WHERE updated_at > :last_run` extract sees only the
*latest* state. An order that went `placed → accepted → cancelled` between two runs looks like it
was always cancelled. A deleted customer simply disappears, and the extract can't tell "deleted"
from "never existed". CDC sees every intermediate state and every delete.

**Try it:**
```sql
-- make psql
SELECT order_id, status, placed_at, accepted_at, updated_at FROM app.orders ORDER BY updated_at DESC LIMIT 5;
SELECT relname, n_tup_ins, n_tup_upd, n_tup_del FROM pg_stat_user_tables WHERE schemaname = 'app';
```

## 2. Event time vs system time
`placed_at`, `delivered_at` = **event time**: when it happened in the business.
`updated_at` (set by a trigger) = **system time**: when the database learned about it.
They usually agree. With `SIM_LATE_SYNC_PCT` they don't: a courier's phone was offline, and the
delivery reaches the database 15 minutes late with the true `delivered_at`. Phase 3's watermarks
exist for exactly this gap.

Why a trigger and not the app? Because apps forget, and clocks on app servers drift. The
database clock is one source of truth for "when did we store this".

## 3. Constraints are the first data contract
`CHECK (status IN (...))`, `CHECK (price_cents > 0)`, and the lifecycle checks
(`status = 'delivered'` ⇔ `delivered_at IS NOT NULL`) mean impossible states can't be written.
Every rule enforced at the source is a test you don't need downstream, and a class of incidents
that can't happen. Rules the DB *can't* express (a tip of 50× the subtotal) need a data contract
downstream. That's Phase 2–3.

## 4. Optimistic concurrency: guarded updates
```sql
UPDATE app.orders SET status = 'accepted', accepted_at = $1
WHERE order_id = $2 AND status = 'placed';   -- 0 rows if someone got there first
```
No locks are held while "thinking". If the row has already moved on (the customer cancelled a
millisecond earlier), the update matches 0 rows and the app knows it lost the race. The
alternative, `SELECT ... FOR UPDATE` then `UPDATE`, holds a lock across a round trip.

## 5. Deletes that cascade into updates
Deleting a customer runs `ON DELETE SET NULL` on their orders. **One DELETE becomes several
UPDATEs** in the WAL. CDC will show both, in the same transaction. A downstream model that only
watches `customers` would miss that orders changed too.

## 6. REPLICA IDENTITY
For UPDATE and DELETE, Postgres writes the *old* row's identity to the WAL.
- `DEFAULT`: only the primary key. A delete event says "order_item 42 was deleted", and nothing else.
- `FULL`: the whole old row. The delete event carries the full before-image.

We use FULL on the tables with deletes or SCD2 needs. It costs more WAL volume. Phase 2 shows the
difference with real Debezium events.

## 7. Migrations: forward-only and immutable
`simulator migrate` applies `app_db/migrations/*.sql` in order, once each, each in a transaction,
and stores a checksum. Editing an applied file is refused. Why: if `001` means different things
in dev and prod, the environments drift apart without anyone noticing. A change is always a new
file. A Postgres advisory lock stops two app instances from migrating at the same time.

## 8. Discrete-event simulation
Instead of "every second, check every order", each entity schedules its own next event in a
heap. The loop pops the earliest, jumps the clock to it, and handles it. The cost is O(log n) per
event, and the same code runs in real time (`speed=1`), compressed (`speed=60`) or as fast as
possible (`speed=0`, used by tests).

Other choices worth noticing:
- **Poisson arrivals** (`random.expovariate`) with a daily demand curve: real order traffic is bursty and clustered at lunch and dinner.
- **Little's law** (L = λW) sized the courier fleet: 4 orders/min × 22 min per delivery ≈ 90 couriers busy at peak.
- **One event = one DB transaction**, so Debezium will emit an event's changes as one transaction.
- **Determinism**: a seeded `random.Random` and FIFO tie-breaking mean the same seed gives the same history. A bug report is then just a seed.

## 9. Testing pyramid for data apps
- **Unit (40 tests, ~1 s):** the state machine (every status pair), scheduler, clock, and the whole engine on an in-memory repository.
- **Integration (7 tests, ~15 s):** real Postgres. Run 2 simulated hours, then check business invariants with SQL (`test_simulation_invariants.py`). Each query returns the rows that *break* a rule, so an empty result means the rule holds. This exact pattern returns as dbt tests in Phase 4.

## Interview questions this phase prepares you for

**"How would you generate realistic test data for a pipeline?"**
A stateful simulator, not random rows: a state machine for the lifecycle, Poisson arrivals with
a daily curve, guarded updates, real deletes. Seeded for reproducibility. Chaos knobs for late
data, bad records and bursts. Invariant tests prove it is consistent.

**"Why shouldn't analytics query the production database directly?"**
Heavy scans compete with user transactions (locks, I/O, buffer cache). The OLTP schema is
normalized and stores current state only, so history is lost. Read replicas help with load, but
not with history or modeling. CDC into a lakehouse fixes both.

**"CDC vs `updated_at` incremental extracts?"**
Extracts miss intermediate states and hard deletes, depend on the app setting `updated_at`
correctly, and put query load on the source. Log-based CDC reads the WAL: every change, deletes
included, in commit order, with low source impact. The costs: replication slots must be watched
(Phase 2), and consumers must handle ordering and duplicates.

**"How do you handle a GDPR deletion across systems?"**
Delete at the source. The FK keeps financial records but nulls the person. CDC carries the
delete downstream, and silver applies it with MERGE (Phase 3). Bronze and old Iceberg snapshots
still hold the data, so you also need snapshot expiry and a retention policy. That is part of the
Phase 3 story.

**"What's optimistic concurrency?"**
Make the write conditional on the state you read (`WHERE status = 'placed'`, or a version
column) and check the affected row count, instead of holding locks.

**"Why REPLICA IDENTITY FULL? What does it cost?"**
See section 6. It costs more WAL volume and network traffic, so use it only on tables that need it.
