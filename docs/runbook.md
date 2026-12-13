# Runbook

Symptoms → cause → fix. Each phase adds the incidents its components can cause.

## Phase 1: app database and simulator

### `make up` fails with "port is already allocated"
Something else (often a local Postgres) uses port 5432.
**Fix:** set `POSTGRES_PORT=5433` in `.env` (copy `.env.example`), then `make up`.
For integration tests also export `DATABASE_URL=postgresql://delivery:delivery@localhost:5433/delivery`.

### Simulator logs "data from a faster run reaches ..., so the clock starts there"
A `make simulate-fast` run wrote event times hours in the future. The simulator refuses to move
time backwards, so live mode starts after them.
**Fix (for a real-time demo):** `make clean seed simulate`.

### Orders pile up in `accepted`, and `no_courier` cancellations rise
Demand is higher than courier capacity. By Little's law, busy couriers ≈ order rate × time per
delivery (about 4/min × 22 min ≈ 90 at peak, with 150 couriers × 75% online).
**Fix:** lower `SIM_ORDERS_PER_MINUTE_PEAK` or `SIM_BURST_MULTIPLIER`. During a burst this is the
expected, realistic behaviour.

### `migration ... changed after it was applied`
Someone edited an applied migration file. Applied migrations are immutable.
**Fix:** revert the edit and put the change in a new numbered file (`002_...sql`).
In a throwaway dev setup, `make clean` resets everything.

### Docker Desktop is slow or out of memory
Check `docker stats`. Phase 1 needs under 1 GB. In later phases, start only the profiles you need,
and give Docker Desktop 8 GB (Settings → Resources).

## Phase 2: change data capture

Commands: `make cdc-status`, `make cdc-slot`, `make cdc-tail`, `make cdc-verify`, Console at
http://localhost:8080. Each incident below was reproduced on purpose; the results are real.

### The replication slot's retained WAL keeps growing
`make cdc-slot` shows `retained_wal` rising and `active = f`, or `not_yet_confirmed` rising.
**Cause:** the connector is down, paused or FAILED. Postgres must keep every WAL segment the slot
has not confirmed. Left alone, **this fills the database disk and takes the app down**, which
makes it the most important CDC alert.
Observed: with the connector paused, retained WAL grew from 29 kB to 252 kB in 2 minutes at demo
traffic. Production volumes produce GBs per hour.
**Fix:** `make cdc-status` → fix the cause → `make cdc-resume` or `cdc restart`. If the connector
is gone for good, drop the slot (`SELECT pg_drop_replication_slot('dbz_app')`): that is data loss
for CDC, so take a new snapshot afterwards.
**Prevent:** alert on retained WAL (Phase 5), keep the heartbeat on, and set
`max_slot_wal_keep_size` in production so a dead slot is invalidated before the disk fills.

### Kafka Connect crashed or was killed
Drill: `kill -9` on Connect while the app was writing. The slot went inactive (201 kB retained).
After `docker compose --profile cdc up -d connect` the task resumed from the LSN stored in the
`_connect_offsets` topic, and `make cdc-verify` showed every table identical.
**Note:** delivery is *at-least-once*. Events sent after the last offset commit (every 5 s here)
are sent again after a crash. This run produced 0 duplicates, but consumers must still deduplicate
(by LSN + key). Phase 3 does that.

### Postgres restarted or was unreachable
Drill: Postgres stopped for 30 s. Debezium logged `RetriableException`, backed off, reconnected and
resumed from its stored LSN. The task never left RUNNING, and no data was lost. Nothing to do.

### Task FAILED: "Schema being registered is incompatible" (HTTP 409)
Drill: `ALTER TABLE app.orders ALTER COLUMN tip_cents TYPE bigint` with the app running.
**Cause:** the new Avro schema breaks the subject's `FULL_TRANSITIVE` compatibility (old
consumers can't read a long as an int). The registry refused it, and the task stopped rather than
publish data consumers can't read. That is the intended behaviour. The slot now retains WAL.
**Should have been caught by:** `make contracts-check` / CI (`orders.tip_cents: type bigint (long) != contract int`).
**Fix, choose one deliberately:**
1. Revert the change in Postgres. Changes already written to the WAL were decoded with the new column type, so a restart will most likely hit them and fail again (not tested here). Treat this as an option only before the app has written any rows.
2. Accept it as a new contract version: agree with consumers, update `contracts/orders.yaml`, then
   ```bash
   curl -X PUT -H 'Content-Type: application/json' -d '{"compatibility":"BACKWARD"}' localhost:18081/config/cdc.app.orders-value
   make cdc-status   # FAILED
   docker compose --profile tools run --rm cdc-tools restart
   curl -X PUT -H 'Content-Type: application/json' -d '{"compatibility":"FULL_TRANSITIVE"}' localhost:18081/config/cdc.app.orders-value
   ```
   Done in the drill: version 3 was registered, and `cdc-verify` showed orders OK.
3. For a truly breaking change: publish to a new topic version and migrate consumers.

### Connector shows RUNNING but no events arrive
Check `make cdc-slot` (is `since_last_heartbeat` recent?), check that the table is in the
publication (`SELECT * FROM pg_publication_tables`), and check
`docker compose --profile tools run --rm cdc-tools tail <table> --from-beginning`.
A table created outside the `app` schema is not captured: that's by design.

### `make cdc-verify` reports MISMATCH
Most likely the simulator was still writing (changes after the check started). Run `make stop-sim`
and verify again. A persistent mismatch is a real bug: keep the topics (don't `make clean`) and
replay it with `docker compose --profile tools run --rm cdc-tools tail <table> --from-beginning`.

## Phase 3: streaming lakehouse

Commands: `make stream-logs` (one JSON line per micro-batch), Spark UI at http://localhost:4040
(the job description names the batch and step, e.g. `cdc batch 43: silver merge orders`),
`make stream-verify`, `make lake-sql Q=...`, MinIO console at http://localhost:9001. Each incident
below was reproduced on purpose; the numbers are real.

### Spark was killed or crashed mid-batch
**Symptom:** the `spark` container restarts (restart policy), or `stream-logs` shows
`query cdc stopped: ...` followed by the container exiting.
**What happens:** the checkpoint (`s3a://checkpoints/lakehouse/cdc`) has the batch's offsets but
not its commit, so on restart Spark runs the *same* batch again. Bronze appends already done are
skipped (`fd.batch-id` snapshot markers), silver MERGEs are LSN-guarded.
Observed: `kill -9` at 17:15:18 during `cdc batch 43: silver merge courier_locations`, down 60 s.
On restart batch 43 re-ran with the same 49 events, then batch 44 took the 60 s backlog.
`make stream-verify`: 8,380 offsets, 0 duplicates, 0 gaps; silver equal to Postgres.
**Fix:** none needed. `make stream-up` if it does not come back by itself. **Never delete a
checkpoint to "fix" a stream**: Spark would restart from the earliest Kafka offsets (all of
retention) and only the batch markers would stop it from double-appending.

### `ValidationException: Cannot commit, missing data files` in the Spark log
**Cause:** `make lake-maintain` compacted a table while a MERGE was writing to it. Iceberg's
optimistic concurrency refuses the MERGE's commit because files it read are gone.
Observed: the first maintenance run under traffic made the CDC query die on `silver.couriers`
(the container restarted and replayed the batch, no data lost). The fix in code: conflicting
MERGEs are retried up to 4 times (`merge_with_retry`), now logged as `commit conflict (attempt
1/4), retrying`. A burst of these means maintenance runs too often or the trigger is too short.

### `make stream-verify` reports gaps or duplicates
**Gaps** usually mean Spark has not caught up: the command waits for the lake to reach Kafka's
end offsets, but a FAILED query never will. Check `make stream-logs`. Gaps that stay after
Spark caught up mean data was lost (a deleted checkpoint plus expired Kafka retention).
**Duplicates** would mean an append ran twice: check the bronze table's snapshots for two with
the same `fd.writer-id` and `fd.batch-id`
(`make lake-sql Q="SELECT summary FROM bronze.orders.snapshots"`).

### Silver differs from Postgres
`stream-verify` separates real differences from **quarantined** rows: an order whose latest change
broke a contract rule (e.g. `tip_is_reasonable`) is *expected* to hold its last valid state in
silver. Its rows are in `bronze.quarantine` and on `dlq.<table>`; the headers `dlq.stage`,
`dlq.reasons`, `dlq.source` (topic/partition/offset) say why and where from.
**Fix the data, not the lake:** once the app writes a valid value again, the next change replaces
the row in silver.

### Decode errors in quarantine (`decode:schema_not_found`, `decode:avro`)
The message was not Confluent Avro, or its schema id is not in the registry (deleted subject,
other cluster). The bytes are kept in `bronze.quarantine` and on the DLQ for replay. Silver for
that key is now behind; it catches up with the key's next change.

### MinIO or the REST catalog went away
**Symptom:** `query cdc stopped: ... Connection refused` / `UnknownHostException`, container restarts
until the store is back, then the stream resumes from its checkpoint.
Observed: MinIO stopped for 46 s under traffic. The metrics query failed after the AWS SDK's
retries (`UnknownHostException: minio`, 6 attempts), the app exited, Docker restarted it once,
and the queries started again 7 s after MinIO was back; the next batch took the backlog. No data
lost: Kafka kept the events and the checkpoint knew where to resume.
**Fix:** bring the store back (`docker compose --profile lake up -d minio iceberg-rest`). If
Spark gave up, `make stream-up`.

### The lake is slow to query / thousands of small files
One file per table per batch (every 20 s) plus a delete file per MERGE adds up: after 45 minutes
the lake had 1,298 data files and 449 delete files. **Fix:** `make lake-maintain` (41 s for all
21 tables: 1,298 → 21 data files, 449 → 0 delete files). `EXPIRE_MINUTES=5` also removes old
snapshots (1,427 → 353). Expired snapshots can't be time-travelled to.

### Spark container near its memory limit
Observed steady state: Spark 2.0-2.4 GB of its 3 GB cap (heap 1.5 GB, plus Metaspace, code cache,
Netty direct buffers and RocksDB state, all capped). If it gets OOM-killed, check
`docker stats`, then lower `LAKE_MAX_OFFSETS_PER_TRIGGER` (default 20,000 events per batch) so a
backlog is taken in smaller bites.
