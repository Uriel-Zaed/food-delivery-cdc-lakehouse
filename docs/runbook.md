# Runbook

Symptoms → cause → fix. Each phase adds the incidents its components can cause.

## Phase 1: app database and simulator

### `make up` fails with "port is already allocated"
Something else (often a local Postgres) uses port 5432.
**Fix:** set `POSTGRES_PORT=5433` in `.env` (copy `.env.example`), then `make up`. Every host port
has such a variable (`CONSOLE_PORT`, `CONNECT_PORT`, `KAFKA_PORT`, `SCHEMA_REGISTRY_PORT`,
`REDPANDA_ADMIN_PORT`, `GRAFANA_PORT`, `PROMETHEUS_PORT`, `MINIO_PORT`, `MINIO_CONSOLE_PORT`,
`ICEBERG_REST_PORT`, `SPARK_UI_PORT`), so a second copy of the stack can run
next to the first under another `COMPOSE_PROJECT_NAME`.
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

## Phase 5a: observability

Grafana at http://localhost:3000 (dashboard **CDC pipeline**, read-only without login; admin in
`.env`), Prometheus at http://localhost:9090. Start with `make observe-up` after `make cdc-up`.
Every alert below links here. Severity `page` = act now; `ticket` = working hours.
The alert timings quoted were measured in drills with the simulator writing at 1x speed.

### Alert: CDC retained WAL high
**Severity: page.** `cdc_slot_retained_wal_bytes` > 256 KiB for 1 minute.
**Meaning:** the slot pins that much WAL on the Postgres disk and it is not being released. Left
alone this fills the app database's disk (see
[the replication slot's retained WAL keeps growing](#the-replication-slots-retained-wal-keeps-growing)).
**Check:** the dashboard's "Connector task" and "Heartbeats in Kafka" stats; `make cdc-status`;
`make cdc-slot`. The usual cause is one of the alerts below firing too.
**Fix:** resume or restart the connector (`make cdc-resume`, or
`docker compose --profile tools run --rm cdc-tools restart`). The WAL drains within seconds once
Debezium confirms an LSN. **Time to act:** free disk ÷ "WAL write rate" panel. If the connector
can't come back before the disk fills, drop the slot (data loss for CDC, re-snapshot after).
**Drill (pause, simulator at 1x):** paused at 18:46:17. Retained WAL grew at about 2 kB/s,
crossed 256 KiB after 2m26s, the alert went Pending at +2m33s and **fired at +3m33s** (peak
338 KiB). `make cdc-resume` at 18:50:13: the WAL drained to 12.8 kB within 31 s and the alert
cleared at +37 s. A second pause (19:02:21) gave the same picture: WAL page at +3m19s,
heartbeat page at +2m59s, everything Normal 42 s after resume.
[Screenshot of the second pause](img/drill-pause-wal-firing.png). `make cdc-verify` afterwards: every
table OK.
**Seen by accident:** the integration tests recreate `delivery_test` on the same Postgres. WAL is
per *cluster*, so that burst (about 35 MB) was retained by the slot until Debezium's next
confirmation: retained WAL hit 34 MB, the alert went Pending, and recovered before its 1-minute
`for` ran out. This is why the heartbeat exists, and why the alert waits a minute.

### Alert: CDC heartbeat stale
**Severity: page.** Fewer than 1 heartbeat reached topic `cdc.cdc.heartbeat` in 2 minutes
(healthy: about 12).
**Drills:** pause → Pending at +1m59s, **firing at +2m59s**, while the row in Postgres stayed 0–10 s
old. `kill -9` on Connect → firing at +2m51s. Both cleared about 25 s after recovery.
**Meaning:** nothing is flowing end to end, whatever the cause: Connect down, task paused or
FAILED, Postgres unreachable, Redpanda down.
**Check:** which other alert is firing; the "Connector and task state" panel; Connect logs
(`docker compose --profile cdc logs --tail 100 connect`).
**Note:** the "age of cdc.heartbeat row" line can look healthy while this fires. With the
connector *paused*, Debezium keeps updating the row but delivers nothing. Trust the delivered count.

### Alert: CDC connector or task not RUNNING
**Severity: ticket.** No `kafka_connect_connector_status{status="running"}` or
`kafka_connect_connector_task_status{status="running"}` series for `postgres-app`, for 1 minute.
**Meaning:** the connector or its task is PAUSED, FAILED, UNASSIGNED or deleted, or Kafka Connect
itself is down (its metrics vanish, and `up{job="kafka-connect"}` is 0).
**Fix:** `make cdc-status`. PAUSED → `make cdc-resume`. FAILED → read the trace in
`make cdc-status` / Connect logs; a 409 from the registry is
[the schema incompatibility case](#task-failed-schema-being-registered-is-incompatible-http-409).
Connect down → `docker compose --profile cdc up -d connect` (see
[Kafka Connect crashed or was killed](#kafka-connect-crashed-or-was-killed)).
**Drills:** pause → Pending after 13 s, **firing after 1m13s**, cleared 17 s after resume.
`docker kill -s KILL fd-obs-connect-1` (18:51:59) → Pending after 11 s (the scrape failed, the
series went stale at once), **firing after 1m11s**; "slot inactive" fired at +2m11s and the
heartbeat page at +2m51s. Retained WAL reached 233 KiB in those 3 minutes, just under the page
threshold. Docker did *not* restart the container (`docker kill` counts as a manual stop for
`restart: unless-stopped`; a JVM crash inside would be restarted). After
`docker compose --profile cdc up -d connect` (18:55:04) all three alerts cleared within 26 s and
the slot drained to 4.6 kB. [Screenshot](img/drill-kill-connect.png).

### Alert: CDC replication slot inactive
**Severity: ticket.** `cdc_slot_active < 1` for 2 minutes, or the slot `dbz_app` is missing.
**Meaning:** no client is streaming from the slot, so it can't advance. Pausing does *not* trigger
this (Debezium keeps the replication connection open); a dead Connect does.
**Fix:** as for "connector not RUNNING". If the slot is gone (someone dropped it, or
`max_slot_wal_keep_size` invalidated it: `cdc_slot_lost = 1`), CDC must re-snapshot: delete and
re-register the connector with `snapshot.mode=initial`, and tell consumers.

### Alert: CDC capture lag high
**Severity: ticket.** Debezium `MilliSecondsBehindSource` > 30 s for 2 minutes (normal: under 0.5 s).
**Meaning:** Debezium processes changes much later than they were committed. Causes: a write burst
(bulk update, backfill), Redpanda slow or throttling, Connect starved of CPU/heap (see the JVM heap
panel), Debezium queue full ("queue free capacity" near 0).
**Note:** the value is per *last event*; it freezes while nothing streams. Read it with the
heartbeat count.

### Alert: Kafka consumer lag growing
**Severity: ticket.** A consumer group is more than 100 messages behind and further behind than
10 minutes ago, for 5 minutes.
**Meaning:** a downstream consumer (Phase 3: Spark) is slower than the producer or stopped.
**Fix:** check the consumer's logs and throughput; scale it or fix it. It becomes urgent as lag
age approaches topic retention (24 h): past that, unread events are deleted.
**Drill:** a consumer group `drill-slow-consumer` read one message of
`cdc.app.courier_locations` and stopped (`rpk topic consume ... -g drill-slow-consumer -n 1`).
Its lag passed 100 about a minute and a half later, the alert went Pending at 18:57:00 and fired
at 19:02:00 (lag 230). `rpk group delete drill-slow-consumer` cleared it.
Note: `rpk group describe` showed lag 325 while the metric said 116. Redpanda's metric counts only
partitions the group has committed offsets for; rpk counts uncommitted partitions from offset 0.

### Grafana shows "No data", or a target is down
`make ps`; Prometheus → Status → Targets (http://localhost:9090/targets). `postgres` down: the
exporter can't log in. Run `make observe-setup` (creates the `monitor` role; needs `make cdc-up`
first for the heartbeat grant). `kafka-connect` down: Connect is down, or the image was built
before Phase 5a (no JMX agent): `make observe-up` rebuilds it.

### I edited a dashboard or alert rule and nothing changed
Dashboards reload from `observe/grafana/dashboards/` every 30 s; UI edits are refused on purpose.
Alert rules and the datasource load at start: `docker compose --profile observe restart grafana`.
Prometheus: `make observe-reload`. Alert-group `interval` must be a multiple of 10 s, or Grafana
refuses to start (check `docker compose --profile observe logs grafana`).
