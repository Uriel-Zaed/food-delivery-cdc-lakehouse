# Runbook

Symptoms → cause → fix. Each phase adds the incidents its components can cause.

## Phase 1: app database and simulator

### `make up` fails with "port is already allocated"
Something else (often a local Postgres) uses port 5432.
**Fix:** set `POSTGRES_PORT=5433` in `.env` (copy `.env.example`), then `make up`. Every host port
has such a variable (`CONSOLE_PORT`, `CONNECT_PORT`, `KAFKA_PORT`, `SCHEMA_REGISTRY_PORT`,
`REDPANDA_ADMIN_PORT`, `GRAFANA_PORT`, `PROMETHEUS_PORT`), so a second copy of the stack can run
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
