# Runbook

Symptoms → cause → fix. Each phase adds the incidents its components can cause.

## Phase 1: app database and simulator

### `make up` fails with "port is already allocated"
Something else (often a local Postgres) uses port 5432.
**Fix:** set `PG_HOST_PORT=5433` in `.env` (copy `.env.example`), then `make up`.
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
