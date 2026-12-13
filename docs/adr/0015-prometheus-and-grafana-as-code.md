# ADR 0015: Prometheus and Grafana, provisioned as code, for pipeline monitoring

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
Phase 2's failure drills showed that the most dangerous CDC failure is silent: a paused or dead
connector leaves the replication slot holding WAL until the Postgres disk fills. Until now the only
way to see it was to run `make cdc-slot` by hand. The platform needs metrics with history, a
dashboard that shows the whole path (source → Debezium → Redpanda), and alerts, all reproducible
on a fresh laptop and cheap enough to run next to the rest of the stack.

## Decision
- **Prometheus** (`prom/prometheus:v3.17.0`) scrapes every component every 15 s and keeps
  **2 days** of data (`--storage.tsdb.retention.time=2d`, capped at 512 MB). `mem_limit: 192m` (about 4,500
  series; ~70 MB of heap, the rest page cache).
- **Grafana** (`grafana/grafana:13.3.3`) draws the "CDC pipeline" dashboard and evaluates the
  alert rules. `mem_limit: 512m`: Grafana 13 uses about 250 MB at start and about 300 MB after
  half an hour (anonymous memory); with 256 MB and then 384 MB it sat at the limit under constant
  reclaim. Anonymous users get read-only Viewer access; the admin login
  comes from `.env` (`GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD`, dev defaults `admin`/`admin`).
- **Everything is provisioned from files** in `observe/`: the datasource (fixed uid `prometheus`),
  the dashboard JSON, and the alert rules. The dashboard provider sets `allowUiUpdates: false`, so
  the files are the source of truth and changes go through review like code.
- All of it runs in the Compose profile `observe` (ADR 0007): about 0.77 GB of limits in total
  (Prometheus 192 MB, Grafana 512 MB, postgres_exporter 64 MB); measured use about 0.45 GB.
  The plan said about 0.6 GB; Grafana 13 alone needs more headroom than that allows.

## Consequences
- `make observe-up` on a fresh clone gives the same dashboards and alerts as on any other machine.
  A test checks that the files parse and that every alert queries a metric that is really scraped.
- Pull-based scraping means a component that dies simply stops answering: Prometheus marks its
  series stale at once and `up == 0`, which alerts can use.
- 2 days is enough for drills and demos, not for capacity planning. Production would use remote
  write to long-term storage (Mimir, Thanos, a managed Prometheus).
- Grafana loses its UI-made state (users, silences) when the container is recreated. That is fine
  for a dev stack whose state is in git; production Grafana would get a database.

## Alternatives considered
- **Redpanda Console only**: good for browsing topics and the connector, but no history, no
  Postgres view and no alerting.
- **Prometheus Alertmanager instead of Grafana alerting**: the classic pairing, and better at
  routing, grouping and inhibition. Grafana alerting keeps rules, dashboard and alert list in one
  tool and one provisioning folder, which is easier to learn first. The rules are plain PromQL, so
  moving them to Prometheus rule files later is mechanical.
- **A hosted service** (Grafana Cloud, Datadog): less to run, but needs an account and an agent and
  breaks the "runs offline on a laptop" rule.
- **OpenTelemetry Collector in front of Prometheus**: worth it once there are traces and many
  services; for three metric endpoints it is one more moving part.
