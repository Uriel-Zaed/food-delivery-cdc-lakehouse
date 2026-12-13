# ADR 0017: CDC alerts: page on symptoms, ticket on causes, every alert has a runbook

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
With metrics in Prometheus (ADRs 0015, 0016) it is easy to alert on everything, and a pager that
fires all the time gets ignored. We need a small set of alerts that each mean "someone must act",
a rule for which ones wake a person up, and a link from every alert to what to do.

## Decision
Six Grafana-managed rules in `observe/grafana/provisioning/alerting/cdc-rules.yaml`, evaluated
every 20 s (Grafana requires a multiple of its 10 s scheduler):

| Alert | Fires when | `for` | Severity |
|---|---|---|---|
| CDC retained WAL high | slot holds > 256 KiB of WAL | 1m | **page** |
| CDC heartbeat stale | no Debezium heartbeat reached Redpanda in 2 min | 1m | **page** |
| CDC connector or task not RUNNING | `status="running"` series absent (paused, failed, deleted, Connect down) | 1m | ticket |
| CDC replication slot inactive | `cdc_slot_active < 1`, or the slot is gone | 2m | ticket |
| CDC capture lag high | MilliSecondsBehindSource > 30 s | 2m | ticket |
| Kafka consumer lag growing | a group > 100 messages behind and further behind than 10 min ago | 5m | ticket |

- **Page on symptoms** that hurt users or the source system and won't heal on their own: WAL
  filling the app database's disk, and the pipeline delivering nothing end to end.
  **Ticket on causes** (connector state, slot, lag): they explain a page, and alone they are often
  short-lived (a rebalance, a restart).
- **`for`** turns a single bad sample into a sustained condition (Pending → Firing). Short (1 min)
  where the cost of waiting grows every minute (WAL), longer where blips are normal (lag).
- **Every rule has `runbook_url`** pointing at a `docs/runbook.md` section named after it, and a
  description that says why it matters. A test fails if the anchor does not exist.
- **No-data handling is explicit per rule.** The slot rule treats "no data" as firing (a dropped
  slot is worse than an inactive one); `absent()`-based rules return nothing when healthy, so
  "no data" means OK; the heartbeat rule treats a missing topic as firing.
- Thresholds are sized for this laptop (healthy retained WAL peaks at about 90 KiB). In production
  the WAL rule would compare against free disk (for example 10%) or use `max_slot_wal_keep_size`
  with an alert on `cdc_slot_lost`.
- **Routing is out of scope**: no contact point is provisioned, so alerts show in Grafana (alert
  list on the dashboard, Alerting → Alert rules). Adding Slack or PagerDuty is a contact point and
  a notification policy matching `severity=page`.

## Consequences
- Pausing the connector for a drill fires "not RUNNING" within about 1.5 min and the WAL page a
  few minutes later at demo traffic. That is intended: a pause is an outage for consumers.
- The heartbeat rule measures arrival in Kafka, not the `cdc.heartbeat` row in Postgres. The
  pause drill showed why: with the connector paused, Debezium kept updating the row every 10 s
  while nothing reached Redpanda. The row age stays on the dashboard as a diagnostic.

## Alternatives considered
- **Alert on everything Debezium exposes** (queue capacity, errors, rebalances): noisy; those are
  dashboard panels for diagnosis, not pages.
- **Rate-based WAL alert** (`deriv(retained) > 0 for 10m`): catches a stuck slot earlier at low
  traffic but fires on every slow drain; the absolute threshold is easier to reason about.
- **SLO burn-rate alerts** on freshness: the right model once Phase 5b measures end-to-end
  freshness per table; it will replace the heartbeat page.
