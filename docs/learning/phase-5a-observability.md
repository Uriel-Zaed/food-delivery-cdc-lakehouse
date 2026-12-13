# Phase 5a learning notes: observing a CDC pipeline

What to monitor on a change-data-capture pipeline and why, how the metrics get out of each
component, what should wake someone up at 3 a.m., and the interview questions it prepares you for.
Numbers come from real drills on this repo (laptop, demo traffic of about 0.5 kB/s of WAL).

## 1. Why CDC needs its own monitoring
Phase 2 ended with a scary sentence: *a replication slot nobody reads keeps WAL forever*. The
failure is silent. Nothing errors in the app, Postgres keeps answering, Redpanda is healthy. The
only symptoms are a number growing in `pg_replication_slots` and topics that stop receiving data.
By the time anyone notices (the disk is full, the app is down, or a dashboard downstream is a day
old) it's an incident. Monitoring turns "someone runs `make cdc-slot` by hand" into a graph with
history and an alert with a runbook.

## 2. Three layers, three points of view
No single component sees the whole pipeline, so each layer gets its own metric source:

| Layer | Knows | Exporter | Key metrics |
|---|---|---|---|
| Source: Postgres | how much WAL the slot pins, whether anyone reads it | `postgres_exporter` + custom SQL | `cdc_slot_retained_wal_bytes`, `cdc_slot_active`, `cdc_wal_written_bytes` |
| Capture: Debezium on Kafka Connect | connector/task state, how far behind the source it is | JMX exporter javaagent | `kafka_connect_connector_task_status{status}`, `debezium_metrics_millisecondsbehindsource` |
| Transport: Redpanda | what was produced, what consumers have read | built-in `/public_metrics` | `redpanda_kafka_records_produced_total{redpanda_topic}`, `redpanda_kafka_consumer_group_lag_sum` |

How the numbers travel: each exporter serves plain text over HTTP (`/metrics`); **Prometheus
pulls** every 15 s and stores time series; **Grafana** queries Prometheus with PromQL for the
dashboard and, every 20 s, for the alert rules.

**Try it:** `curl -s localhost:9090/api/v1/query --data-urlencode 'query=cdc_slot_retained_wal_bytes'`
or open Prometheus at http://localhost:9090 and type a metric name.

### JMX, briefly
Java services publish metrics as **MBeans** (JMX). The Prometheus JMX exporter runs as a
`-javaagent` inside the Connect JVM, reads the MBeans and serves them in Prometheus format. Its
rules (`cdc/connect/metrics.yaml`) pick and rename attributes. One trick worth knowing: the
connector `status` is a *string*, and Prometheus stores only numbers, so it becomes a series with
value 1 and the state as a label:
```
kafka_connect_connector_task_status{connector="postgres-app", task="0", status="running"} 1
```
When the task is paused, that series disappears and `status="paused"` appears. Alerting on
`absent(...{status="running"})` therefore also catches "Kafka Connect is down" (no series at all).

## 3. Golden signals, translated for data
Google's SRE book names four golden signals for services: latency, traffic, errors, saturation.
For a data pipeline they map like this, plus one data teams care about most, **freshness**:

| Signal | Service meaning | In this pipeline |
|---|---|---|
| Latency | request duration | capture lag: commit in Postgres → seen by Debezium (`MilliSecondsBehindSource`, 20–450 ms here) |
| Traffic | requests/s | events/s per topic (broker-side) and WAL bytes/s (source-side) |
| Errors | failed requests | task FAILED, records failing conversion, registry 409s |
| Saturation | how full a resource is | retained WAL vs disk, Debezium queue free capacity, consumer lag vs topic retention (24 h) |
| Freshness | — | how old the newest data is at the destination. Phase 5b measures it per Iceberg table; for now the heartbeat is the proxy |

Volume and schema are the other two "data observability" pillars: volume anomalies come later with
Dagster checks, and schema changes are already guarded by contracts (Phase 2).

## 4. The heartbeat, and a drill that changed the alert
Debezium updates `cdc.heartbeat` every 10 s. That row change goes through the WAL, the slot,
Debezium, Connect and lands in topic `cdc.cdc.heartbeat`, so it doubles as a **synthetic
transaction**: if heartbeats arrive in Kafka, the whole path works.

The first version of the alert measured the *age of the row in Postgres*. The pause drill proved it
wrong: with the connector paused, Debezium's streaming thread kept reading the WAL and kept
updating the row every 10 s (row age stayed at 0–10 s), but **nothing reached Redpanda** (0
heartbeats in the topic). The alert now counts heartbeats *delivered to the broker* in the last
2 minutes. Lesson: measure the symptom where the consumer sees it, not where the producer writes.

## 5. What pages at 3 a.m., and what waits for the morning
A **page** interrupts a human now. It must be urgent, actionable and real. Everything else is a
**ticket** (or just a dashboard panel).

| Alert | Severity | Why |
|---|---|---|
| Retained WAL high | page | The analytics pipeline is about to take down the *app's* database. Every minute of waiting costs disk. |
| Heartbeat stale (none delivered in 2 min) | page | End-to-end symptom: no change is flowing, whatever the cause. |
| Connector or task not RUNNING | ticket | A cause. It explains the pages; alone it's often a restart or rebalance that heals in seconds. |
| Slot inactive | ticket | A cause of WAL growth; the WAL page fires if it matters. |
| Capture lag > 30 s | ticket | Degraded, not down. Investigate capacity in working hours. |
| Consumer lag growing | ticket | A downstream consumer is slow. Urgent only near topic retention (24 h). |

Rules of thumb used here:
- **Page on symptoms, ticket on causes.** Users feel symptoms; causes are for diagnosis.
- **Every alert has a runbook link** and a description that says why it matters. If you can't
  write the runbook section, the alert is not actionable: delete it.
- **`for:` durations** filter blips (Pending → Firing). Short where cost compounds (WAL: 1 min),
  longer where blips are normal (lag: 2–5 min).
- **No data is a decision.** A missing slot is worse than an inactive one (fire). An `absent()`
  rule returns nothing when healthy (OK).

## 6. Alert fatigue
When alerts fire often and nothing is wrong, people stop reading them, and then miss the real one.
Defences used or planned here:
- Few alerts (six), each mapped to a runbook section and a drill that proved it fires.
- Thresholds from measurements, not guesses: healthy retained WAL peaked at about 90 KiB, so the
  threshold is 256 KiB (about 3× headroom), and the dashboard shows the line.
- Severity routing: only two of six alerts may page.
- Planned: inhibition (don't send "connector not RUNNING" while "heartbeat stale" is paging for the
  same outage), and SLO burn-rate alerts on freshness (Phase 5b) replacing fixed thresholds.
- Review: an alert that fired and needed no action is a bug in the alert.

## 7. The drills
Run with the simulator writing live traffic at 1x. Times are Grafana's alert state history
(evaluated every 20 s) plus a 10-second recorder of Prometheus values; details per alert in the
[runbook](../runbook.md#phase-5a-observability).

| Drill | Alert | Pending | Firing | Cleared after recovery |
|---|---|---|---|---|
| `make cdc-pause` (18:46:17) | connector or task not RUNNING | +13 s | **+1m13s** | 17 s after resume |
| | retained WAL high (crossed 256 KiB at +2m26s, peak 338 KiB) | +2m33s | **+3m33s** | 37 s (WAL back to 12.8 kB in 31 s) |
| | heartbeat stale, Postgres-row version (the first design) | never | never | row stayed 0–10 s old |
| `make cdc-pause` again (19:02:21) | heartbeat stale, delivered-to-Kafka version | +1m59s | **+2m59s** | 22 s after resume |
| | retained WAL high | +2m19s | **+3m19s** | 42 s |
| `docker kill -s KILL` Connect (18:51:59) | connector or task not RUNNING | +11 s | **+1m11s** | 26 s after restart |
| | replication slot inactive | +11 s | **+2m11s** | 26 s |
| | heartbeat stale | +1m51s | **+2m51s** | 26 s |
| | retained WAL high | — | did not fire: 233 KiB in 3 min, just under the threshold | |
| consumer group stops reading (`rpk ... -n 1`) | consumer lag growing | 18:57:00 | **19:02:00** (lag 230) | after `rpk group delete` |
| integration tests recreate `delivery_test` (an accident) | retained WAL high (34 MB for ~45 s) | 18:57:00 | did not fire: back to normal before the 1-min `for` | |

After the drills, `make cdc-verify` showed every table identical to Postgres: no data lost.

Reading the table:
- **Time to page ≈ time for the symptom to cross its threshold + `for`.** The connector alert is
  fast because its symptom is immediate (the series vanishes); the WAL page depends on traffic.
  At 2 kB/s of WAL it took 2.5 minutes to reach 256 KiB. A busy production database writes MBs/s,
  so the same alert would fire in seconds, which is why production thresholds are sized against
  free disk, not against a laptop.
- **The `kill -9` did not page on WAL** within 3 minutes. It did page on the heartbeat. Two
  symptom alerts cover each other's blind spots.
- **`for: 1m` earned its keep** in the accident: a 34 MB burst of WAL from another database
  went Pending and recovered without paging anyone.

## 8. Provisioning as code
Nothing in Grafana is clicked together. `observe/` holds the datasource (fixed uid `prometheus`),
the dashboard JSON and the alert rules; Grafana loads them at start and refuses UI edits to the
dashboard. A pytest suite parses every file, checks each alert links to a real runbook heading, and
(e2e) asks the live Prometheus whether every metric an alert or panel queries is actually scraped.
That last test exists because the classic monitoring bug is an alert on a metric that was renamed:
it evaluates "no data" forever and never fires.

Two Grafana gotchas met on the way: alert-group intervals must be a multiple of 10 s (the server
refused to start on 15 s), and Grafana does **not** expand `$ENV_VARS` in alert-rule files, so the
runbook base URL is a literal.

## Interview questions this phase prepares you for

**"How do you monitor a Debezium/CDC pipeline?"**
Three layers. Source: retained WAL per slot and whether the slot is active (the disk-full risk).
Connector: task state, `MilliSecondsBehindSource`, events/s, queue capacity. Broker: throughput per
topic and consumer lag. Plus an end-to-end heartbeat that travels the whole path.

**"What would you page on?"**
Symptoms that hurt users or the source system and won't heal alone: WAL filling the source disk,
and no data flowing end to end. Connector state, lag and slot status are tickets that explain the
page.

**"What's the difference between capture lag and consumer lag?"**
Capture lag: commit in the source → event in Kafka (Debezium's `MilliSecondsBehindSource`).
Consumer lag: messages in Kafka not yet read by a consumer group (offsets). A healthy connector
with a stuck consumer has zero capture lag and growing consumer lag, and the reverse is possible.

**"Why did the heartbeat look healthy while the connector was paused?"**
Pausing stops Kafka Connect from polling the task, but Debezium's own streaming thread keeps
reading the WAL into its internal queue and keeps executing the heartbeat action query. The row
in Postgres stays fresh; nothing is produced, and the slot is not confirmed, so WAL grows. Measure
delivery, not activity.

**"Push vs pull metrics?"**
Prometheus pulls: the server controls the rate, a dead target is visible immediately (`up == 0`,
series go stale), and there is no client-side buffering. Push (StatsD, OTLP, Pushgateway) suits
short-lived jobs and firewalled sources. Batch jobs that finish before a scrape need push.

**"What is alert fatigue, and how do you prevent it?"**
Alerts that fire without needing action train people to ignore alerts. Keep few, symptom-based
pages; measure thresholds; use `for:` durations; route by severity; group and inhibit; review every
page that needed no action.

**"How would this change in production?"**
WAL alert relative to free disk plus `max_slot_wal_keep_size` and an alert on invalidated slots;
long-term metric storage (remote write to Mimir/Thanos/managed); Alertmanager or Grafana contact
points to PagerDuty/Slack with inhibition; per-table freshness SLOs with burn-rate alerts; and
recording rules for expensive queries.
