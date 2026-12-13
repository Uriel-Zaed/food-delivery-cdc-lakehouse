# Data contracts

A data contract is the promise a producing team makes about a dataset: what it contains, what
each field means and whether it can be null, who owns it, how fresh it is, and how it may change.
Here, one YAML file per dataset, reviewed in pull requests like code.

## Format
```yaml
dataset: orders
version: 2                       # bump when the contract changes
owner: orders-team (Order Service)
description: ...
table: app.orders                # where the producer stores it
topic: cdc.app.orders            # where consumers read it
primary_key: [order_id]          # also the Kafka message key -> per-key ordering
compatibility: FULL_TRANSITIVE   # applied to the Schema Registry subject
freshness_minutes: 5             # SLA, checked by Dagster in Phase 4
fields:
  - {name: status, type: string, required: true, allowed: [placed, accepted, ...]}
  - {name: delivery_lat, type: double, required: true, pii: true}
rules:                           # semantic checks; violating rows go to the DLQ in Phase 3
  - name: tip_is_reasonable
    expression: "tip_cents <= 10 * greatest(subtotal_cents, 100)"
```
Types: `long`, `int`, `string`, `boolean`, `double`, `timestamp`.

The source may have **more** columns than the contract. Consumers may only rely on what is
contracted; anything else can change without notice.

## Where each part is enforced
| Part | Enforced by | When |
|---|---|---|
| fields, types, required | `cdc contracts check-source` against Postgres | producer CI, on every migration |
| compatibility | Schema Registry, per subject (`make contracts-apply`) | every time Debezium registers a schema |
| fields vs the registered Avro schema | `cdc contracts check-registry` | CI e2e job, `make contracts-check` |
| rules, allowed values | Spark contract gate → DLQ | Phase 3 |
| freshness | Dagster freshness checks | Phase 4 |
| pii | masking and GDPR deletes downstream | Phase 3–4 |

## Why FULL_TRANSITIVE
- **BACKWARD**: new consumer code can read old data. Needed because bronze keeps all history and gets replayed.
- **FORWARD**: old consumer code can read new data. Needed because the producer deploys before every consumer has upgraded.
- **FULL** = both. **TRANSITIVE** = against every version ever registered, not only the previous one.

With Debezium, that means: adding a nullable column is fine. Dropping or retyping a column, or
adding a NOT NULL column without a default, is rejected, even an innocent-looking `int → bigint`.

## Changing a contract
1. Additive change (new nullable column): add the field to the YAML in the same PR as the migration, and bump `version`.
2. Breaking change: talk to consumers first. Options are a new column instead (keep the old one), or a new topic/version (`cdc.app.orders_v2`) with a migration period. Relaxing a subject's compatibility temporarily is a deliberate, reviewed act. See the runbook.
