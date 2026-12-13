# ADR 0008: Data contracts in git, enforced by CI and the Schema Registry

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
CDC publishes the producer's *physical* schema. Any migration is instantly a change to every
downstream consumer. We need a promise that is explicit, reviewed and enforced, without blocking
the app team on every additive change.

## Decision
- One contract YAML per dataset in `contracts/`: owner, key, typed fields with nullability, allowed values, PII, semantic rules, freshness SLA, compatibility mode.
- **Producer CI** checks the Postgres schema against the contracts (`check-source`), so breaking migrations fail before they ship.
- **Schema Registry** gets each subject's compatibility from the contract: `FULL_TRANSITIVE`.
- **Consumers** (Phase 3) enforce the semantic rules and route violations to a DLQ.

## Consequences
- Additive, nullable changes flow with no coordination. Drops, renames, retypes and new NOT NULL columns are blocked twice: in CI, and at runtime by the registry, where the connector stops rather than publishing.
- A blocked connector retains WAL, so a contract violation becomes an operational incident unless CI catches it first. That is why the CI check matters.
- The contract is a curated subset: the source can have internal columns consumers must not use.

## Alternatives considered
- **BACKWARD only** (the registry default): lets producers drop fields that old consumers still read.
- **Open Data Contract Standard (ODCS) / datacontract-cli**: richer and standard. Our format is a deliberately small subset that is easy to explain; migrating to ODCS later is mechanical.
- **No contracts, rely on dbt tests**: catches breakage after the data has landed, too late.
