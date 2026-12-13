# ADR 0012: The contract gate in the stream: DLQ topics plus a quarantine table

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
Phase 2's contracts enforce schemas in producer CI and in the Schema Registry. Semantic rules
(`tip_cents <= 10 * greatest(subtotal_cents, 100)`) and allowed values can only be checked on
the data. `SIM_POISON_PCT` writes such rows: Postgres accepts them, the business doesn't.

## Decision
- **Bronze keeps everything decodable**, valid or not. It is the raw record and gets replayed
  if a rule turns out to be wrong.
- **The gate sits between bronze and silver.** Checks come from the contract YAML: `required`
  → `IS NOT NULL`, `allowed` → `IN (...)`, and `rules` evaluated *as written* with
  `F.expr()` (they are already SQL). A check fails only when it is FALSE (SQL CHECK semantics).
  Deletes are never gated: an erasure must always go through.
- **Rejected events go to two places**, each with a reason:
  - `dlq.<table>` topics: the **original Kafka bytes** with headers `dlq.stage`, `dlq.reasons`,
    `dlq.source` (topic/partition/offset). Re-publishing them after a fix is a plain produce.
  - `bronze.quarantine` (Iceberg): the same events, queryable with SQL (`stage`, `reasons[]`).
- Silver keeps the last **valid** state of a row; `lake verify` reports rows whose latest
  change is quarantined separately, as expected differences from Postgres.

## Consequences
- Bad data never reaches silver or anything built on it, and nothing is silently dropped:
  every Kafka offset is in bronze or in quarantine (verified per partition).
- DLQ writes are at-least-once (a crash between the DLQ produce and the quarantine commit can
  repeat them); the quarantine table is exactly-once. Consumers of a DLQ dedupe on `dlq.source`.
- Rules are SQL strings run by Spark. That is powerful and also a trust boundary: contracts are
  code-reviewed files in this repo, never user input.

## Alternatives considered
- **Fail the stream on a bad row**: one poison row stops every table. Never for a shared pipeline.
- **Drop bad rows with a log line**: invisible data loss.
- **Gate before bronze**: bronze would no longer be a full record of what was produced, and a
  wrongly strict rule would lose data for good.
- **Great Expectations / Soda in the stream**: heavier, and the contract already has the rules.
