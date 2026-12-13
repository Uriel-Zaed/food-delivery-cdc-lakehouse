# ADR 0011: Decode each event with its writer schema; bronze keeps the envelope as JSON text

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
Debezium writes Avro in the Confluent wire format: `0x00`, a 4-byte schema id, then Avro binary.
Avro binary carries no field names or types; it can only be read with the schema it was
**written** with (a reader schema can then be resolved against it). `cdc.app.orders-value`
already has several versions (`promo_code` arrived in v2), so a topic mixes writer schemas.
Spark's `from_avro(col, schema)` uses the schema it is given as the writer schema: one fixed
schema silently misreads or fails on messages written with another version
(`test_one_fixed_schema_cannot_read_older_messages`).

Bronze must keep "the full Debezium envelope", for every schema version, forever.

## Decision
- In each micro-batch (`foreachBatch`), read the schema id of every key and value, fetch each
  distinct id once from the registry (ids are immutable, so the cache never goes stale), and
  decode each row with `from_avro` and **its own** schema: one `CASE schema_id WHEN ...`
  branch per id, all in the JVM (no Python UDF).
- Store `before`, `after` and `source` in bronze as **JSON text**, plus typed metadata columns
  (`op`, `lsn`, `tx_id`, timestamps, Kafka topic/partition/offset, schema ids, ingest time).
- Types are pinned one layer later: silver parses the JSON with the **data contract's** field
  list (`from_json` + casts), so the contract defines silver's schema.
- Undecodable messages (wrong magic byte, unknown id, corrupt payload) get a `decode_error`
  and go to the DLQ instead of failing the batch. A registry *outage* fails the batch (retry),
  because that is not bad data.

## Consequences
- Bronze's schema never changes when the source schema evolves: a new nullable column simply
  appears in the JSON. Old and new events sit in one table and replay with the same code.
- JSON is larger than typed Parquet columns and needs parsing on read; bronze is the audit and
  replay layer, not the query layer, so that is the right place to pay.
- Silver gets additive schema evolution for free: a new contract field becomes
  `ALTER TABLE ADD COLUMN` (metadata only) at startup.

## Alternatives considered
- **One fixed (latest) schema**: wrong for older messages, as shown above.
- **A Python UDF with fastavro/confluent-kafka**: handles resolution, but serializes every row
  to Python and back; slower and heavier on a 2-core laptop.
- **ABRiS** (Scala library for Confluent Avro in Spark): does exactly this, but it is another
  pinned dependency and hides the mechanism this project is meant to teach.
- **Typed bronze columns with `mergeSchema`**: works for additive changes, but couples bronze to
  every source change and complicates replay of old versions.
- **Spark's VARIANT type** (Spark 4): attractive for semi-structured bronze, but Iceberg support
  needs format v3; revisit when engines reading the lake (Trino, Athena) support it.
