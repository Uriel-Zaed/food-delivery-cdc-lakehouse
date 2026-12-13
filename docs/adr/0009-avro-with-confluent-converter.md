# ADR 0009: Avro with Confluent's converter for CDC events

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
Debezium can serialize events as JSON (optionally with an inline schema), Avro, or Protobuf, and
the schema can travel inline or live in a registry.

## Decision
Avro, with schemas in the (Confluent-API) Schema Registry built into Redpanda, using Confluent's
`AvroConverter`, added to the Debezium image as a pinned, checksum-verified plugin.

## Consequences
- Messages carry a 5-byte schema-ID header instead of the schema: compact and fast.
- The registry enforces compatibility on every new schema: the hook for data contracts.
- Spark (`from_avro`), Redpanda Console, and the Python tools all decode with the same registry.
- The converter is under the Confluent Community License: free to use, but not Apache-2.0.

## Alternatives considered
- **JSON with inline schemas**: human-readable, but every message repeats its schema (~5–10× larger), and nothing enforces compatibility.
- **Apicurio converter** (shipped in the Debezium image): works with Apicurio Registry's own API, not with Redpanda's Confluent-compatible API.
- **Protobuf**: good too; Avro is the CDC ecosystem default and maps directly onto Debezium's schemas.
