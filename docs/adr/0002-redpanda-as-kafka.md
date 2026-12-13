# ADR 0002: Redpanda instead of Apache Kafka

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
CDC events need a durable, ordered log with a Kafka-compatible API and a Schema Registry. The stack
runs on a 16 GB laptop.

## Decision
Use **Redpanda** in single-node dev mode. It speaks the Kafka protocol, runs as one C++ process
(no JVM, no ZooKeeper or KRaft quorum to manage) and includes a **Schema Registry** and HTTP proxy.

## Consequences
- One container (~1 GB, capped) replaces Kafka + Schema Registry (two JVMs).
- Kafka Connect, Debezium and Spark use it unchanged, because the API is the same. The concepts (topics, partitions, offsets, consumer groups, compaction) are Kafka's.
- The AWS design doc (Phase 6) maps it to MSK. Nothing in the code is Redpanda-specific.

## Alternatives considered
- **Apache Kafka (KRaft) + Confluent Schema Registry**: the industry default, but two more JVMs on the laptop.
- **AWS Kinesis**: not local, and its API is not Kafka's.
