# Architecture Decision Records

| ADR | Decision |
|---|---|
| [0000](0000-record-architecture-decisions.md) | Record architecture decisions |
| [0001](0001-postgres-and-simulator-as-source.md) | Postgres with a Python simulator as the source system |
| [0002](0002-redpanda-as-kafka.md) | Redpanda instead of Apache Kafka |
| [0003](0003-spark-structured-streaming.md) | Spark Structured Streaming instead of Flink |
| [0004](0004-iceberg-with-rest-catalog.md) | Apache Iceberg with a REST catalog |
| [0005](0005-trino-for-dbt.md) | Trino as the dbt engine |
| [0006](0006-dagster-for-orchestration.md) | Dagster for orchestration |
| [0007](0007-compose-profiles-for-laptop-limits.md) | Docker Compose profiles to fit a 16 GB laptop |
| [0008](0008-data-contracts-and-full-transitive-compatibility.md) | Data contracts in git, enforced by CI and the Schema Registry |
| [0009](0009-avro-with-confluent-converter.md) | Avro with Confluent's converter for CDC events |
| [0010](0010-local-lake-minio-and-rest-catalog-on-postgres.md) | MinIO for lake storage, the Iceberg REST catalog with its state in Postgres |
| [0011](0011-decode-per-writer-schema-bronze-as-json.md) | Decode each event with its writer schema; bronze keeps the envelope as JSON text |
| [0012](0012-contract-gate-dlq-and-quarantine.md) | Contract gate in the stream: DLQ topics plus a quarantine table |
| [0013](0013-silver-merge-idempotency-and-merge-on-read.md) | Silver by MERGE INTO: idempotent by LSN, merge-on-read |
| [0014](0014-real-time-metrics-event-time-and-maintenance.md) | Real-time metrics in event time, late data counted; scheduled maintenance |
| [0015](0015-prometheus-and-grafana-as-code.md) | Prometheus and Grafana, provisioned as code, for pipeline monitoring |
| [0016](0016-metric-sources-for-cdc.md) | Where the CDC metrics come from: postgres_exporter, JMX exporter, Redpanda |
| [0017](0017-cdc-alerting-pages-vs-tickets.md) | CDC alerts: page on symptoms, ticket on causes, every alert has a runbook |
| [0018](0018-minimal-aws-footprint-with-terraform.md) | A minimal AWS footprint (S3, Glue, Athena, IAM, Budgets), managed by Terraform run from Docker |
| [0019](0019-lake-storage-security-and-cost-controls.md) | Lake storage: SSE-S3, two hardened buckets, lifecycle rules, one least-privilege role |
| [0020](0020-glue-catalog-engines-own-tables.md) | Glue as the Iceberg catalog on AWS; Terraform owns databases, engines own tables; Athena scan cap |
