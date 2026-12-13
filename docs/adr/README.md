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
| [0018](0018-minimal-aws-footprint-with-terraform.md) | A minimal AWS footprint (S3, Glue, Athena, IAM, Budgets), managed by Terraform run from Docker |
| [0019](0019-lake-storage-security-and-cost-controls.md) | Lake storage: SSE-S3, two hardened buckets, lifecycle rules, one least-privilege role |
| [0020](0020-glue-catalog-engines-own-tables.md) | Glue as the Iceberg catalog on AWS; Terraform owns databases, engines own tables; Athena scan cap |
