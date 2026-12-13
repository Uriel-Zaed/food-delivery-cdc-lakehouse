"""The streaming lakehouse (Phase 3): CDC events from Kafka into Apache Iceberg with Spark.

Layers, all Iceberg tables in the REST catalog ``lake``:

* ``bronze.<table>``   every change event, append-only, with its Kafka coordinates and LSN
* ``bronze.quarantine`` events that failed to decode or broke their data contract (+ ``dlq.*`` topics)
* ``silver.<table>``   current state per primary key, kept by ``MERGE INTO`` (deletes applied)
* ``rt.*``             real-time order metrics per zone, in event-time windows

Modules that need Spark import it lazily, so the verification tools run on plain Python.
"""
