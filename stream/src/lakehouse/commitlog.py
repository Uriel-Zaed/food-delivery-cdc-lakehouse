"""Exactly-once appends from ``foreachBatch``: remember which batches each table already has.

Spark replays a micro-batch after a crash if the batch ran but its commit to the checkpoint did
not happen. For a MERGE that is harmless (see ``silver.py``). For an APPEND it would write the
same rows twice. So every append carries two snapshot properties, ``fd.writer-id`` (the streaming
query id, stable across restarts of the same checkpoint) and ``fd.batch-id``, and a batch is
skipped if the table already has a snapshot from this writer with that batch id or a later one.
The snapshot commit is atomic, so "the data is in" and "the marker is in" can't disagree.

This is the same trick Iceberg's own streaming sink uses, and what Delta Lake offers as
``txnAppId`` / ``txnVersion``.
"""

from __future__ import annotations

import logging
import time
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

log = logging.getLogger(__name__)

# Iceberg's optimistic concurrency: a commit fails if a concurrent commit removed files this one
# read (compaction rewriting the files a MERGE wants to delete rows from) or won the race.
CONFLICTS = ("ValidationException", "CommitFailedException")


def merge_with_retry(spark: SparkSession, statement: str, attempts: int = 4) -> None:
    """Run a MERGE, re-running it if a concurrent commit (``make lake-maintain``) conflicts.

    Safe only because every MERGE here is idempotent (LSN guard, absolute metric values) and
    reads a ``localCheckpoint``-ed source, so a second run sees the same input and the new table
    state. Without the retry the streaming query would die and replay the whole batch.
    """
    for attempt in range(1, attempts + 1):
        try:
            spark.sql(statement)
            return
        except Exception as e:
            if attempt == attempts or not any(c in str(e) for c in CONFLICTS):
                raise
            log.warning(
                "commit conflict (attempt %d/%d), retrying: %s",
                attempt,
                attempts,
                str(e).splitlines()[0][:200],
            )
            time.sleep(attempt)


WRITER_PROP = "fd.writer-id"
BATCH_PROP = "fd.batch-id"


class IdempotentWriter:
    def __init__(self, spark: SparkSession, writer_id: str) -> None:
        self.spark = spark
        self.writer_id = writer_id
        self._last: dict[str, int] = {}

    def last_batch(self, table: str) -> int:
        """Highest batch id this writer committed to ``table`` (-1 if none). Read once from the
        snapshot history, then tracked in memory: this process is the only writer."""
        if table not in self._last:
            row = self.spark.sql(
                f"SELECT max(CAST(summary['{BATCH_PROP}'] AS BIGINT)) AS b FROM {table}.snapshots "
                f"WHERE summary['{WRITER_PROP}'] = '{self.writer_id}'"
            ).first()
            self._last[table] = -1 if row is None or row["b"] is None else int(row["b"])
        return self._last[table]

    def append(self, df: DataFrame, table: str, batch_id: int) -> bool:
        """Append ``df`` as one snapshot unless this batch is already in ``table``."""
        if batch_id <= self.last_batch(table):
            return False
        (
            df.writeTo(table)
            .option(f"snapshot-property.{WRITER_PROP}", self.writer_id)
            .option(f"snapshot-property.{BATCH_PROP}", str(batch_id))
            .append()
        )
        self._last[table] = batch_id
        return True
