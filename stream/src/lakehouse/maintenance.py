"""Table maintenance and time travel: the chores a streaming lakehouse needs.

A stream that commits every 20 seconds writes many small files. With merge-on-read, every
MERGE that updates or deletes rows also writes a delete file, and every commit adds a snapshot.
Left alone, reads slow down (open many files, apply many deletes) and metadata keeps growing.

* ``rewrite_data_files``: compaction. Bin-packs small files into bigger ones and applies the
  pending deletes while rewriting (``delete-file-threshold``), so readers stop paying for them.
* ``rewrite_position_delete_files``: compacts the delete files that remain and drops dangling
  ones (deletes pointing at data files that no longer exist).
* ``expire_snapshots``: forgets old snapshots and physically deletes files only they used.
  This bounds storage, ends time travel to before that point, and is what finally removes
  erased rows (GDPR) from the lake: until then an old snapshot still contains them.

Every procedure commits a new snapshot with optimistic concurrency, so it can run while the
stream is writing: a conflicting commit is retried or (with partial progress) skipped.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from lakehouse import tables

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from cdc_tools.contracts import Contract


def table_stats(spark: SparkSession, table: str) -> dict[str, int]:
    """Live files in the current snapshot, by kind, and the number of snapshots kept."""
    out = {"data_files": 0, "delete_files": 0, "data_bytes": 0, "records": 0}
    for r in spark.sql(
        f"SELECT content, count(*) AS n, sum(file_size_in_bytes) AS b, sum(record_count) AS r "
        f"FROM {table}.files GROUP BY content"
    ).collect():
        if r["content"] == 0:
            out.update(data_files=r["n"], data_bytes=r["b"], records=r["r"])
        else:
            out["delete_files"] += r["n"]
    out["snapshots"] = spark.sql(f"SELECT count(*) AS n FROM {table}.snapshots").first()["n"]
    return out


def maintain_table(
    spark: SparkSession,
    table: str,
    merge_on_read: bool,
    expire_older_than: datetime,
    retain_last: int,
) -> tuple[dict, dict]:
    # Pass the catalog-qualified name: a bare 'bronze.orders' makes Spark first look for a
    # catalog called 'bronze' (and log a stack trace) before falling back to the default.
    name = table
    before = table_stats(spark, table)
    spark.sql(
        f"CALL {tables.CATALOG}.system.rewrite_data_files(table => '{name}', options => map("
        "'min-input-files', '2', 'delete-file-threshold', '1', "
        "'partial-progress.enabled', 'true', 'remove-dangling-deletes', 'true'))"
    ).collect()
    if merge_on_read:
        spark.sql(
            f"CALL {tables.CATALOG}.system.rewrite_position_delete_files("
            f"table => '{name}', options => map('rewrite-all', 'true'))"
        ).collect()
    ts = expire_older_than.strftime("%Y-%m-%d %H:%M:%S")
    spark.sql(
        f"CALL {tables.CATALOG}.system.expire_snapshots(table => '{name}', "
        f"older_than => TIMESTAMP '{ts}', retain_last => {retain_last})"
    ).collect()
    return before, table_stats(spark, table)


def maintain(
    spark: SparkSession,
    contracts: list[Contract],
    expire_minutes: int = 60,
    retain_last: int = 20,
    only: str | None = None,
) -> list[tuple[str, dict, dict]]:
    """Compact and expire every lake table (or only those whose name contains ``only``)."""
    cutoff = datetime.now(UTC) - timedelta(minutes=expire_minutes)
    targets = [(tables.bronze(c.dataset), False) for c in contracts]
    targets += [(tables.silver(c.dataset), True) for c in contracts]
    targets += [
        (tables.QUARANTINE, False),
        (tables.DELETES, False),
        (tables.METRICS_1M, True),
        (tables.METRICS_15M, True),
        (tables.PROGRESS, False),
    ]
    results = []
    for table, mor in targets:
        if only and only not in table:
            continue
        before, after = maintain_table(spark, table, mor, cutoff, retain_last)
        results.append((table, before, after))
    return results


def time_travel(spark: SparkSession, contract: Contract, key: int | None) -> dict:
    """Find a deleted row (the latest delete, or the given key) and read it from silver as it
    was just before the delete, with ``TIMESTAMP AS OF``. Also returns the key's bronze history.
    """
    pk = contract.primary_key[0]
    where = f"table_name = '{contract.dataset}'"
    if key is not None:
        where += f" AND key_json = '{{\"{pk}\":{int(key)}}}'"
    hit = spark.sql(
        f"SELECT key_json, lsn, deleted_at FROM {tables.DELETES} WHERE {where} "
        "ORDER BY lsn DESC LIMIT 1"
    ).first()
    if hit is None:
        return {"found": False}
    key_value = int(hit["key_json"].split(":", 1)[1].rstrip("}"))
    history = spark.sql(
        f"SELECT op, lsn, ingested_at, get_json_object(after_json, '$.status') AS status, "
        f"batch_id FROM {tables.bronze(contract.dataset)} "
        f"WHERE get_json_object(coalesce(after_json, before_json), '$.{pk}') = '{key_value}' "
        "ORDER BY lsn"
    ).collect()
    deleted_in = next(r for r in history if r["op"] == "d")
    # The batch that applied the delete started at its ingested_at, after the previous batch's
    # MERGE had committed. So silver "as of" that instant is the table just before the delete.
    as_of = deleted_in["ingested_at"].strftime("%Y-%m-%d %H:%M:%S.%f")
    target = tables.silver(contract.dataset)
    now_rows = spark.sql(f"SELECT * FROM {target} WHERE {pk} = {key_value}").collect()
    then_rows = spark.sql(
        f"SELECT * FROM {target} TIMESTAMP AS OF '{as_of}' WHERE {pk} = {key_value}"
    ).collect()
    return {
        "found": True,
        "key": key_value,
        "as_of": as_of,
        "now": [r.asDict() for r in now_rows],
        "before_delete": [r.asDict() for r in then_rows],
        "history": [r.asDict() for r in history],
    }
