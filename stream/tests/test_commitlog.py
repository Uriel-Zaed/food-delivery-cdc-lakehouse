"""merge_with_retry: re-run a MERGE only for Iceberg commit conflicts."""

from __future__ import annotations

import pytest

from lakehouse import commitlog


class FlakySpark:
    def __init__(self, errors: list[Exception]) -> None:
        self.errors = errors
        self.calls = 0

    def sql(self, statement: str) -> None:
        self.calls += 1
        if self.errors:
            raise self.errors.pop(0)


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    monkeypatch.setattr(commitlog.time, "sleep", lambda _s: None)


def test_retries_a_conflict_then_succeeds():
    spark = FlakySpark([RuntimeError("org.apache.iceberg.exceptions.ValidationException: x")])
    commitlog.merge_with_retry(spark, "MERGE ...")
    assert spark.calls == 2


def test_other_errors_are_not_retried():
    spark = FlakySpark([RuntimeError("AnalysisException: no such column")])
    with pytest.raises(RuntimeError, match="AnalysisException"):
        commitlog.merge_with_retry(spark, "MERGE ...")
    assert spark.calls == 1


def test_gives_up_after_the_last_attempt():
    spark = FlakySpark([RuntimeError("CommitFailedException") for _ in range(5)])
    with pytest.raises(RuntimeError):
        commitlog.merge_with_retry(spark, "MERGE ...", attempts=3)
    assert spark.calls == 3
