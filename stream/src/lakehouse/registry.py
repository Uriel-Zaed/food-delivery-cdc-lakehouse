"""Writer schemas by id, from the Schema Registry, cached for the life of the process.

A schema id is immutable: id 7 means the same schema forever. So caching is always safe,
and a long-running stream only calls the registry when it sees an id for the first time.
"""

from __future__ import annotations

import httpx


class SchemaNotFound(LookupError):
    pass


class SchemaCache:
    def __init__(self, url: str) -> None:
        self.http = httpx.Client(base_url=url, timeout=15)
        self._schemas: dict[int, str] = {}

    def get(self, schema_id: int) -> str:
        """The Avro schema (JSON text) registered under ``schema_id``.

        Raises SchemaNotFound for an id the registry does not know (bad data: quarantine it).
        Any other failure (registry down, timeout) raises httpx errors: that is an outage, not
        bad data, so the micro-batch must fail and be retried, never quarantined.
        """
        if schema_id not in self._schemas:
            r = self.http.get(f"/schemas/ids/{schema_id}")
            if r.status_code == 404:
                raise SchemaNotFound(schema_id)
            r.raise_for_status()
            self._schemas[schema_id] = r.json()["schema"]
        return self._schemas[schema_id]

    def resolve(self, ids: set[int]) -> dict[int, str]:
        """Schemas for every known id in ``ids``; unknown ids are left out."""
        found = {}
        for i in sorted(ids):
            if i < 0:
                continue
            try:
                found[i] = self.get(i)
            except SchemaNotFound:
                continue
        return found
