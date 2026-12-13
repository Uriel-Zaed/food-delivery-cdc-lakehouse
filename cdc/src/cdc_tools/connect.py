"""Kafka Connect REST API: register and operate the Debezium connector.

``PUT /connectors/<name>/config`` creates the connector or updates it in place, so
registering is idempotent and the JSON file in git is the source of truth (config as code).
"""

from __future__ import annotations

import json
import time
from typing import Any

import httpx

from cdc_tools.settings import CdcSettings


class ConnectClient:
    def __init__(self, settings: CdcSettings) -> None:
        self.s = settings
        self.http = httpx.Client(base_url=settings.connect_url, timeout=30)

    def _url(self, suffix: str = "") -> str:
        return f"/connectors/{self.s.connector_name}{suffix}"

    def register(self) -> dict[str, Any]:
        config = json.loads(self.s.connector_config.read_text())
        r = self.http.put(self._url("/config"), json=config)
        r.raise_for_status()
        return r.json()

    def status(self) -> dict[str, Any] | None:
        r = self.http.get(self._url("/status"))
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.json()

    def pause(self) -> None:
        self.http.put(self._url("/pause")).raise_for_status()

    def resume(self) -> None:
        self.http.put(self._url("/resume")).raise_for_status()

    def restart(self) -> None:
        self.http.post(self._url("/restart"), params={"includeTasks": "true"}).raise_for_status()

    def wait_running(self, timeout_s: float = 120) -> dict[str, Any]:
        """Block until the connector and all its tasks report RUNNING."""
        deadline = time.monotonic() + timeout_s
        status: dict[str, Any] | None = None
        while time.monotonic() < deadline:
            status = self.status()
            if status:
                states = [status["connector"]["state"]] + [t["state"] for t in status["tasks"]]
                if status["tasks"] and all(s == "RUNNING" for s in states):
                    return status
                if "FAILED" in states:
                    trace = next(
                        (t.get("trace", "") for t in status["tasks"] if t.get("trace")), ""
                    )
                    raise RuntimeError(f"connector failed:\n{trace[:2000]}")
            time.sleep(2)
        raise TimeoutError(f"connector not RUNNING after {timeout_s}s: {status}")
