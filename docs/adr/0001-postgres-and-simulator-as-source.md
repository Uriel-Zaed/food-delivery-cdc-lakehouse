# ADR 0001: Postgres with a Python simulator as the source system

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
The project must show CDC with real updates and deletes. Public datasets are append-only files,
and they don't change while you watch.

## Decision
Build a small "production app": Postgres 17 holding current state only, and a Python
discrete-event simulator writing orders, status changes, courier pings, menu changes and account
deletions. `wal_level=logical` is on from day one.

## Consequences
- A continuous, realistic change stream with controllable chaos (late data, poison records, bursts).
- The same seed reproduces the same history, so failures can be replayed.
- It costs code to maintain, so the simulator has its own unit and integration tests.

## Alternatives considered
- **Replaying a public dataset**: no updates or deletes, no live stream.
- **MySQL**: Debezium supports it equally well, but Postgres logical decoding (`pgoutput`) needs no plugin and is the more common interview topic.
