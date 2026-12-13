# ADR 0007: Docker Compose profiles to fit a 16 GB laptop

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
The full stack has about 15 services, several of them JVMs. Running everything at once needs about
8 GB. Day-to-day work on one phase needs a fraction of that.

## Decision
- One `docker-compose.yml`, with every service in a **profile** (`core`, `sim`, `cdc`, `lake`, `stream`, `query`, `orchestrate`, `observe`).
- Every service has a `mem_limit`, and JVM heaps are set explicitly.
- Image versions are pinned (never `latest`).
- `make` targets start the profiles each workflow needs.

## Consequences
- Phase 1 runs in under 1 GB. The full demo needs Docker Desktop set to 8 GB.
- Pinned versions make builds reproducible, and upgrades become deliberate commits.

## Alternatives considered
- **Several Compose files**: harder to keep networks and volumes consistent.
- **A cloud dev box (Codespaces / EC2)**: considered and declined; local-only keeps it free.
