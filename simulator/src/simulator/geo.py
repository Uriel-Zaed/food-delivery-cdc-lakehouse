"""Tiny geometry helpers. Degrees are fine at city scale; we never need real distances."""

from __future__ import annotations

import random


def jitter(
    rng: random.Random, lat: float, lon: float, spread: float = 0.008
) -> tuple[float, float]:
    return round(lat + rng.uniform(-spread, spread), 6), round(
        lon + rng.uniform(-spread, spread), 6
    )


def interpolate(
    start: tuple[float, float], end: tuple[float, float], fraction: float
) -> tuple[float, float]:
    f = min(max(fraction, 0.0), 1.0)
    return (
        round(start[0] + (end[0] - start[0]) * f, 6),
        round(start[1] + (end[1] - start[1]) * f, 6),
    )


def distance2(a: tuple[float, float], b: tuple[float, float]) -> float:
    """Squared planar distance: enough to rank couriers by closeness."""
    return (a[0] - b[0]) ** 2 + (a[1] - b[1]) ** 2
