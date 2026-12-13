"""Simulator settings.

Every knob can be set with an environment variable (prefix ``SIM_``) or a CLI flag, so the
same image runs a calm demo, a lunch-rush burst, or a chaos test without code changes.
"""

from __future__ import annotations

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class LifecycleProbabilities(BaseSettings):
    """Chances that an order leaves the happy path at each stage."""

    model_config = SettingsConfigDict(env_prefix="SIM_P_")

    customer_cancel: float = Field(0.05, ge=0, le=1, description="placed -> cancelled by customer")
    restaurant_reject: float = Field(0.05, ge=0, le=1, description="placed -> rejected")
    restaurant_cancel: float = Field(0.03, ge=0, le=1, description="accepted -> cancelled")
    delivery_failed: float = Field(0.01, ge=0, le=1, description="picked_up -> cancelled")
    cart_edit: float = Field(0.10, ge=0, le=1, description="order lines deleted/added pre-accept")


class SimConfig(BaseSettings):
    """Top-level simulator configuration."""

    model_config = SettingsConfigDict(env_prefix="SIM_")

    seed: int = 42
    # 1 = real time (event time is close to wall-clock time: what streaming needs).
    # 60 = one simulated minute per real second. 0 = as fast as the database allows.
    speed: float = Field(1.0, ge=0)
    # Simulated minutes to run; None runs until stopped.
    duration_minutes: float | None = None
    timezone: str = "Europe/Amsterdam"

    # Demand
    orders_per_minute_peak: float = Field(4.0, gt=0)
    burst_multiplier: float = Field(1.0, gt=0, description="chaos: multiply order arrivals")

    promo_code_pct: float = Field(
        0.15, ge=0, le=1, description="orders with a promo (needs migration 002)"
    )

    # Couriers
    courier_online_share: float = Field(0.75, ge=0, le=1)
    location_interval_seconds: float = Field(30.0, gt=0)
    courier_wait_timeout_minutes: float = Field(30.0, gt=0)

    # Background changes (events per simulated hour)
    menu_changes_per_hour: float = Field(40.0, ge=0)
    customer_signups_per_hour: float = Field(20.0, ge=0)
    customer_moves_per_hour: float = Field(10.0, ge=0)
    customer_deletions_per_hour: float = Field(4.0, ge=0)
    restaurant_changes_per_hour: float = Field(10.0, ge=0)

    # Chaos knobs used by later phases
    late_sync_pct: float = Field(
        0.0, ge=0, le=1, description="deliveries written 2-20 min late with the true delivered_at"
    )
    poison_pct: float = Field(
        0.0, ge=0, le=1, description="deliveries with a tip that breaks business rules"
    )

    log_every_minutes: float = Field(15.0, gt=0, description="progress log interval (sim time)")

    lifecycle: LifecycleProbabilities = Field(default_factory=LifecycleProbabilities)


class DatabaseSettings(BaseSettings):
    database_url: str = "postgresql://delivery:delivery@localhost:5432/delivery"
