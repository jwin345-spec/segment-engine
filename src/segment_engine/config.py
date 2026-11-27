"""Runtime configuration, read from ``SEGMENT_ENGINE_*`` environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _env(name: str, default: str) -> str:
    return os.environ.get(f"SEGMENT_ENGINE_{name}", default)


@dataclass(frozen=True, slots=True)
class Settings:
    database_url: str = "sqlite+aiosqlite:///./segment_engine.db"

    # Outbox delivery.
    webhook_urls: tuple[str, ...] = ()
    webhook_secret: str = ""
    webhook_timeout_seconds: float = 10.0
    max_delivery_attempts: int = 8
    retry_backoff_seconds: float = 5.0
    retry_backoff_max_seconds: float = 3600.0
    dispatch_batch_size: int = 100
    dispatch_lease_seconds: float = 60.0

    # Background loops.
    sweep_interval_seconds: float = 60.0
    sweep_batch_size: int = 500
    dispatch_interval_seconds: float = 1.0
    run_background: bool = True

    # Ingestion.
    max_clock_skew_seconds: float = 300.0
    max_batch_size: int = 500

    create_schema: bool = True

    def __post_init__(self) -> None:
        if self.webhook_urls and not self.webhook_secret:
            raise ValueError("SEGMENT_ENGINE_WEBHOOK_SECRET is required when webhook URLs are set")

    @classmethod
    def from_env(cls) -> Settings:
        d = cls()
        urls = tuple(u.strip() for u in _env("WEBHOOK_URLS", "").split(",") if u.strip())
        return cls(
            database_url=_env("DATABASE_URL", d.database_url),
            webhook_urls=urls,
            webhook_secret=_env("WEBHOOK_SECRET", d.webhook_secret),
            webhook_timeout_seconds=float(
                _env("WEBHOOK_TIMEOUT_SECONDS", str(d.webhook_timeout_seconds))
            ),
            max_delivery_attempts=int(_env("MAX_DELIVERY_ATTEMPTS", str(d.max_delivery_attempts))),
            retry_backoff_seconds=float(
                _env("RETRY_BACKOFF_SECONDS", str(d.retry_backoff_seconds))
            ),
            sweep_interval_seconds=float(
                _env("SWEEP_INTERVAL_SECONDS", str(d.sweep_interval_seconds))
            ),
            dispatch_interval_seconds=float(
                _env("DISPATCH_INTERVAL_SECONDS", str(d.dispatch_interval_seconds))
            ),
            run_background=_env("RUN_BACKGROUND", "true").lower() == "true",
            max_clock_skew_seconds=float(
                _env("MAX_CLOCK_SKEW_SECONDS", str(d.max_clock_skew_seconds))
            ),
            create_schema=_env("CREATE_SCHEMA", "true").lower() == "true",
        )
