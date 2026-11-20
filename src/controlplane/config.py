"""Configuration, read from the environment only.

Nothing is read from a file that ships in the image and nothing has a secret
baked into it. Defaults point at a local developer stack; in a deployed
environment every value comes from the platform's own configuration and secret
store as plain environment variables.
"""

from __future__ import annotations

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Control-plane settings. Every field is overridable as ``CP_<FIELD>``."""

    model_config = SettingsConfigDict(
        env_prefix="CP_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # --- dependencies -----------------------------------------------------
    database_url: str = "postgresql://controlplane:controlplane@localhost:5432/controlplane"
    broker_url: str = "amqp://guest:guest@localhost:5672/"

    # --- http -------------------------------------------------------------
    http_host: str = "0.0.0.0"  # noqa: S104  binds inside a container
    http_port: int = 8080

    # --- logging ----------------------------------------------------------
    log_level: str = "INFO"
    log_json: bool = True

    # --- database pool ----------------------------------------------------
    db_pool_min_size: int = 2
    db_pool_max_size: int = 16
    db_command_timeout_s: float = 10.0

    # Applying migrations on boot keeps "one command boots everything" honest.
    # A real deployment runs them as a separate, gated step before rollout.
    migrate_on_start: bool = True

    # --- background workers in-process -----------------------------------
    # Whether this process runs the outbox relay and the inbound consumer.
    # Turned off in tests that drive those components directly.
    run_outbox_relay: bool = True
    run_task_update_consumer: bool = True

    # --- outbox relay -----------------------------------------------------
    outbox_poll_interval_ms: int = Field(default=250, ge=10)
    outbox_batch_size: int = Field(default=100, ge=1)

    # --- inbound consumer -------------------------------------------------
    consumer_prefetch: int = Field(default=32, ge=1)
    # Retry budget for a progress update whose handler failed transiently
    # (for example a brief database blip) before the message is parked on the
    # dead-letter queue.
    consumer_max_attempts: int = Field(default=5, ge=1)
    consumer_backoff_base_ms: int = Field(default=100, ge=1)
    consumer_backoff_max_ms: int = Field(default=5_000, ge=1)

    # --- api --------------------------------------------------------------
    default_page_size: int = Field(default=25, ge=1, le=200)
    max_page_size: int = Field(default=200, ge=1, le=1000)


def load_settings() -> Settings:
    """Build settings from the environment.

    A function rather than a module-level singleton so tests can construct
    settings explicitly without having to reach into module state.
    """
    return Settings()
