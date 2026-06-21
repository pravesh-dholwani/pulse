"""Typed env config (prefix ``WH_``)."""
from pydantic_settings import BaseSettings, SettingsConfigDict

from core.backoff import RetryPolicy, Strategy


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="WH_")

    database_url: str = "postgresql://webhook:webhook@localhost:5432/webhook"
    db_pool_min: int = 4
    db_pool_max: int = 20
    delivery_timeout_s: float = 15.0
    delivery_concurrency: int = 50
    claim_batch: int = 100
    idle_sleep_s: float = 1.0
    inflight_lease_s: int = 600          # reaper backstop; keep > redis_claim_idle_ms

    # Redis Streams dispatch
    redis_url: str = "redis://localhost:6379/0"
    stream_key: str = "wh:dispatch"
    consumer_group: str = "delivery"
    redis_read_count: int = 64           # messages per XREADGROUP
    redis_block_ms: int = 2000           # XREADGROUP block timeout
    redis_claim_idle_ms: int = 60_000    # XAUTOCLAIM reclaims entries idle longer than this

    # Replay guard for outbound signatures (subscriber-side advisory).
    signature_max_skew_s: int = 300

    # Default retry policy — any endpoint may override a subset (see core/backoff.py).
    retry_strategy: str = "exponential"  # exponential | linear | fixed
    backoff_base_s: float = 10.0
    backoff_factor: float = 2.0
    backoff_cap_s: float = 21_600.0      # 6 hours, max single delay
    backoff_jitter_s: float = 5.0
    max_attempts: int = 12

    @property
    def default_policy(self) -> RetryPolicy:
        return RetryPolicy(
            strategy=Strategy(self.retry_strategy),
            base_s=self.backoff_base_s,
            factor=self.backoff_factor,
            cap_s=self.backoff_cap_s,
            jitter_s=self.backoff_jitter_s,
            max_attempts=self.max_attempts,
        )


settings = Settings()
