from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Read from DJS_* environment variables."""

    model_config = SettingsConfigDict(env_prefix="DJS_")

    database_url: str = "postgresql://djs:djs@localhost:5432/djs"
    kafka_bootstrap: str = "localhost:9092"
    service_version: str = "dev"
    log_level: str = "INFO"
    db_pool_size: int = 10
    migrations_dir: str = "db/migrations"

    relay_batch: int = 500
    relay_idle_seconds: float = 0.01
    kafka_delivery_timeout_ms: int = 10_000

    redis_url: str = "redis://localhost:6379/0"

    # Fixed slots per lane: high priority is never blocked and low is never starved.
    slots_high: int = 16
    slots_normal: int = 10
    slots_low: int = 4
    slots_retry: int = 4

    lease_seconds: float = 30  # renewed three times per lease
    heartbeat_seconds: float = 1
    heartbeat_ttl_seconds: float = 5
    retry_base_seconds: float = 1
    retry_cap_seconds: float = 300

    promoter_idle_seconds: float = 0.1
    reaper_interval_seconds: float = 1
    redis_trust_seconds: float = 30  # ignore missing heartbeats until Redis is up this long
    stuck_after_seconds: float = 300
    sweep_interval_seconds: float = 30

    downstream_url: str = "http://localhost:8090"
    downstream_timeout_seconds: float = 2
    shutdown_grace_seconds: int = 25
    health_port: int = 0  # 0 means no health endpoints
    # Fault injection only (faults/inject.py broken-deploy): handlers fail like a bad release.
    simulated_defect: bool = False
