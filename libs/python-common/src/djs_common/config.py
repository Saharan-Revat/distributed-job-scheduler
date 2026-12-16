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

    worker_slots: int = 32
    lease_seconds: int = 30
    shutdown_grace_seconds: int = 25
