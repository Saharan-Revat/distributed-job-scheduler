"""One-shot setup: apply SQL migrations, then create Kafka topics. Safe to rerun."""

import asyncio
import hashlib
import logging
from pathlib import Path

import asyncpg
from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from .config import Settings
from .jobs import all_topics
from .log import setup_logging

log = logging.getLogger(__name__)
MIGRATION_LOCK = 7_203_114


async def migrate(url: str, directory: str) -> list[str]:
    files = sorted(Path(directory).glob("*.sql"))  # noqa: ASYNC240 - one-shot script
    if not files:
        raise RuntimeError(f"no migrations found in {directory}")
    conn = await asyncpg.connect(url)
    applied = []
    try:
        await conn.execute("SELECT pg_advisory_lock($1)", MIGRATION_LOCK)
        await conn.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations (name text PRIMARY KEY,"
            " sha256 text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now())"
        )
        done = {r["name"]: r["sha256"] for r in await conn.fetch("SELECT * FROM schema_migrations")}
        for file in files:
            sql = file.read_text()
            digest = hashlib.sha256(sql.encode()).hexdigest()
            if file.name in done:
                if done[file.name] != digest:
                    raise RuntimeError(f"{file.name} changed after it was applied")
                continue
            async with conn.transaction():
                await conn.execute(sql)
                await conn.execute(
                    "INSERT INTO schema_migrations (name, sha256) VALUES ($1, $2)",
                    file.name,
                    digest,
                )
            applied.append(file.name)
    finally:
        await conn.close()  # also releases the lock
    return applied


def create_topics(bootstrap: str) -> list[str]:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    wanted = [
        NewTopic(name, num_partitions=n, replication_factor=1) for name, n in all_topics().items()
    ]
    created = []
    for name, future in admin.create_topics(wanted, request_timeout=20).items():
        try:
            future.result()
            created.append(name)
        except KafkaException as e:
            if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    return created


def main() -> None:
    s = Settings()
    setup_logging("setup", s.service_version, s.log_level)
    log.info(
        "migrations applied",
        extra={"files": asyncio.run(migrate(s.database_url, s.migrations_dir))},
    )
    log.info("topics created", extra={"topics": create_topics(s.kafka_bootstrap)})


if __name__ == "__main__":
    main()
