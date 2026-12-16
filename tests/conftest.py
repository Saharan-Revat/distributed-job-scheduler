import asyncio
import os
import socket
import time
from pathlib import Path

import asyncpg
import pytest
import redis

# Use this project's own VM on a Mac, unless the caller chose a Docker host.
_sock = Path.home() / ".colima/djs/docker.sock"
if "DOCKER_HOST" not in os.environ and _sock.exists():
    os.environ["DOCKER_HOST"] = f"unix://{_sock}"
    os.environ.setdefault("TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE", "/var/run/docker.sock")

from djs_common.cache import create_redis
from djs_common.config import Settings
from djs_common.db import create_pool
from djs_common.setup import create_topics, migrate
from testcontainers.community.postgres import PostgresContainer
from testcontainers.core.container import DockerContainer

ROOT = Path(__file__).parents[1]


def retry(fn, seconds=60):
    deadline = time.monotonic() + seconds
    while True:
        try:
            return fn()
        except Exception:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.5)


@pytest.fixture(scope="session")
def database_url():
    with PostgresContainer("postgres:17", driver=None) as pg:
        url = pg.get_connection_url()
        retry(lambda: asyncio.run(migrate(url, str(ROOT / "db/migrations"))))
        yield url


@pytest.fixture(scope="session")
def kafka_bootstrap():
    # Kafka must advertise the port that clients use, so choose a free one first.
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    env = {
        "KAFKA_NODE_ID": "1",
        "KAFKA_PROCESS_ROLES": "broker,controller",
        "KAFKA_LISTENERS": "PLAINTEXT://:9092,CONTROLLER://:9093",
        "KAFKA_ADVERTISED_LISTENERS": f"PLAINTEXT://127.0.0.1:{port}",
        "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
        "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:9093",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
        "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
        "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1",
        "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
        "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
        "KAFKA_HEAP_OPTS": "-Xmx512m -Xms512m",
    }
    container = DockerContainer("apache/kafka:4.1.0").with_bind_ports(9092, port)
    for k, v in env.items():
        container = container.with_env(k, v)
    with container:
        bootstrap = f"127.0.0.1:{port}"
        retry(lambda: create_topics(bootstrap))
        yield bootstrap


@pytest.fixture(scope="session")
def redis_url():
    with DockerContainer("redis:8-alpine").with_exposed_ports(6379) as container:
        host, port = "127.0.0.1", int(container.get_exposed_port(6379))
        retry(lambda: redis.Redis(host=host, port=port).ping())
        yield f"redis://{host}:{port}/0"


@pytest.fixture
async def redis_client(redis_url):
    client = create_redis(redis_url)
    await client.flushall()
    yield client
    await client.aclose()


@pytest.fixture
async def pool(database_url):
    conn = await asyncpg.connect(database_url)
    await conn.execute("TRUNCATE jobs, job_attempts, job_effects, outbox")
    await conn.close()
    pool = await create_pool(database_url, 10)
    yield pool
    await pool.close()


@pytest.fixture
def settings(database_url, redis_url):
    return Settings(database_url=database_url, redis_url=redis_url, service_version="test")


@pytest.fixture
def submit(pool):
    """Submit a job through the API's own storage code."""
    from datetime import UTC, datetime

    from djs_api import store
    from djs_api.schemas import JobRequest

    async def _submit(key="k1", job_type="ledger.credit", payload=None, **kw):
        payload = {"account": "a1", "amount": 5} if payload is None else payload
        req = JobRequest(job_type=job_type, payload=payload, **kw)
        job_id, _, _ = await store.submit(pool, req, "default", key, datetime.now(UTC))
        return job_id

    return _submit
