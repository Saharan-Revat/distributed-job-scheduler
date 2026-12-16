"""Real Postgres and Kafka with the real relay and worker loops."""

import asyncio

import asyncpg
import pytest
from confluent_kafka import Producer
from djs_common.db import TRANSIENT_ERRORS
from djs_dispatcher.relay import KafkaPublisher, run_relay
from djs_worker.store import JobStore
from djs_worker.worker import Worker, create_consumer


async def wait_for(pool, sql, expected, seconds=40):
    async with asyncio.timeout(seconds):
        while await pool.fetchval(sql) != expected:  # noqa: ASYNC110 - polling a database
            await asyncio.sleep(0.05)


@pytest.fixture
async def stack(pool, settings, kafka_bootstrap):
    s = settings.model_copy(update={"kafka_bootstrap": kafka_bootstrap, "worker_slots": 8})
    stop = asyncio.Event()
    worker = Worker(create_consumer(s), JobStore(pool, "w1", "test", 30), s)
    tasks = [
        asyncio.create_task(run_relay(pool, KafkaPublisher(s), s, stop)),
        asyncio.create_task(worker.run(stop)),
    ]
    yield s
    stop.set()
    await asyncio.wait_for(asyncio.gather(*tasks), 40)


async def test_jobs_run_once_through_kafka(stack, pool, submit):
    ids = [await submit(key=f"k{i}", priority=("high", "normal", "low")[i % 3]) for i in range(100)]
    await wait_for(pool, "SELECT count(*) FROM jobs WHERE status = 'SUCCEEDED'", len(ids))
    assert await pool.fetchval("SELECT count(*) FROM job_effects") == 100
    assert await pool.fetchval("SELECT count(*) FROM job_attempts") == 100
    assert await pool.fetchval("SELECT count(*) FROM outbox") == 0


async def test_duplicate_and_unreadable_messages_are_harmless(stack, pool, submit):
    job_id = await submit()
    await wait_for(pool, "SELECT status FROM jobs", "SUCCEEDED")
    body = await asyncio.to_thread(_send_bad_then_duplicate, stack.kafka_bootstrap, job_id)
    assert body
    # A later job proves the worker read past both messages.
    await submit(key="k2")
    await wait_for(pool, "SELECT count(*) FROM jobs WHERE status = 'SUCCEEDED'", 2)
    assert await pool.fetchval("SELECT count(*) FROM job_attempts WHERE job_id = $1", job_id) == 1


def _send_bad_then_duplicate(bootstrap, job_id):
    import json

    from djs_common.ids import uuid7

    p = Producer({"bootstrap.servers": bootstrap})
    message = {
        "schema_version": 1,
        "message_id": str(uuid7()),
        "job_id": str(job_id),
        "job_type": "ledger.credit",
        "runtime": "python",
        "priority": "normal",
        "reason": "SUBMIT",
        "enqueued_at": "2026-12-15T14:30:00Z",
    }
    for partition in range(6):  # every partition, so the later job must come after
        p.produce("jobs.python.normal", value=b"{not json", partition=partition)
        p.produce("jobs.python.normal", value=json.dumps(message), partition=partition)
    return p.flush(10) == 0


async def test_services_survive_lost_database_connections(stack, pool, submit, database_url):
    admin = await asyncpg.connect(database_url)
    for i in range(40):
        async with asyncio.timeout(10):
            while True:
                try:
                    await submit(key=f"k{i}")  # same key, so a retry is safe
                    break
                except TRANSIENT_ERRORS:
                    await asyncio.sleep(0.02)
        await admin.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
            " WHERE pid <> pg_backend_pid() AND datname = current_database()"
        )
    done = "SELECT count(*) FROM jobs WHERE status = 'SUCCEEDED'"
    async with asyncio.timeout(40):
        while await admin.fetchval(done) != 40:  # noqa: ASYNC110 - polling a database
            await asyncio.sleep(0.1)
    assert await admin.fetchval("SELECT count(*) FROM job_effects") == 40
    await admin.close()


async def test_bad_payload_ends_dead_with_the_reason(stack, pool, submit):
    await submit(payload={"account": "a1"})
    await wait_for(pool, "SELECT status FROM jobs", "DEAD")
    assert await pool.fetchval("SELECT last_error_class FROM jobs") == "ValidationError"
