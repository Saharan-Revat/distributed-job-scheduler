"""Kill real processes at each crash point in PLAN.md section 3.3, then check the job.

Each test checks the same promise: an acknowledged job ends in the right state, and
its effect is applied once.
"""

import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
import uuid

import httpx
import pytest
from confluent_kafka import Consumer, Producer
from djs_common.db import TRANSIENT_ERRORS
from djs_dispatcher.recovery import Leadership
from djs_worker.store import JobStore
from djs_worker.worker import Worker

from tests.contracts import check_contract

BODY = {"job_type": "bench.python", "payload": {"work_ms": 100}}


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture
async def start(pool, database_url, redis_url, redis_client, kafka_bootstrap, tmp_path):
    """Start a service as its own process, with short timeouts."""
    env = os.environ | {
        "DJS_DATABASE_URL": database_url,
        "DJS_REDIS_URL": redis_url,
        "DJS_KAFKA_BOOTSTRAP": kafka_bootstrap,
        "DJS_REDIS_TRUST_SECONDS": "1",
        "DJS_HEARTBEAT_SECONDS": "0.3",
        "DJS_HEARTBEAT_TTL_SECONDS": "1",
        "DJS_REAPER_INTERVAL_SECONDS": "0.3",
        "DJS_RETRY_BASE_SECONDS": "0.1",
        "DJS_LEASE_SECONDS": "6",
        "DJS_SHUTDOWN_GRACE_SECONDS": "1",
    }
    processes, logs = [], []

    def _start(module, crash=None, **extra):
        path = tmp_path / f"{len(processes)}-{module}.log"
        logs.append(path)
        e = env | {k: str(v) for k, v in extra.items()}
        if crash:
            e["DJS_CRASH_POINT"] = crash
        with path.open("w") as out:
            p = subprocess.Popen([sys.executable, "-m", module], env=e, stdout=out, stderr=out)
        processes.append(p)
        return p

    yield _start
    for p in processes:
        if p.poll() is None:
            p.send_signal(signal.SIGCONT)
            p.kill()
        p.wait()
    for path in logs:  # shown by pytest only when the test fails
        print(f"--- {path.name}\n{path.read_text()[-4000:]}")


async def died(process, seconds=30):
    code = await asyncio.wait_for(asyncio.to_thread(process.wait), seconds)
    assert code == -signal.SIGKILL


async def until(pool, sql, expected, *args, seconds=40):
    async with asyncio.timeout(seconds):
        while (value := await pool.fetchval(sql, *args)) != expected:  # noqa: ASYNC110 - polling
            await asyncio.sleep(0.05)
    return value


async def job_is(pool, status, seconds=40):
    await until(pool, "SELECT status FROM jobs", status, seconds=seconds)


async def attempts(pool):
    rows = await pool.fetch("SELECT outcome FROM job_attempts ORDER BY attempt")
    return [r["outcome"] for r in rows]


async def effects(pool):
    return await pool.fetchval("SELECT count(*) FROM job_effects")


async def start_api(start, crash=None):
    port = free_port()
    process = start("tests.crash.api_process", crash=crash, PORT=port)
    client = httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=10)
    async with asyncio.timeout(20):
        while True:
            try:
                await client.get("/healthz")
                return process, client
            except httpx.TransportError:
                await asyncio.sleep(0.05)


@pytest.mark.parametrize(
    ("point", "saved"), [("api.before_commit", 0), ("api.after_commit", 1)], ids=["1", "2"]
)
async def test_1_2_api_dies_around_commit(start, pool, point, saved):
    headers = {"Idempotency-Key": "k"}
    process, client = await start_api(start, crash=point)
    with pytest.raises(httpx.TransportError):
        await client.post("/v1/jobs", json=BODY, headers=headers)
    await died(process)
    assert await pool.fetchval("SELECT count(*) FROM jobs") == saved

    _, client = await start_api(start)
    r = await client.post("/v1/jobs", json=BODY, headers=headers)
    assert r.status_code == 202
    assert ("Idempotent-Replay" in r.headers) == bool(saved)
    start("djs_dispatcher")
    start("djs_worker")
    await job_is(pool, "SUCCEEDED")
    assert await pool.fetchval("SELECT count(*) FROM jobs") == 1
    assert await effects(pool) == 1


@pytest.mark.parametrize("point", ["relay.before_publish", "relay.after_publish"], ids=["3", "4"])
async def test_3_4_relay_dies_around_publish(start, pool, submit, point):
    await submit(**BODY)
    await died(start("djs_dispatcher", crash=point))
    assert await pool.fetchval("SELECT count(*) FROM outbox") == 1
    start("djs_dispatcher")
    start("djs_worker")
    await job_is(pool, "SUCCEEDED")
    assert await attempts(pool) == ["SUCCEEDED"]
    assert await effects(pool) == 1


@pytest.mark.parametrize(
    ("point", "expected"),
    [
        pytest.param("worker.before_claim", ["SUCCEEDED"], id="5"),
        pytest.param("worker.after_claim", ["ABANDONED", "SUCCEEDED"], id="6"),
        pytest.param("worker.in_handler", ["ABANDONED", "SUCCEEDED"], id="7"),
        pytest.param("worker.after_handler", ["ABANDONED", "SUCCEEDED"], id="7-done"),
        pytest.param("worker.after_finish", ["SUCCEEDED"], id="9"),
    ],
)
async def test_worker_dies(start, pool, submit, point, expected):
    start("djs_dispatcher")
    doomed = start("djs_worker", crash=point)
    await submit(**BODY)
    await died(doomed)
    start("djs_worker")
    await job_is(pool, "SUCCEEDED")
    assert await attempts(pool) == expected
    assert await effects(pool) == 1


async def test_8_worker_dies_while_finishing(start, pool, submit):
    """The finish is one statement. It either fully happens or not at all."""
    start("djs_dispatcher")
    doomed = start("djs_worker")
    job_id = await submit(**BODY)
    await until(pool, "SELECT status FROM jobs", "RUNNING")
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute("SELECT 1 FROM jobs WHERE id = $1 FOR UPDATE", job_id)
        # Wait until the worker's finish statement is blocked by our lock.
        await until(
            pool,
            "SELECT count(*) > 0 FROM pg_stat_activity WHERE wait_event_type = 'Lock'"
            " AND query LIKE '%SUCCEEDED%'",
            True,
        )
        doomed.kill()
        await died(doomed)
    start("djs_worker")
    await job_is(pool, "SUCCEEDED")
    assert await attempts(pool) in (["SUCCEEDED"], ["ABANDONED", "SUCCEEDED"])
    assert await effects(pool) == 1


async def test_10_worker_dies_after_an_outside_call(start, pool, submit):
    """The call is made twice with one key, so the other side applies it once."""
    port = free_port()
    url = f"http://127.0.0.1:{port}"
    start("djs_stub", PORT=port)
    start("djs_dispatcher")
    doomed = start("djs_worker", crash="worker.after_handler", DJS_DOWNSTREAM_URL=url)
    job_id = await submit(job_type="http.call", payload={})
    await died(doomed)
    start("djs_worker", DJS_DOWNSTREAM_URL=url)
    await job_is(pool, "SUCCEEDED")
    async with httpx.AsyncClient() as client:
        stats = (await client.get(f"{url}/stats")).json()
    assert stats == {"requests": 2, "applied": 1, "by_key": {str(job_id): 2}}


async def test_11_frozen_worker_wakes_up_too_late(start, pool, submit):
    start("djs_dispatcher")
    frozen = start("djs_worker")
    await submit(job_type="bench.python", payload={"work_ms": 1500})
    await until(pool, "SELECT status FROM jobs", "RUNNING")
    frozen.send_signal(signal.SIGSTOP)
    start("djs_worker")
    await job_is(pool, "SUCCEEDED")
    frozen.send_signal(signal.SIGCONT)
    await asyncio.sleep(2.5)  # time for the old attempt to try to finish
    assert frozen.poll() is None
    assert await attempts(pool) == ["ABANDONED", "SUCCEEDED"]
    assert await effects(pool) == 1


async def test_12_connection_lost_during_the_finish_commit(pool, submit, settings, redis_client):
    """The commit worked, but the worker only sees an error and writes again."""

    class LosesReply(JobStore):
        calls = 0

        async def succeed(self, *args):
            done = await super().succeed(*args)
            self.calls += 1
            if self.calls == 1:
                raise TRANSIENT_ERRORS[0]("connection reset")
            return done

    store = LosesReply(pool, "w1", settings)
    [job] = await store.claim([await submit(**BODY)])
    await Worker(store, redis_client, settings).run_job(job)
    assert store.calls == 2
    assert await attempts(pool) == ["SUCCEEDED"]
    assert await effects(pool) == 1


async def test_13_worker_dies_while_recording_a_failure(start, pool, submit):
    start("djs_dispatcher")
    doomed = start("djs_worker", crash="worker.before_fail")
    await submit(job_type="bench.python", payload={"work_ms": 1, "fail_attempts": 1})
    await died(doomed)
    start("djs_worker")
    await job_is(pool, "SUCCEEDED")
    assert await attempts(pool) == ["ABANDONED", "SUCCEEDED"]


@pytest.mark.parametrize("point", ["reaper.before_commit", "promoter.before_commit"])
async def test_14_dispatcher_dies_mid_transaction(start, pool, submit, redis_client, point):
    feeder = start("djs_dispatcher", DJS_REAPER_INTERVAL_SECONDS=3600)
    doomed_worker = start("djs_worker", crash="worker.in_handler")
    await submit(**BODY)
    await died(doomed_worker)
    feeder.kill()
    feeder.wait()
    # Its lock lasts as long as its huge interval; the normal one expires in 5 seconds.
    await redis_client.delete(Leadership.KEY)
    await died(start("djs_dispatcher", crash=point))
    rolled_back_to = "RUNNING" if point.startswith("reaper") else "RETRY_WAIT"
    assert await pool.fetchval("SELECT status FROM jobs") == rolled_back_to
    start("djs_dispatcher")
    start("djs_worker")
    await job_is(pool, "SUCCEEDED")
    assert await attempts(pool) == ["ABANDONED", "SUCCEEDED"]
    assert await effects(pool) == 1


async def test_15_job_that_kills_every_worker_ends_dead(start, pool, submit, kafka_bootstrap):
    start("djs_dispatcher")
    job_id = await submit(**BODY, max_attempts=2)
    for _ in range(2):
        await died(start("djs_worker", crash="worker.in_handler"), seconds=40)
    await job_is(pool, "DEAD")
    assert await attempts(pool) == ["ABANDONED", "ABANDONED"]
    assert await effects(pool) == 0
    letter = await asyncio.to_thread(
        find_dead_letter, kafka_bootstrap, lambda m: m.get("job_id") == str(job_id)
    )
    assert letter["kind"] == "JOB_DEAD" and letter["error_class"] == "WorkerLost"
    check_contract("dead-letter.v1", letter)


async def test_16_unreadable_message_goes_to_the_dead_letter_topic(
    start, pool, submit, kafka_bootstrap
):
    junk = f"not json {uuid.uuid4()}"
    producer = Producer({"bootstrap.servers": kafka_bootstrap})
    for partition in range(6):
        producer.produce("jobs.python.normal", value=junk.encode(), partition=partition)
    assert producer.flush(10) == 0
    start("djs_dispatcher")
    start("djs_worker")
    await submit(**BODY)
    await job_is(pool, "SUCCEEDED")  # the lane is not blocked
    import base64

    raw = base64.b64encode(junk.encode()).decode()
    letter = await asyncio.to_thread(
        find_dead_letter, kafka_bootstrap, lambda m: m.get("raw_base64") == raw
    )
    assert letter["kind"] == "UNREADABLE" and letter["source"]["topic"] == "jobs.python.normal"
    check_contract("dead-letter.v1", letter)


async def test_17_message_lost_by_kafka_is_sent_again(start, pool, submit):
    await submit(**BODY)
    await pool.execute("DELETE FROM outbox")
    await pool.execute("UPDATE jobs SET updated_at = now() - interval '1 hour'")
    start("djs_dispatcher")
    start("djs_worker")
    await job_is(pool, "SUCCEEDED")


async def test_19_recovery_works_without_redis(start, pool, submit):
    nowhere = {"DJS_REDIS_URL": "redis://127.0.0.1:1/0", "DJS_LEASE_SECONDS": 2}
    start("djs_dispatcher", **nowhere)
    doomed = start("djs_worker", crash="worker.in_handler", **nowhere)
    await submit(**BODY)
    await died(doomed)
    start("djs_worker", **nowhere)
    await job_is(pool, "SUCCEEDED")
    assert await attempts(pool) == ["ABANDONED", "SUCCEEDED"]


async def test_cancel_stops_a_running_job(start, pool, submit):
    start("djs_dispatcher")
    start("djs_worker")
    await submit(job_type="bench.python", payload={"work_ms": 60_000})
    await until(pool, "SELECT status FROM jobs", "RUNNING")
    await pool.execute("UPDATE jobs SET cancel_requested = true")
    await job_is(pool, "CANCELLED", seconds=5)
    assert await attempts(pool) == ["CANCELLED"] and await effects(pool) == 0


async def test_long_job_outlives_its_first_lease(start, pool, submit):
    start("djs_dispatcher", DJS_LEASE_SECONDS=1)
    start("djs_worker", DJS_LEASE_SECONDS=1)
    await submit(job_type="bench.python", payload={"work_ms": 4000})
    await job_is(pool, "SUCCEEDED")
    assert await attempts(pool) == ["SUCCEEDED"]


async def test_low_priority_backlog_does_not_block_high(start, pool, submit):
    start("djs_dispatcher")
    start("djs_worker")
    for i in range(30):
        await submit(
            key=f"low{i}", job_type="bench.python", payload={"work_ms": 3000}, priority="low"
        )
    await until(pool, "SELECT count(*) FROM jobs WHERE status = 'RUNNING'", 4)
    high = await submit(key="high", **BODY, priority="high")
    await until(pool, "SELECT status FROM jobs WHERE id = $1", "SUCCEEDED", high, seconds=3)
    assert await pool.fetchval(
        "SELECT count(*) > 20 FROM jobs WHERE priority = 'low' AND status = 'QUEUED'"
    )


def find_dead_letter(bootstrap, matches):
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"test-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe(["jobs.dlq"])
    try:
        for _ in range(300):
            msg = consumer.poll(0.1)
            if msg and not msg.error() and matches(body := json.loads(msg.value())):
                return body
        raise AssertionError("no matching dead letter")
    finally:
        consumer.close()
