"""Kill real processes at each crash point in PLAN.md section 3.3, then check the job.

Each test checks the same promise: an acknowledged job ends in the right state, and
its effect is applied once. Every test that involves a worker runs once with the Python
worker and once with the Java worker.
"""

import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
import uuid
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import httpx
import pytest
from confluent_kafka import Consumer, Producer
from djs_common.db import TRANSIENT_ERRORS
from djs_dispatcher.recovery import Leadership
from djs_worker.store import JobStore
from djs_worker.worker import Worker

from tests.contracts import check_contract
from tests.otlp import Collector

JAVA = Path(__file__).parents[2] / "services/worker-java"
JAVA_HOME = os.environ.get("JAVA_HOME")
JAVA_BIN = f"{JAVA_HOME}/bin/java" if JAVA_HOME else "java"


@dataclass(frozen=True)
class Runtime:
    name: str
    worker: str  # what start() should run

    def bench(self, **payload):
        return {"job_type": f"bench.{self.name}", "payload": {"work_ms": 100} | payload}


PYTHON = Runtime("python", "djs_worker")


@pytest.fixture(params=[PYTHON, Runtime("java", "worker-java")], ids=lambda r: r.name)
def rt(request):
    if request.param.name == "java":
        request.getfixturevalue("java_worker")
    return request.param


@pytest.fixture(scope="session")
def java_worker():
    subprocess.run(["./mvnw", "-q", "package", "-DskipTests"], cwd=JAVA, check=True)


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
        command = [sys.executable, "-m", module]
        if module == "worker-java":
            command = [JAVA_BIN, "-Xmx192m", "-jar", str(JAVA / "target/worker-java.jar")]
        with path.open("w") as out:
            p = subprocess.Popen(command, env=e, stdout=out, stderr=out)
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


async def start_api(start, crash=None, **extra):
    port = free_port()
    process = start("tests.crash.api_process", crash=crash, PORT=port, **extra)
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
async def test_1_2_api_dies_around_commit(start, rt, pool, point, saved):
    headers = {"Idempotency-Key": "k"}
    process, client = await start_api(start, crash=point)
    with pytest.raises(httpx.TransportError):
        await client.post("/v1/jobs", json=rt.bench(), headers=headers)
    await died(process)
    assert await pool.fetchval("SELECT count(*) FROM jobs") == saved

    _, client = await start_api(start)
    r = await client.post("/v1/jobs", json=rt.bench(), headers=headers)
    assert r.status_code == 202
    assert ("Idempotent-Replay" in r.headers) == bool(saved)
    start("djs_dispatcher")
    start(rt.worker)
    await job_is(pool, "SUCCEEDED")
    assert await pool.fetchval("SELECT count(*) FROM jobs") == 1
    assert await effects(pool) == 1


@pytest.mark.parametrize("point", ["relay.before_publish", "relay.after_publish"], ids=["3", "4"])
async def test_3_4_relay_dies_around_publish(start, rt, pool, submit, point):
    await submit(**rt.bench())
    await died(start("djs_dispatcher", crash=point))
    assert await pool.fetchval("SELECT count(*) FROM outbox") == 1
    start("djs_dispatcher")
    start(rt.worker)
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
async def test_worker_dies(start, rt, pool, submit, point, expected):
    start("djs_dispatcher")
    doomed = start(rt.worker, crash=point)
    await submit(**rt.bench())
    await died(doomed)
    start(rt.worker)
    await job_is(pool, "SUCCEEDED")
    assert await attempts(pool) == expected
    assert await effects(pool) == 1


async def test_8_worker_dies_while_finishing(start, rt, pool, submit):
    """The finish is one statement. It either fully happens or not at all."""
    start("djs_dispatcher")
    doomed = start(rt.worker)
    job_id = await submit(**rt.bench())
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
    start(rt.worker)
    await job_is(pool, "SUCCEEDED")
    assert await attempts(pool) in (["SUCCEEDED"], ["ABANDONED", "SUCCEEDED"])
    assert await effects(pool) == 1


async def test_10_worker_dies_after_an_outside_call(start, pool, submit):
    """The call is made twice with one key, so the other side applies it once.

    Only Python has a job type that makes outside calls.
    """
    port = free_port()
    url = f"http://127.0.0.1:{port}"
    start("djs_stub", PORT=port)
    start("djs_dispatcher")
    doomed = start(PYTHON.worker, crash="worker.after_handler", DJS_DOWNSTREAM_URL=url)
    job_id = await submit(job_type="http.call", payload={})
    await died(doomed)
    start(PYTHON.worker, DJS_DOWNSTREAM_URL=url)
    await job_is(pool, "SUCCEEDED")
    async with httpx.AsyncClient() as client:
        stats = (await client.get(f"{url}/stats")).json()
    assert stats == {"requests": 2, "applied": 1, "by_key": {str(job_id): 2}}


async def test_11_frozen_worker_wakes_up_too_late(start, rt, pool, submit):
    start("djs_dispatcher")
    frozen = start(rt.worker)
    await submit(**rt.bench(work_ms=1500))
    await until(pool, "SELECT status FROM jobs", "RUNNING")
    frozen.send_signal(signal.SIGSTOP)
    start(rt.worker)
    await job_is(pool, "SUCCEEDED")
    frozen.send_signal(signal.SIGCONT)
    await asyncio.sleep(2.5)  # time for the old attempt to try to finish
    assert frozen.poll() is None
    assert await attempts(pool) == ["ABANDONED", "SUCCEEDED"]
    assert await effects(pool) == 1


async def test_12_connection_lost_during_the_finish_commit(pool, submit, settings, redis_client):
    """The commit worked, but the worker only sees an error and writes again.

    The Java version of this test is in services/worker-java (WorkerTest).
    """

    class LosesReply(JobStore):
        calls = 0

        async def succeed(self, *args):
            done = await super().succeed(*args)
            self.calls += 1
            if self.calls == 1:
                raise TRANSIENT_ERRORS[0]("connection reset")
            return done

    store = LosesReply(pool, "w1", settings)
    [job] = await store.claim([await submit(**PYTHON.bench())])
    await Worker(store, redis_client, settings).run_job(job)
    assert store.calls == 2
    assert await attempts(pool) == ["SUCCEEDED"]
    assert await effects(pool) == 1


async def test_13_worker_dies_while_recording_a_failure(start, rt, pool, submit):
    start("djs_dispatcher")
    doomed = start(rt.worker, crash="worker.before_fail")
    await submit(**rt.bench(work_ms=1, fail_attempts=1))
    await died(doomed)
    start(rt.worker)
    await job_is(pool, "SUCCEEDED")
    assert await attempts(pool) == ["ABANDONED", "SUCCEEDED"]


@pytest.mark.parametrize("point", ["reaper.before_commit", "promoter.before_commit"])
async def test_14_dispatcher_dies_mid_transaction(start, rt, pool, submit, redis_client, point):
    feeder = start("djs_dispatcher", DJS_REAPER_INTERVAL_SECONDS=3600)
    doomed_worker = start(rt.worker, crash="worker.in_handler")
    await submit(**rt.bench())
    await died(doomed_worker)
    feeder.kill()
    feeder.wait()
    # Its lock lasts as long as its huge interval; the normal one expires in 5 seconds.
    await redis_client.delete(Leadership.KEY)
    await died(start("djs_dispatcher", crash=point))
    rolled_back_to = "RUNNING" if point.startswith("reaper") else "RETRY_WAIT"
    assert await pool.fetchval("SELECT status FROM jobs") == rolled_back_to
    start("djs_dispatcher")
    start(rt.worker)
    await job_is(pool, "SUCCEEDED")
    assert await attempts(pool) == ["ABANDONED", "SUCCEEDED"]
    assert await effects(pool) == 1


async def test_15_job_that_kills_every_worker_ends_dead(start, rt, pool, submit, kafka_bootstrap):
    start("djs_dispatcher")
    job_id = await submit(**rt.bench(), max_attempts=2)
    for _ in range(2):
        await died(start(rt.worker, crash="worker.in_handler"), seconds=40)
    await job_is(pool, "DEAD")
    assert await attempts(pool) == ["ABANDONED", "ABANDONED"]
    assert await effects(pool) == 0
    letter = await asyncio.to_thread(
        find_dead_letter, kafka_bootstrap, lambda m: m.get("job_id") == str(job_id)
    )
    assert letter["kind"] == "JOB_DEAD" and letter["error_class"] == "WorkerLost"
    check_contract("dead-letter.v1", letter)


async def test_16_unreadable_message_goes_to_the_dead_letter_topic(
    start, rt, pool, submit, kafka_bootstrap
):
    topic = f"jobs.{rt.name}.normal"
    junk = f"not json {uuid.uuid4()}"
    producer = Producer({"bootstrap.servers": kafka_bootstrap})
    for partition in range(6):
        producer.produce(topic, value=junk.encode(), partition=partition)
    assert producer.flush(10) == 0
    start("djs_dispatcher")
    start(rt.worker)
    await submit(**rt.bench())
    await job_is(pool, "SUCCEEDED")  # the lane is not blocked
    import base64

    raw = base64.b64encode(junk.encode()).decode()
    letter = await asyncio.to_thread(
        find_dead_letter, kafka_bootstrap, lambda m: m.get("raw_base64") == raw
    )
    assert letter["kind"] == "UNREADABLE" and letter["source"]["topic"] == topic
    check_contract("dead-letter.v1", letter)


async def test_17_message_lost_by_kafka_is_sent_again(start, rt, pool, submit):
    await submit(**rt.bench())
    await pool.execute("DELETE FROM outbox")
    await pool.execute("UPDATE jobs SET updated_at = now() - interval '1 hour'")
    start("djs_dispatcher")
    start(rt.worker)
    await job_is(pool, "SUCCEEDED")


async def test_19_recovery_works_without_redis(start, rt, pool, submit):
    nowhere = {"DJS_REDIS_URL": "redis://127.0.0.1:1/0", "DJS_LEASE_SECONDS": 2}
    start("djs_dispatcher", **nowhere)
    doomed = start(rt.worker, crash="worker.in_handler", **nowhere)
    await submit(**rt.bench())
    await died(doomed)
    start(rt.worker, **nowhere)
    await job_is(pool, "SUCCEEDED")
    assert await attempts(pool) == ["ABANDONED", "SUCCEEDED"]


async def test_cancel_stops_a_running_job(start, rt, pool, submit):
    start("djs_dispatcher")
    start(rt.worker)
    await submit(**rt.bench(work_ms=60_000))
    await until(pool, "SELECT status FROM jobs", "RUNNING")
    await pool.execute("UPDATE jobs SET cancel_requested = true")
    await job_is(pool, "CANCELLED", seconds=5)
    assert await attempts(pool) == ["CANCELLED"] and await effects(pool) == 0


async def test_long_job_outlives_its_first_lease(start, rt, pool, submit):
    start("djs_dispatcher", DJS_LEASE_SECONDS=1)
    start(rt.worker, DJS_LEASE_SECONDS=1)
    await submit(**rt.bench(work_ms=4000))
    await job_is(pool, "SUCCEEDED")
    assert await attempts(pool) == ["SUCCEEDED"]


async def test_low_priority_backlog_does_not_block_high(start, rt, pool, submit):
    start("djs_dispatcher")
    start(rt.worker)
    # Joining Kafka can take seconds after an earlier test killed a worker, and each lane
    # joins on its own. Wait for the high lane, so that the limit below measures only the queue.
    warm_up = await submit(key="warm-up", **rt.bench(work_ms=1), priority="high")
    await until(pool, "SELECT status FROM jobs WHERE id = $1", "SUCCEEDED", warm_up)
    for i in range(30):
        await submit(key=f"low{i}", **rt.bench(work_ms=3000), priority="low")
    await until(pool, "SELECT count(*) FROM jobs WHERE status = 'RUNNING'", 4)
    high = await submit(key="high", **rt.bench(), priority="high")
    await until(pool, "SELECT status FROM jobs WHERE id = $1", "SUCCEEDED", high, seconds=3)
    assert await pool.fetchval(
        "SELECT count(*) > 20 FROM jobs WHERE priority = 'low' AND status = 'QUEUED'"
    )


async def test_bad_payload_ends_dead_without_retries(start, rt, pool, submit):
    start("djs_dispatcher")
    start(rt.worker)
    await submit(**rt.bench(work_ms=-1))
    await job_is(pool, "DEAD")
    assert await attempts(pool) == ["FAILED"]


async def test_failed_jobs_are_retried(start, rt, pool, submit):
    start("djs_dispatcher")
    start(rt.worker)
    await submit(**rt.bench(work_ms=1, fail_attempts=2))
    await job_is(pool, "SUCCEEDED")
    assert await attempts(pool) == ["FAILED", "FAILED", "SUCCEEDED"]


async def test_full_worker_shares_its_partitions(start, rt, pool, submit):
    """A worker whose slots are all busy must still hand partitions to a new worker."""
    start("djs_dispatcher")
    start(rt.worker)
    for i in range(16):
        await submit(key=f"long{i}", **rt.bench(work_ms=60_000), priority="high")
    await until(pool, "SELECT count(*) FROM jobs WHERE status = 'RUNNING'", 16)
    start(rt.worker)
    for i in range(30):  # enough to reach all six partitions
        await submit(key=f"short{i}", **rt.bench(work_ms=1), priority="high")
    # The first worker keeps half of the partitions, and those jobs wait for it.
    await until(pool, "SELECT count(*) >= 5 FROM jobs WHERE status = 'SUCCEEDED'", True, seconds=20)


async def test_stopping_worker_finishes_its_jobs(start, rt, pool, submit):
    start("djs_dispatcher")
    worker = start(rt.worker, DJS_SHUTDOWN_GRACE_SECONDS=10)
    await submit(**rt.bench(work_ms=2000))
    await until(pool, "SELECT status FROM jobs", "RUNNING")
    worker.terminate()
    assert await asyncio.to_thread(worker.wait, 15) in (0, 128 + signal.SIGTERM)
    assert await attempts(pool) == ["SUCCEEDED"]


async def test_job_outlasting_a_stopping_worker_is_run_again(start, rt, pool, submit):
    start("djs_dispatcher")
    worker = start(rt.worker)  # one second of grace
    await submit(**rt.bench(work_ms=4000))
    await until(pool, "SELECT status FROM jobs", "RUNNING")
    worker.terminate()
    await asyncio.to_thread(worker.wait, 15)
    start(rt.worker)
    await job_is(pool, "SUCCEEDED")
    assert await attempts(pool) == ["ABANDONED", "SUCCEEDED"]
    assert await effects(pool) == 1


async def test_worker_survives_lost_database_connections(start, rt, pool, submit, database_url):
    start("djs_dispatcher")
    worker = start(rt.worker)
    for i in range(60):
        await submit(key=f"k{i}", **rt.bench(work_ms=200))
    for _ in range(15):
        # Connections that claimed or finished jobs, which are mostly the worker's.
        await pool.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE $1"
            " AND pid <> pg_backend_pid()",
            "%job_attempts%",
        )
        await asyncio.sleep(0.2)
    await until(pool, "SELECT count(*) FROM jobs WHERE status = 'SUCCEEDED'", 60)
    assert worker.poll() is None
    assert await effects(pool) == 60


async def test_runtimes_fail_separately(start, java_worker, pool, submit):
    """With every Java worker dead, Python jobs finish, and the other way round."""
    start("djs_dispatcher")
    workers = {"python": start("djs_worker"), "java": start("worker-java")}
    status = "SELECT status FROM jobs WHERE id = $1"
    for dead, alive in (("java", "python"), ("python", "java")):
        workers[dead].kill()
        await died(workers[dead])
        waiting = await submit(key=f"{dead}-1", **Runtime(dead, "").bench())
        done = await submit(key=f"{alive}-2", **Runtime(alive, "").bench())
        await until(pool, status, "SUCCEEDED", done)
        assert await pool.fetchval(status, waiting) == "QUEUED"
        workers[dead] = start({"python": "djs_worker", "java": "worker-java"}[dead])
        await until(pool, status, "SUCCEEDED", waiting)


@pytest.fixture
def collector():
    collector = Collector()
    yield collector
    collector.close()


async def test_one_trace_shows_both_attempts_of_a_crashed_job(start, rt, pool, collector):
    """The worker dies before it sends anything about the attempt. The reaper fills the gap."""
    otel = {"OTEL_EXPORTER_OTLP_ENDPOINT": collector.endpoint}
    _, client = await start_api(start, **otel)
    start("djs_dispatcher", **otel)
    doomed = start(rt.worker, crash="worker.after_claim", **otel)
    r = await client.post("/v1/jobs", json=rt.bench(), headers={"Idempotency-Key": "k"})
    await died(doomed)
    start(rt.worker, **otel)
    await job_is(pool, "SUCCEEDED")
    job = (await client.get(r.headers["Location"])).json()
    async with asyncio.timeout(10):
        while not collector.named("job.run"):  # noqa: ASYNC110 - polling
            await asyncio.sleep(0.05)
    await client.aclose()

    [submit] = collector.named("job.submit")
    publishes = collector.named("job.publish")
    [lost] = collector.named("job.abandoned")
    [claim] = collector.named("job.claim")
    [run] = collector.named("job.run")
    spans = [submit, *publishes, lost, claim, run]
    assert {s.trace_id for s in spans} == {job["trace_id"]}
    # API -> relay -> Kafka -> worker, each step hanging from the one before.
    assert [p.parent for p in publishes] == [submit.id] * 2
    assert [p.attributes["djs.reason"] for p in publishes] == ["SUBMIT", "RECOVERY"]
    # Kafka may also deliver the first message again, and either one can start attempt 2.
    assert claim.parent in {p.id for p in publishes}
    assert (lost.parent, run.parent) == (submit.id, claim.id)

    first, second = job["attempts"]
    assert lost.attributes["djs.worker.id"] == first["worker_id"] and lost.failed
    assert run.attributes["djs.worker.id"] == second["worker_id"] != first["worker_id"]
    assert [s.attributes["djs.attempt"] for s in (lost, claim, run)] == [1, 2, 2]
    assert run.attributes["djs.outcome"] == "succeeded" and not run.failed
    assert run.service == f"worker-{rt.name}" and lost.service == "dispatcher"
    claimed_at = datetime.fromisoformat(first["claimed_at"]).timestamp()
    assert abs(lost.start / 1e9 - claimed_at) < 0.001
    assert lost.end <= claim.start


async def test_jobs_and_shutdown_do_not_need_the_collector(start, rt, pool, submit):
    with socket.socket() as silent:  # accepts connections and never answers
        silent.bind(("127.0.0.1", 0))
        silent.listen(50)
        otel = {"OTEL_EXPORTER_OTLP_ENDPOINT": f"http://127.0.0.1:{silent.getsockname()[1]}"}
        dispatcher, worker = start("djs_dispatcher", **otel), start(rt.worker, **otel)
        for i in range(20):
            await submit(key=f"k{i}", **rt.bench(work_ms=10))
        await until(pool, "SELECT count(*) FROM jobs WHERE status = 'SUCCEEDED'", 20, seconds=15)
        for process in (worker, dispatcher):
            process.terminate()
            assert await asyncio.to_thread(process.wait, 15) in (0, 128 + signal.SIGTERM)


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
