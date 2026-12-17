import asyncio
import time
from datetime import UTC, datetime

import pytest
from djs_common.cache import HEARTBEAT, create_redis
from djs_dispatcher import backlog
from djs_dispatcher.recovery import Heartbeats, Leadership, promote_once, reap_once, sweep_once
from djs_worker.store import JobStore

from tests.contracts import check_contract

NOW = datetime.now(UTC)


@pytest.fixture
def claimed(pool, submit, settings):
    """Submit and claim a job as worker `name`."""

    async def _claim(name="w1", **kw):
        store = JobStore(pool, name, settings)
        [job] = await store.claim([await submit(**kw)])
        await pool.execute("DELETE FROM outbox")
        return store, job

    return _claim


async def reap(pool, settings, dead=()):
    async with pool.acquire() as conn:
        return await reap_once(conn, list(dead), settings)


async def test_reaper_takes_only_lost_jobs(pool, settings, claimed):
    await claimed(name="alive", key="a")
    await claimed(name="silent", key="b")
    assert await reap(pool, settings) == 0
    assert await reap(pool, settings, ["silent"]) == 1
    row = await pool.fetchrow("SELECT * FROM jobs WHERE idempotency_key = 'b'")
    assert row["status"] == "RETRY_WAIT" and row["last_error_class"] == "WorkerLost"
    assert await pool.fetchval("SELECT outcome FROM job_attempts WHERE job_id = $1", row["id"]) == (
        "ABANDONED"
    )
    await pool.execute("UPDATE jobs SET lease_expires_at = now() WHERE status = 'RUNNING'")
    assert await reap(pool, settings) == 1


async def test_recovered_job_is_sent_again_as_recovery(pool, settings, claimed):
    await claimed()
    await reap(pool, settings, ["w1"])
    await pool.execute("UPDATE jobs SET next_run_at = now()")
    async with pool.acquire() as conn:
        assert await promote_once(conn) == 1
    body = await pool.fetchval("SELECT body FROM outbox")
    assert body["reason"] == "RECOVERY"
    check_contract("job-message.v1", body)


async def test_lost_job_without_attempts_left_is_dead(pool, settings, claimed):
    await claimed(max_attempts=1)
    await reap(pool, settings, ["w1"])
    assert await pool.fetchval("SELECT status FROM jobs") == "DEAD"
    check_contract("dead-letter.v1", await pool.fetchval("SELECT body FROM outbox"))


async def test_lost_job_with_a_cancel_request_is_cancelled(pool, settings, claimed):
    await claimed()
    await pool.execute("UPDATE jobs SET cancel_requested = true")
    await reap(pool, settings, ["w1"])
    assert await pool.fetchval("SELECT status FROM jobs") == "CANCELLED"


async def test_reaper_and_finish_race_has_one_winner(pool, settings, claimed):
    for i in range(30):
        store, job = await claimed(key=f"k{i}")
        finished, reaped = await asyncio.gather(
            store.succeed(job, NOW, []), reap(pool, settings, ["w1"])
        )
        assert finished + reaped == 1


async def test_two_dispatchers_recover_each_job_once(pool, settings, submit):
    store = JobStore(pool, "w1", settings)
    await store.claim([await submit(key=f"k{i}") for i in range(50)])
    counts = await asyncio.gather(*(reap(pool, settings, ["w1"]) for _ in range(4)))
    assert sum(counts) == 50
    await pool.execute("DELETE FROM outbox")
    await pool.execute("UPDATE jobs SET next_run_at = now()")

    async def promote():
        async with pool.acquire() as conn:
            return await promote_once(conn)

    assert sum(await asyncio.gather(*(promote() for _ in range(4)))) == 50
    assert await pool.fetchval("SELECT count(DISTINCT job_id) FROM outbox") == 50


async def test_sweep_sends_only_jobs_with_no_message(pool, settings, submit):
    lost, waiting = await submit(key="lost"), await submit(key="waiting")
    await pool.execute("DELETE FROM outbox WHERE job_id = $1", lost)
    async with pool.acquire() as conn:
        assert await sweep_once(conn, settings) == 0  # too recent
        await pool.execute("UPDATE jobs SET updated_at = now() - interval '1 hour'")
        assert await sweep_once(conn, settings) == 1
        assert await sweep_once(conn, settings) == 0  # its clock was reset
    assert await pool.fetchval("SELECT count(*) FROM outbox WHERE job_id = $1", waiting) == 1


async def test_missing_heartbeat_counts_after_two_checks(redis_client):
    h = Heartbeats(redis_client, trust_seconds=0)
    await redis_client.set(HEARTBEAT + "alive", "1")
    assert await h.dead(["alive", "gone"]) == []  # first look only sets the marker
    assert await h.dead(["alive", "gone"]) == []
    assert await h.dead(["alive", "gone"]) == ["gone"]


async def test_redis_wipe_does_not_declare_everyone_dead(redis_client):
    h = Heartbeats(redis_client, trust_seconds=0.3)
    await h.dead(["w"])
    await asyncio.sleep(0.35)
    await redis_client.flushall()
    deadline = time.monotonic() + 0.2
    while time.monotonic() < deadline:
        assert await h.dead(["w"]) == []
        await asyncio.sleep(0.02)


async def test_worker_cut_off_from_redis_is_declared_dead_only_once(redis_client):
    """Otherwise its jobs would be taken away until they ran out of attempts."""
    h = Heartbeats(redis_client, trust_seconds=0)
    results = [await h.dead(["cut-off"]) for _ in range(6)]
    assert results.count(["cut-off"]) == 1
    await redis_client.set(HEARTBEAT + "cut-off", "1")
    await h.dead(["cut-off"])
    await redis_client.delete(HEARTBEAT + "cut-off")
    assert [await h.dead(["cut-off"]) for _ in range(3)].count(["cut-off"]) == 1


async def test_redis_down_means_leases_only(redis_client):
    down = create_redis("redis://127.0.0.1:1/0")
    assert await Heartbeats(down, 0).dead(["w"]) == []
    assert await Leadership(down, 5).mine()  # everyone scans; row locks keep it safe
    await down.aclose()


async def test_one_leader_at_a_time(redis_client):
    a, b = Leadership(redis_client, 0.2), Leadership(redis_client, 0.2)
    assert await a.mine() and not await b.mine() and await a.mine()
    await asyncio.sleep(0.25)
    assert await b.mine() and not await a.mine()


async def test_backlog_gauges_count_only_unfinished_work(pool, submit, claimed):
    await claimed(key="running")
    await submit(key="waiting")
    async with pool.acquire() as conn:
        await backlog.measure(conn)
    assert (backlog._latest["queued"], backlog._latest["running"]) == (1, 1)
    assert backlog._latest["outbox"] == 1 and backlog._latest["outbox_age"] > 0
    backlog.forget()
    assert backlog._states(None) == backlog._single("outbox")(None) == []
