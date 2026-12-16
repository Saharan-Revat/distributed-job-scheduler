import asyncio
from datetime import UTC, datetime
from uuid import uuid4

import asyncpg
import pytest
from djs_worker.store import CLAIM, FAIL, SUCCEED, Effect, JobStore

NOW = datetime.now(UTC)
EFFECT = [Effect("credit:a1", 5)]


@pytest.fixture
def worker(pool):
    return lambda name: JobStore(pool, name, "test", 30)


async def test_only_one_worker_wins_a_claim(submit, worker):
    job_id = await submit()
    results = await asyncio.gather(*(worker(f"w{i}").claim([job_id]) for i in range(8)))
    assert sorted(map(len, results)) == [0] * 7 + [1]


async def test_success_writes_effect_and_completion(pool, submit, worker):
    w = worker("w1")
    [job] = await w.claim([await submit()])
    assert job.attempt == 1 and job.payload == {"account": "a1", "amount": 5}
    assert await w.succeed(job, NOW, EFFECT)
    assert await pool.fetchval("SELECT status FROM jobs") == "SUCCEEDED"
    assert await pool.fetchval("SELECT outcome FROM job_attempts") == "SUCCEEDED"
    assert await pool.fetchval("SELECT sum(amount) FROM job_effects") == 5


async def test_stale_worker_cannot_apply_its_effect(pool, submit, worker):
    """Crash point 11: a frozen worker wakes after its job moved to a new attempt."""
    old, new = worker("old"), worker("new")
    job_id = await submit()
    [stale] = await old.claim([job_id])
    # What the reaper will do in phase 2.
    await pool.execute(
        "UPDATE jobs SET status = 'QUEUED', lease_owner = NULL, lease_expires_at = NULL"
    )
    [fresh] = await new.claim([job_id])
    assert fresh.attempt == 2

    assert not await old.succeed(stale, NOW, EFFECT)
    assert not await old.fail(stale, NOW, RuntimeError("late"))
    assert await pool.fetchval("SELECT count(*) FROM job_effects") == 0

    assert await new.succeed(fresh, NOW, EFFECT)
    assert not await new.succeed(fresh, NOW, EFFECT)  # repeated after a lost reply
    assert await pool.fetchval("SELECT count(*) FROM job_effects") == 1


async def test_rejected_effect_rolls_back_the_completion(pool, submit, worker):
    w = worker("w1")
    [job] = await w.claim([await submit()])
    with pytest.raises(asyncpg.UniqueViolationError):
        await w.succeed(job, NOW, EFFECT * 2)
    assert await pool.fetchval("SELECT status FROM jobs") == "RUNNING"
    assert await pool.fetchval("SELECT count(*) FROM job_effects") == 0


async def test_failure_keeps_the_error(pool, submit, worker):
    w = worker("w1")
    [job] = await w.claim([await submit()])
    assert await w.fail(job, NOW, ValueError("bad\0 input"))
    row = await pool.fetchrow("SELECT * FROM jobs")
    assert (row["status"], row["last_error_class"], row["last_error"]) == (
        "DEAD",
        "ValueError",
        "bad input",
    )


ID = uuid4()


@pytest.mark.parametrize(
    ("sql", "args"),
    [
        pytest.param(CLAIM, ([ID], "w", 30, "v"), id="claim"),
        pytest.param(SUCCEED, (ID, 1, "w", NOW, ["e"], [1]), id="succeed"),
        pytest.param(FAIL, (ID, 1, "w", NOW, "E", "e"), id="fail"),
    ],
)
async def test_lookups_use_the_primary_key(pool, sql, args):
    """Guards the phase 0 finding: the status indexes must not serve these queries."""
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL enable_seqscan = off")
        plan = "\n".join(r[0] for r in await conn.fetch(f"EXPLAIN {sql}", *args))
    assert "jobs_pkey" in plan
    assert "jobs_queued" not in plan and "jobs_lease" not in plan
