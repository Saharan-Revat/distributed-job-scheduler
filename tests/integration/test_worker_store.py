import asyncio
from datetime import UTC, datetime
from uuid import uuid4

import asyncpg
import pytest
from djs_common.jobs import JobMessage
from djs_dispatcher.recovery import promote_once
from djs_worker.store import CANCELLED, CHECK, CLAIM, FAIL, RENEW, SUCCEED, Effect, JobStore

from tests.contracts import check_contract

NOW = datetime.now(UTC)
EFFECT = [Effect("credit:a1", 5)]


@pytest.fixture
def worker(pool, settings):
    return lambda name, **kw: JobStore(pool, name, settings.model_copy(update=kw))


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
    assert not await old.fail(stale, NOW, RuntimeError("late"), True)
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


async def test_permanent_failure_is_dead_and_announced(pool, submit, worker):
    w = worker("w1")
    [job] = await w.claim([await submit()])
    await pool.execute("DELETE FROM outbox")
    assert await w.fail(job, NOW, ValueError("bad\0 input"), False) == "DEAD"
    row = await pool.fetchrow("SELECT * FROM jobs")
    assert (row["last_error_class"], row["last_error"]) == ("ValueError", "bad input")
    note = await pool.fetchrow("SELECT topic, body FROM outbox")
    assert note["topic"] == "jobs.dlq"
    check_contract("dead-letter.v1", note["body"])


async def test_retries_back_off_then_die(pool, submit, worker):
    w = worker("w1", retry_base_seconds=10, retry_cap_seconds=15)
    job_id = await submit(max_attempts=3)
    for attempt, limit in ((1, 10), (2, 15)):  # 20 seconds, cut down by the cap
        [job] = await w.claim([job_id])
        assert job.attempt == attempt
        assert await w.fail(job, NOW, RuntimeError("x"), True) == "RETRY_WAIT"
        wait = await pool.fetchval(
            "SELECT extract(epoch FROM next_run_at - updated_at)::float8 FROM jobs"
        )
        assert 0 <= wait <= limit
        assert await w.claim([job_id]) == []  # not before the delay has passed
        await pool.execute("UPDATE jobs SET next_run_at = now()")
        async with pool.acquire() as conn:
            assert await promote_once(conn) == 1
    message = await pool.fetchval("SELECT body FROM outbox ORDER BY id DESC LIMIT 1")
    check_contract("job-message.v1", message)
    JobMessage.model_validate(message)
    [job] = await w.claim([job_id])
    assert await w.fail(job, NOW, RuntimeError("x"), True) == "DEAD"


async def test_renewal_reports_lost_and_cancelled_attempts(pool, submit, worker):
    w = worker("w1")
    a, b = await submit(key="a"), await submit(key="b")
    await w.claim([a, b])
    await pool.execute("UPDATE jobs SET cancel_requested = true WHERE id = $1", b)
    before = await pool.fetchval("SELECT min(lease_expires_at) FROM jobs")
    assert await w.owned([a, b, uuid4()], renew=True) == {(a, 1): False, (b, 1): True}
    assert await pool.fetchval("SELECT min(lease_expires_at) FROM jobs") > before
    assert await worker("w2").owned([a, b], renew=True) == {}


async def test_cancelled_job_cannot_be_retried(pool, submit, worker):
    w = worker("w1")
    [job] = await w.claim([await submit()])
    assert not await w.cancelled(job, NOW)  # nobody asked for it
    await pool.execute("UPDATE jobs SET cancel_requested = true")
    assert await w.fail(job, NOW, RuntimeError("x"), True) == "CANCELLED"


ID = uuid4()


@pytest.mark.parametrize(
    ("sql", "args"),
    [
        pytest.param(CLAIM, ([ID], "w", 30, "v"), id="claim"),
        pytest.param(SUCCEED, (ID, 1, "w", NOW, ["e"], [1]), id="succeed"),
        pytest.param(FAIL, (ID, 1, "w", NOW, "E", "e", True, 1.0, 9.0), id="fail"),
        pytest.param(CANCELLED, (ID, 1, "w", NOW), id="cancelled"),
        pytest.param(RENEW, ([ID], "w", 30.0), id="renew"),
        pytest.param(CHECK, ([ID], "w"), id="check"),
    ],
)
async def test_lookups_use_the_primary_key(pool, sql, args):
    """Guards the phase 0 finding: the status indexes must not serve these queries."""
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL enable_seqscan = off")
        plan = "\n".join(r[0] for r in await conn.fetch(f"EXPLAIN {sql}", *args))
    assert "jobs_pkey" in plan
    assert "jobs_queued" not in plan and "jobs_lease" not in plan
