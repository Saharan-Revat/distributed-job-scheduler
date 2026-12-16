"""The claim and finish rules from PLAN.md section 3.1.

`status || ''` is deliberate. It stops Postgres from using the partial status
indexes, which fill with dead entries and made these lookups about 10x slower.
tests/integration/test_worker_store.py checks the query plans.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

import asyncpg
from djs_common.config import Settings
from djs_common.sql import OUTBOX, dead_letter_values, end_attempt

CLAIM = """
WITH c AS (
  UPDATE jobs SET status = 'RUNNING', attempt = attempt + 1, lease_owner = $2,
         lease_expires_at = now() + make_interval(secs => $3), updated_at = now()
  WHERE id = ANY($1::uuid[]) AND status || '' = 'QUEUED'
  RETURNING id, attempt, job_type, payload),
a AS (
  INSERT INTO job_attempts (job_id, attempt, worker_id, service_version, claimed_at)
  SELECT id, attempt, $2, $4, clock_timestamp() FROM c)
SELECT id, attempt, job_type, payload FROM c
"""

# One statement, so the effects and the completion commit together or not at all.
# If this worker no longer owns the attempt, the first step matches no row and the
# rest insert and update nothing.
SUCCEED = """
WITH d AS (
  UPDATE jobs SET status = 'SUCCEEDED', lease_owner = NULL, lease_expires_at = NULL,
         last_error_class = NULL, last_error = NULL,
         finished_at = now(), updated_at = now()
  WHERE id = $1 AND attempt = $2 AND status || '' = 'RUNNING' AND lease_owner = $3
  RETURNING id, attempt),
e AS (
  INSERT INTO job_effects (job_id, effect_name, attempt, amount)
  SELECT d.id, x.name, d.attempt, x.amount
  FROM d, unnest($5::text[], $6::bigint[]) AS x(name, amount)),
u AS (
  UPDATE job_attempts a SET outcome = 'SUCCEEDED', started_at = $4, finished_at = now()
  FROM d WHERE a.job_id = d.id AND a.attempt = d.attempt)
SELECT id FROM d
"""

FAIL = f"""
WITH d AS (
  UPDATE jobs SET last_error_class = $5, last_error = $6,
         {end_attempt("$7::boolean", "$8", "$9")}
  WHERE id = $1 AND attempt = $2 AND status || '' = 'RUNNING' AND lease_owner = $3
  RETURNING *),
u AS (
  UPDATE job_attempts a SET outcome = 'FAILED', started_at = $4, finished_at = now(),
         error_class = $5, error = $6
  FROM d WHERE a.job_id = d.id AND a.attempt = d.attempt),
o AS (
  {OUTBOX}
  SELECT {dead_letter_values("d")} FROM d WHERE d.status = 'DEAD')
SELECT status FROM d
"""

CANCELLED = """
WITH d AS (
  UPDATE jobs SET status = 'CANCELLED', lease_owner = NULL, lease_expires_at = NULL,
         finished_at = now(), updated_at = now()
  WHERE id = $1 AND attempt = $2 AND status || '' = 'RUNNING' AND lease_owner = $3
    AND cancel_requested
  RETURNING id, attempt),
u AS (
  UPDATE job_attempts a SET outcome = 'CANCELLED', started_at = $4, finished_at = now()
  FROM d WHERE a.job_id = d.id AND a.attempt = d.attempt)
SELECT id FROM d
"""

# Only jobs this process is really running are renewed. A job claimed just as the
# connection dropped is not in the list, so its lease runs out and it is recovered.
RENEW = """
UPDATE jobs SET lease_expires_at = now() + make_interval(secs => $3)
WHERE id = ANY($1::uuid[]) AND status || '' = 'RUNNING' AND lease_owner = $2
RETURNING id, attempt, cancel_requested
"""
CHECK = """
SELECT id, attempt, cancel_requested FROM jobs
WHERE id = ANY($1::uuid[]) AND status || '' = 'RUNNING' AND lease_owner = $2
"""


@dataclass(frozen=True)
class Claimed:
    id: UUID
    attempt: int
    job_type: str
    payload: dict[str, Any]


@dataclass(frozen=True)
class Effect:
    name: str
    amount: int


class JobStore:
    def __init__(self, pool: asyncpg.Pool, worker_id: str, s: Settings):
        self.pool = pool
        self.worker_id = worker_id
        self.version = s.service_version
        self.lease_seconds = s.lease_seconds
        self.retry_base = s.retry_base_seconds
        self.retry_cap = s.retry_cap_seconds

    async def claim(self, ids: list[UUID]) -> list[Claimed]:
        """Claim the jobs still waiting. Missing ones are duplicates or were cancelled."""
        rows = await self.pool.fetch(CLAIM, ids, self.worker_id, self.lease_seconds, self.version)
        return [Claimed(**r) for r in rows]

    async def succeed(self, job: Claimed, started_at: datetime, effects: list[Effect]) -> bool:
        """False means this attempt no longer owns the job and nothing was written."""
        return bool(
            await self.pool.fetchval(
                SUCCEED,
                job.id,
                job.attempt,
                self.worker_id,
                started_at,
                [e.name for e in effects],
                [e.amount for e in effects],
            )
        )

    async def fail(
        self, job: Claimed, started_at: datetime, error: Exception, retryable: bool
    ) -> str | None:
        """Return the job's new status, or None if this attempt no longer owns it."""
        return await self.pool.fetchval(
            FAIL,
            job.id,
            job.attempt,
            self.worker_id,
            started_at,
            type(error).__name__,
            str(error).replace("\0", "")[:2000],
            retryable,
            self.retry_base,
            self.retry_cap,
        )

    async def cancelled(self, job: Claimed, started_at: datetime) -> bool:
        return bool(
            await self.pool.fetchval(CANCELLED, job.id, job.attempt, self.worker_id, started_at)
        )

    async def owned(self, ids: list[UUID], renew: bool) -> dict[tuple[UUID, int], bool]:
        """Attempts this worker still owns, mapped to whether a cancel was requested."""
        if renew:
            rows = await self.pool.fetch(RENEW, ids, self.worker_id, self.lease_seconds)
        else:
            rows = await self.pool.fetch(CHECK, ids, self.worker_id)
        return {(r["id"], r["attempt"]): r["cancel_requested"] for r in rows}
