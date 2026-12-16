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

# Phase 1 has no retries, so every failure is final. Phase 2 adds RETRY_WAIT.
FAIL = """
WITH d AS (
  UPDATE jobs SET status = 'DEAD', lease_owner = NULL, lease_expires_at = NULL,
         last_error_class = $5, last_error = $6, finished_at = now(), updated_at = now()
  WHERE id = $1 AND attempt = $2 AND status || '' = 'RUNNING' AND lease_owner = $3
  RETURNING id, attempt),
u AS (
  UPDATE job_attempts a SET outcome = 'FAILED', started_at = $4, finished_at = now(),
         error_class = $5, error = $6
  FROM d WHERE a.job_id = d.id AND a.attempt = d.attempt)
SELECT id FROM d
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
    def __init__(self, pool: asyncpg.Pool, worker_id: str, version: str, lease_seconds: int):
        self.pool = pool
        self.worker_id = worker_id
        self.version = version
        self.lease_seconds = lease_seconds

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

    async def fail(self, job: Claimed, started_at: datetime, error: Exception) -> bool:
        text = str(error).replace("\0", "")[:2000]
        return bool(
            await self.pool.fetchval(
                FAIL, job.id, job.attempt, self.worker_id, started_at, type(error).__name__, text
            )
        )
