import hashlib
import json
from datetime import UTC, datetime
from uuid import UUID

import asyncpg
from djs_common.cache import IdempotencyCache
from djs_common.crash import crash_point
from djs_common.ids import uuid7
from djs_common.jobs import JOB_TYPES, JobMessage, submit_topic
from djs_common.sql import OUTBOX, enqueue_values
from djs_common.telemetry import inject

from .schemas import JobRequest

# Job and outbox row commit together, so an acknowledged job can always be published.
SUBMIT = """
WITH j AS (
  INSERT INTO jobs (id, client_id, idempotency_key, request_hash, job_type, runtime,
                    priority, payload, max_attempts, status, received_at, trace_context)
  VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'QUEUED', $10, $14)
  ON CONFLICT (client_id, idempotency_key) DO NOTHING
  RETURNING id)
INSERT INTO outbox (job_id, topic, message_key, body, headers)
SELECT id, $11, id::text, $12, $13 FROM j
RETURNING job_id
"""


# Waiting jobs stop at once. A running job only gets a request, and may finish first.
CANCEL = """
UPDATE jobs SET
  status = CASE WHEN status = 'RUNNING' THEN status ELSE 'CANCELLED' END,
  finished_at = CASE WHEN status = 'RUNNING' THEN NULL ELSE now() END,
  next_run_at = NULL, cancel_requested = true, updated_at = now()
WHERE id = $1 AND client_id = $2 AND status || '' IN ('QUEUED', 'RETRY_WAIT', 'RUNNING')
RETURNING status, trace_context
"""

# Attempt numbers keep rising, so old workers stay fenced out and history is kept.
REQUEUE = f"""
WITH d AS (
  UPDATE jobs SET status = 'QUEUED', max_attempts = attempt + $3, finished_at = NULL,
         cancel_requested = false, updated_at = now()
  WHERE id = $1 AND client_id = $2 AND status || '' = 'DEAD'
  RETURNING *)
{OUTBOX}
SELECT {enqueue_values("d", "'REQUEUE'")} FROM d
RETURNING headers
"""
REQUEUE_ATTEMPTS = 5

LIST_DEAD = """
SELECT id, job_type, runtime, priority, status, attempt, max_attempts, cancel_requested,
       last_error_class, last_error, created_at, updated_at, finished_at
FROM jobs
WHERE client_id = $1 AND status = 'DEAD'
  AND ($2::timestamptz IS NULL OR (finished_at, id) < ($2, $3::uuid))
ORDER BY finished_at DESC, id DESC LIMIT $4
"""


class IdempotencyConflict(Exception):
    """The key was already used with a different request."""


def request_hash(req: JobRequest) -> bytes:
    body = json.dumps(req.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(body.encode()).digest()


async def submit(
    pool: asyncpg.Pool,
    req: JobRequest,
    client_id: str,
    key: str,
    received_at: datetime,
    cache: IdempotencyCache | None = None,
) -> tuple[UUID, str, bool]:
    """Return (job ID, status, created). created is False when the key was seen before."""
    cache = cache or IdempotencyCache(None)
    job_id, digest, runtime = uuid7(), request_hash(req), JOB_TYPES[req.job_type]
    if await cache.get(client_id, key) and (
        seen := await _find(pool, client_id, key, digest)  # a wrong hint finds nothing
    ):
        return seen
    message = JobMessage(
        schema_version=1,
        message_id=uuid7(),
        job_id=job_id,
        job_type=req.job_type,
        runtime=runtime,
        priority=req.priority,
        reason="SUBMIT",
        enqueued_at=datetime.now(UTC),
    )
    trace_context = inject()  # the caller's span, which every later span hangs from
    crash_point("api.before_commit")
    created = await pool.fetchval(
        SUBMIT,
        job_id,
        client_id,
        key,
        digest,
        req.job_type,
        runtime,
        req.priority,
        req.payload,
        req.max_attempts,
        received_at,
        submit_topic(runtime, req.priority),
        message.model_dump(mode="json"),
        {"schema-version": "1"} | trace_context,
        trace_context or None,
    )
    crash_point("api.after_commit")
    await cache.put(client_id, key, str(job_id))
    if created:
        return job_id, "QUEUED", True
    return await _find(pool, client_id, key, digest)


async def _find(
    pool: asyncpg.Pool, client_id: str, key: str, digest: bytes
) -> tuple[UUID, str, bool] | None:
    row = await pool.fetchrow(
        "SELECT id, status, request_hash FROM jobs WHERE client_id = $1 AND idempotency_key = $2",
        client_id,
        key,
    )
    if row is None:
        return None
    if row["request_hash"] != digest:
        raise IdempotencyConflict
    return row["id"], row["status"], False


async def get(pool: asyncpg.Pool, client_id: str, job_id: UUID) -> dict | None:
    job = await pool.fetchrow(
        """SELECT id, job_type, runtime, priority, status, attempt, max_attempts, cancel_requested,
                  last_error_class, last_error, created_at, updated_at, finished_at,
                  split_part(trace_context->>'traceparent', '-', 2) AS trace_id
           FROM jobs WHERE id = $1 AND client_id = $2""",
        job_id,
        client_id,
    )
    if job is None:
        return None
    attempts = await pool.fetch(
        """SELECT attempt, worker_id, service_version, claimed_at, started_at, finished_at,
                  outcome, error_class, error
           FROM job_attempts WHERE job_id = $1 ORDER BY attempt""",
        job_id,
    )
    return {**job, "attempts": [dict(a) for a in attempts]}


async def cancel(pool: asyncpg.Pool, client_id: str, job_id: UUID) -> asyncpg.Record | None:
    """Return the new status and the trace context, or None if the job is missing or finished."""
    return await pool.fetchrow(CANCEL, job_id, client_id)


async def requeue(pool: asyncpg.Pool, client_id: str, job_id: UUID) -> dict | None:
    """Return the headers of the new message, or None if the job is not dead."""
    return await pool.fetchval(REQUEUE, job_id, client_id, REQUEUE_ATTEMPTS)


async def deployments(
    pool: asyncpg.Pool, service: str | None, since: datetime | None, limit: int
) -> list[asyncpg.Record]:
    """Newest first."""
    return await pool.fetch(
        """SELECT * FROM deployments
           WHERE ($1::text IS NULL OR service = $1)
             AND ($2::timestamptz IS NULL OR started_at >= $2)
           ORDER BY started_at DESC, id DESC LIMIT $3""",
        service,
        since,
        limit,
    )


async def status_of(pool: asyncpg.Pool, client_id: str, job_id: UUID) -> str | None:
    return await pool.fetchval(
        "SELECT status FROM jobs WHERE id = $1 AND client_id = $2", job_id, client_id
    )


async def list_dead(
    pool: asyncpg.Pool, client_id: str, after: tuple[datetime, UUID] | None, limit: int
) -> list[asyncpg.Record]:
    at, job_id = after or (None, None)
    return await pool.fetch(LIST_DEAD, client_id, at, job_id, limit)
