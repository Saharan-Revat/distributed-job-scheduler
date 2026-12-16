import hashlib
import json
from datetime import UTC, datetime
from uuid import UUID

import asyncpg
from djs_common.ids import uuid7
from djs_common.jobs import JOB_TYPES, JobMessage, submit_topic

from .schemas import JobRequest

# Job and outbox row commit together, so an acknowledged job can always be published.
SUBMIT = """
WITH j AS (
  INSERT INTO jobs (id, client_id, idempotency_key, request_hash, job_type, runtime,
                    priority, payload, max_attempts, status, received_at)
  VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'QUEUED', $10)
  ON CONFLICT (client_id, idempotency_key) DO NOTHING
  RETURNING id)
INSERT INTO outbox (job_id, topic, message_key, body, headers)
SELECT id, $11, id::text, $12, $13 FROM j
RETURNING job_id
"""


class IdempotencyConflict(Exception):
    """The key was already used with a different request."""


def request_hash(req: JobRequest) -> bytes:
    body = json.dumps(req.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(body.encode()).digest()


async def submit(
    pool: asyncpg.Pool, req: JobRequest, client_id: str, key: str, received_at: datetime
) -> tuple[UUID, str, bool]:
    """Return (job ID, status, created). created is False when the key was seen before."""
    job_id, digest, runtime = uuid7(), request_hash(req), JOB_TYPES[req.job_type]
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
        {"schema-version": "1"},
    )
    if created:
        return job_id, "QUEUED", True
    row = await pool.fetchrow(
        "SELECT id, status, request_hash FROM jobs WHERE client_id = $1 AND idempotency_key = $2",
        client_id,
        key,
    )
    if row["request_hash"] != digest:
        raise IdempotencyConflict
    return row["id"], row["status"], False


async def get(pool: asyncpg.Pool, client_id: str, job_id: UUID) -> dict | None:
    job = await pool.fetchrow(
        """SELECT id, job_type, runtime, priority, status, attempt, max_attempts,
                  last_error_class, last_error, created_at, updated_at, finished_at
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
