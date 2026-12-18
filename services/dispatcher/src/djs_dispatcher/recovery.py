"""Puts jobs back to work: due retries, jobs of dead workers, and lost messages.

Every step is safe to run twice or in two dispatchers at once, because each one
locks the rows it changes and checks their status again.
"""

import asyncio
import logging
import secrets
import time

import asyncpg
from djs_common.cache import HEARTBEAT, REDIS_ERRORS
from djs_common.config import Settings
from djs_common.crash import crash_point
from djs_common.db import TRANSIENT_ERRORS
from djs_common.sql import OUTBOX, dead_letter_values, end_attempt, enqueue_values
from djs_common.telemetry import extract, meter, nanos, tracer
from opentelemetry.trace import StatusCode, use_span
from redis.asyncio import Redis

from . import backlog

log = logging.getLogger(__name__)
BATCH = 500
recovered = meter.create_counter(
    "djs.jobs.recovered", description="Attempts taken from a lost worker"
)

REASON = "CASE WHEN d.last_error_class = 'WorkerLost' THEN 'RECOVERY' ELSE 'RETRY' END"
PROMOTE = f"""
WITH due AS (
  SELECT id FROM jobs WHERE status = 'RETRY_WAIT' AND next_run_at <= now()
  ORDER BY next_run_at LIMIT {BATCH} FOR UPDATE SKIP LOCKED),
d AS (
  UPDATE jobs j SET status = 'QUEUED', next_run_at = NULL, updated_at = now()
  FROM due WHERE j.id = due.id
  RETURNING j.*)
{OUTBOX}
SELECT {enqueue_values("d", REASON)} FROM d
RETURNING job_id
"""

# $1 lists workers whose heartbeat is gone. An expired lease needs no such evidence.
REAP = f"""
WITH lost AS (
  SELECT id, lease_owner AS worker,
         CASE WHEN lease_expires_at < now() THEN 'lease' ELSE 'heartbeat' END AS missed
  FROM jobs
  WHERE status = 'RUNNING' AND (lease_expires_at < now() OR lease_owner = ANY($1::text[]))
  LIMIT {BATCH} FOR UPDATE SKIP LOCKED),
d AS (
  UPDATE jobs j SET last_error_class = 'WorkerLost',
         last_error = 'worker ' || lost.worker || ' stopped responding',
         {end_attempt("true", "$2", "$3")}
  FROM lost WHERE j.id = lost.id
  RETURNING j.*),
a AS (
  UPDATE job_attempts a SET outcome = 'ABANDONED', finished_at = now(),
         error_class = d.last_error_class, error = d.last_error
  FROM d WHERE a.job_id = d.id AND a.attempt = d.attempt
  RETURNING a.job_id, a.claimed_at),
o AS (
  {OUTBOX}
  SELECT {dead_letter_values("d")} FROM d WHERE d.status = 'DEAD')
SELECT d.id, d.attempt, d.status, d.last_error, d.job_type, d.trace_context,
       lost.worker, lost.missed, a.claimed_at
FROM d JOIN lost ON lost.id = d.id LEFT JOIN a ON a.job_id = d.id
"""

# Crash point 17: queued for a long time with nothing left to publish. The job may
# only be behind a long queue, and then the extra message is rejected by the claim.
SWEEP = f"""
WITH stuck AS (
  SELECT id FROM jobs j
  WHERE status = 'QUEUED' AND updated_at < now() - make_interval(secs => $1)
    AND NOT EXISTS (SELECT 1 FROM outbox o WHERE o.job_id = j.id)
  ORDER BY updated_at LIMIT {BATCH} FOR UPDATE SKIP LOCKED),
d AS (
  UPDATE jobs j SET updated_at = now() FROM stuck WHERE j.id = stuck.id
  RETURNING j.*)
{OUTBOX}
SELECT {enqueue_values("d", "'RECOVERY'")} FROM d
RETURNING job_id
"""


async def promote_once(conn: asyncpg.Connection) -> int:
    async with conn.transaction():
        rows = await conn.fetch(PROMOTE)
        if rows:
            crash_point("promoter.before_commit")
    return len(rows)


async def reap_once(conn: asyncpg.Connection, dead_workers: list[str], s: Settings) -> int:
    async with conn.transaction():
        rows = await conn.fetch(REAP, dead_workers, s.retry_base_seconds, s.retry_cap_seconds)
        if rows:
            crash_point("reaper.before_commit")
    for r in rows:
        report_lost(r)
    return len(rows)


def report_lost(r: asyncpg.Record) -> None:
    """A killed worker cannot send its own spans, so its attempt is added to the trace here."""
    span = tracer.start_span(
        "job.abandoned",
        extract(r["trace_context"]),
        start_time=nanos(r["claimed_at"]) if r["claimed_at"] else None,
        attributes={
            "djs.job.id": str(r["id"]),
            "djs.job.type": r["job_type"],
            "djs.attempt": r["attempt"],
            "djs.worker.id": r["worker"],  # the lost worker, not this process
            "djs.missed": r["missed"],
            "djs.new_status": r["status"],
        },
    )
    span.set_status(StatusCode.ERROR, r["last_error"])
    with use_span(span, end_on_exit=True):
        log.warning(
            "job recovered from lost worker",
            extra={
                "job_id": r["id"],
                "attempt": r["attempt"],
                "new_status": r["status"],
                "lost_worker_id": r["worker"],
                "missed": r["missed"],
                "error": r["last_error"],
            },
        )
    recovered.add(1, {"job_type": r["job_type"], "missed": r["missed"]})


async def sweep_once(conn: asyncpg.Connection, s: Settings) -> int:
    rows = await conn.fetch(SWEEP, s.stuck_after_seconds)
    if rows:
        log.warning("re-sent stuck jobs", extra={"count": len(rows)})
    return len(rows)


class Heartbeats:
    """Decides which workers look dead, and only trusts Redis when it has earned it.

    After a Redis restart or wipe every heartbeat is missing. A marker key detects
    that: if it is gone, missing heartbeats are ignored until Redis has been steady
    for redis_trust_seconds. Expired leases still recover jobs in the meantime.
    """

    MARKER = "djs:reaper:marker"

    def __init__(self, redis: Redis, trust_seconds: float):
        self.redis = redis
        self.trust_seconds = trust_seconds
        self.marker = secrets.token_hex(8)
        self.steady_since: float | None = None
        self.missing: set[str] = set()
        # A worker that still claims jobs after being declared dead is alive but cannot
        # reach Redis. Only its lease counts until its heartbeat returns.
        self.declared: set[str] = set()

    async def dead(self, owners: list[str]) -> list[str]:
        """Workers in `owners` with no heartbeat on two checks in a row."""
        try:
            marker, *beats = await self.redis.mget(
                [self.MARKER, *(HEARTBEAT + owner for owner in owners)]
            )
            if marker != self.marker or self.steady_since is None:
                await self.redis.set(self.MARKER, self.marker)
                self.steady_since = time.monotonic()
                self.missing.clear()
                return []
        except REDIS_ERRORS as e:
            if self.steady_since is not None:
                log.warning("Redis unavailable; relying on leases", extra={"error": repr(e)})
            self.steady_since = None
            return []
        now_missing = {o for o, beat in zip(owners, beats, strict=True) if beat is None}
        self.declared -= set(owners) - now_missing
        twice, self.missing = now_missing & self.missing, now_missing
        if time.monotonic() - self.steady_since < self.trust_seconds:
            return []
        dead = twice - self.declared
        self.declared |= dead
        return sorted(dead)


class Leadership:
    """Avoids two dispatchers scanning at once. It is not needed for correctness, so
    when Redis is down every dispatcher scans and row locks keep them apart."""

    KEY = "djs:reaper:leader"
    EXTEND = """if redis.call('get', KEYS[1]) == ARGV[1] then
      return redis.call('pexpire', KEYS[1], ARGV[2]) else return 0 end"""

    def __init__(self, redis: Redis, ttl_seconds: float):
        self.redis, self.ttl_ms = redis, int(ttl_seconds * 1000)
        self.token = secrets.token_hex(8)

    async def mine(self) -> bool:
        try:
            if await self.redis.set(self.KEY, self.token, nx=True, px=self.ttl_ms):
                return True
            return bool(await self.redis.eval(self.EXTEND, 1, self.KEY, self.token, self.ttl_ms))
        except REDIS_ERRORS:
            return True


async def run_promoter(pool: asyncpg.Pool, s: Settings, stop: asyncio.Event, health=None) -> None:
    beat = health.beat if health else lambda _: None
    while not stop.is_set():
        beat("promoter")
        try:
            async with pool.acquire() as conn:
                while not stop.is_set():
                    beat("promoter")
                    if await promote_once(conn) < BATCH:
                        await asyncio.sleep(s.promoter_idle_seconds)
        except TRANSIENT_ERRORS as e:
            log.warning("promoter failed; will retry", extra={"error": repr(e)})
            await asyncio.sleep(1)


async def run_reaper(
    pool: asyncpg.Pool, redis: Redis, s: Settings, stop: asyncio.Event, health=None
) -> None:
    beat = health.beat if health else lambda _: None
    heartbeats = Heartbeats(redis, s.redis_trust_seconds)
    leadership = Leadership(redis, max(5, s.reaper_interval_seconds * 5))
    next_sweep = next_measure = 0.0
    while not stop.is_set():
        beat("reaper")
        try:
            if await leadership.mine():
                async with pool.acquire() as conn:
                    owners = await conn.fetch(
                        "SELECT DISTINCT lease_owner FROM jobs WHERE status = 'RUNNING'"
                    )
                    dead = await heartbeats.dead([r["lease_owner"] for r in owners])
                    while await reap_once(conn, dead, s) == BATCH:
                        pass
                    if time.monotonic() >= next_sweep:
                        await sweep_once(conn, s)
                        next_sweep = time.monotonic() + s.sweep_interval_seconds
                    if time.monotonic() >= next_measure:
                        await backlog.measure(conn)
                        next_measure = time.monotonic() + backlog.INTERVAL_SECONDS
            else:
                backlog.forget()
                heartbeats.steady_since = None  # start fresh if this one becomes leader
        except TRANSIENT_ERRORS as e:
            log.warning("reaper failed; will retry", extra={"error": repr(e)})
            backlog.forget()
        await asyncio.sleep(s.reaper_interval_seconds)
