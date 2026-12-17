"""Gauges for work that is waiting. Only the dispatcher that leads the reaper reports them."""

import asyncpg
from djs_common.telemetry import meter
from opentelemetry.metrics import Observation

# One small index scan per state. Finished jobs are not counted: there is no limit to them.
MEASURE = """
SELECT (SELECT count(*) FROM jobs WHERE status = 'QUEUED') AS queued,
       (SELECT count(*) FROM jobs WHERE status = 'RUNNING') AS running,
       (SELECT count(*) FROM jobs WHERE status = 'RETRY_WAIT') AS retry_wait,
       (SELECT count(*) FROM outbox) AS outbox,
       coalesce((SELECT extract(epoch FROM clock_timestamp() - created_at)::float8
                 FROM outbox ORDER BY id LIMIT 1), 0) AS outbox_age
"""
INTERVAL_SECONDS = 5

_latest: dict = {}  # empty when this dispatcher should report nothing


async def measure(conn: asyncpg.Connection) -> None:
    _latest.update(await conn.fetchrow(MEASURE))


def forget() -> None:
    _latest.clear()


def _states(_options):
    states = ("queued", "running", "retry_wait")
    return [Observation(_latest[s], {"status": s}) for s in states if s in _latest]


def _single(name: str):
    return lambda _options: [Observation(_latest[name])] if name in _latest else []


meter.create_observable_gauge("djs.jobs.active", [_states], description="Unfinished jobs")
meter.create_observable_gauge("djs.outbox.rows", [_single("outbox")])
meter.create_observable_gauge(
    "djs.outbox.age", [_single("outbox_age")], unit="s", description="Age of the oldest row"
)
