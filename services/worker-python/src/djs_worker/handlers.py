"""Job handlers. They return effects instead of writing them, so that the worker can
commit the effects together with the job's completion.

Handlers must not block the event loop: heartbeats run on it too.
"""

import asyncio
from collections.abc import Awaitable, Callable

import httpx
from djs_common.config import Settings
from djs_common.telemetry import inject, tracer
from opentelemetry.trace import SpanKind
from pydantic import BaseModel, Field, ValidationError

from .store import Claimed, Effect


class PermanentError(Exception):
    """Trying again cannot help."""


def is_retryable(error: Exception) -> bool:
    # Unknown errors are retried: a wasted attempt costs less than a lost job.
    return not isinstance(error, PermanentError | ValidationError)


class LedgerCredit(BaseModel):
    account: str = Field(min_length=1, max_length=100)
    amount: int = Field(gt=0, lt=2**63)


class Bench(BaseModel):
    work_ms: float = Field(default=10, ge=0, le=600_000)
    fail_attempts: int = Field(default=0, ge=0)  # fail this many times first
    alloc_mb: int = Field(default=0, ge=0, le=4096)  # memory to hold while working


class HttpCall(BaseModel):
    data: dict = Field(default_factory=dict)


class Handlers:
    def __init__(self, s: Settings):
        self.http = httpx.AsyncClient(
            base_url=s.downstream_url, timeout=s.downstream_timeout_seconds
        )
        self.simulated_defect = s.simulated_defect
        self.by_type: dict[str, Callable[[Claimed], Awaitable[list[Effect]]]] = {
            "ledger.credit": self.ledger_credit,
            "bench.python": self.bench,
            "http.call": self.http_call,
        }

    async def run(self, job: Claimed) -> list[Effect]:
        handler = self.by_type.get(job.job_type)
        if handler is None:
            # Retryable: during a rollout a newer worker may know this type.
            raise LookupError(f"no handler for job type {job.job_type}")
        if self.simulated_defect:
            # What a release that expects a new payload field would raise.
            raise KeyError("currency")
        return await handler(job)

    async def close(self) -> None:
        await self.http.aclose()

    async def ledger_credit(self, job: Claimed) -> list[Effect]:
        p = LedgerCredit.model_validate(job.payload)
        return [Effect(f"credit:{p.account}", p.amount)]

    async def bench(self, job: Claimed) -> list[Effect]:
        p = Bench.model_validate(job.payload)
        held = b"x" * (p.alloc_mb << 20)  # written, so the memory is really used
        await asyncio.sleep(p.work_ms / 1000)
        del held
        if job.attempt <= p.fail_attempts:
            raise RuntimeError(f"planned failure {job.attempt} of {p.fail_attempts}")
        return [Effect("bench", 1)]

    async def http_call(self, job: Claimed) -> list[Effect]:
        """The job ID is the same on every attempt, so the other side can spot repeats."""
        p = HttpCall.model_validate(job.payload)
        with tracer.start_as_current_span(
            "POST /calls",
            kind=SpanKind.CLIENT,
            attributes={
                "http.request.method": "POST",
                "server.address": self.http.base_url.host,
                "url.full": f"{self.http.base_url}calls",
            },
        ) as span:
            headers = {"Idempotency-Key": str(job.id)} | inject()
            r = await self.http.post("/calls", json=p.data, headers=headers)
            span.set_attribute("http.response.status_code", r.status_code)
            if 400 <= r.status_code < 500 and r.status_code not in (408, 429):
                raise PermanentError(f"downstream rejected the call: {r.status_code}")
            r.raise_for_status()
        return [Effect("http.call", 1)]
