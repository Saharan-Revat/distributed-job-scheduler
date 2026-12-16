"""Job handlers. They return effects instead of writing them, so that the worker can
commit the effects together with the job's completion."""

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

from pydantic import BaseModel, Field

from .store import Claimed, Effect


class LedgerCredit(BaseModel):
    account: str = Field(min_length=1, max_length=100)
    amount: int = Field(gt=0, lt=2**63)


class Bench(BaseModel):
    work_ms: float = Field(default=10, ge=0, le=600_000)


async def ledger_credit(payload: dict[str, Any]) -> list[Effect]:
    p = LedgerCredit.model_validate(payload)
    return [Effect(f"credit:{p.account}", p.amount)]


async def bench(payload: dict[str, Any]) -> list[Effect]:
    await asyncio.sleep(Bench.model_validate(payload).work_ms / 1000)
    return [Effect("bench", 1)]


HANDLERS: dict[str, Callable[[dict[str, Any]], Awaitable[list[Effect]]]] = {
    "ledger.credit": ledger_credit,
    "bench.python": bench,
}


async def run_handler(job: Claimed) -> list[Effect]:
    handler = HANDLERS.get(job.job_type)
    if handler is None:
        raise LookupError(f"no handler for job type {job.job_type}")
    return await handler(job.payload)
