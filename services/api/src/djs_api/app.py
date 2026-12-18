import asyncio
import base64
import logging
import os
import socket
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Annotated, Literal
from uuid import UUID

from djs_common.cache import IdempotencyCache, create_redis
from djs_common.config import Settings
from djs_common.db import TRANSIENT_ERRORS, create_pool
from djs_common.log import setup_logging
from djs_common.telemetry import HTTP_TELEMETRY, extract, meter, nanos, setup_telemetry, tracer
from fastapi import FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import AwareDatetime

from . import store
from .schemas import Deployment, JobAccepted, JobPage, JobRequest, JobView

log = logging.getLogger(__name__)
submitted = meter.create_counter("djs.jobs.submitted", description="New jobs accepted")

# Printable ASCII only, so a key can always be stored and logged.
Key = Annotated[str, Header(min_length=1, max_length=200, pattern=r"^[\x21-\x7e]+$")]


def encode_cursor(at: datetime, job_id: UUID) -> str:
    return base64.urlsafe_b64encode(f"{at.isoformat()}|{job_id}".encode()).decode()


def decode_cursor(cursor: str) -> tuple[datetime, UUID]:
    try:
        at, job_id = base64.urlsafe_b64decode(cursor).decode().split("|")
        parsed = datetime.fromisoformat(at)
        if parsed.tzinfo is None:
            raise ValueError("no timezone")
        return parsed, UUID(job_id)
    except ValueError:
        raise HTTPException(422, "invalid cursor") from None


def operator_action(name: str, job_id: UUID, trace_context: dict | None) -> None:
    """Show a cancel or requeue in the job's own trace."""
    with tracer.start_as_current_span(
        name, extract(trace_context), attributes={"djs.job.id": str(job_id)}
    ):
        log.info(name, extra={"job_id": job_id})


class ReceivedAt:
    """Stamp each request before its body is read. Queue latency starts here."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            scope.setdefault("state", {})["received_at"] = datetime.now(UTC)
        await self.app(scope, receive, send)


def create_app(settings: Settings | None = None) -> FastAPI:
    s = settings or Settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        setup_logging("api", s.service_version, s.log_level)
        stop_telemetry = setup_telemetry(
            "api", s.service_version, f"api-{socket.gethostname()}-{os.getpid()}"
        )
        app.state.pool = await create_pool(s.database_url, s.db_pool_size)
        redis = create_redis(s.redis_url)
        app.state.cache = IdempotencyCache(redis)
        yield
        await redis.aclose()
        await app.state.pool.close()
        await asyncio.to_thread(stop_telemetry)

    app = FastAPI(
        title="Distributed Job Scheduler",
        version=s.service_version,
        lifespan=lifespan,
        telemetry=HTTP_TELEMETRY,
    )
    app.add_middleware(ReceivedAt)

    async def unavailable(request: Request, exc: Exception) -> JSONResponse:
        log.error("database unavailable", extra={"error": repr(exc)})
        return JSONResponse(
            {"detail": "storage unavailable; retry with the same Idempotency-Key"},
            status_code=503,
            headers={"Retry-After": "1"},
        )

    for error in TRANSIENT_ERRORS:
        app.add_exception_handler(error, unavailable)

    # The default response repeats the bad input, which fails for values JSON cannot hold.
    @app.exception_handler(RequestValidationError)
    async def invalid(request: Request, exc: RequestValidationError) -> JSONResponse:
        detail = [{k: e[k] for k in ("loc", "msg", "type")} for e in exc.errors()]
        return JSONResponse({"detail": detail}, status_code=422)

    @app.post("/v1/jobs", status_code=202, response_model=JobAccepted)
    async def submit_job(
        req: JobRequest,
        request: Request,
        response: Response,
        idempotency_key: Key,
        x_client_id: Key = "default",
    ):
        # FastAPI's own request span is the parent. It continues the client's trace, if any.
        with tracer.start_as_current_span(
            "job.submit",
            start_time=nanos(request.state.received_at),
            attributes={"djs.job.type": req.job_type, "djs.job.priority": req.priority},
        ) as span:
            try:
                job_id, status, created = await store.submit(
                    app.state.pool,
                    req,
                    x_client_id,
                    idempotency_key,
                    request.state.received_at,
                    app.state.cache,
                )
            except store.IdempotencyConflict:
                raise HTTPException(
                    409, "Idempotency-Key was already used with a different request"
                ) from None
            span.set_attributes({"djs.job.id": str(job_id), "djs.replay": not created})
            if created:
                submitted.add(1, {"job_type": req.job_type, "priority": req.priority})
                log.info("job accepted", extra={"job_id": job_id, "job_type": req.job_type})
        response.headers["Location"] = f"/v1/jobs/{job_id}"
        if not created:
            response.headers["Idempotent-Replay"] = "true"
        return JobAccepted(id=job_id, status=status)

    @app.get("/v1/jobs/{job_id}", response_model=JobView)
    async def get_job(job_id: UUID, x_client_id: Key = "default"):
        job = await store.get(app.state.pool, x_client_id, job_id)
        if job is None:
            raise HTTPException(404, "job not found")
        return job

    # Only failed jobs can be listed; other states would need indexes on the busiest rows.
    @app.get("/v1/jobs", response_model=JobPage)
    async def list_jobs(
        status: Literal["DEAD"],
        limit: Annotated[int, Query(ge=1, le=100)] = 50,
        cursor: str | None = None,
        x_client_id: Key = "default",
    ):
        after = decode_cursor(cursor) if cursor else None
        rows = await store.list_dead(app.state.pool, x_client_id, after, limit + 1)
        page = rows[:limit]
        more = len(rows) > limit
        return {
            "jobs": [dict(r) for r in page],
            "next_cursor": encode_cursor(page[-1]["finished_at"], page[-1]["id"]) if more else None,
        }

    async def explain_refusal(client_id: str, job_id: UUID, action: str) -> HTTPException:
        status = await store.status_of(app.state.pool, client_id, job_id)
        if status is None:
            return HTTPException(404, "job not found")
        return HTTPException(409, f"cannot {action} a job that is {status}")

    @app.post("/v1/jobs/{job_id}/cancel", status_code=202, response_model=JobAccepted)
    async def cancel_job(job_id: UUID, x_client_id: Key = "default"):
        row = await store.cancel(app.state.pool, x_client_id, job_id)
        if row is None:
            if await store.status_of(app.state.pool, x_client_id, job_id) != "CANCELLED":
                raise await explain_refusal(x_client_id, job_id, "cancel")
            return JobAccepted(id=job_id, status="CANCELLED")  # repeating a cancel is fine
        operator_action("job.cancel", job_id, row["trace_context"])
        return JobAccepted(id=job_id, status=row["status"])

    @app.post("/v1/jobs/{job_id}/requeue", status_code=202, response_model=JobAccepted)
    async def requeue_job(job_id: UUID, x_client_id: Key = "default"):
        headers = await store.requeue(app.state.pool, x_client_id, job_id)
        if headers is None:
            raise await explain_refusal(x_client_id, job_id, "requeue")
        operator_action("job.requeue", job_id, headers)
        return JobAccepted(id=job_id, status="QUEUED")

    # Written by scripts/deploy.sh. Every log line, span and metric also names its version.
    @app.get("/v1/deployments", response_model=list[Deployment])
    async def list_deployments(
        service: str | None = None,
        since: AwareDatetime | None = None,
        limit: Annotated[int, Query(ge=1, le=500)] = 100,
    ):
        return [dict(r) for r in await store.deployments(app.state.pool, service, since, limit)]

    @app.get("/healthz")
    async def healthz():
        return {"status": "ok"}

    # Kafka is not checked: the API keeps accepting jobs while Kafka is down.
    @app.get("/readyz")
    async def readyz():
        await app.state.pool.fetchval("SELECT 1", timeout=2)
        return {"status": "ready"}

    return app
