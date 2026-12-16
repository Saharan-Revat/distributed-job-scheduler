import logging
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Annotated
from uuid import UUID

from djs_common.config import Settings
from djs_common.db import TRANSIENT_ERRORS, create_pool
from djs_common.log import setup_logging
from fastapi import FastAPI, Header, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from . import store
from .schemas import JobAccepted, JobRequest, JobView

log = logging.getLogger(__name__)

# Printable ASCII only, so a key can always be stored and logged.
Key = Annotated[str, Header(min_length=1, max_length=200, pattern=r"^[\x21-\x7e]+$")]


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
        app.state.pool = await create_pool(s.database_url, s.db_pool_size)
        yield
        await app.state.pool.close()

    app = FastAPI(title="Distributed Job Scheduler", version=s.service_version, lifespan=lifespan)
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
        try:
            job_id, status, created = await store.submit(
                app.state.pool, req, x_client_id, idempotency_key, request.state.received_at
            )
        except store.IdempotencyConflict:
            raise HTTPException(
                409, "Idempotency-Key was already used with a different request"
            ) from None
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

    @app.get("/healthz")
    async def healthz():
        return {"status": "ok"}

    # Kafka is not checked: the API keeps accepting jobs while Kafka is down.
    @app.get("/readyz")
    async def readyz():
        await app.state.pool.fetchval("SELECT 1", timeout=2)
        return {"status": "ready"}

    return app
