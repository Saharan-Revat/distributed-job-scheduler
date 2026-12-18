import json
from datetime import datetime
from typing import Any
from uuid import UUID

from djs_common.jobs import JOB_TYPES, Priority
from pydantic import BaseModel, ConfigDict, Field, field_validator

MAX_PAYLOAD_BYTES = 64 * 1024


class JobRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    job_type: str
    priority: Priority = Priority.normal
    payload: dict[str, Any] = Field(default_factory=dict)
    max_attempts: int = Field(default=5, ge=1, le=100)

    @field_validator("job_type")
    @classmethod
    def known_type(cls, v: str) -> str:
        if v not in JOB_TYPES:
            raise ValueError(f"unknown job type; expected one of {sorted(JOB_TYPES)}")
        return v

    @field_validator("payload")
    @classmethod
    def storable(cls, v: dict) -> dict:
        """Reject what Postgres jsonb cannot hold. Workers check each job type's own fields."""
        try:
            text = json.dumps(v, allow_nan=False, ensure_ascii=False)
            size = len(text.encode())
        except ValueError as e:  # NaN, Infinity or half of a surrogate pair
            raise ValueError("payload must contain only valid JSON values") from e
        if "\\u0000" in json.dumps(v) and _has_nul(v):
            raise ValueError("payload must not contain NUL characters")
        if size > MAX_PAYLOAD_BYTES:
            raise ValueError(f"payload is larger than {MAX_PAYLOAD_BYTES} bytes")
        return v


def _has_nul(v: Any) -> bool:
    if isinstance(v, str):
        return "\0" in v
    if isinstance(v, dict):
        return any(_has_nul(k) or _has_nul(x) for k, x in v.items())
    return isinstance(v, list) and any(map(_has_nul, v))


class JobAccepted(BaseModel):
    id: UUID
    status: str


class Attempt(BaseModel):
    attempt: int
    worker_id: str
    service_version: str
    claimed_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    outcome: str | None
    error_class: str | None
    error: str | None


class JobSummary(BaseModel):
    id: UUID
    job_type: str
    runtime: str
    priority: str
    status: str
    attempt: int
    max_attempts: int
    cancel_requested: bool
    last_error_class: str | None
    last_error: str | None
    created_at: datetime
    updated_at: datetime
    finished_at: datetime | None


class JobView(JobSummary):
    trace_id: str | None
    attempts: list[Attempt]


class Deployment(BaseModel):
    id: int
    service: str
    version: str
    image_digest: str | None
    environment: str
    status: str
    started_at: datetime
    finished_at: datetime | None
    actor: str


class JobPage(BaseModel):
    jobs: list[JobSummary]
    next_cursor: str | None
