"""Job types, topic names and the Kafka message format shared by every service."""

from enum import StrEnum
from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field


class Priority(StrEnum):
    high = "high"
    normal = "normal"
    low = "low"


class Runtime(StrEnum):
    python = "python"
    java = "java"


# Java job types are added with the Java worker in phase 3. Accepting them earlier
# would acknowledge jobs that nothing can run.
JOB_TYPES: dict[str, Runtime] = {
    "ledger.credit": Runtime.python,
    "bench.python": Runtime.python,
    "http.call": Runtime.python,
}

PARTITIONS = 6
DLQ_TOPIC = "jobs.dlq"


def submit_topic(runtime: Runtime, priority: Priority) -> str:
    return f"jobs.{runtime}.{priority}"


def retry_topic(runtime: Runtime) -> str:
    return f"jobs.{runtime}.retry"


def all_topics() -> dict[str, int]:
    """Topic name to partition count."""
    topics = {submit_topic(r, p): PARTITIONS for r in Runtime for p in Priority}
    topics |= {retry_topic(r): PARTITIONS for r in Runtime}
    return topics | {DLQ_TOPIC: 3}


class JobMessage(BaseModel):
    """Python view of contracts/job-message.v1.schema.json."""

    model_config = ConfigDict(extra="ignore")

    schema_version: Literal[1]
    message_id: UUID
    job_id: UUID
    job_type: str = Field(min_length=1, max_length=100)
    runtime: Runtime
    priority: Priority
    reason: Literal["SUBMIT", "RETRY", "RECOVERY", "REQUEUE"]
    enqueued_at: AwareDatetime
