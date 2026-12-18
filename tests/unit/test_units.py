import asyncio
import json
import logging
import re
import socket
import time
import uuid
from pathlib import Path

import pytest
from djs_api.schemas import MAX_PAYLOAD_BYTES, JobRequest
from djs_api.store import request_hash
from djs_common.cache import IdempotencyCache
from djs_common.config import Settings
from djs_common.health import Health
from djs_common.ids import uuid7
from djs_common.jobs import JOB_TYPES, all_topics, submit_topic
from djs_common.log import JsonFormatter
from djs_common.telemetry import SECONDS, extract
from djs_worker.handlers import Handlers, PermanentError, is_retryable
from djs_worker.store import Claimed, Effect
from opentelemetry.trace import NonRecordingSpan, SpanContext, get_current_span, use_span
from pydantic import ValidationError

from scripts.export_worker_sql import expected
from tests.contracts import CONTRACTS


def job(job_type, payload):
    return Claimed(id=uuid7(), attempt=1, job_type=job_type, payload=payload)


def test_uuid7_is_valid_and_time_ordered():
    a = uuid7()
    time.sleep(0.002)
    b = uuid7()
    assert (a.version, a.variant) == (7, uuid.RFC_4122)
    assert a < b


def test_every_job_type_has_a_handler_and_topics():
    python_types = {t for t, runtime in JOB_TYPES.items() if runtime == "python"}
    assert python_types == set(Handlers(Settings()).by_type)
    assert json.loads((CONTRACTS / "job-types.json").read_text()) == JOB_TYPES
    for runtime in JOB_TYPES.values():
        for priority in ("high", "normal", "low"):
            assert submit_topic(runtime, priority) in all_topics()


def test_java_worker_runs_the_same_sql():
    for path, text in expected().items():
        assert path.read_text() == text, "out of date; run `make worker-sql`"


def test_request_hash_ignores_key_order_and_defaults():
    a = JobRequest(job_type="bench.python", payload={"a": 1, "b": 2})
    b = JobRequest(job_type="bench.python", priority="normal", payload={"b": 2, "a": 1})
    c = JobRequest(job_type="bench.python", payload={"a": 1, "b": 3})
    assert request_hash(a) == request_hash(b) != request_hash(c)


@pytest.mark.parametrize(
    "body",
    [
        {"job_type": "nope"},
        {"job_type": "bench.python", "priority": "urgent"},
        {"job_type": "bench.python", "max_attempts": 0},
        {"job_type": "bench.python", "surprise": 1},
        {"job_type": "bench.python", "payload": {"x": float("nan")}},
        {"job_type": "bench.python", "payload": {"x": ["a\0b"]}},
        {"job_type": "bench.python", "payload": {"x\0": 1}},
        {"job_type": "bench.python", "payload": {"x": "\ud800"}},
        {"job_type": "bench.python", "payload": {"x": "y" * MAX_PAYLOAD_BYTES}},
    ],
)
def test_bad_requests_are_rejected(body):
    with pytest.raises(ValidationError):
        JobRequest.model_validate(body)


def test_backslash_u0000_as_plain_text_is_allowed():
    JobRequest(job_type="bench.python", payload={"x": "\\u0000"})


async def test_ledger_credit_returns_its_effect():
    effects = await Handlers(Settings()).run(job("ledger.credit", {"account": "a1", "amount": 5}))
    assert effects == [Effect("credit:a1", 5)]


@pytest.mark.parametrize("payload", [{}, {"account": "a1", "amount": 0}])
async def test_bad_payload_fails_in_the_handler(payload):
    with pytest.raises(ValidationError) as e:
        await Handlers(Settings()).run(job("ledger.credit", payload))
    assert not is_retryable(e.value)


def test_only_known_permanent_errors_skip_retries():
    assert not is_retryable(PermanentError())
    assert is_retryable(TimeoutError()) and is_retryable(RuntimeError())


def test_cache_keys_do_not_collide():
    assert IdempotencyCache._key("a:b", "c") != IdempotencyCache._key("a", "b:c")


def test_logs_are_json_with_extra_fields():
    record = logging.makeLogRecord({"msg": "hi %s", "args": ("x",), "job_id": uuid7()})
    line = json.loads(JsonFormatter("api", "v1").format(record))
    assert line["msg"] == "hi x" and line["service"] == "api" and line["job_id"]


def test_logs_inside_a_span_name_its_trace():
    parent = NonRecordingSpan(SpanContext(0xABC, 0xDEF, is_remote=True))
    with use_span(parent):
        line = json.loads(JsonFormatter("api", "v1").format(logging.makeLogRecord({"msg": "x"})))
    assert line["trace_id"] == f"{0xABC:032x}" and line["span_id"] == f"{0xDEF:016x}"


def test_damaged_trace_headers_start_a_new_trace():
    for headers in (None, {}, {"traceparent": "00-zz"}, {"traceparent": "\ufffd"}):
        assert not get_current_span(extract(headers)).get_span_context().is_valid


def test_both_workers_use_the_same_buckets():
    java = Path("services/worker-java/src/main/java/djs/worker/Telemetry.java").read_text()
    numbers = re.search(r"SECONDS =\s*List\.of\((.*?)\)", java, re.S)[1]
    assert [float(n) for n in numbers.split(",")] == SECONDS


async def test_health_endpoints():
    health = Health(stale_seconds=0.2)
    server = await health.serve(free_port := _free_port())

    async def get(path):
        reader, writer = await asyncio.open_connection("127.0.0.1", free_port)
        writer.write(f"GET {path} HTTP/1.1\r\n\r\n".encode())
        status = (await reader.readline()).split()[1]
        writer.close()
        return int(status)

    health.beat("loop")
    assert (await get("/healthz"), await get("/readyz"), await get("/x")) == (200, 503, 404)
    health.ready = True
    assert await get("/readyz") == 200
    await asyncio.sleep(0.3)  # the loop stopped reporting
    assert (await get("/healthz"), await get("/readyz")) == (503, 503)
    server.close()


def _free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def test_bench_can_hold_memory():
    effects = await Handlers(Settings()).run(job("bench.python", {"work_ms": 1, "alloc_mb": 8}))
    assert effects == [Effect("bench", 1)]
    with pytest.raises(ValidationError):
        await Handlers(Settings()).run(job("bench.python", {"alloc_mb": 5000}))


async def test_simulated_defect_fails_every_job_and_is_retried():
    handlers = Handlers(Settings(simulated_defect=True))
    with pytest.raises(KeyError) as e:
        await handlers.run(job("ledger.credit", {"account": "a1", "amount": 5}))
    assert is_retryable(e.value)
