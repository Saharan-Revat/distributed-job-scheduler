"""Kafka tells the worker that a job may be ready. Postgres decides who runs it.

Offsets are stored only after the claim commits. From then on the database lease
owns the job, so a long job never holds back its partition.

Kafka can only move partitions between workers while their consumers are polled, so a
full lane keeps polling with its partitions paused.
"""

import asyncio
import base64
import json
import logging
import os
import socket
import time
from collections import deque
from datetime import UTC, datetime
from uuid import UUID

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, Producer, TopicPartition
from djs_common.cache import HEARTBEAT, REDIS_ERRORS
from djs_common.config import Settings
from djs_common.crash import crash_point
from djs_common.db import TRANSIENT_ERRORS
from djs_common.health import Health
from djs_common.ids import uuid7
from djs_common.jobs import DLQ_TOPIC, JobMessage, Priority, Runtime, retry_topic, submit_topic
from djs_common.telemetry import SECONDS, extract, meter, nanos, tracer
from opentelemetry.context import Context
from opentelemetry.metrics import Observation
from opentelemetry.trace import Span, SpanKind, StatusCode, set_span_in_context
from pydantic import ValidationError
from redis.asyncio import Redis

from .handlers import Handlers, is_retryable
from .store import Claimed, JobStore

log = logging.getLogger(__name__)
KAFKA_LOG = logging.getLogger("librdkafka")
RAW_LIMIT = 64 * 1024
TICK = 0.1  # longest wait, in seconds, between polls

queue_time = meter.create_histogram(
    "djs.job.queue",
    unit="s",
    description="From the job being queued to a worker claiming it",
    explicit_bucket_boundaries_advisory=SECONDS,
)
run_time = meter.create_histogram(
    "djs.job.duration",
    unit="s",
    description="From claim to recorded result, by outcome",
    explicit_bucket_boundaries_advisory=SECONDS,
)


def new_worker_id() -> str:
    """New for every process start, so a restart never looks like its dead predecessor."""
    return f"python-{socket.gethostname()}-{os.getpid()}-{uuid7().hex[-8:]}"


def _kafka_base(s: Settings) -> dict:
    return {
        "bootstrap.servers": s.kafka_bootstrap,
        "allow.auto.create.topics": False,
        "reconnect.backoff.ms": 250,  # fewer log lines while Kafka is down
        "reconnect.backoff.max.ms": 2000,
    }


def create_consumer(s: Settings, lane: str) -> Consumer:
    return Consumer(
        {
            **_kafka_base(s),
            "group.id": f"djs-worker-python-{lane}",  # so lanes rebalance on their own
            "auto.offset.reset": "earliest",
            "enable.auto.offset.store": False,  # stored by hand, after the claim
            "enable.auto.commit": True,  # commits only what was stored
            "auto.commit.interval.ms": 1000,
            "partition.assignment.strategy": "cooperative-sticky",
            "fetch.wait.max.ms": 50,
            # A killed worker keeps its partitions until this runs out, and jobs sent
            # to them wait. The default is 45 seconds; 6 is the lowest Kafka allows.
            "session.timeout.ms": 6000,
            "heartbeat.interval.ms": 2000,
        },
        logger=KAFKA_LOG,
    )


class DeadLetters:
    """Sends messages that cannot be parsed to the dead-letter topic."""

    def __init__(self, s: Settings):
        self.producer = Producer(
            {
                **_kafka_base(s),
                "acks": "all",
                "enable.idempotence": True,
                "delivery.timeout.ms": s.kafka_delivery_timeout_ms,
                "request.timeout.ms": min(5000, s.kafka_delivery_timeout_ms),
            },
            logger=KAFKA_LOG,
        )
        self.flush_seconds = s.kafka_delivery_timeout_ms / 1000 + 5

    def send(self, bad: list[tuple[Message, str]]) -> bool:
        """Blocking. True only if Kafka has acknowledged every message."""
        results = []
        for msg, error in bad:
            body = {
                "schema_version": 1,
                "message_id": str(uuid7()),
                "kind": "UNREADABLE",
                "error_class": "UnreadableMessage",
                "error": error[:2000],
                "failed_at": datetime.now(UTC).isoformat(),
                "source": {
                    "topic": msg.topic(),
                    "partition": msg.partition(),
                    "offset": msg.offset(),
                },
                "raw_base64": base64.b64encode((msg.value() or b"")[:RAW_LIMIT]).decode(),
            }
            self.producer.produce(
                DLQ_TOPIC,
                value=json.dumps(body).encode(),
                headers=[("schema-version", "1")],
                on_delivery=lambda err, _msg: results.append(err),
            )
        self.producer.flush(self.flush_seconds)
        return len(results) == len(bad) and not any(results)


class Worker:
    def __init__(self, store: JobStore, redis: Redis, s: Settings):
        self.store = store
        self.redis = redis
        self.health = Health()
        self.stopping = False
        self.s = s
        self.handlers = Handlers(s)
        self.dead_letters = DeadLetters(s)
        self.active: dict[tuple[UUID, int], asyncio.Task] = {}  # attempt -> its handler
        self.stopped_for: dict[tuple[UUID, int], str] = {}
        python = Runtime.python
        self.lanes = [
            Lane(self, "high", submit_topic(python, Priority.high), s.slots_high),
            Lane(self, "normal", submit_topic(python, Priority.normal), s.slots_normal),
            Lane(self, "low", submit_topic(python, Priority.low), s.slots_low),
            Lane(self, "retry", retry_topic(python), s.slots_retry),
        ]

    def _busy(self, _options) -> list[Observation]:
        return [Observation(len(lane.running), {"lane": lane.name}) for lane in self.lanes]

    def _slots(self, _options) -> list[Observation]:
        return [Observation(lane.slots, {"lane": lane.name}) for lane in self.lanes]

    async def run(self, stop: asyncio.Event) -> None:
        meter.create_observable_gauge("djs.worker.busy", [self._busy], description="Jobs running")
        meter.create_observable_gauge("djs.worker.slots", [self._slots], description="Job limit")
        await self._beat()  # be visibly alive before claiming anything
        async with asyncio.TaskGroup() as background:
            helpers = [
                background.create_task(self._heartbeat_loop()),
                background.create_task(self._ownership_loop()),
            ]
            log.info("worker started", extra={"worker_id": self.store.worker_id})
            self.health.ready = True
            background.create_task(self._watch_stop(stop))
            try:
                async with asyncio.TaskGroup() as lanes:
                    for lane in self.lanes:
                        lanes.create_task(lane.run(stop))
            finally:
                # Leases stay alive until the last job is done or given up.
                for task in helpers:
                    task.cancel()
        try:
            # Jobs that did not finish in time are recovered at once, not after the lease.
            await self.redis.delete(HEARTBEAT + self.store.worker_id)
        except REDIS_ERRORS:
            pass
        await self.handlers.close()
        log.info("worker stopped", extra={"worker_id": self.store.worker_id})

    async def _watch_stop(self, stop: asyncio.Event) -> None:
        await stop.wait()
        self.stopping, self.health.ready = True, False

    async def _beat(self) -> bool:
        ttl = int(self.s.heartbeat_ttl_seconds * 1000)
        try:
            await self.redis.set(HEARTBEAT + self.store.worker_id, "1", px=ttl)
            return True
        except REDIS_ERRORS as e:
            self.last_redis_error = repr(e)
            return False

    async def _heartbeat_loop(self) -> None:
        healthy = True
        while True:
            self.health.beat("heartbeat")
            ok = await self._beat()
            if ok != healthy:
                if ok:
                    log.info("heartbeat restored")
                else:
                    log.warning("heartbeat failed", extra={"error": self.last_redis_error})
                healthy = ok
            await asyncio.sleep(self.s.heartbeat_seconds)

    async def _ownership_loop(self) -> None:
        """Renew leases, and stop handlers whose job was cancelled or taken over."""
        renewed = 0.0
        while True:
            await asyncio.sleep(self.s.heartbeat_seconds)
            mine = dict(self.active)
            if not mine:
                continue
            # A new job starts with a full lease, so renewing all on one clock is enough.
            renew = time.monotonic() - renewed >= self.s.lease_seconds / 3
            try:
                owned = await self.store.owned([job_id for job_id, _ in mine], renew)
            except TRANSIENT_ERRORS as e:
                log.warning("lease check failed; will retry", extra={"error": repr(e)})
                continue
            if renew:
                renewed = time.monotonic()
            for attempt, handler in mine.items():
                if handler.done():
                    continue
                if attempt not in owned:
                    self.stopped_for[attempt] = "lost"
                elif owned[attempt]:
                    self.stopped_for[attempt] = "cancelled"
                else:
                    continue
                handler.cancel()

    async def run_job(self, job: Claimed, context: Context | None = None) -> None:
        """Run a claimed job. `context` is its claim span."""
        begun = time.perf_counter()
        with tracer.start_as_current_span(
            "job.run",
            context,
            attributes={
                "djs.job.id": str(job.id),
                "djs.job.type": job.job_type,
                "djs.attempt": job.attempt,
                "djs.worker.id": self.store.worker_id,
            },
        ) as span:
            outcome = "unrecorded"
            try:
                outcome = await self._run_job(job, span)
            finally:
                seconds = time.perf_counter() - begun
                span.set_attribute("djs.outcome", outcome)
                if outcome in ("lost", "discarded", "unrecorded"):
                    span.set_status(StatusCode.ERROR, outcome)
                run_time.record(seconds, {"job_type": job.job_type, "outcome": outcome})

    async def _run_job(self, job: Claimed, span: Span) -> str:
        """Return the outcome: succeeded, failed, dead, cancelled, lost, discarded (another
        attempt owns the job) or unrecorded (the database could not be reached)."""
        crash_point("worker.in_handler")
        started, key = datetime.now(UTC), (job.id, job.attempt)
        fields = {"job_id": job.id, "attempt": job.attempt, "job_type": job.job_type}
        handler = self.active[key] = asyncio.create_task(self.handlers.run(job))
        try:
            try:
                effects = await handler
                crash_point("worker.after_handler")
                owned = await self._record(
                    lambda: self.store.succeed(job, started, effects), fields
                )
                crash_point("worker.after_finish")
                outcome = "succeeded"
                if owned:
                    log.info("job succeeded", extra=fields)
            except asyncio.CancelledError:
                if not handler.cancelled():  # the worker itself is shutting down
                    handler.cancel()
                    raise
                owned, outcome = True, self.stopped_for.get(key, "lost")
                if outcome == "cancelled":
                    owned = await self._record(lambda: self.store.cancelled(job, started), fields)
                log.info("job stopped", extra={**fields, "reason": outcome})
            except Exception as error:  # from the handler, or effects Postgres rejected
                crash_point("worker.before_fail")
                retryable = is_retryable(error)
                span.record_exception(error)
                span.set_status(StatusCode.ERROR, repr(error)[:500])

                async def fail(error=error):
                    return await self.store.fail(job, started, error, retryable) or False

                owned = await self._record(fail, fields)
                outcome = "dead" if owned == "DEAD" else "failed"
                if owned == "CANCELLED":
                    outcome = "cancelled"
                log.warning(
                    "job failed",
                    extra={**fields, "error": repr(error), "new_status": owned or None},
                )
            if owned is False:
                log.warning("result discarded; attempt no longer owns the job", extra=fields)
                return "discarded"
            return "unrecorded" if owned is None else outcome
        finally:
            self.active.pop(key, None)
            self.stopped_for.pop(key, None)

    async def _record(self, write, fields: dict):
        """Retry while the lease could still be ours. After that, lease recovery owns the job.

        If the connection drops during a commit, we cannot know whether it worked.
        Writing again is safe: the second write matches no row.
        """
        deadline = time.monotonic() + self.s.lease_seconds
        with tracer.start_as_current_span("job.record") as span:
            while True:
                try:
                    return await write()
                except TRANSIENT_ERRORS as e:
                    span.record_exception(e)
                    if time.monotonic() > deadline:
                        log.error("result not recorded", extra={**fields, "error": repr(e)})
                        span.set_status(StatusCode.ERROR, "not recorded")
                        return None
                    await asyncio.sleep(0.5)


class Lane:
    """One priority level with its own consumer and its own fixed number of slots."""

    def __init__(self, worker: Worker, name: str, topic: str, slots: int):
        self.worker, self.name, self.topic, self.slots = worker, name, topic, slots
        self.consumer = create_consumer(worker.s, name)
        self.running: set[asyncio.Task] = set()
        self.pending: deque[Message] = deque()  # read from Kafka, not claimed yet
        self.last_poll = time.monotonic()

    async def run(self, stop: asyncio.Event) -> None:
        self.consumer.subscribe([self.topic])
        try:
            while not stop.is_set():
                if len(self.running) >= self.slots:
                    await asyncio.wait(
                        self.running, timeout=TICK, return_when=asyncio.FIRST_COMPLETED
                    )
                    await self._stay_in_group()
                    continue
                free = self.slots - len(self.running)
                if len(self.pending) < free:
                    self.pending.extend(await asyncio.to_thread(self._fetch, free))
                else:
                    await self._stay_in_group()
                if self.pending:
                    await self._claim_and_start(free)
        finally:
            # Before waiting for running jobs: other workers can take the partitions at once.
            await asyncio.to_thread(self.consumer.close)
            if self.running:
                grace = self.worker.s.shutdown_grace_seconds
                _, left = await asyncio.wait(self.running, timeout=grace)
                if left:
                    log.warning("stopped with jobs still running", extra={"count": len(left)})
                for task in left:
                    task.cancel()
                await asyncio.gather(*left, return_exceptions=True)

    def _fetch(self, limit: int) -> list[Message]:
        # consume(n, timeout) waits for all n messages, which would delay the first.
        # Wait for one with poll(), then take whatever else has already arrived.
        self.last_poll = time.monotonic()
        first = self.consumer.poll(TICK)
        if first is None:
            return []
        rest = self.consumer.consume(limit - 1, timeout=0) if limit > 1 else []
        good = []
        for msg in (first, *rest):
            if msg.error() is None:
                good.append(msg)
            elif msg.error().code() != KafkaError._PARTITION_EOF:
                log.warning("consumer error", extra={"error": str(msg.error())})
        return good

    async def _stay_in_group(self) -> None:
        """Poll without taking more messages, so that rebalances are not held up."""
        if time.monotonic() - self.last_poll >= TICK:
            self.pending.extend(await asyncio.to_thread(self._poll_paused))

    def _poll_paused(self) -> list[Message]:
        self.last_poll = time.monotonic()
        if paused := self.consumer.assignment():
            self.consumer.pause(paused)
        # May still return a message from a partition that was assigned during this call.
        msg = self.consumer.poll(0)
        if assigned := self.consumer.assignment():
            self.consumer.resume(assigned)
        return [msg] if msg is not None and msg.error() is None else []

    async def _claim_and_start(self, free: int) -> None:
        """Start the waiting jobs. On any failure the messages stay pending, so their
        offsets are not committed and nothing is lost."""
        batch = [self.pending[i] for i in range(min(free, len(self.pending)))]
        read: dict[UUID, tuple[JobMessage, Message]] = {}  # the same job can arrive twice
        bad = []
        for msg in batch:
            try:
                job_message = JobMessage.model_validate_json(msg.value() or b"")
                read[job_message.job_id] = (job_message, msg)
            except ValidationError as e:
                bad.append((msg, str(e)))
        crash_point("worker.before_claim")
        if bad:
            log.error("unreadable messages", extra={"topic": self.topic, "count": len(bad)})
            if not await asyncio.to_thread(self.worker.dead_letters.send, bad):
                log.warning("dead-letter write failed; will retry")
                await asyncio.sleep(1)
                return
        before = datetime.now(UTC)
        try:
            claimed = await self.worker.store.claim(list(read)) if read else []
        except TRANSIENT_ERRORS as e:
            log.warning("claim failed; will retry", extra={"error": repr(e)})
            await asyncio.sleep(1)
            return
        if claimed:
            crash_point("worker.after_claim")
        for _ in batch:
            self.pending.popleft()
        for job in claimed:
            context = self._report_claim(job, *read[job.id], before)
            task = asyncio.create_task(self.worker.run_job(job, context))
            self.running.add(task)
            task.add_done_callback(self._job_done)
        if len(claimed) < len(read):
            log.info("skipped jobs not waiting", extra={"count": len(read) - len(claimed)})
        self._store_offsets(batch)

    def _report_claim(
        self, job: Claimed, message: JobMessage, raw: Message, before: datetime
    ) -> Context:
        """A span that is already over, so it is sent even if this worker dies in the handler."""
        waited = max(0.0, (datetime.now(UTC) - message.enqueued_at).total_seconds())
        # Not the message's reason: after a crash, the first message may be delivered again.
        queue_time.record(waited, {"lane": self.name, "first_attempt": job.attempt == 1})
        headers = {k: (v or b"").decode(errors="replace") for k, v in raw.headers() or []}
        with tracer.start_as_current_span(
            "job.claim",
            extract(headers),  # the relay's job.publish span
            kind=SpanKind.CONSUMER,
            start_time=nanos(before),
            attributes={
                "djs.job.id": str(job.id),
                "djs.job.type": job.job_type,
                "djs.attempt": job.attempt,
                "djs.worker.id": self.worker.store.worker_id,
                "djs.reason": message.reason,
                "djs.queue.ms": round(waited * 1000),
                "messaging.system": "kafka",
                "messaging.destination.name": raw.topic(),
                "messaging.destination.partition.id": str(raw.partition()),
                "messaging.kafka.offset": raw.offset(),
            },
        ) as span:
            log.info(
                "job claimed",
                extra={
                    "job_id": job.id,
                    "attempt": job.attempt,
                    "job_type": job.job_type,
                    "worker_id": self.worker.store.worker_id,
                    "reason": message.reason,
                    "queue_ms": round(waited * 1000),
                },
            )
        return set_span_in_context(span)

    def _job_done(self, task: asyncio.Task) -> None:
        self.running.discard(task)
        if not task.cancelled() and task.exception():
            # The lease is no longer renewed, so the reaper recovers the job.
            log.error("job result could not be recorded", exc_info=task.exception())

    def _store_offsets(self, batch: list[Message]) -> None:
        last = {(m.topic(), m.partition()): m.offset() + 1 for m in batch}
        for (topic, partition), offset in last.items():
            try:
                self.consumer.store_offsets(offsets=[TopicPartition(topic, partition, offset)])
            except KafkaException as e:
                # The partition moved to another worker, which will see these messages
                # again and have its claims rejected.
                log.info("offset not stored", extra={"topic": topic, "error": str(e)})
