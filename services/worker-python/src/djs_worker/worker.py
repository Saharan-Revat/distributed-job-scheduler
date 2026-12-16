"""Kafka tells the worker that a job may be ready. Postgres decides who runs it.

Offsets are stored only after the claim commits. From then on the database lease
owns the job, so a long job never holds back its partition. If every slot is busy
for longer than max.poll.interval.ms, Kafka hands the partitions to another worker
and this one rejoins later. That is safe for the same reason.
"""

import asyncio
import logging
import os
import socket
from collections import deque
from datetime import UTC, datetime

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, TopicPartition
from djs_common.config import Settings
from djs_common.db import TRANSIENT_ERRORS
from djs_common.ids import uuid7
from djs_common.jobs import JobMessage, Priority, Runtime, submit_topic
from pydantic import ValidationError

from .handlers import run_handler
from .store import Claimed, JobStore

log = logging.getLogger(__name__)


def new_worker_id() -> str:
    """New for every process start, so a restart never looks like its dead predecessor."""
    return f"python-{socket.gethostname()}-{os.getpid()}-{uuid7().hex[-8:]}"


def create_consumer(s: Settings) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": s.kafka_bootstrap,
            "group.id": "djs-worker-python",
            "auto.offset.reset": "earliest",
            "enable.auto.offset.store": False,  # stored by hand, after the claim
            "enable.auto.commit": True,  # commits only what was stored
            "auto.commit.interval.ms": 1000,
            "partition.assignment.strategy": "cooperative-sticky",
            "fetch.wait.max.ms": 50,
            "allow.auto.create.topics": False,
            "reconnect.backoff.ms": 250,  # fewer log lines while Kafka is down
            "reconnect.backoff.max.ms": 2000,
        },
        logger=logging.getLogger("librdkafka"),
    )


class Worker:
    def __init__(self, consumer: Consumer, store: JobStore, s: Settings):
        self.consumer = consumer
        self.store = store
        self.slots = s.worker_slots
        self.lease_seconds = s.lease_seconds
        self.grace = s.shutdown_grace_seconds
        self.running: set[asyncio.Task] = set()
        self.pending: deque[Message] = deque()  # read from Kafka, not claimed yet

    async def run(self, stop: asyncio.Event) -> None:
        self.consumer.subscribe([submit_topic(Runtime.python, p) for p in Priority])
        log.info("worker started", extra={"worker_id": self.store.worker_id})
        try:
            while not stop.is_set():
                if len(self.running) >= self.slots:
                    await asyncio.wait(self.running, timeout=1, return_when=asyncio.FIRST_COMPLETED)
                    continue
                free = self.slots - len(self.running)
                if len(self.pending) < free:
                    self.pending.extend(await asyncio.to_thread(self._fetch, free))
                if self.pending:
                    await self._claim_and_start(free)
        finally:
            if self.running:
                _, left = await asyncio.wait(self.running, timeout=self.grace)
                if left:
                    log.warning("stopped with jobs still running", extra={"count": len(left)})
                for task in left:
                    task.cancel()
            await asyncio.to_thread(self.consumer.close)
            log.info("worker stopped", extra={"worker_id": self.store.worker_id})

    def _fetch(self, limit: int) -> list[Message]:
        # consume(n, timeout) waits for all n messages, which would delay the first.
        # Wait for one with poll(), then take whatever else has already arrived.
        first = self.consumer.poll(0.1)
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

    async def _claim_and_start(self, free: int) -> None:
        batch = [self.pending[i] for i in range(min(free, len(self.pending)))]
        ids = []
        for msg in batch:
            try:
                ids.append(JobMessage.model_validate_json(msg.value() or b"").job_id)
            except ValidationError as e:
                # Phase 2 sends these to jobs.dlq.
                log.error(
                    "unreadable message skipped",
                    extra={
                        "topic": msg.topic(),
                        "partition": msg.partition(),
                        "offset": msg.offset(),
                        "error": str(e),
                    },
                )
        try:
            claimed = await self.store.claim(ids) if ids else []
        except TRANSIENT_ERRORS as e:
            log.warning("claim failed; will retry", extra={"error": repr(e)})
            await asyncio.sleep(1)
            return  # messages stay pending and their offsets stay uncommitted
        for _ in batch:
            self.pending.popleft()
        for job in claimed:
            task = asyncio.create_task(self._run_job(job))
            self.running.add(task)
            task.add_done_callback(self.running.discard)
        if len(claimed) < len(ids):
            log.info("skipped jobs not waiting", extra={"count": len(ids) - len(claimed)})
        self._store_offsets(batch)

    def _store_offsets(self, batch: list[Message]) -> None:
        last = {(m.topic(), m.partition()): m.offset() + 1 for m in batch}
        for (topic, partition), offset in last.items():
            try:
                self.consumer.store_offsets(offsets=[TopicPartition(topic, partition, offset)])
            except KafkaException as e:
                # The partition moved to another worker, which will see these messages
                # again and have its claims rejected.
                log.info("offset not stored", extra={"topic": topic, "error": str(e)})

    async def _run_job(self, job: Claimed) -> None:
        started = datetime.now(UTC)
        fields = {"job_id": job.id, "attempt": job.attempt, "job_type": job.job_type}
        try:
            effects = await run_handler(job)
            owned = await self._record(lambda: self.store.succeed(job, started, effects), fields)
        except Exception as error:  # from the handler, or effects Postgres rejected
            log.warning("job failed", extra={**fields, "error": repr(error)})
            owned = await self._record(
                lambda error=error: self.store.fail(job, started, error), fields
            )
        if owned is False:
            log.warning("result discarded; attempt no longer owns the job", extra=fields)

    async def _record(self, write, fields: dict) -> bool | None:
        """Retry while the lease could still be ours. After that, lease recovery owns the job."""
        deadline = asyncio.get_running_loop().time() + self.lease_seconds
        while True:
            try:
                return await write()
            except TRANSIENT_ERRORS as e:
                if asyncio.get_running_loop().time() > deadline:
                    log.error("result not recorded", extra={**fields, "error": repr(e)})
                    return None
                await asyncio.sleep(0.5)
