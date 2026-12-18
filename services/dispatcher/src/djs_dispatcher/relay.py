"""Moves outbox rows to Kafka.

The rows are deleted in a transaction that commits only after the broker has
acknowledged every message. A crash before the commit sends the batch again, so
delivery is at least once. The worker's claim makes duplicates harmless.
"""

import asyncio
import json
import logging

import asyncpg
from confluent_kafka import Producer
from djs_common.config import Settings
from djs_common.crash import crash_point
from djs_common.db import TRANSIENT_ERRORS
from djs_common.telemetry import extract, inject, meter, nanos, tracer
from opentelemetry.trace import Span, SpanKind, StatusCode, set_span_in_context

log = logging.getLogger(__name__)
published = meter.create_counter("djs.outbox.published", description="Messages Kafka accepted")

# SKIP LOCKED lets several relays share the table without sending each other's rows.
TAKE = """
DELETE FROM outbox WHERE id = ANY(ARRAY(
  SELECT id FROM outbox ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED))
RETURNING id, job_id, topic, message_key, body, headers, created_at
"""


class PublishError(Exception):
    pass


def publish_span(row: asyncpg.Record) -> Span:
    """Starts when the row was written, so its length includes the wait in the outbox."""
    return tracer.start_span(
        "job.publish",
        extract(row["headers"]),
        kind=SpanKind.PRODUCER,
        start_time=nanos(row["created_at"]),
        attributes={
            "djs.job.id": str(row["job_id"]),
            "djs.reason": row["body"].get("reason") or row["body"].get("kind", ""),
            "messaging.system": "kafka",
            "messaging.destination.name": row["topic"],
        },
    )


class KafkaPublisher:
    def __init__(self, s: Settings):
        self.producer = Producer(
            {
                "bootstrap.servers": s.kafka_bootstrap,
                "client.id": "djs-relay",
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 2,
                "compression.type": "lz4",
                "delivery.timeout.ms": s.kafka_delivery_timeout_ms,
                "request.timeout.ms": min(5000, s.kafka_delivery_timeout_ms),
                "allow.auto.create.topics": False,
                "reconnect.backoff.ms": 250,  # fewer log lines while Kafka is down
                "reconnect.backoff.max.ms": 2000,
            },
            logger=logging.getLogger("librdkafka"),
        )
        self.flush_seconds = s.kafka_delivery_timeout_ms / 1000 + 5

    def publish(self, rows: list[asyncpg.Record]) -> None:
        """Blocking. Returns only when every row is acknowledged; otherwise raises."""
        waiting: dict[int, Span] = {}
        errors = []

        def on_delivery(row_id, topic, err):
            if (span := waiting.pop(row_id, None)) is None:
                return  # given up already
            if err is None:
                published.add(1, {"topic": topic})
            else:
                errors.append(err)
                span.set_status(StatusCode.ERROR, str(err))
            span.end()

        try:
            for row in rows:
                span = waiting[row["id"]] = publish_span(row)
                # The worker continues the trace from this span.
                headers = row["headers"] | inject(set_span_in_context(span))
                self.producer.produce(
                    row["topic"],
                    key=row["message_key"],
                    value=json.dumps(row["body"]).encode(),
                    headers=list(headers.items()),
                    on_delivery=lambda err, msg, row_id=row["id"]: on_delivery(
                        row_id, msg.topic(), err
                    ),
                )
            self.producer.flush(self.flush_seconds)
        finally:
            lost = len(waiting)
            while waiting:
                _, span = waiting.popitem()
                span.set_status(StatusCode.ERROR, "not acknowledged in time")
                span.end()
        if lost or errors:
            acked = len(rows) - lost - len(errors)
            raise PublishError(f"{acked}/{len(rows)} acknowledged; first error: {errors[:1]}")


async def relay_once(conn: asyncpg.Connection, publisher, batch: int) -> int:
    async with conn.transaction():
        rows = sorted(await conn.fetch(TAKE, batch), key=lambda r: r["id"])
        if rows:
            crash_point("relay.before_publish")
            await asyncio.to_thread(publisher.publish, rows)
            crash_point("relay.after_publish")
    return len(rows)


async def run_relay(
    pool: asyncpg.Pool, publisher, s: Settings, stop: asyncio.Event, health=None
) -> None:
    failing = False
    beat = health.beat if health else lambda _: None
    while not stop.is_set():
        beat("relay")
        try:
            async with pool.acquire() as conn:
                while not stop.is_set():
                    beat("relay")
                    sent = await relay_once(conn, publisher, s.relay_batch)
                    if sent and failing:
                        log.info("relay recovered")
                        failing = False
                    if not sent:
                        await asyncio.sleep(s.relay_idle_seconds)
        except (PublishError, *TRANSIENT_ERRORS) as e:
            failing = True
            log.warning("relay failed; rows stay in the outbox", extra={"error": repr(e)})
            await asyncio.sleep(1)
