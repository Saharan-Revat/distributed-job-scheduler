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

log = logging.getLogger(__name__)

# SKIP LOCKED lets several relays share the table without sending each other's rows.
TAKE = """
DELETE FROM outbox WHERE id = ANY(ARRAY(
  SELECT id FROM outbox ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED))
RETURNING id, topic, message_key, body, headers
"""


class PublishError(Exception):
    pass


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
        acked, errors = 0, []

        def on_delivery(err, _msg):
            nonlocal acked
            if err is None:
                acked += 1
            else:
                errors.append(err)

        for row in rows:
            self.producer.produce(
                row["topic"],
                key=row["message_key"],
                value=json.dumps(row["body"]).encode(),
                headers=list(row["headers"].items()),
                on_delivery=on_delivery,
            )
        self.producer.flush(self.flush_seconds)
        if acked != len(rows):
            raise PublishError(f"{acked}/{len(rows)} acknowledged; first error: {errors[:1]}")


async def relay_once(conn: asyncpg.Connection, publisher, batch: int) -> int:
    async with conn.transaction():
        rows = sorted(await conn.fetch(TAKE, batch), key=lambda r: r["id"])
        if rows:
            crash_point("relay.before_publish")
            await asyncio.to_thread(publisher.publish, rows)
            crash_point("relay.after_publish")
    return len(rows)


async def run_relay(pool: asyncpg.Pool, publisher, s: Settings, stop: asyncio.Event) -> None:
    failing = False
    while not stop.is_set():
        try:
            async with pool.acquire() as conn:
                while not stop.is_set():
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
