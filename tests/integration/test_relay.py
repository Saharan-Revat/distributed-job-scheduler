import asyncio

import pytest
from djs_dispatcher.relay import PublishError, relay_once


class FakeKafka:
    def __init__(self, fail=False):
        self.sent, self.fail = [], fail

    def publish(self, rows):
        if self.fail:
            raise PublishError("down")
        self.sent += [r["message_key"] for r in rows]


async def outbox_count(pool):
    return await pool.fetchval("SELECT count(*) FROM outbox")


async def test_rows_stay_when_kafka_is_down(pool, submit):
    await submit()
    async with pool.acquire() as conn:
        with pytest.raises(PublishError):
            await relay_once(conn, FakeKafka(fail=True), 10)
    assert await outbox_count(pool) == 1


async def test_rows_are_sent_in_order_then_deleted(pool, submit):
    ids = [str(await submit(key=f"k{i}")) for i in range(5)]
    kafka = FakeKafka()
    async with pool.acquire() as conn:
        assert [await relay_once(conn, kafka, 3) for _ in range(3)] == [3, 2, 0]
    assert kafka.sent == ids
    assert await outbox_count(pool) == 0


async def test_crash_after_publish_sends_again(pool, submit):
    """Crash point 4: Kafka has the message, but the delete never commits."""
    job_id = await submit()
    kafka = FakeKafka()

    class DiesAfterPublish(FakeKafka):
        def publish(self, rows):
            kafka.publish(rows)
            raise ConnectionError("relay died")

    async with pool.acquire() as conn:
        with pytest.raises(ConnectionError):
            await relay_once(conn, DiesAfterPublish(), 10)
        await relay_once(conn, kafka, 10)
    assert kafka.sent == [str(job_id)] * 2


async def test_two_relays_do_not_send_the_same_rows(pool, submit):
    for i in range(20):
        await submit(key=f"k{i}")
    kafka = FakeKafka()
    async with pool.acquire() as a, pool.acquire() as b:
        await asyncio.gather(relay_once(a, kafka, 10), relay_once(b, kafka, 10))
    assert len(kafka.sent) == len(set(kafka.sent)) == 20
