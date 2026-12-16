"""Redis access. Redis only speeds things up; every caller must work without it."""

import logging
import time

import redis.asyncio as redis
from redis.exceptions import RedisError

log = logging.getLogger(__name__)
REDIS_ERRORS = (RedisError, OSError, TimeoutError)

HEARTBEAT = "djs:hb:"


def create_redis(url: str) -> redis.Redis:
    # A slow Redis must not slow the services down, so give up quickly.
    return redis.Redis.from_url(
        url, decode_responses=True, socket_timeout=0.25, socket_connect_timeout=0.25
    )


class IdempotencyCache:
    """Finds repeated requests without an insert. Postgres still makes the decision."""

    TTL_SECONDS = 24 * 3600
    PAUSE_SECONDS = 5

    def __init__(self, client: redis.Redis | None):
        self.client = client
        self.paused_until = 0.0

    async def _try(self, call):
        if self.client is None or time.monotonic() < self.paused_until:
            return None
        try:
            return await call(self.client)
        except REDIS_ERRORS as e:
            self.paused_until = time.monotonic() + self.PAUSE_SECONDS
            log.warning("idempotency cache paused", extra={"error": repr(e)})
            return None

    @staticmethod
    def _key(client_id: str, key: str) -> str:
        # The length keeps ("a:b", "c") and ("a", "b:c") apart.
        return f"djs:idem:{len(client_id)}:{client_id}:{key}"

    async def get(self, client_id: str, key: str) -> str | None:
        return await self._try(lambda r: r.get(self._key(client_id, key)))

    async def put(self, client_id: str, key: str, job_id: str) -> None:
        await self._try(lambda r: r.set(self._key(client_id, key), job_id, ex=self.TTL_SECONDS))
