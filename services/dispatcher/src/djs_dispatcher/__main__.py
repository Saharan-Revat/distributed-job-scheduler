import asyncio
import logging
import os
import signal
import socket

from djs_common.cache import create_redis
from djs_common.config import Settings
from djs_common.db import create_pool
from djs_common.log import setup_logging
from djs_common.telemetry import setup_telemetry

from .recovery import run_promoter, run_reaper
from .relay import KafkaPublisher, run_relay


async def run() -> None:
    s = Settings()
    setup_logging("dispatcher", s.service_version, s.log_level)
    stop_telemetry = setup_telemetry(
        "dispatcher", s.service_version, f"dispatcher-{socket.gethostname()}-{os.getpid()}"
    )
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    pool = await create_pool(s.database_url, 4)
    redis = create_redis(s.redis_url)
    logging.getLogger(__name__).info("dispatcher started")
    # If one loop fails for an unknown reason, the process stops and is restarted.
    async with asyncio.TaskGroup() as group:
        group.create_task(run_relay(pool, KafkaPublisher(s), s, stop))
        group.create_task(run_promoter(pool, s, stop))
        group.create_task(run_reaper(pool, redis, s, stop))
    await redis.aclose()
    await pool.close()
    await asyncio.to_thread(stop_telemetry)


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
