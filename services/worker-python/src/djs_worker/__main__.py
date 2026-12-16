import asyncio
import signal

from djs_common.cache import create_redis
from djs_common.config import Settings
from djs_common.db import create_pool
from djs_common.log import setup_logging

from .store import JobStore
from .worker import Worker, new_worker_id


async def run() -> None:
    s = Settings()
    setup_logging("worker-python", s.service_version, s.log_level)
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    pool = await create_pool(s.database_url, s.db_pool_size)
    redis = create_redis(s.redis_url)
    await Worker(JobStore(pool, new_worker_id(), s), redis, s).run(stop)
    await redis.aclose()
    await pool.close()


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
