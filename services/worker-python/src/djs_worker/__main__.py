import asyncio
import signal

from djs_common.cache import create_redis
from djs_common.config import Settings
from djs_common.db import create_pool
from djs_common.log import setup_logging
from djs_common.telemetry import setup_telemetry

from .store import JobStore
from .worker import Worker, new_worker_id


async def run() -> None:
    s = Settings()
    setup_logging("worker-python", s.service_version, s.log_level)
    worker_id = new_worker_id()
    stop_telemetry = setup_telemetry("worker-python", s.service_version, worker_id)
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    pool = await create_pool(s.database_url, s.db_pool_size)
    redis = create_redis(s.redis_url)
    worker = Worker(JobStore(pool, worker_id, s), redis, s)
    health = await worker.health.serve(s.health_port)
    await worker.run(stop)
    if health:
        health.close()
    await redis.aclose()
    await pool.close()
    await asyncio.to_thread(stop_telemetry)


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
