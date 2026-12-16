import asyncio
import signal

from djs_common.config import Settings
from djs_common.db import create_pool
from djs_common.log import setup_logging

from .store import JobStore
from .worker import Worker, create_consumer, new_worker_id


async def run() -> None:
    s = Settings()
    setup_logging("worker-python", s.service_version, s.log_level)
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    pool = await create_pool(s.database_url, s.db_pool_size)
    store = JobStore(pool, new_worker_id(), s.service_version, s.lease_seconds)
    await Worker(create_consumer(s), store, s).run(stop)
    await pool.close()


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
