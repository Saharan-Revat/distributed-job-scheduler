import asyncio
import logging
import signal

from djs_common.config import Settings
from djs_common.db import create_pool
from djs_common.log import setup_logging

from .relay import KafkaPublisher, run_relay


async def run() -> None:
    s = Settings()
    setup_logging("dispatcher", s.service_version, s.log_level)
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    pool = await create_pool(s.database_url, 2)
    logging.getLogger(__name__).info("relay started")
    await run_relay(pool, KafkaPublisher(s), s, stop)
    await pool.close()


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
