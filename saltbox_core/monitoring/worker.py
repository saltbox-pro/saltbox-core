import asyncio

from pymongo.asynchronous.database import AsyncDatabase

from saltbox_core.config import logger
from saltbox_core.monitoring.controllers import LEASE, check_masters
from saltbox_core.monitoring.presence import expire


async def run_monitor(db: AsyncDatabase) -> None:
    running: set[asyncio.Task[None]] = set()

    async def dispatch() -> None:
        try:
            await check_masters(db, manual=False)
        except Exception:
            logger.exception('Could not schedule controller checks')

    try:
        while True:
            # Bound outstanding dispatches if MongoDB or Redis stalls.
            if len(running) < LEASE.total_seconds():
                task = asyncio.create_task(dispatch())
                running.add(task)
                task.add_done_callback(running.discard)
            try:
                await expire(db)
            except Exception:
                logger.exception('Could not update expired client observations')
            await asyncio.sleep(1)
    finally:
        for task in running:
            task.cancel()
        await asyncio.gather(*running, return_exceptions=True)
