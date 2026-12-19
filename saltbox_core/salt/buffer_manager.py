import asyncio
from uuid import uuid4

from redis import asyncio as aioredis
from taskiq.exceptions import SendTaskError

from saltbox_core.config import SETTINGS, logger
from saltbox_core.salt.tiq_tasks import batch_lock, process_salt_batch
from saltbox_core.tkq import shutdown_broker, startup_broker
from saltbox_core.utilities.redis_locker import AsyncRedisLockFactory
from saltbox_core.utilities.shutdown import run_until_sigterm
from saltbox_sdk.config.redis_config import REDIS_SETTINGS


class SaltBufferManager:
    BUFFER_CHANNEL_MASK = 'salt-events:*:to_process'

    def __init__(self) -> None:
        self.redis: aioredis.Redis | None = None

    async def get_redis(self) -> aioredis.Redis:
        if self.redis is None:
            self.redis = await aioredis.from_url(REDIS_SETTINGS.redis_url, **REDIS_SETTINGS.redis_connection_kwargs)

        return self.redis

    async def dispatch(self, redis: aioredis.Redis, key: str, generation: str) -> None:
        # Keep one batch in flight per controller across all managers and workers.
        master = key.removeprefix('salt-events:').removesuffix(':to_process')
        lock = batch_lock(redis, master)
        token = uuid4().hex
        if not await lock.acquire(blocking=False, token=token):
            return
        # Leave the payload in Redis until the worker has handled it. RabbitMQ only
        # carries a notification, irrespective of the size of the job returns.
        sent = False
        try:
            await process_salt_batch.kiq(master, generation, token)
            sent = True
        except SendTaskError:
            logger.warning('Failed to dispatch Salt batch for %s', master)
        finally:
            if not sent and await lock.owned():
                await lock.release()

    async def run(self) -> None:
        redis = await self.get_redis()
        factory = AsyncRedisLockFactory(redis, ttl=60, prefix='salt-buffer')
        guard = factory.create('membership')
        async with guard:
            members = await redis.keys('lock:salt-buffer:member:*')
            generation = members[0].decode().split(':')[-2] if members else uuid4().hex
            if not members:
                await self.recover()
                logger.info('Resuming Salt event processing')
            member = factory.create(f'member:{generation}:{uuid4().hex}')
            await member.acquire()
        try:
            if not members:
                from saltbox_core.monitoring.tiq_tasks import dispatch_controller_checks

                await dispatch_controller_checks.kiq()
            while True:
                await member.reacquire()
                for key in await redis.keys(self.BUFFER_CHANNEL_MASK):
                    await self.dispatch(redis, key.decode(), generation)
                await asyncio.sleep(SETTINGS.salt_buffer_manager_timeout)
        finally:
            async with guard:
                if await member.owned():
                    await member.release()
                    if not await redis.keys('lock:salt-buffer:member:*'):
                        await self.recover(stopping=True)

    @staticmethod
    async def recover(*, stopping: bool = False) -> None:
        from saltbox_core.salt.events_handler import salt_events_handler

        await salt_events_handler.master_service.resume_observations(stopping=stopping)


def get_salt_buffer_manager() -> SaltBufferManager:
    return SaltBufferManager()


async def async_main() -> None:
    logger.info('Starting salt buffer manager...')

    buffer_manager = SaltBufferManager()

    await startup_broker()
    try:
        await buffer_manager.run()
    finally:
        await shutdown_broker()


def main() -> None:
    run_until_sigterm(async_main)


if __name__ == '__main__':
    main()
