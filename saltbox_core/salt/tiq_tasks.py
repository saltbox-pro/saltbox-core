from typing import Annotated, Any

from redis.asyncio import Redis
from redis.asyncio.lock import Lock
from taskiq import TaskiqDepends

from saltbox_core.config import SETTINGS
from saltbox_core.salt.events_handler import salt_events_handler
from saltbox_core.salt.schemas.salt_keys import SaltKeyMinion
from saltbox_core.salt.services.salt_key import SaltKeysService, get_salt_key_service
from saltbox_core.tkq import broker, queue_salt
from saltbox_core.utilities.redis_locker import AsyncRedisLockFactory


def batch_lock(redis: Redis, master: str) -> Lock:
    return AsyncRedisLockFactory(redis, ttl=90, prefix='salt-batch').create(master)


async def drain_buffer(master: str, lock: Lock) -> None:
    redis = salt_events_handler.redis
    key = salt_events_handler.BUFFER_LIST_PATTERN.format(master_id=master)
    # Bound this pass to the original prefix, including when a handler queues a retry.
    count = min(await redis.llen(key), SETTINGS.salt_buffer_manager_batch_size)
    for _ in range(count):
        raw = await redis.lindex(key, 0)
        if raw is None:
            return
        await salt_events_handler.process_buffered(master, raw)
        # Reacquire checks the token. A worker that lost ownership must not pop a newer head.
        await lock.reacquire()
        await redis.lpop(key)


@broker.task(queue_name=queue_salt.name)
async def process_salt_batch(master: str, generation: str, token: str) -> None:
    redis = salt_events_handler.redis
    lock = batch_lock(redis, master)
    lock.local.token = token.encode()
    try:
        if not await redis.keys(f'lock:salt-buffer:member:{generation}:*') or not await lock.owned():
            return
        await lock.reacquire()
        await drain_buffer(master, lock)
    finally:
        if await lock.owned():
            await lock.release()


# Tasks queued before the upgrade still carry job returns, never live observations.
@broker.task(queue_name=queue_salt.name)
async def process_salt_event_task(
    master_id: str,
    tag: str,
    data: dict[str, Any],
    retries: int,
) -> None:
    await salt_events_handler.process_event(master_id=master_id, tag=tag, data=data, retries=retries)


@broker.task(
    queue_name=queue_salt.name,
    retry_on_error=True,
    max_retries=10,
    retry_delay=3,
    use_jitter=True,
    use_delay_exponent=True,
    max_delay_exponent=30,
)
async def delete_minion_salt_keys_task(
    minion_id: str,
    master_id: str,
    salt_key_service: Annotated[SaltKeysService, TaskiqDepends(get_salt_key_service)],
) -> None:
    await salt_key_service.delete_keys(minions=[SaltKeyMinion(minion_id=minion_id, salt_master=master_id)])
