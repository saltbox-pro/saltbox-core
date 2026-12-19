from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from hashlib import sha256
from uuid import UUID, uuid4

from redis.asyncio.lock import Lock
from redis.exceptions import LockNotOwnedError, RedisError

from saltbox_core.config import logger
from saltbox_core.masters.exceptions import ConfigurationConflictException, ConfigurationExchangeException
from saltbox_core.utilities.redis_locker import AsyncRedisLockFactory
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.redis.config import get_redis_now


@asynccontextmanager
async def exchange_lock(oid: PyObjectId) -> AsyncIterator[Lock]:
    lock = AsyncRedisLockFactory(get_redis_now(), ttl=30, prefix='master-configuration').create(str(oid))
    try:
        if not await lock.acquire(blocking_timeout=12):
            raise ConfigurationExchangeException()
        try:
            yield lock
        finally:
            if await lock.owned():
                await lock.release()
    except RedisError as exc:
        logger.warning('Configuration lock unavailable for %s (%s)', oid, type(exc).__name__)
        raise ConfigurationExchangeException() from None


class Editor:
    def __init__(self, oid: PyObjectId, user: str, session_id: UUID | None = None) -> None:
        self.session_id = session_id or uuid4()
        self.lock = AsyncRedisLockFactory(get_redis_now(), ttl=60, prefix='master-editor').create(str(oid))
        self.token = sha256(f'{user}:{self.session_id}'.encode()).digest()
        if session_id:
            # redis-py checks this token atomically on reacquire and release.
            self.lock.local.token = self.token

    async def acquire(self) -> None:
        if not await self.lock.acquire(blocking=False, token=self.token):
            raise ConfigurationConflictException()

    async def renew(self) -> None:
        try:
            await self.lock.reacquire()
        except LockNotOwnedError:
            logger.warning('Configuration editor lost ownership')
            raise ConfigurationConflictException() from None
        except RedisError:
            raise ConfigurationExchangeException() from None

    async def release(self) -> None:
        try:
            await self.lock.release()
        except LockNotOwnedError:
            logger.warning('Ignoring release from expired configuration editor')
