import json
from collections.abc import Awaitable, Callable
from typing import Any

from pydantic import TypeAdapter, ValidationError
from redis.asyncio import Redis
from redis.exceptions import RedisError, WatchError

from saltbox_core.config import logger


class CustomRedisCache:
    """Custom Redis cache class."""

    def __init__(self, redis: Redis, namespace: str, ttl: int = 3600) -> None:
        self.redis = redis
        self.namespace = namespace
        self.ttl = ttl

    async def _format_key(self, key: str) -> str:
        """Format the key with the namespace."""
        return f'cache:{self.namespace}:{key}'

    async def get(self, key: str) -> Any:
        key = await self._format_key(key)
        return await self.redis.get(key)

    async def set(self, key: str, value: Any, ttl: int | None = None) -> None:
        key = await self._format_key(key)
        ttl = ttl or self.ttl
        if isinstance(value, dict):
            value = json.dumps(value)
        await self.redis.setex(key, ttl, value)

    async def get_or_load[T](self, key: str, loader: Callable[[], Awaitable[T]], adapter: TypeAdapter[T]) -> T:
        """Read a JSON mapping without publishing an outdated fill after invalidation."""
        name = await self._format_key(key)
        try:
            if value := await self.redis.get(name):
                return adapter.validate_json(value)
            async with self.redis.pipeline() as pipe:
                await pipe.watch(name)
                if value := await pipe.get(name):
                    return adapter.validate_json(value)
                result = await loader()
                pipe.multi()
                pipe.setex(name, self.ttl, adapter.dump_json(result))
                await pipe.execute()
                return result
        except WatchError:
            # A concurrent writer changed the key while the database was being read.
            return await loader()
        except (RedisError, ValidationError):
            logger.warning('Cannot read or fill cache %s', name, exc_info=True)
            return await loader()

    async def invalidate(self, key: str) -> None:
        name = await self._format_key(key)
        async with self.redis.pipeline() as pipe:
            # DEL alone does not notify WATCH if a concurrent fill started with a missing key.
            pipe.set(name, '')
            pipe.delete(name)
            await pipe.execute()

    @classmethod
    async def clear_cache(cls, redis: Redis, namespace: str | None = None) -> None:
        """Clear the cache for the given namespace or all namespaces."""
        if namespace:
            keys = await redis.keys(f'cache:{namespace}:*')
        else:
            keys = await redis.keys('cache:*')
        if keys:
            await redis.delete(*keys)
            logger.debug('Cache cleared for `%s` namespace', namespace or 'all')
