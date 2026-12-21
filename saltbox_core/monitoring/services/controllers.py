import asyncio
from collections.abc import Awaitable, Callable
from datetime import datetime

from redis.asyncio.lock import Lock

from saltbox_bridge_messages import CoreEmptyMessage
from saltbox_core.config import logger
from saltbox_core.masters.exceptions import TimeoutResponseToMasterException
from saltbox_core.masters.repositories.master_repository import MasterRepository
from saltbox_core.monitoring.schemas.periods import State
from saltbox_core.monitoring.services.presence import PresenceService
from saltbox_core.monitoring.utils.timing import PING_TIMEOUT, RETRY_DELAY
from saltbox_core.utilities.redis_locker import AsyncRedisLockFactory
from saltbox_sdk.db.mongo.transaction import MongoTransaction, transact
from saltbox_sdk.db.redis.config import get_redis_now
from saltbox_sdk.utilities.helpers import utc_now


async def ping(name: str) -> str:
    from saltbox_core.event_bus.redis.app import get_faststream_broker
    from saltbox_core.event_bus.redis.masters_bus import send_message_and_wait_response_to_master

    try:
        response = await send_message_and_wait_response_to_master(
            CoreEmptyMessage(master=name), 'ping', response_timeout=PING_TIMEOUT, broker=get_faststream_broker()
        )
    except TimeoutResponseToMasterException:
        return 'timeout'
    except Exception:
        logger.exception('Could not dispatch availability check for %s', name)
        return 'unknown'
    if not isinstance(response, dict) or response.get('master') != name:
        return 'unknown'
    return 'succeed' if response.get('status') == 'succeed' else 'error'


async def ping_with_retry(repo: MasterRepository, name: str, lock: Lock) -> str:
    result = await ping(name)
    if result == 'succeed':
        return result
    await asyncio.sleep(RETRY_DELAY)
    if not await lock.owned() or not await repo.get_accepted(name):
        return 'unknown'
    return await ping(name)


type OnConnect = Callable[[str, datetime | None], Awaitable[None]]


async def notify_connection(connected: OnConnect | None, name: str, status: State, last_check: datetime | None) -> None:
    if connected and status == 'available':
        await connected(name, last_check)


async def check_one(
    repo: MasterRepository, presence: PresenceService, name: str, connected: OnConnect | None = None
) -> str:
    redis = get_redis_now()
    # The first buffer manager registers only after it has closed the downtime gaps.
    members = await redis.keys('lock:salt-buffer:member:*')
    lock = AsyncRedisLockFactory(redis, ttl=45, prefix='master-ping').create(name)
    if not members or not await lock.acquire(blocking=False):
        return 'pending'
    try:
        row = await repo.get_accepted(name)
        if not row:
            return 'unknown'
        started = utc_now()
        result = await ping_with_retry(repo, name, lock)
        checked_at = utc_now()
        states: dict[str, State] = {'succeed': 'available', 'unknown': 'unknown'}
        status = states.get(result, 'unavailable')
        boundary = checked_at if status == 'available' else started
        await lock.reacquire()

        async def finish(tx: MongoTransaction) -> bool:
            if (
                not await lock.owned()
                or not await redis.exists(*members)
                or not await repo.set_availability(row['_id'], status, checked_at, tx.session)
            ):
                return False
            if row.get('availability', 'unknown') != status:
                await presence.periods.transition('master', [row['_id']], status, boundary, tx.session)
            if status != 'available':
                await presence.pause_observations(name, boundary, tx.session)
            return True

        if not await transact(finish):
            return 'unknown'
        if row.get('availability') != status:
            logger.info('Controller %s availability changed to %s', name, status)
            await notify_connection(connected, name, status, row.get('availability_checked_at'))
        return result
    finally:
        if await lock.owned():
            await lock.release()


async def check_masters(repo: MasterRepository, presence: PresenceService, connected: OnConnect) -> dict[str, str]:
    names = await repo.ping_targets()
    results = await asyncio.gather(
        *(check_one(repo, presence, name, connected) for name in names), return_exceptions=True
    )
    response = {}
    for name, result in zip(names, results, strict=True):
        if isinstance(result, BaseException):
            logger.error('Controller check failed for %s', name, exc_info=result)
            response[name] = 'unknown'
        else:
            response[name] = result
    return response
