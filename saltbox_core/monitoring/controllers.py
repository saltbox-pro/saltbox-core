import asyncio
from datetime import datetime, timedelta
from typing import Any
from uuid import uuid4

from saltbox_bridge_messages import CoreEmptyMessage
from saltbox_core.config import SETTINGS, logger
from saltbox_core.masters.exceptions import TimeoutResponseToMasterException
from saltbox_core.masters.repositories.master_repository import MasterRepository
from saltbox_core.monitoring.periods import PeriodRepository, State, utc
from saltbox_core.monitoring.timing import PING_TIMEOUT, missed_at
from saltbox_sdk.db.mongo.transaction import MongoTransaction, transact
from saltbox_sdk.utilities.helpers import utc_now

RETRY = timedelta(seconds=10)


def decide(
    row: dict[str, Any], now: datetime, success: bool | None, *, finished_at: datetime | None = None
) -> tuple[dict[str, Any], list[tuple[State, datetime]]]:
    finished = finished_at or now
    gap = missed_at(row, now)
    previous = row.get('availability', 'unknown')
    retry = row.get('ping_retry') if not gap else None
    failed = row.get('ping_failed') if retry else None
    changes: list[tuple[State, datetime]] = []
    if gap and previous != 'unknown':
        changes.append(('unknown', gap))
        previous = 'unknown'

    status = previous
    if success is None:
        status = 'unknown'
        failed = retry = None
    elif success:
        status = 'available'
        failed = retry = None
    elif failed and retry and utc(retry) <= now:
        status = 'unavailable'
        retry = None
    elif retry:
        retry = max(utc(retry), finished)
    elif previous != 'unavailable':
        failed, retry = now, finished + RETRY

    # A running ping covers scheduler ticks up to completion. The retry takes
    # precedence over a shorter polling interval.
    due = row.get('ping_due')
    if not due or utc(due) <= finished:
        due = max(now + timedelta(seconds=SETTINGS.master_ping_interval), retry or finished)

    if status != previous:
        changes.append((status, utc(failed) if status == 'unavailable' and failed else now))
    return {
        'availability': status,
        'availability_checked_at': now,
        'ping_due': due,
        'ping_failed': failed if retry else None,
        'ping_retry': retry,
        'ping_started': None,
        'ping_token': None,
    }, changes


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


async def check_one(repo: MasterRepository, periods: PeriodRepository, name: str, *, manual: bool) -> str:
    started = utc_now()
    token = uuid4().hex
    row = await repo.claim_ping(name, started, token, manual=manual)
    if not row:
        return 'pending'
    result = await ping(name)
    success = None if result == 'unknown' else result == 'succeed'
    fields, changes = decide(row, started, success, finished_at=utc_now())

    async def finish(tx: MongoTransaction) -> bool:
        if not await repo.complete_ping(row['_id'], token, fields, tx.session):
            return False
        for state, at in changes:
            await periods.transition('master', [row['_id']], name, state, at, tx.session)
        return True

    return result if await transact(finish) else 'unknown'


async def check_masters(repo: MasterRepository, periods: PeriodRepository) -> dict[str, str]:
    names = await repo.ping_targets()
    results = await asyncio.gather(
        *(check_one(repo, periods, name, manual=True) for name in names), return_exceptions=True
    )
    response = {}
    for name, result in zip(names, results, strict=True):
        if isinstance(result, BaseException):
            logger.error('Controller check failed for %s', name, exc_info=result)
            response[name] = 'unknown'
        else:
            response[name] = result
    return response
