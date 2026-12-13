import asyncio
from datetime import datetime, timedelta
from typing import Any
from uuid import uuid4

from pymongo.asynchronous.database import AsyncDatabase

from saltbox_bridge_messages import CoreEmptyMessage
from saltbox_core.config import SETTINGS, logger
from saltbox_core.masters.exceptions import TimeoutResponseToMasterException
from saltbox_core.monitoring.periods import PeriodRepository, State, utc
from saltbox_sdk.db.mongo.transaction import MongoTransaction, transact
from saltbox_sdk.utilities.helpers import utc_now

RETRY = timedelta(seconds=10)
PING_TIMEOUT = 5
# Allow two scheduler ticks for dispatch, while retaining the original due time as the gap boundary.
DISPATCH = timedelta(seconds=2)
LEASE = timedelta(seconds=PING_TIMEOUT + 3)


def missed_at(row: dict[str, Any], now: datetime) -> datetime | None:
    start = row.get('ping_started')
    if start:
        return utc(start) if utc(start) + LEASE <= now else None
    due = row.get('ping_retry') or row.get('ping_due')
    return utc(due) if due and utc(due) + DISPATCH < now else None


def decide(
    row: dict[str, Any], now: datetime, success: bool | None
) -> tuple[dict[str, Any], list[tuple[State, datetime]]]:
    gap = missed_at(row, now)
    previous = row.get('availability', 'unknown')
    retry = row.get('ping_retry') if not gap else None
    failed = row.get('ping_failed') if retry else None
    due = row.get('ping_due')
    changes: list[tuple[State, datetime]] = []
    if not due or utc(due) <= now:
        due = now + timedelta(seconds=SETTINGS.master_ping_interval)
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
    elif not retry and previous != 'unavailable':
        failed, retry = now, now + RETRY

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


def due_query(now: datetime) -> dict[str, Any]:
    return {
        'status': 'accepted',
        '$and': [
            {'$or': [{'ping_started': None}, {'ping_started': {'$lte': now - LEASE}}]},
            {
                '$or': [
                    {'ping_retry': {'$lte': now}},
                    {'ping_retry': None, 'ping_due': None},
                    {'ping_retry': None, 'ping_due': {'$lte': now}},
                    {'ping_started': {'$lte': now - LEASE}},
                ]
            },
        ],
    }


async def check_one(db: AsyncDatabase, name: str, *, manual: bool) -> str:
    started = utc_now()
    token = uuid4().hex
    query: dict[str, Any] = due_query(started)
    if manual:
        query = {'status': 'accepted', '$or': [{'ping_started': None}, {'ping_started': {'$lte': started - LEASE}}]}
    query['master_id'] = name
    row = await db.master.find_one_and_update(
        query,
        {'$set': {'ping_started': started, 'ping_token': token}},
        projection={'availability': 1, 'ping_due': 1, 'ping_started': 1, 'ping_retry': 1, 'ping_failed': 1},
    )
    if not row:
        return 'pending'
    result = await ping(name)
    success = None if result == 'unknown' else result == 'succeed'
    fields, changes = decide(row, started, success)
    if fields['ping_retry'] and fields['ping_failed'] == started:
        fields['ping_retry'] = utc_now() + RETRY

    async def finish(tx: MongoTransaction) -> bool:
        updated = await db.master.update_one(
            {'_id': row['_id'], 'status': 'accepted', 'ping_token': token},
            {'$set': fields},
            session=tx.session,
        )
        if not updated.matched_count:
            return False
        for state, at in changes:
            await PeriodRepository(db).transition('master', [row['_id']], name, state, at, tx.session)
        return True

    return result if await transact(finish) else 'unknown'


async def check_masters(db: AsyncDatabase, *, manual: bool) -> dict[str, str]:
    query = {'status': 'accepted'} if manual else due_query(utc_now())
    names = [row['master_id'] async for row in db.master.find(query, {'master_id': 1})]
    results = await asyncio.gather(*(check_one(db, name, manual=manual) for name in names), return_exceptions=True)
    response = {}
    for name, result in zip(names, results, strict=True):
        if isinstance(result, BaseException):
            logger.error('Controller check failed for %s', name, exc_info=result)
            response[name] = 'unknown'
        else:
            response[name] = result
    return response
