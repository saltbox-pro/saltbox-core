from collections import defaultdict
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import Any

from bson import ObjectId
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.asynchronous.database import AsyncDatabase

from saltbox_bridge_messages import MAX_LOOP_INTERVAL
from saltbox_core.config import SETTINGS
from saltbox_core.masters.repositories.configuration import ConfigurationHistoryRepository
from saltbox_core.masters.repositories.master_repository import MasterRepository
from saltbox_core.monitoring.periods import PeriodRepository, State, utc
from saltbox_core.monitoring.presence_repository import PresenceRepository
from saltbox_sdk.db.mongo.transaction import MongoTransaction, transact
from saltbox_sdk.utilities.helpers import utc_now

RECONNECT = timedelta(seconds=15)


@dataclass(frozen=True)
class Observation:
    status: State
    stamp: datetime | None
    lost: datetime | None = None
    expires: datetime | None = None
    disconnected: datetime | None = None

    @classmethod
    def read(cls, row: dict[str, Any]) -> 'Observation':
        def date(key: str) -> datetime | None:
            return utc(row[key]) if row.get(key) else None

        return cls(
            row.get('presence_status', 'unknown'),
            date('presence_stamp'),
            date('presence_lost'),
            date('presence_expires'),
            date('presence_disconnected'),
        )

    def fields(self) -> dict[str, Any]:
        return {
            'presence_status': self.status,
            'presence_stamp': self.stamp,
            'presence_lost': self.lost,
            'presence_expires': self.expires,
            'presence_disconnected': self.disconnected,
        }

    def advance(self, now: datetime) -> tuple['Observation', list[tuple[State, datetime]]]:
        changes: list[tuple[State, datetime]] = []
        current = self
        if self.lost and self.lost + RECONNECT <= now and (not self.expires or self.lost + RECONNECT < self.expires):
            changes.append(('offline', self.lost))
            current = replace(
                current, status='offline', lost=None, disconnected=self.lost if self.status == 'online' else None
            )
        if self.expires and self.expires <= now:
            if current.status != 'unknown':
                changes.append(('unknown', self.expires))
            current = Observation('unknown', self.expires)
        return current, changes

    def observe(
        self, at: datetime, online: bool, expires: datetime | None
    ) -> tuple['Observation', list[tuple[State, datetime]]]:
        if self.stamp and (at < self.stamp or (at == self.stamp and (not online or not self.lost))):
            return self, []
        current, changes = self.advance(at)
        if online:
            if current.status != 'online':
                changes.append(('online', at))
            return Observation('online', at, expires=expires), changes
        if current.status != 'offline':
            current = replace(current, lost=current.lost or at)
        return replace(current, stamp=at, expires=expires), changes


def observation_policy(options: dict[str, Any], at: datetime) -> tuple[bool, datetime | None]:
    enabled = options.get('presence_events') is True
    if enabled and options.get('transport') == 'tcp':
        return True, None
    interval = options.get('loop_interval')
    if (
        enabled
        and options.get('transport') == 'zeromq'
        and options.get('minion_data_cache')
        and isinstance(interval, (int, float))
        and not isinstance(interval, bool)
        and 1 <= interval <= MAX_LOOP_INTERVAL
    ):
        return True, at + timedelta(seconds=2.5 * int(interval))
    return False, at + timedelta(seconds=SETTINGS.minion_inactive_period)


async def options_at(
    db: AsyncDatabase, master: dict[str, Any], at: datetime, session: AsyncClientSession
) -> dict[str, Any]:
    config = master.get('configuration') or {}
    if not config.get('confirmed_at'):
        return {}
    if at < utc(config['confirmed_at']):
        config = await ConfigurationHistoryRepository(db).running_at(master['_id'], at, session)
    return dict(config.get('snapshot', {}).get('running', {}).get('salt', {}))


class PresenceBatch:
    def __init__(self) -> None:
        self.rejoins: dict[datetime, list[ObjectId]] = defaultdict(list)
        self.changes: dict[tuple[str, State, datetime], list[ObjectId]] = defaultdict(list)
        self.updates: dict[tuple[Observation, bool], list[ObjectId]] = defaultdict(list)

    def add(
        self, row: dict[str, Any], after: Observation, changes: list[tuple[State, datetime]], *, seen: bool = False
    ) -> None:
        # The expiry worker may have committed the loss before a delayed return arrived.
        lost = row.get('presence_disconnected')
        if seen and lost and after.stamp and utc(lost) <= after.stamp < utc(lost) + RECONNECT:
            self.rejoins[utc(lost)].append(row['_id'])
            changes = []
        for state, at in changes:
            self.changes[row['master'], state, at].append(row['_id'])
        self.updates[after, seen].append(row['_id'])

    async def commit(self, db: AsyncDatabase, session: AsyncClientSession) -> None:
        periods = PeriodRepository(db)
        clients = PresenceRepository(db)
        for (after, seen), ids in self.updates.items():
            update: dict[str, Any] = {'$set': after.fields()}
            if seen:
                update['$max'] = {'last_activity': after.stamp}
            await clients.update_presence(ids, update, session)
        for lost, ids in self.rejoins.items():
            await periods.restore_online(ids, lost, session)
        # A different client may have created the return group before this client's loss.
        # At an exact expiry the old period must close before the new one opens.
        for master, state, at in sorted(self.changes, key=lambda key: (key[2], key[1] == 'online')):
            ids = self.changes[master, state, at]
            await periods.transition('minion', ids, master, state, at, session)


def response_deadline(before: Observation, persistent: bool, at: datetime) -> datetime | None:
    if persistent and before.status == 'online' and before.expires is None:
        return None
    return max(at + timedelta(seconds=SETTINGS.minion_inactive_period), before.expires or at)


def targets_for(present: list[str], lost: list[str] | None, *, trusted: bool, full: bool) -> list[dict[str, Any]]:
    targets: list[dict[str, Any]] = [{'minion_id': {'$in': present}}]
    if trusted and (full or lost):
        absent: dict[str, Any] = {'last_activity': {'$ne': None}}
        if not full:
            absent['minion_id'] = {'$in': lost}
        targets.append(absent)
    return targets


async def observe(
    db: AsyncDatabase,
    name: str,
    at: datetime,
    present: list[str],
    *,
    full: bool = False,
    lost: list[str] | None = None,
    response: bool = False,
) -> None:
    # Compare deliveries at BSON datetime precision, including retries of the same event.
    at = utc(at).replace(microsecond=at.microsecond // 1000 * 1000)
    if at > utc_now() + RECONNECT:
        return
    positives = set(present)

    async def record(tx: MongoTransaction) -> None:
        masters = MasterRepository(db)
        master = await masters.observation_source(name, tx.session)
        if not master or (master.get('created') and at < utc(master['created'])):
            return
        trusted, expires = observation_policy(await options_at(db, master, at, tx.session), at)
        persistent = trusted and expires is None
        if response:
            expires = at + timedelta(seconds=SETTINGS.minion_inactive_period)
        if expires and expires <= utc_now():
            return
        targets = targets_for(present, lost, trusted=trusted, full=full)
        if full:
            await masters.record_presence_time(master['_id'], at, tx.session)
        batch = PresenceBatch()
        async for row in PresenceRepository(db).observations({'master': name, '$or': targets}, tx.session):
            before = Observation.read(row)
            online = row['minion_id'] in positives
            if row.get('last_activity') and utc(row['last_activity']) > at:
                continue
            deadline = response_deadline(before, persistent, at) if response else expires
            after, changes = before.observe(at, online, deadline)
            if before != after:
                batch.add(row, after, changes, seen=online)
        await batch.commit(db, tx.session)

    await transact(record)


async def pause_observations(db: AsyncDatabase, name: str, at: datetime, session: AsyncClientSession) -> None:
    query = {'master': name, 'presence_stamp': {'$lte': at}}
    batch = PresenceBatch()
    async for row in PresenceRepository(db).observations(query, session):
        before, changes = Observation.read(row).advance(at)
        if before.status != 'unknown':
            changes.append(('unknown', at))
        batch.add(row, Observation('unknown', at), changes)
    await batch.commit(db, session)


async def expire(db: AsyncDatabase) -> None:
    now = utc_now()
    query = {'$or': [{'presence_lost': {'$lte': now - RECONNECT}}, {'presence_expires': {'$lte': now}}]}

    async def sweep(tx: MongoTransaction) -> None:
        batch = PresenceBatch()
        async for row in clients.observations(query, tx.session, limit=1000):
            before = Observation.read(row)
            after, changes = before.advance(now)
            if after != before:
                batch.add(row, after, changes)
        await batch.commit(db, tx.session)

    clients = PresenceRepository(db)
    if await clients.has_due(query):
        await transact(sweep)
