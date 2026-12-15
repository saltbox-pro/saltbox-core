from collections import defaultdict
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import Any, Literal, NamedTuple

from bson import ObjectId
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.asynchronous.database import AsyncDatabase

from saltbox_bridge_messages import MAX_LOOP_INTERVAL
from saltbox_core.config import SETTINGS
from saltbox_core.masters.repositories.configuration import ConfigurationHistoryRepository
from saltbox_core.masters.repositories.master_repository import MasterRepository
from saltbox_core.monitoring.periods import RECONNECT, PeriodRepository, State, utc
from saltbox_core.monitoring.presence_repository import PresenceRepository, SignalRepository
from saltbox_sdk.db.mongo.transaction import MongoTransaction, transact
from saltbox_sdk.utilities.helpers import utc_now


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
            current = replace(current, status='offline', lost=None, disconnected=self.lost)
        if self.expires and self.expires <= now:
            if current.status != 'unknown':
                changes.append(('unknown', self.expires))
            current = Observation('unknown', self.expires)
        return current, changes

    def receive(
        self, at: datetime, online: bool, expires: datetime | None
    ) -> tuple['Observation', list[tuple[State, datetime]]]:
        current = self
        changes: list[tuple[State, datetime]] = []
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


# Store a bounded suffix of Salt observations, not the contents of jobs or full lists.
# A checkpoint is the state immediately after a signal, before the expiry worker runs.
RECENT = 32
type SignalKind = Literal['lost', 'missing', 'gap', 'return', 'tcp_return', 'present']
PRIORITY = ('lost', 'missing', 'gap', 'return', 'tcp_return', 'present')


class Signal(NamedTuple):
    at: datetime
    kind: SignalKind
    expires: datetime | None

    @property
    def positive(self) -> bool:
        return self.kind in {'present', 'return', 'tcp_return'}

    def apply(self, before: Observation, first: datetime | None) -> tuple[Observation, list[tuple[State, datetime]]]:
        current, changes = before.advance(self.at)
        if self.kind == 'gap':
            if current.status != 'unknown':
                changes.append(('unknown', self.at))
            return Observation('unknown', self.at), changes
        deadline = self.expires
        if not self.positive and (first is None or self.at <= first):
            return Observation('unknown', self.at), changes
        if self.kind == 'lost' and current.lost:
            deadline = current.expires
        if self.kind in {'return', 'tcp_return'}:
            deadline = response_deadline(current, self.kind == 'tcp_return', self.at)
        after, events = current.receive(self.at, self.positive, deadline)
        return after, changes + events

    def checkpoint(self, state: Observation) -> tuple[Any, ...]:
        return (*self, state.status, state.lost, state.expires)


def points(samples: list[Any]) -> list[tuple[Any, ...]]:
    return [tuple(utc(v) if isinstance(v, datetime) else v for v in sample) for sample in samples]


def first_seen(row: dict[str, Any], signal: Signal) -> datetime | None:
    first = row.get('presence_first') or row.get('last_activity')
    if not first:
        return signal.at if signal.positive else None
    return min(utc(first), signal.at) if signal.positive else utc(first)


class PresenceBatch:
    def __init__(self) -> None:
        self.seed: list[ObjectId] = []
        self.archive: dict[tuple[Any, ...], list[ObjectId]] = defaultdict(list)
        self.delayed: dict[ObjectId, tuple[dict[str, Any], Signal, datetime]] = {}
        self.rewinds: dict[datetime, list[ObjectId]] = defaultdict(list)
        self.changes: dict[ObjectId, tuple[str, list[tuple[State, datetime]]]] = {}
        self.updates: dict[tuple[Any, ...], list[ObjectId]] = defaultdict(list)

    def add(
        self,
        row: dict[str, Any],
        after: Observation,
        changes: list[tuple[State, datetime]],
        *,
        seen: datetime | None = None,
        append: tuple[Any, ...] = (),
        replace_recent: tuple[Any, ...] | None = None,
    ) -> None:
        if seen and not row.get('presence_first') and row.get('last_activity') and utc(row['last_activity']) < seen:
            self.seed.append(row['_id'])
        if changes:
            self.changes[row['_id']] = row['master'], changes
        old = Observation.read(row).fields()
        delta = tuple((key, value) for key, value in after.fields().items() if old[key] != value)
        if append and len(row.get('presence_recent', ())) >= RECENT:
            replace_recent = (*points(row['presence_recent']), append)
            append = ()
        if replace_recent and len(replace_recent) > RECENT:
            # Consecutive blocks share one checkpoint. A late event only needs the
            # block containing its timestamp and the subsequent suffix.
            size = RECENT // 2
            start = 0
            while len(replace_recent) - start > RECENT:
                self.archive[replace_recent[start : start + size + 1]].append(row['_id'])
                start += size
            replace_recent = replace_recent[start:]
        if delta or seen or append or replace_recent is not None:
            self.updates[delta, seen, append, replace_recent].append(row['_id'])

    def record(self, row: dict[str, Any], signal: Signal, now: datetime) -> None:
        before = Observation.read(row)
        seen = signal.at if signal.positive else None
        if (before.stamp and signal.at <= before.stamp) or (
            before.disconnected and signal.at < before.disconnected + RECONNECT
        ):
            recent = points(row.get('presence_recent', []))
            if recent and signal.at <= recent[0][0]:
                if signal.at == recent[0][0] and PRIORITY.index(signal.kind) <= PRIORITY.index(recent[0][1]):
                    return
                self.delayed[row['_id']] = (row, signal, now)
            elif recent:
                self.replay(row, signal, now, recent)
            return
        state, changes = signal.apply(before, first_seen(row, signal))
        after, elapsed = state.advance(now)
        self.add(row, after, changes + elapsed, seen=seen, append=signal.checkpoint(state))

    def replay(
        self,
        row: dict[str, Any],
        signal: Signal,
        now: datetime,
        recent: list[tuple[Any, ...]],
    ) -> None:
        index = next((i for i, point in enumerate(recent) if point[0] >= signal.at), len(recent))
        pending = [Signal(*point[:3]) for point in recent[index:]]
        if pending and signal.at == pending[0].at:
            if PRIORITY.index(signal.kind) <= PRIORITY.index(pending[0].kind):
                return
            pending.pop(0)
        prefix = recent[:index]
        before = Observation('unknown', None)
        first = first_seen(row, signal)
        if prefix:
            at, _, _, status, lost, expires = prefix[-1]
            before = Observation(status, at, lost, expires)
        # A committed timeout may have started at the first missing signal,
        # before the delayed return itself. Reopen the prior period in this transaction.
        start = min(t for t in (before.lost, before.expires, signal.at) if t is not None)
        events = [signal, *pending]
        self.rewinds[start].append(row['_id'])
        changes: list[tuple[State, datetime]] = []
        for event in events:
            before, transitions = event.apply(before, first)
            prefix.append(event.checkpoint(before))
            changes.extend(transitions)
        after, elapsed = before.advance(now)
        self.add(
            row,
            after,
            changes + elapsed,
            seen=signal.at if signal.positive else None,
            replace_recent=tuple(prefix),
        )

    async def repair(self, signals: SignalRepository, session: AsyncClientSession) -> None:
        # Each batch is one Salt delivery at a single time. Share the block between
        # subjects instead of copying the entire archive of a full list per minion.
        at = next(iter(self.delayed.values()))[1].at
        blocks: dict[ObjectId, list[list[tuple[Any, ...]]]] = defaultdict(list)
        async for block in signals.blocks(list(self.delayed), at, session):
            samples = points(block['signals'])
            existing = next((point[1] for point in samples if point[0] == at), None)
            for oid in self.delayed.keys() & set(block['subjects']):
                if existing and PRIORITY.index(self.delayed[oid][1].kind) <= PRIORITY.index(existing):
                    del self.delayed[oid]
                    blocks.pop(oid, None)
                else:
                    blocks[oid].append(samples)
            if not self.delayed:
                return
        if blocks:
            await signals.detach(list(blocks), session, at)
        for oid, (row, signal, now) in self.delayed.items():
            previous = [entry for block in blocks.get(oid, []) for entry in block[:-1]]
            self.replay(row, signal, now, previous + points(row['presence_recent']))

    async def commit(self, db: AsyncDatabase, session: AsyncClientSession) -> None:
        signals = SignalRepository(db)
        if self.delayed:
            await self.repair(signals, session)
        if self.seed:
            await PresenceRepository(db).seed_first_activity(self.seed, session)
        await signals.append(self.archive, session)
        groups = []
        for (delta, seen, append, replace_recent), ids in self.updates.items():
            fields = dict(delta)
            update: dict[str, Any] = {}
            if replace_recent is not None:
                fields['presence_recent'] = list(replace_recent)
            if fields:
                update['$set'] = fields
            if seen:
                update['$max'] = {'last_activity': seen}
                update['$min'] = {'presence_first': seen}
            if append:
                update['$push'] = {'presence_recent': {'$each': [list(append)], '$slice': -RECENT}}
            groups.append((ids, update))
        await PresenceRepository(db).update_presence(groups, session)
        await PeriodRepository(db).replace_tails(self.rewinds, self.changes, session)


def response_deadline(before: Observation, persistent: bool, at: datetime) -> datetime | None:
    if persistent and before.status == 'online' and before.expires is None:
        return None
    return max(at + timedelta(seconds=SETTINGS.minion_inactive_period), before.expires or at)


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
    now = utc_now()
    if at > now + RECONNECT:
        return
    positives = set(present)

    async def record(tx: MongoTransaction) -> None:
        masters = MasterRepository(db)
        master = await masters.observation_source(name, tx.session)
        if not master or (master.get('created') and at < utc(master['created'])):
            return
        trusted, expires = observation_policy(await options_at(db, master, at, tx.session), at)
        persistent = trusted and expires is None
        reply: SignalKind = 'tcp_return' if persistent else 'return'
        query: dict[str, Any] = {'master': name}
        if not (trusted and full):
            query['minion_id'] = {'$in': present + ((lost or []) if trusted else [])}
        if full:
            await masters.record_presence_time(master['_id'], at, tx.session)
        batch = PresenceBatch()
        async for row in PresenceRepository(db).observations(query, tx.session):
            name_id = row['minion_id']
            registration = row.get('presence_registration') or row.get('created')
            if registration and at < utc(registration):
                continue
            kind: SignalKind = 'missing' if full else 'lost'
            if name_id in positives:
                kind = reply if response else 'present'
            batch.record(row, Signal(at, kind, expires), now)
        await batch.commit(db, tx.session)

    await transact(record)


async def pause_observations(
    db: AsyncDatabase, name: str, at: datetime, session: AsyncClientSession, targets: list[str] | None = None
) -> None:
    query: dict[str, Any] = {'master': name}
    if targets is not None:
        query['minion_id'] = {'$in': targets}
    batch = PresenceBatch()
    now = utc_now()
    at = utc(at).replace(microsecond=at.microsecond // 1000 * 1000)
    async for row in PresenceRepository(db).observations(query, session):
        registration = row.get('presence_registration') or row.get('created')
        if not registration or at >= utc(registration):
            batch.record(row, Signal(at, 'gap', None), now)
    await batch.commit(db, session)


async def lost_observation(db: AsyncDatabase, name: str, data: dict[str, Any], *, full: bool) -> None:
    """Only a known dropped event interrupts observations. A failed master ping does not."""
    try:
        at = utc(datetime.fromisoformat(data['_stamp']))
    except (KeyError, ValueError, TypeError):
        at = utc_now()
    targets = None if full else [*(data.get('new') or []), *(data.get('lost') or [])]

    async def interrupt(tx: MongoTransaction) -> None:
        await pause_observations(db, name, min(at, utc_now()), tx.session, targets)

    await transact(interrupt)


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
