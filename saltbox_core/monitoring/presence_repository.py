from datetime import datetime
from hashlib import sha256
from typing import Any, ClassVar, NamedTuple

from bson import ObjectId
from pymongo import UpdateMany
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.asynchronous.cursor import AsyncCursor

from saltbox_core.monitoring.periods import RECONNECT, utc
from saltbox_sdk.db.mongo.repository_base import BaseMongoRepository
from saltbox_sdk.db.mongo.schemas_base import IDMixin
from saltbox_sdk.utilities.helpers import utc_now

RECENT = 32
PROJECTION = {
    '_id': 1,
    'master': 1,
    'minion_id': 1,
    'created': 1,
    'last_activity': 1,
    'presence_recent': 1,
    'presence_registration': 1,
    'presence_first': 1,
    'presence_status': 1,
    'presence_stamp': 1,
    'presence_lost': 1,
    'presence_disconnected': 1,
    'presence_expires': 1,
}


class PresenceUpdate(NamedTuple):
    fields: tuple[tuple[str, Any], ...]
    seen: datetime | None
    append: tuple[Any, ...]
    replace_recent: tuple[Any, ...] | None


class PresenceRepository(BaseMongoRepository[IDMixin]):
    """Narrow projection of minions shared by the Salt event handler and expiry worker."""

    class Meta(BaseMongoRepository.Meta):
        collection_name = 'minions'

    def observations(self, query: dict[str, Any], session: AsyncClientSession, *, limit: int = 0) -> AsyncCursor:
        return self.collection.find(query, PROJECTION, limit=limit, session=session)

    async def seed_first_activity(self, ids: list[ObjectId], session: AsyncClientSession) -> None:
        # Preserve evidence that predates monitoring before $max advances last_activity.
        await self.collection.update_many(
            {'_id': {'$in': ids}}, [{'$set': {'presence_first': '$last_activity'}}], session=session
        )

    async def update_presence(self, groups: dict[PresenceUpdate, list[ObjectId]], session: AsyncClientSession) -> None:
        requests = []
        for change, ids in groups.items():
            fields = dict(change.fields)
            update: dict[str, Any] = {}
            if change.replace_recent is not None:
                fields['presence_recent'] = list(change.replace_recent)
            if fields:
                update['$set'] = fields
            if change.seen:
                update['$max'] = {'last_activity': change.seen}
                update['$min'] = {'presence_first': change.seen}
            if change.append:
                update['$push'] = {'presence_recent': {'$each': [list(change.append)], '$slice': -RECENT}}
            requests.append(UpdateMany({'_id': {'$in': ids}}, update))
        if requests:
            await self.collection.bulk_write(requests, ordered=False, session=session)

    async def has_due(self, query: dict[str, Any]) -> bool:
        return await self.collection.find_one(query, {'_id': 1}) is not None

    async def deadlines(self, oid: ObjectId, *, session: AsyncClientSession) -> tuple[datetime | None, datetime | None]:
        # A stopped expiry worker must not extend an online period indefinitely.
        row = await self.collection.find_one({'_id': oid}, {'presence_expires': 1, 'presence_lost': 1}, session=session)
        cutoff = utc(row['presence_expires']) if row and row.get('presence_expires') else None
        lost = utc(row['presence_lost']) if row and row.get('presence_lost') else None
        if lost and lost + RECONNECT <= utc_now() and (not cutoff or lost + RECONNECT < cutoff):
            return cutoff, lost
        return cutoff, None


def registration_key(master: str, minion: str) -> bytes:
    return sha256(f'{master}\0{minion}'.encode()).digest()


class SignalRepository(BaseMongoRepository[IDMixin]):
    """Older evidence is shared by clients receiving the same signals. No Salt job payloads."""

    class Meta(BaseMongoRepository.Meta):
        collection_name = 'presence_signals'
        collection_index_to_keys: ClassVar = {
            'signal_window': [('subjects', 1), ('until', 1)],
            'removed_registrations': [('removed', 1)],
        }
        collection_index_options: ClassVar = {'removed_registrations': {'sparse': True}}

    async def remember_removal(self, clients: list[tuple[str, str]], session: AsyncClientSession) -> None:
        # Keep the boundary without retaining names, former ObjectIds or the deleted history.
        if clients:
            keys = [registration_key(master, client) for master, client in clients]
            await self.collection.insert_one({'removed': keys, 'until': utc_now()}, session=session)

    async def eligible(self, master: str, clients: list[str], at: datetime) -> list[str]:
        keys = {registration_key(master, name): name for name in clients}
        query = {'removed': {'$in': list(keys)}, 'until': {'$gte': at}}
        async for record in self.collection.find(query, {'removed': 1}):
            for key in record['removed']:
                keys.pop(key, None)
        return list(keys.values())

    async def append(self, blocks: dict[tuple[Any, ...], list[ObjectId]], session: AsyncClientSession) -> None:
        if blocks:
            await self.collection.insert_many(
                [{'subjects': ids, 'until': points[-1][0], 'signals': list(points)} for points, ids in blocks.items()],
                session=session,
            )

    def blocks(self, ids: list[ObjectId], at: datetime, session: AsyncClientSession) -> AsyncCursor:
        return self.collection.find(
            {'subjects': {'$in': ids}, 'until': {'$gte': at}}, sort=[('until', 1)], session=session
        )

    async def detach(self, ids: list[ObjectId], session: AsyncClientSession, at: datetime | None = None) -> None:
        query: dict[str, Any] = {'subjects': {'$in': ids}}
        if at is not None:
            query['until'] = {'$gte': at}
        result = await self.collection.update_many(query, {'$pull': {'subjects': {'$in': ids}}}, session=session)
        if result.modified_count:
            await self.collection.delete_many({'subjects': []}, session=session)
