from datetime import datetime
from typing import Any

from bson import ObjectId
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.asynchronous.cursor import AsyncCursor

from saltbox_sdk.db.mongo.repository_base import BaseMongoRepository
from saltbox_sdk.db.mongo.schemas_base import IDMixin

PROJECTION = {
    '_id': 1,
    'master': 1,
    'minion_id': 1,
    'last_activity': 1,
    'presence_status': 1,
    'presence_stamp': 1,
    'presence_lost': 1,
    'presence_disconnected': 1,
    'presence_expires': 1,
}


class PresenceRepository(BaseMongoRepository[IDMixin]):
    """Narrow projection of minions shared by the Salt event handler and expiry worker."""

    class Meta(BaseMongoRepository.Meta):
        collection_name = 'minions'

    def observations(self, query: dict[str, Any], session: AsyncClientSession, *, limit: int = 0) -> AsyncCursor:
        return self.collection.find(query, PROJECTION, limit=limit, session=session)

    async def update_presence(self, ids: list[ObjectId], update: dict[str, Any], session: AsyncClientSession) -> None:
        await self.collection.update_many({'_id': {'$in': ids}}, update, session=session)

    async def has_due(self, query: dict[str, Any]) -> bool:
        return await self.collection.find_one(query, {'_id': 1}) is not None

    async def deadline(self, oid: ObjectId) -> datetime | None:
        row = await self.collection.find_one({'_id': oid}, {'presence_expires': 1})
        return (row or {}).get('presence_expires')
