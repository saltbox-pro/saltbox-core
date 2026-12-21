from datetime import datetime
from typing import Any

from bson import ObjectId
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.asynchronous.cursor import AsyncCursor

from saltbox_sdk.db.mongo.repository_base import BaseMongoRepository
from saltbox_sdk.db.mongo.schemas_base import IDMixin


class PresenceRepository(BaseMongoRepository[IDMixin]):
    """Read only the fields needed to compare an observation with the current state."""

    class Meta(BaseMongoRepository.Meta):
        collection_name = 'minions'

    def iter_observations(self, query: dict[str, Any], session: AsyncClientSession) -> AsyncCursor:
        return self.collection.find(
            query, {'_id': 1, 'minion_id': 1, 'last_activity': 1, 'presence_status': 1}, session=session
        )

    async def record(self, ids: list[ObjectId], status: str, at: datetime, session: AsyncClientSession) -> None:
        if not ids:
            return
        fields: dict[str, Any] = {'presence_status': status}
        if status == 'online':
            fields['last_activity'] = at
        await self.collection.update_many({'_id': {'$in': ids}}, {'$set': fields}, session=session)
