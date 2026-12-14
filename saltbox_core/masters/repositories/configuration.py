from datetime import datetime
from typing import Any, ClassVar

from bson import ObjectId
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.operations import _IndexKeyHint

from saltbox_core.masters.schemas.configuration import ConfigurationRevision, OperationRecord
from saltbox_sdk.db.mongo.repository_base import BaseMongoRepository


class ConfigurationHistoryRepository(BaseMongoRepository[ConfigurationRevision]):
    async def running_at(self, oid: ObjectId, at: datetime, session: AsyncClientSession) -> dict[str, Any]:
        return (
            await self.collection.find_one(
                {'controller_id': oid, 'confirmed_at': {'$lte': at}},
                {'snapshot.running.salt': 1},
                sort=[('revision', -1)],
                session=session,
            )
            or {}
        )

    class Meta:
        collection_name = 'master_configuration_history'
        collection_index_to_keys: ClassVar[dict[str, _IndexKeyHint]] = {
            'controller_revision_unique': [('controller_id', 1), ('revision', -1)],
        }
        collection_index_options: ClassVar[dict[str, dict[str, Any]]] = {
            'controller_revision_unique': {'unique': True},
        }


class ConfigurationOperationRepository(BaseMongoRepository[OperationRecord]):
    class Meta:
        collection_name = 'master_configuration_operations'
        collection_index_to_keys: ClassVar[dict[str, _IndexKeyHint]] = {
            'controller_operation_unique': [('controller_id', 1), ('operation_id', 1)],
        }
        collection_index_options: ClassVar[dict[str, dict[str, Any]]] = {
            'controller_operation_unique': {'unique': True},
        }
