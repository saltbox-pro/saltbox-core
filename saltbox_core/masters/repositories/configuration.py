from typing import Any, ClassVar

from bson import encode
from pymongo import ReturnDocument
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.operations import _IndexKeyHint

from saltbox_core.masters.exceptions import ConfigurationConflictException
from saltbox_core.masters.schemas.configuration import ConfigurationAttempt, MasterConfigurationModel, OperationStatus
from saltbox_sdk.db.mongo.repository_base import BaseMongoRepository
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.mongo.transaction import MongoTransaction
from saltbox_sdk.exceptions import ObjectNotFoundException

# Leave space for the receipt and the running values returned after restart.
MAX_RESERVATION_BYTES = 14 * 1024 * 1024
MAX_CONFIGURATION_BYTES = 16 * 1024 * 1024 - 1024


def check_size(size: int, limit: int) -> None:
    if size > limit:
        msg = 'Configuration exceeds the size limit'
        raise ConfigurationConflictException(msg)


class MasterConfigurationRepository(BaseMongoRepository[MasterConfigurationModel]):
    class Meta:
        collection_name = 'master_configurations'
        collection_index_to_keys: ClassVar[dict[str, _IndexKeyHint]] = {
            'controller_revision_unique': [('controller_id', 1), ('revision', -1)],
            'controller_operation_unique': [('controller_id', 1), ('attempts.operation_id', 1)],
        }
        collection_index_options: ClassVar[dict[str, dict[str, Any]]] = {
            'controller_revision_unique': {'unique': True},
            'controller_operation_unique': {
                'unique': True,
                'partialFilterExpression': {'attempts.operation_id': {'$exists': True}},
            },
        }

    async def get_attempt(
        self, controller_id: PyObjectId, uid: str, *, session: AsyncClientSession
    ) -> ConfigurationAttempt | None:
        row = await self.collection.find_one(
            {'controller_id': controller_id, 'attempts.operation_id': uid},
            {'attempts': {'$elemMatch': {'operation_id': uid}}},
            session=session,
        )
        return ConfigurationAttempt.model_validate(row['attempts'][0]) if row else None

    async def latest(self, controller_id: PyObjectId) -> MasterConfigurationModel | None:
        row = await self.collection.find_one(
            {'controller_id': controller_id},
            {'snapshot.catalog': 0, 'attempts': {'$slice': -1}},
            sort=[('revision', -1)],
        )
        return MasterConfigurationModel.model_validate(row) if row else None

    async def get_revision(
        self,
        controller_id: PyObjectId,
        revision: int,
        *,
        catalog: bool = True,
        session: AsyncClientSession | None = None,
    ) -> MasterConfigurationModel:
        query = {'controller_id': controller_id, 'revision': revision}
        projection: dict[str, Any] = {'attempts': {'$slice': -1}}
        if catalog:
            projection.update(dict.fromkeys(MasterConfigurationModel.model_fields.keys() - {'id', 'attempts'}, 1))
        else:
            projection['snapshot.catalog'] = 0
        row = await self.collection.find_one(query, projection, session=session)
        if row is None:
            raise ObjectNotFoundException(obj_type=self.Meta.collection_name, query=query)
        return MasterConfigurationModel.model_validate(row)

    async def history(self, controller_id: PyObjectId, *, skip: int, limit: int) -> list[MasterConfigurationModel]:
        rows = self.collection.find(
            {'controller_id': controller_id},
            {'snapshot.catalog': 0, 'attempts': {'$slice': -1}},
            sort=[('revision', -1)],
            skip=skip,
            limit=limit,
        )
        return [MasterConfigurationModel.model_validate(row) async for row in rows]

    async def store(
        self,
        version: MasterConfigurationModel,
        tx: MongoTransaction,
        *,
        new: bool = False,
        snapshot_changed: bool = True,
    ) -> None:
        reserving = version.latest and version.latest.result == 'sending'
        limit = MAX_RESERVATION_BYTES if reserving else MAX_CONFIGURATION_BYTES
        if new:
            document = {'_id': version.id, **version.model_dump(exclude={'id'})}
            check_size(len(encode(document)), limit)
            await self.create(document, session=tx.session)
            return

        query: dict[str, Any] = {'_id': version.id}
        fields: dict[str, Any] = {'status': version.status}
        update: dict[str, Any] = {'$set': fields}
        if reserving and version.latest:
            entry = version.latest.model_dump()
            check_size(len(encode(entry)), limit)
            update['$push'] = {'attempts': entry}
        else:
            fields.update(saved_at=version.saved_at, applied_at=version.applied_at)
            if snapshot_changed:
                fields['snapshot'] = version.snapshot.model_dump()
            if version.latest:
                query['attempts.operation_id'] = version.latest.operation_id
                for key in ('result', 'reason', 'finished_at'):
                    fields[f'attempts.$.{key}'] = getattr(version.latest, key)
        # Check the whole document in MongoDB. Exceeding the limit aborts the
        # transaction before dispatch without downloading earlier attempts.
        result = await self.collection.find_one_and_update(
            query,
            update,
            projection={'size': {'$bsonSize': '$$ROOT'}},
            return_document=ReturnDocument.AFTER,
            session=tx.session,
        )
        if result is None:
            msg = 'Configuration changed before the operation was recorded'
            raise ConfigurationConflictException(msg)
        check_size(result['size'], limit)

    async def last_operation(self, controller_id: PyObjectId, *, session: AsyncClientSession) -> OperationStatus | None:
        row = await self.collection.find_one(
            {'controller_id': controller_id, 'attempts.0': {'$exists': True}},
            {'revision': 1, 'attempts': {'$slice': -1}},
            sort=[('revision', -1)],
            session=session,
        )
        return OperationStatus.model_validate(row['attempts'][0]) if row else None
