from typing import Annotated, Any, override

from fastapi import Depends
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.asynchronous.database import AsyncDatabase

from saltbox_core.configuration_boxes.exceptions import SourceNotFoundException, SourceVersionMismatchException
from saltbox_core.configuration_boxes.repositories.base import ConfigurationBoxRepository
from saltbox_core.configuration_boxes.schemas.source import SourceCreateSchema, SourceModel, SourceUpdateSchema
from saltbox_sdk.db.mongo.config import get_mongo
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.mongo.transaction import MongoTransaction
from saltbox_sdk.exceptions import DuplicateKeyException


class SourceRepository(ConfigurationBoxRepository[SourceModel, SourceCreateSchema]):
    class Meta(ConfigurationBoxRepository.Meta):
        collection_name = 'configuration_box_sources'

    @override
    async def insert(self, data: SourceCreateSchema, tx: MongoTransaction) -> PyObjectId:
        try:
            return await super().insert(data, tx)
        except DuplicateKeyException:
            # The SDK detail can contain internal key values or the raw MongoDB message.
            raise DuplicateKeyException() from None

    async def get_by_id(
        self, source_id: PyObjectId, session: AsyncClientSession, version: int | None = None
    ) -> SourceModel:
        source = await self.get_or_none(source_id, session=session)
        if source is None:
            raise SourceNotFoundException()
        if version is not None and source.version != version:
            raise SourceVersionMismatchException()
        return source

    async def advance_version(
        self, source: SourceModel, tx: MongoTransaction, attributes: SourceUpdateSchema | None = None
    ) -> None:
        update: dict[str, Any] = {'$inc': {'version': 1}, '$currentDate': {'modified': True}}
        if attributes is not None:
            update['$set'] = attributes.model_dump()
        result = await self.collection.update_one(
            {'_id': source.id, 'version': source.version, 'file_set_id': source.file_set_id},
            update,
            session=tx.session,
        )
        if not result.matched_count:
            # Distinguish a missing source from a changed version or file set.
            await self.get_by_id(source.id, tx.session)
            raise SourceVersionMismatchException()


def get_source_repository(db: Annotated[AsyncDatabase[Any], Depends(get_mongo)]) -> SourceRepository:
    return SourceRepository(db)
