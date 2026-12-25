from typing import Annotated, Any, ClassVar, override

from fastapi import Depends
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.operations import _IndexKeyHint

from saltbox_core.configuration_boxes.exceptions import RevisionNotFoundException
from saltbox_core.configuration_boxes.repositories.base import ConfigurationBoxRepository
from saltbox_core.configuration_boxes.schemas.revision import (
    RevisionCreateSchema,
    RevisionModel,
    RevisionUpdateSchema,
    RevisionViewSchema,
)
from saltbox_sdk.db.mongo.config import get_mongo
from saltbox_sdk.db.mongo.repository_base import BaseMongoRepository
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.mongo.transaction import MongoTransaction
from saltbox_sdk.exceptions import ObjectNotFoundException


class RevisionRepository(ConfigurationBoxRepository[RevisionModel, RevisionCreateSchema]):
    class Meta(ConfigurationBoxRepository.Meta):
        collection_name = 'configuration_box_revisions'
        collection_index_to_keys: ClassVar[dict[str, _IndexKeyHint]] = {
            'source_checksum': [('source_id', 1), ('checksum', 1)],
            'source_set': [('source_id', 1), ('file_set_id', 1)],
            'source_published_created': [('source_id', 1), ('published', 1), ('created', -1), ('_id', 1)],
        }
        collection_index_options: ClassVar[dict[str, dict[str, Any]]] = {
            'source_checksum': {'unique': True},
            'source_set': {'unique': True},
        }

    @override
    async def __prepare_query__(self, query: PyObjectId | dict[str, Any] | None) -> dict[str, Any]:
        prepared = await super().__prepare_query__(query)
        for clause in (prepared, *prepared.get('$and', [])):
            if isinstance(clause.get('source_id'), PyObjectId):
                return prepared
        msg = 'Revision queries require a source'
        raise TypeError(msg)

    async def get_by_id(
        self, source_id: PyObjectId, revision_id: PyObjectId, session: AsyncClientSession
    ) -> RevisionModel:
        revision = await self.get_or_none({'source_id': source_id, '_id': revision_id}, session=session)
        if revision is None:
            raise RevisionNotFoundException()
        return revision

    async def get_view(
        self, source_id: PyObjectId, revision_id: PyObjectId, session: AsyncClientSession
    ) -> RevisionViewSchema:
        revision = await self.get_or_none(
            {'source_id': source_id, '_id': revision_id}, session=session, projection_model=RevisionViewSchema
        )
        if revision is None:
            raise RevisionNotFoundException()
        return revision

    async def patch(
        self, source_id: PyObjectId, revision_id: PyObjectId, changes: RevisionUpdateSchema, tx: MongoTransaction
    ) -> None:
        try:
            await BaseMongoRepository.update(
                self, {'source_id': source_id, '_id': revision_id}, changes, session=tx.session
            )
        except ObjectNotFoundException:
            raise RevisionNotFoundException() from None


def get_revision_repository(db: Annotated[AsyncDatabase[Any], Depends(get_mongo)]) -> RevisionRepository:
    return RevisionRepository(db)
