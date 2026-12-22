from typing import Annotated

from fastapi import Depends

from saltbox_core.configuration_boxes.exceptions import SourceNotFoundException
from saltbox_core.configuration_boxes.repositories.source import SourceRepository, get_source_repository
from saltbox_core.configuration_boxes.schemas.common import ConfigurationBoxListRequestSchema
from saltbox_core.configuration_boxes.schemas.source import (
    SourceCreateSchema,
    SourceModel,
    SourceUpdateSchema,
    SourceViewSchema,
)
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.mongo.transaction import MongoTransaction, transact
from saltbox_sdk.db.schemas_base import PaginatedResponse
from saltbox_sdk.serivces.mongo_base_service import MongoBaseService


class SourceService(MongoBaseService[SourceRepository, SourceModel, SourceCreateSchema, SourceUpdateSchema]):
    async def add(self, source: SourceCreateSchema, tx: MongoTransaction) -> PyObjectId:
        return await self.repo.insert(source, tx)

    async def get_snapshot(
        self, source_id: PyObjectId, tx: MongoTransaction, *, expected_version: int | None = None
    ) -> SourceModel:
        return await self.repo.get_by_id(source_id, tx.session, version=expected_version)

    async def advance_version(
        self, source: SourceModel, tx: MongoTransaction, attributes: SourceUpdateSchema | None = None
    ) -> None:
        await self.repo.advance_version(source, tx, attributes)

    async def get_source(self, source_id: PyObjectId) -> SourceViewSchema:
        # The version used for ETag must come from a majority-committed snapshot.
        source = await transact(
            lambda tx: self.repo.get_or_none(source_id, session=tx.session, projection_model=SourceViewSchema)
        )
        if source is None:
            raise SourceNotFoundException()
        return source

    async def list_sources(self, params: ConfigurationBoxListRequestSchema) -> PaginatedResponse[SourceViewSchema]:
        return await transact(
            lambda tx: self.get_list_paginated(
                query=params.query,
                limit=params.limit,
                skip=params.skip,
                sort=self.repo.build_stable_sort(params.sort),
                session=tx.session,
                projection_model=SourceViewSchema,
            )
        )


def get_source_service(repo: Annotated[SourceRepository, Depends(get_source_repository)]) -> SourceService:
    return SourceService(repo)


SourceServiceDependency = Annotated[SourceService, Depends(get_source_service)]
