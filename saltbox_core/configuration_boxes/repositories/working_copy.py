from typing import Any, ClassVar, Never, override

from saltbox_core.configuration_boxes.schemas.file import FileCreateSchema, FileModel
from saltbox_core.configuration_boxes.schemas.source import SourceCreateSchema, SourceModel
from saltbox_sdk.db.mongo.repository_base import BaseMongoRepository
from saltbox_sdk.db.mongo.schemas_base import PyObjectId, SortOrder
from saltbox_sdk.db.mongo.transaction import MongoTransaction

RAW_PIPELINE_ERROR = 'Use scoped working copy queries instead of arbitrary aggregation pipelines'


class WorkingCopyRepository[
    T: SourceModel | FileModel,
    CreateSchema: SourceCreateSchema | FileCreateSchema,
](BaseMongoRepository[T]):
    """Only explicit transactional writes may mutate working copy documents."""

    class Meta(BaseMongoRepository.Meta):
        auto_now_add_fields: ClassVar[list[str]] = ['created']
        auto_now_fields: ClassVar[list[str]] = ['modified']

    async def _reject_write(self, *args: Any, **kwargs: Any) -> Never:
        msg = 'Use the working copy transaction for changes'
        raise TypeError(msg)

    create = bulk_create = update = bulk_update = delete = delete_many = _reject_write

    async def _reject_pipeline(self, *args: Any, **kwargs: Any) -> Never:
        raise TypeError(RAW_PIPELINE_ERROR)

    aggregate = aggregate_paginated = _reject_pipeline

    @override
    def aggregate_iter(self, *args: Any, **kwargs: Any) -> Never:
        raise TypeError(RAW_PIPELINE_ERROR)

    @staticmethod
    def build_stable_sort(sort: dict[str, SortOrder] | None) -> dict[str, SortOrder]:
        fields = dict(sort or {})
        fields['_id'] = fields.pop('_id', SortOrder.ASC)
        return fields

    async def insert(self, data: CreateSchema, tx: MongoTransaction) -> PyObjectId:
        return await super().create(data, session=tx.session)
