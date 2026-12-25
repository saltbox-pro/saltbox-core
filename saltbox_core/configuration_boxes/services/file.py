import json
from dataclasses import dataclass
from typing import Annotated, Any

from fastapi import Depends

from saltbox_core.config import MANIFEST_FILE_ALLOWED_NAMES
from saltbox_core.configuration_boxes.exceptions import ConfigurationBoxValidationException
from saltbox_core.configuration_boxes.repositories.file import FileRepository, get_file_repository
from saltbox_core.configuration_boxes.schemas.common import ConfigurationBoxListRequestSchema
from saltbox_core.configuration_boxes.schemas.file import (
    DESCRIPTION_SUFFIX,
    FileCreateSchema,
    FileModel,
    FileUpdateSchema,
    PathProjectionSchema,
)
from saltbox_core.configuration_boxes.schemas.source import SourceModel
from saltbox_core.configuration_boxes.schemas.template import (
    TemplateCreateRequestSchema,
    TemplateUpdateRequestSchema,
    TemplateViewSchema,
)
from saltbox_core.configuration_boxes.services.storage import StoredObject
from saltbox_core.configuration_boxes.utils import SLS_SUFFIX, TemplatePath, needs_sls
from saltbox_sdk.db.mongo.schemas_base import PyObjectId, SortOrder
from saltbox_sdk.db.mongo.transaction import MongoTransaction
from saltbox_sdk.db.schemas_base import PaginatedResponse
from saltbox_sdk.serivces.mongo_base_service import MongoBaseService


@dataclass(frozen=True)
class TemplateFiles[T: FileModel | StoredObject]:
    path: TemplatePath
    description: T
    sls: T | None


class FileService(MongoBaseService[FileRepository, FileModel, FileCreateSchema, FileUpdateSchema]):
    async def get_by_path(self, source: SourceModel, path: str, tx: MongoTransaction) -> FileModel:
        return await self.repo.get_by_path(source, path, tx.session)

    async def list_paths(self, source: SourceModel, tx: MongoTransaction) -> list[PathProjectionSchema]:
        return await self.get_list(
            self.repo.build_file_set_filter(source),
            sort={'path': SortOrder.ASC},
            session=tx.session,
            projection_model=PathProjectionSchema,
        )

    async def list_templates(
        self, source: SourceModel, params: ConfigurationBoxListRequestSchema, tx: MongoTransaction
    ) -> PaginatedResponse[TemplateViewSchema]:
        query = {'$and': [self.repo.build_file_set_filter(source), {'meta': {'$ne': None}}, params.query]}
        return await self.get_list_paginated(
            query=query,
            limit=params.limit,
            skip=params.skip,
            sort=self.repo.build_stable_sort(params.sort),
            session=tx.session,
            projection_model=TemplateViewSchema,
        )

    def prepare_template(
        self, data: TemplateCreateRequestSchema | TemplateUpdateRequestSchema
    ) -> tuple[dict[str, Any], bytes]:
        meta = data.meta.model_dump(exclude_unset=True)
        if needs_sls(meta):
            if not data.sls_raw or not data.sls_raw.strip():
                msg = 'sls_raw: state.apply requires a non-empty SLS'
                raise ConfigurationBoxValidationException(msg)
        elif data.sls_raw:
            msg = 'sls_raw: only state.apply accepts SLS content'
            raise ConfigurationBoxValidationException(msg)

        try:
            content = json.dumps(meta, ensure_ascii=False, allow_nan=False).encode()
        except (ValueError, RecursionError):
            msg = 'meta: invalid JSON value'
            raise ConfigurationBoxValidationException(msg) from None
        self.repo.validate_template_meta(meta)
        return meta, content

    async def _ensure_path_available(self, source: SourceModel, path: str, tx: MongoTransaction) -> None:
        await self.repo.ensure_path_available(source, path, tx.session)
        if path.endswith(SLS_SUFFIX):
            new = TemplatePath.from_sls(path)
            candidates = await self.repo.find_state_candidates(source, new.state_name, tx.session)
            for candidate in candidates:
                new.check_state_conflict(TemplatePath.from_sls(candidate.path))

    async def check_template_paths(
        self, source: SourceModel, data: TemplateCreateRequestSchema, tx: MongoTransaction
    ) -> TemplatePath:
        path = TemplatePath.from_name(data.file_name, data.directory)
        await self._ensure_path_available(source, path.description, tx)
        if data.sls_raw:
            await self._ensure_path_available(source, path.sls, tx)
        return path

    async def get_template_files(
        self, source: SourceModel, template_id: PyObjectId, tx: MongoTransaction
    ) -> TemplateFiles[FileModel]:
        description = await self.repo.get_template(source, template_id, tx.session)
        path = TemplatePath.from_description(description.path)
        sls = None
        if needs_sls(description.meta):
            sls = await self.get_by_path(source, path.sls, tx)
        return TemplateFiles(path, description, sls)

    async def get_template_for_update(
        self, source: SourceModel, template_id: PyObjectId, data: TemplateUpdateRequestSchema, tx: MongoTransaction
    ) -> TemplateFiles[FileModel]:
        files = await self.get_template_files(source, template_id, tx)
        if files.sls is None and data.sls_raw:
            await self._ensure_path_available(source, files.path.sls, tx)
        return files

    async def add_template(
        self,
        source: SourceModel,
        files: TemplateFiles[StoredObject],
        meta: dict[str, Any],
        tx: MongoTransaction,
    ) -> PyObjectId:
        template_id = await self.add(
            files.path.description,
            files.description,
            tx,
            source_id=source.id,
            file_set_id=source.file_set_id,
            meta=meta,
        )
        if files.sls:
            await self.add(files.path.sls, files.sls, tx, source_id=source.id, file_set_id=source.file_set_id)
        return template_id

    async def replace_template(
        self,
        current: TemplateFiles[FileModel],
        new: TemplateFiles[StoredObject],
        meta: dict[str, Any],
        tx: MongoTransaction,
    ) -> None:
        description = current.description
        await self.replace(description, new.description, tx, meta)
        if new.sls and current.sls:
            await self.replace(current.sls, new.sls, tx)
        elif new.sls:
            await self.add(
                current.path.sls, new.sls, tx, source_id=description.source_id, file_set_id=description.file_set_id
            )
        elif current.sls:
            await self.remove(current.sls, tx)

    async def remove_template(self, files: TemplateFiles[FileModel], tx: MongoTransaction) -> None:
        await self.remove(files.description, tx)
        if files.sls:
            await self.remove(files.sls, tx)

    @staticmethod
    def validate_attachment_path(path: str) -> None:
        if path in MANIFEST_FILE_ALLOWED_NAMES or path.endswith(DESCRIPTION_SUFFIX):
            msg = f'path: protected file {path}'
            raise ConfigurationBoxValidationException(msg)

    async def _check_sls_owner(self, source: SourceModel, path: str, tx: MongoTransaction) -> None:
        if not path.endswith(SLS_SUFFIX):
            return
        description = TemplatePath.from_sls(path).description
        template = await self.repo.find_by_path(source, description, tx.session)
        if template and needs_sls(template.meta):
            msg = f'path: protected SLS {path}'
            raise ConfigurationBoxValidationException(msg)

    async def find_attachment_for_write(self, source: SourceModel, path: str, tx: MongoTransaction) -> FileModel | None:
        await self._check_sls_owner(source, path, tx)
        existing = await self.repo.find_by_path(source, path, tx.session)
        if existing is None:
            await self._ensure_path_available(source, path, tx)
        return existing

    async def get_attachment_for_delete(self, source: SourceModel, path: str, tx: MongoTransaction) -> FileModel:
        await self._check_sls_owner(source, path, tx)
        return await self.get_by_path(source, path, tx)

    async def save_attachment(
        self, source: SourceModel, path: str, existing: FileModel | None, obj: StoredObject, tx: MongoTransaction
    ) -> None:
        if existing is None:
            await self.add(path, obj, tx, source_id=source.id, file_set_id=source.file_set_id)
        else:
            await self.replace(existing, obj, tx)

    async def add(
        self,
        path: str,
        obj: StoredObject,
        tx: MongoTransaction,
        *,
        source_id: PyObjectId,
        file_set_id: PyObjectId,
        meta: dict[str, Any] | None = None,
    ) -> PyObjectId:
        return await self.repo.insert(
            FileCreateSchema(
                path=path,
                source_id=source_id,
                file_set_id=file_set_id,
                content_id=obj.content_id,
                size=obj.size,
                sha256=obj.sha256,
                meta=meta,
            ),
            tx,
        )

    async def replace(
        self, file: FileModel, obj: StoredObject, tx: MongoTransaction, meta: dict[str, Any] | None = None
    ) -> None:
        await self.repo.replace(
            file,
            FileUpdateSchema(
                content_id=obj.content_id,
                sha256=obj.sha256,
                size=obj.size,
                meta=meta,
            ),
            tx,
        )

    async def remove(self, file: FileModel, tx: MongoTransaction) -> None:
        await self.repo.remove(file, tx)


def get_file_service(repo: Annotated[FileRepository, Depends(get_file_repository)]) -> FileService:
    return FileService(repo)
