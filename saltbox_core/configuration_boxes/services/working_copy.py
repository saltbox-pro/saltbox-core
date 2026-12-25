from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from typing import Annotated

from fastapi import Depends

from saltbox_core.configuration_boxes.exceptions import TemplateNotFoundException
from saltbox_core.configuration_boxes.schemas.common import VersionResultSchema
from saltbox_core.configuration_boxes.schemas.file import FileSet, TreeEntrySchema
from saltbox_core.configuration_boxes.schemas.source import (
    SourceCreateRequestSchema,
    SourceCreateResultSchema,
    SourceCreateSchema,
    SourceModel,
    SourceUpdateRequestSchema,
    SourceUpdateSchema,
)
from saltbox_core.configuration_boxes.schemas.template import (
    TemplateCreateRequestSchema,
    TemplateDetailSchema,
    TemplateResultSchema,
    TemplateUpdateRequestSchema,
    TemplateViewSchema,
)
from saltbox_core.configuration_boxes.services.file import FileService, TemplateFiles, get_file_service
from saltbox_core.configuration_boxes.services.source import SourceService, SourceServiceDependency
from saltbox_core.configuration_boxes.services.storage import ObjectStore, StoredObject, get_object_store
from saltbox_core.configuration_boxes.utils import MANIFEST, TemplatePath, build_tree, serialize_manifest
from saltbox_sdk.db.mongo.schemas_base import MongoQuery, PyObjectId, SortOrder
from saltbox_sdk.db.mongo.transaction import MongoTransaction, transact
from saltbox_sdk.db.schemas_base import PaginatedResponse


@dataclass(frozen=True)
class FileStream:
    version: int
    size: int
    chunks: AsyncIterator[bytes]


class WorkingCopyService:
    def __init__(self, sources: SourceService, files: FileService, store: ObjectStore) -> None:
        self.sources = sources
        self.files = files
        self.store = store

    async def create_source(self, data: SourceCreateRequestSchema) -> SourceCreateResultSchema:
        source = SourceCreateSchema(title=data.title, description=data.description, file_set_id=PyObjectId())
        obj = await self.store.write_bytes(serialize_manifest(source.title, source.description), path=MANIFEST)

        async def insert(tx: MongoTransaction) -> PyObjectId:
            source_id = await self.sources.add(source, tx)
            await self.files.add(MANIFEST, obj, tx, source_id=source_id, file_set_id=source.file_set_id)
            return source_id

        return SourceCreateResultSchema(id=await transact(insert), version=source.version)

    async def _read_in_snapshot[T](
        self,
        source_id: PyObjectId,
        read: Callable[[FileSet, MongoTransaction], Awaitable[T]],
        *,
        version: int | None = None,
    ) -> tuple[SourceModel, T]:
        async def load(tx: MongoTransaction) -> tuple[SourceModel, T]:
            source = await self.sources.get_snapshot(source_id, tx, expected_version=version)
            return source, await read(FileSet(source.id, source.file_set_id), tx)

        return await transact(load)

    async def _save_changes[T](
        self,
        source: SourceModel,
        apply: Callable[[MongoTransaction], Awaitable[T]],
        attributes: SourceUpdateSchema | None = None,
    ) -> T:
        async def commit(tx: MongoTransaction) -> T:
            # A retry must still match the snapshot used to prepare the file changes.
            await self.sources.advance_version(source, tx, attributes)
            return await apply(tx)

        return await transact(commit)

    async def update_source(
        self, source_id: PyObjectId, version: int, changes: SourceUpdateRequestSchema
    ) -> VersionResultSchema:
        source, manifest = await self._read_in_snapshot(
            source_id, lambda file_set, tx: self.files.get_by_path(file_set, MANIFEST, tx), version=version
        )
        values = {'title': source.title, 'description': source.description, **changes.model_dump(exclude_unset=True)}
        attributes = SourceUpdateSchema.model_validate(values)
        previous = await self.store.read(manifest.content_id, manifest.size, path=manifest.path)
        content = serialize_manifest(attributes.title, attributes.description, previous)
        obj = await self.store.write_bytes(content, path=MANIFEST)
        await self._save_changes(source, lambda tx: self.files.replace(manifest, obj, tx), attributes)
        return VersionResultSchema(version=source.version + 1)

    async def list_templates(
        self, source_id: PyObjectId, *, query: MongoQuery, sort: dict[str, SortOrder] | None, skip: int, limit: int
    ) -> tuple[int, PaginatedResponse[TemplateViewSchema]]:
        source, page = await self._read_in_snapshot(
            source_id,
            lambda file_set, tx: self.files.list_templates(
                file_set, tx, query=query, sort=sort, skip=skip, limit=limit
            ),
        )
        return source.version, page

    async def get_template(self, source_id: PyObjectId, template_id: PyObjectId) -> TemplateDetailSchema:
        source, files = await self._read_in_snapshot(
            source_id, lambda file_set, tx: self.files.get_template_files(file_set, template_id, tx)
        )
        description = files.description
        if description.meta is None:
            raise TemplateNotFoundException()
        return TemplateDetailSchema(
            version=source.version,
            _id=description.id,
            path=description.path,
            meta=description.meta,
            sls_content=await files.read_sls(self.store),
        )

    async def _store_template(
        self, path: TemplatePath, content: bytes, sls_raw: str | None
    ) -> TemplateFiles[StoredObject]:
        description = await self.store.write_bytes(content, path=path.description)
        sls = await self.store.write_bytes(sls_raw.encode(), path=path.sls) if sls_raw else None
        return TemplateFiles(path, description, sls)

    async def create_template(
        self, source_id: PyObjectId, version: int, data: TemplateCreateRequestSchema
    ) -> TemplateResultSchema:
        meta, content = self.files.prepare_template(data)
        source, path = await self._read_in_snapshot(
            source_id, lambda file_set, tx: self.files.check_template_paths(file_set, data, tx), version=version
        )
        files = await self._store_template(path, content, data.sls_raw)
        template_id = await self._save_changes(source, lambda tx: self.files.add_template(source, files, meta, tx))
        return TemplateResultSchema(_id=template_id, version=source.version + 1)

    async def update_template(
        self, source_id: PyObjectId, template_id: PyObjectId, version: int, data: TemplateUpdateRequestSchema
    ) -> TemplateResultSchema:
        meta, content = self.files.prepare_template(data)
        source, current = await self._read_in_snapshot(
            source_id,
            lambda file_set, tx: self.files.get_template_for_update(file_set, template_id, data, tx),
            version=version,
        )
        new = await self._store_template(current.path, content, data.sls_raw)
        await self._save_changes(source, lambda tx: self.files.replace_template(current, new, meta, tx))
        return TemplateResultSchema(_id=current.description.id, version=source.version + 1)

    async def delete_template(
        self, source_id: PyObjectId, template_id: PyObjectId, version: int
    ) -> VersionResultSchema:
        source, files = await self._read_in_snapshot(
            source_id, lambda file_set, tx: self.files.get_template_files(file_set, template_id, tx), version=version
        )
        await self._save_changes(source, lambda tx: self.files.remove_template(files, tx))
        return VersionResultSchema(version=source.version + 1)

    async def get_file_tree(self, source_id: PyObjectId) -> tuple[int, list[TreeEntrySchema]]:
        source, paths = await self._read_in_snapshot(source_id, self.files.list_paths)
        return source.version, build_tree(paths)

    async def read_file(self, source_id: PyObjectId, path: str, version: int | None = None) -> FileStream:
        source, file = await self._read_in_snapshot(
            source_id, lambda file_set, tx: self.files.get_by_path(file_set, path, tx), version=version
        )
        chunks = await self.store.open_stream(file.content_id, file.size, path=file.path)
        return FileStream(version=source.version, size=file.size, chunks=chunks)

    async def write_attachment(
        self, source_id: PyObjectId, version: int, path: str, chunks: AsyncIterable[bytes]
    ) -> VersionResultSchema:
        self.files.validate_attachment_path(path)
        source, file = await self._read_in_snapshot(
            source_id, lambda file_set, tx: self.files.find_attachment_for_write(file_set, path, tx), version=version
        )
        obj = await self.store.write(chunks, path=path)
        await self._save_changes(source, lambda tx: self.files.save_attachment(source, path, file, obj, tx))
        return VersionResultSchema(version=source.version + 1)

    async def delete_attachment(self, source_id: PyObjectId, version: int, path: str) -> VersionResultSchema:
        self.files.validate_attachment_path(path)
        source, file = await self._read_in_snapshot(
            source_id, lambda file_set, tx: self.files.get_attachment_for_delete(file_set, path, tx), version=version
        )
        await self._save_changes(source, lambda tx: self.files.remove(file, tx))
        return VersionResultSchema(version=source.version + 1)


def get_working_copy_service(
    sources: SourceServiceDependency,
    files: Annotated[FileService, Depends(get_file_service)],
    store: Annotated[ObjectStore, Depends(get_object_store)],
) -> WorkingCopyService:
    return WorkingCopyService(sources, files, store)


WorkingCopyServiceDependency = Annotated[WorkingCopyService, Depends(get_working_copy_service)]
