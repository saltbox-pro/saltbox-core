from collections.abc import AsyncIterator, Awaitable, Callable
from hashlib import sha256
from typing import Annotated

from fastapi import Depends

from saltbox_core.config import MANIFEST_FILE_ALLOWED_NAMES
from saltbox_core.configuration_boxes.exceptions import ConfigurationBoxValidationException, TemplateNotFoundException
from saltbox_core.configuration_boxes.repositories.revision import RevisionRepository, get_revision_repository
from saltbox_core.configuration_boxes.schemas.file import FileModel, FileSet, TreeEntrySchema
from saltbox_core.configuration_boxes.schemas.revision import (
    RevisionCreateSchema,
    RevisionModel,
    RevisionUpdateSchema,
    RevisionViewSchema,
)
from saltbox_core.configuration_boxes.schemas.template import RevisionTemplateDetailSchema, TemplateViewSchema
from saltbox_core.configuration_boxes.services.file import FileService, get_file_service
from saltbox_core.configuration_boxes.services.source import SourceService, SourceServiceDependency
from saltbox_core.configuration_boxes.services.storage import ObjectStore, get_object_store
from saltbox_core.configuration_boxes.utils import SLS_SUFFIX, TemplatePath, build_tree, needs_sls
from saltbox_sdk.db.mongo.schemas_base import MongoQuery, PyObjectId, SortOrder
from saltbox_sdk.db.mongo.transaction import MongoTransaction, transact
from saltbox_sdk.db.schemas_base import PaginatedResponse
from saltbox_sdk.exceptions import DuplicateKeyException
from saltbox_sdk.serivces.mongo_base_service import MongoBaseService


class RevisionService(MongoBaseService[RevisionRepository, RevisionModel, RevisionCreateSchema, RevisionUpdateSchema]):
    def __init__(
        self, repo: RevisionRepository, sources: SourceService, files: FileService, store: ObjectStore
    ) -> None:
        super().__init__(repo)
        self.sources = sources
        self.files = files
        self.store = store

    @staticmethod
    def _validate_paths(files: list[FileModel]) -> None:
        paths = {file.path for file in files}
        if len(paths.intersection(MANIFEST_FILE_ALLOWED_NAMES)) != 1:
            msg = 'Expected exactly one root manifest: manifest.yaml or manifest.yml'
            raise ConfigurationBoxValidationException(msg)
        if len(paths) == 1:
            msg = f'Expected at least one file besides {files[0].path}'
            raise ConfigurationBoxValidationException(msg)

        states: dict[str, TemplatePath] = {}
        for file in files:
            if needs_sls(file.meta):
                sls = TemplatePath.from_description(file.path).sls
                if sls not in paths:
                    msg = f'Missing SLS for {file.path}: {sls}'
                    raise ConfigurationBoxValidationException(msg)
            if file.path.endswith(SLS_SUFFIX):
                path = TemplatePath.from_sls(file.path)
                if previous := states.get(path.state_name):
                    previous.check_state_conflict(path)
                states[path.state_name] = path

    async def _verify_snapshot(self, files: list[FileModel]) -> str:
        self._validate_paths(files)
        checksum = sha256()
        # The snapshot is ordered by path using MongoDB's default binary collation.
        for file in files:
            digest = await self.store.verify(file.content_id, file.size, file.sha256, path=file.path)
            if file.path not in MANIFEST_FILE_ALLOWED_NAMES:
                checksum.update(file.path.encode())
                checksum.update(b'\x00')
                checksum.update(digest)
        return checksum.hexdigest()

    async def create_revision(
        self, source_id: PyObjectId, expected_version: int, description: str | None
    ) -> tuple[RevisionViewSchema, bool]:
        async def capture(tx: MongoTransaction) -> list[FileModel]:
            source = await self.sources.get_snapshot(source_id, tx, expected_version=expected_version)
            return await self.files.get_snapshot(FileSet(source.id, source.file_set_id), tx)

        snapshot = await transact(capture)
        checksum = await self._verify_snapshot(snapshot)
        files = [file for file in snapshot if file.path not in MANIFEST_FILE_ALLOWED_NAMES]

        async def find(tx: MongoTransaction) -> RevisionViewSchema | None:
            return await self.repo.get_or_none(
                {'source_id': source_id, 'checksum': checksum}, session=tx.session, projection_model=RevisionViewSchema
            )

        async def save(tx: MongoTransaction) -> tuple[RevisionViewSchema, bool]:
            if existing := await find(tx):
                return existing, False

            data = RevisionCreateSchema(
                source_id=source_id,
                source_version=expected_version,
                file_set_id=PyObjectId(),
                checksum=checksum,
                description=description,
            )
            revision_id = await self.repo.insert(data, tx)
            await self.files.copy_snapshot(files, data.file_set_id, tx)
            return await self.repo.get_view(source_id, revision_id, tx.session), True

        try:
            return await transact(save)
        except DuplicateKeyException as exc:
            if exc.key_fields != {'source_id', 'checksum'}:
                raise
            # A competing insert aborted our transaction. Its winner needs a new snapshot.
            winner = await transact(find)
            if winner is None:
                raise
            return winner, False

    async def list_revisions(
        self, source_id: PyObjectId, *, query: MongoQuery, sort: dict[str, SortOrder] | None, skip: int, limit: int
    ) -> PaginatedResponse[RevisionViewSchema]:
        async def load(tx: MongoTransaction) -> PaginatedResponse[RevisionViewSchema]:
            await self.sources.get_snapshot(source_id, tx)
            return await self.get_list_paginated(
                query={'$and': [{'source_id': source_id}, query]},
                sort=self.repo.build_stable_sort(sort or {'created': SortOrder.DESC}),
                skip=skip,
                limit=limit,
                session=tx.session,
                projection_model=RevisionViewSchema,
            )

        return await transact(load)

    async def update_revision(
        self, source_id: PyObjectId, revision_id: PyObjectId, changes: RevisionUpdateSchema
    ) -> RevisionViewSchema:
        fields = changes.model_dump(exclude_unset=True)

        async def apply(tx: MongoTransaction) -> RevisionViewSchema:
            current = await self.repo.get_view(source_id, revision_id, tx.session)
            if all(getattr(current, key) == value for key, value in fields.items()):
                return current
            await self.repo.patch(source_id, revision_id, changes, tx)
            return await self.repo.get_view(source_id, revision_id, tx.session)

        return await transact(apply)

    async def _read_in_snapshot[T](
        self, source_id: PyObjectId, revision_id: PyObjectId, read: Callable[[FileSet, MongoTransaction], Awaitable[T]]
    ) -> T:
        async def load(tx: MongoTransaction) -> T:
            revision = await self.repo.get_by_id(source_id, revision_id, tx.session)
            return await read(FileSet(revision.source_id, revision.file_set_id), tx)

        return await transact(load)

    async def get_file_tree(self, source_id: PyObjectId, revision_id: PyObjectId) -> list[TreeEntrySchema]:
        paths = await self._read_in_snapshot(source_id, revision_id, self.files.list_paths)
        return build_tree(paths)

    async def read_file(
        self, source_id: PyObjectId, revision_id: PyObjectId, path: str
    ) -> tuple[int, AsyncIterator[bytes]]:
        file = await self._read_in_snapshot(
            source_id, revision_id, lambda file_set, tx: self.files.get_by_path(file_set, path, tx)
        )
        return file.size, await self.store.open_stream(file.content_id, file.size, path=file.path)

    async def list_templates(
        self,
        source_id: PyObjectId,
        revision_id: PyObjectId,
        *,
        query: MongoQuery,
        sort: dict[str, SortOrder] | None,
        skip: int,
        limit: int,
    ) -> PaginatedResponse[TemplateViewSchema]:
        return await self._read_in_snapshot(
            source_id,
            revision_id,
            lambda file_set, tx: self.files.list_templates(
                file_set, tx, query=query, sort=sort, skip=skip, limit=limit
            ),
        )

    async def get_template(
        self, source_id: PyObjectId, revision_id: PyObjectId, template_id: PyObjectId
    ) -> RevisionTemplateDetailSchema:
        files = await self._read_in_snapshot(
            source_id, revision_id, lambda file_set, tx: self.files.get_template_files(file_set, template_id, tx)
        )
        description = files.description
        if description.meta is None:
            raise TemplateNotFoundException()
        return RevisionTemplateDetailSchema(
            _id=description.id,
            path=description.path,
            meta=description.meta,
            sls_content=await files.read_sls(self.store),
        )


def get_revision_service(
    repo: Annotated[RevisionRepository, Depends(get_revision_repository)],
    sources: SourceServiceDependency,
    files: Annotated[FileService, Depends(get_file_service)],
    store: Annotated[ObjectStore, Depends(get_object_store)],
) -> RevisionService:
    return RevisionService(repo, sources, files, store)


RevisionServiceDependency = Annotated[RevisionService, Depends(get_revision_service)]
