import re
from typing import Annotated, Any, ClassVar, override

from bson import BSON
from bson.errors import BSONError
from bson.regex import Regex
from fastapi import Depends
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.common import MAX_BSON_SIZE
from pymongo.operations import _IndexKeyHint

from saltbox_core.configuration_boxes.exceptions import (
    ConfigurationBoxValidationException,
    FileNotFoundException,
    FilePathConflictException,
    TemplateNotFoundException,
)
from saltbox_core.configuration_boxes.repositories.base import ConfigurationBoxRepository
from saltbox_core.configuration_boxes.schemas.file import (
    FileCreateSchema,
    FileModel,
    FileSet,
    FileUpdateSchema,
    PathProjectionSchema,
)
from saltbox_sdk.db.mongo.config import get_mongo
from saltbox_sdk.db.mongo.repository_base import BaseMongoRepository
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.mongo.transaction import MongoTransaction
from saltbox_sdk.exceptions import DuplicateKeyException, ObjectNotFoundException

FILE_PATH_FIELDS = ('source_id', 'file_set_id', 'path')
FILE_DOCUMENT_RESERVE = 8 * 1024  # Bytes for the UTF-8 path and other fields outside meta.


class FileRepository(ConfigurationBoxRepository[FileModel, FileCreateSchema]):
    class Meta(ConfigurationBoxRepository.Meta):
        collection_name = 'configuration_box_files'
        collection_index_to_keys: ClassVar[dict[str, _IndexKeyHint]] = {
            'source_set_path': [(field, 1) for field in FILE_PATH_FIELDS]
        }
        collection_index_options: ClassVar[dict[str, dict[str, Any]]] = {'source_set_path': {'unique': True}}

    @override
    async def __prepare_query__(self, query: PyObjectId | dict[str, Any] | None) -> dict[str, Any]:
        prepared = await super().__prepare_query__(query)
        for clause in (prepared, *prepared.get('$and', [])):
            if isinstance(clause.get('source_id'), PyObjectId) and isinstance(clause.get('file_set_id'), PyObjectId):
                return prepared
        msg = 'File queries require a source and its file set'
        raise TypeError(msg)

    @staticmethod
    def build_file_set_filter(file_set: FileSet) -> dict[str, PyObjectId]:
        return {'source_id': file_set.source_id, 'file_set_id': file_set.file_set_id}

    @staticmethod
    def build_file_filter(file: FileModel) -> dict[str, PyObjectId]:
        return {'_id': file.id, 'source_id': file.source_id, 'file_set_id': file.file_set_id}

    @staticmethod
    def validate_template_meta(meta: dict[str, Any]) -> None:
        try:
            # PyMongo recognizes DBRefs only in embedded documents, including meta itself.
            encoded = BSON.encode({'meta': meta})
            if len(encoded) > MAX_BSON_SIZE - FILE_DOCUMENT_RESERVE:
                msg = 'meta: exceeds the BSON size limit'
                raise ConfigurationBoxValidationException(msg)
            restored = encoded.decode()['meta']
        except (BSONError, OverflowError, ValueError, RecursionError):
            msg = 'meta: invalid BSON value'
            raise ConfigurationBoxValidationException(msg) from None
        if restored != meta:
            msg = 'meta: BSON cannot preserve an object with both $ref and $id'
            raise ConfigurationBoxValidationException(msg)

    @staticmethod
    def _exact_path(path: str) -> str | Regex[str]:
        # SBX-1120: the SDK parses date-like strings even inside $in. Keep other paths as index point lookups.
        if re.match(r'\d{4}-\d{2}-\d{2}(?:[T ]|$)', path):
            # Unlike $, this also distinguishes a filename ending in a newline.
            return Regex(rf'^{re.escape(path)}(?![\s\S])')
        return path

    async def find_by_path(self, file_set: FileSet, path: str, session: AsyncClientSession) -> FileModel | None:
        query = {**self.build_file_set_filter(file_set), 'path': {'$in': [self._exact_path(path)]}}
        return await self.get_or_none(query, session=session)

    async def get_by_path(self, file_set: FileSet, path: str, session: AsyncClientSession) -> FileModel:
        file = await self.find_by_path(file_set, path, session)
        if file is None:
            raise FileNotFoundException(path)
        return file

    async def get_template(self, file_set: FileSet, template_id: PyObjectId, session: AsyncClientSession) -> FileModel:
        query = {'$and': [self.build_file_set_filter(file_set), {'_id': template_id, 'meta': {'$ne': None}}]}
        template = await self.get_or_none(query, session=session)
        if template is None:
            raise TemplateNotFoundException()
        return template

    async def ensure_path_available(self, file_set: FileSet, path: str, session: AsyncClientSession) -> None:
        ancestors = [self._exact_path(path[:i]) for i, char in enumerate(path) if char == '/']
        descendants = Regex(f'^{re.escape(path)}/')
        query = {
            **self.build_file_set_filter(file_set),
            'path': {'$in': [*ancestors, self._exact_path(path), descendants]},
        }
        if await self.exists(query, session=session):
            raise FilePathConflictException(path)

    async def find_state_candidates(
        self, file_set: FileSet, state_name: str, session: AsyncClientSession
    ) -> list[PathProjectionSchema]:
        # A dot in a state name may come from a directory separator or a literal dot.
        stem = '[./]'.join(re.escape(part) for part in state_name.split('.'))
        query = {**self.build_file_set_filter(file_set), 'path': Regex(rf'^{stem}(?:/init)?\.sls(?![\s\S])')}
        return await self.get_list(query, session=session, projection_model=PathProjectionSchema)

    @override
    async def insert(self, data: FileCreateSchema, tx: MongoTransaction) -> PyObjectId:
        try:
            return await super().insert(data, tx)
        except DuplicateKeyException as exc:
            if exc.key_fields == set(FILE_PATH_FIELDS):
                raise FilePathConflictException(data.path) from None
            raise DuplicateKeyException() from None

    async def insert_snapshot(self, files: list[FileCreateSchema], tx: MongoTransaction) -> None:
        await BaseMongoRepository.bulk_create(self, files, session=tx.session)

    async def replace(self, file: FileModel, data: FileUpdateSchema, tx: MongoTransaction) -> None:
        try:
            await BaseMongoRepository.update(
                self, self.build_file_filter(file), data, exclude_unset=False, session=tx.session
            )
        except ObjectNotFoundException:
            raise FileNotFoundException(file.path) from None

    async def remove(self, file: FileModel, tx: MongoTransaction) -> None:
        try:
            await BaseMongoRepository.delete(self, self.build_file_filter(file), session=tx.session)
        except ObjectNotFoundException:
            raise FileNotFoundException(file.path) from None


def get_file_repository(db: Annotated[AsyncDatabase[Any], Depends(get_mongo)]) -> FileRepository:
    return FileRepository(db)
