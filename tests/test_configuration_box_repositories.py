import json
from datetime import UTC, datetime

import pytest
from bson import BSON
from pydantic import ValidationError
from pymongo import AsyncMongoClient
from pymongo.errors import DuplicateKeyError, InvalidOperation

from saltbox_core.configuration_boxes.exceptions import (
    ConfigurationBoxValidationException,
    FileNotFoundException,
    FilePathConflictException,
    SourceNotFoundException,
    SourceVersionMismatchException,
    TemplateNotFoundException,
)
from saltbox_core.configuration_boxes.repositories.file import FileRepository
from saltbox_core.configuration_boxes.repositories.revision import RevisionRepository
from saltbox_core.configuration_boxes.repositories.source import SourceRepository
from saltbox_core.configuration_boxes.schemas.file import FileCreateSchema, FileModel, FileSet, FileUpdateSchema
from saltbox_core.configuration_boxes.schemas.revision import RevisionCreateSchema
from saltbox_core.configuration_boxes.schemas.source import (
    SourceCreateSchema,
    SourceModel,
    SourceUpdateRequestSchema,
    SourceUpdateSchema,
    SourceViewSchema,
)
from saltbox_core.configuration_boxes.schemas.template import (
    TemplateCreateRequestSchema,
    TemplateDetailSchema,
    TemplateViewSchema,
)
from saltbox_core.configuration_boxes.services.file import FileService
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.mongo.transaction import MongoTransaction
from saltbox_sdk.exceptions import DuplicateKeyException


@pytest.mark.parametrize(
    'fields',
    [
        {'json_schema': {'$id': 'https://example.org/root.json', '$ref': '#/$defs/opt'}},
        {'ui_schema': {'nested': [{'$id': 'opt', '$ref': '#', '$db': None}]}},
        {'extra': {'$id': 42, '$ref': 'collection'}},
        {'$id': 'root', '$ref': '#'},
    ],
)
def test_rejects_metadata_that_bson_decodes_as_a_reference(fields):
    with pytest.raises(ConfigurationBoxValidationException, match=r'meta.*\$ref.*\$id'):
        FileRepository.validate_template_meta({'fun': 'test.ping', 'json_schema': {}, **fields})


def test_template_metadata_rejects_integer_outside_bson_range():
    meta = {'fun': 'test.ping', 'json_schema': {}}
    with pytest.raises(ConfigurationBoxValidationException, match='meta: invalid BSON value'):
        FileRepository.validate_template_meta({**meta, 'extra': 2**63})


def test_template_metadata_leaves_eight_kib_for_file_fields(monkeypatch):
    meta = {'fun': 'test.ping', 'json_schema': {}, 'title': 'a'}
    limit = len(BSON.encode({'meta': meta})) + 8 * 1024
    monkeypatch.setattr('saltbox_core.configuration_boxes.repositories.file.MAX_BSON_SIZE', limit)

    FileRepository.validate_template_meta(meta)
    with pytest.raises(ConfigurationBoxValidationException, match='meta: exceeds the BSON size limit'):
        FileRepository.validate_template_meta({**meta, 'title': 'ab'})


@pytest.mark.asyncio
async def test_schema_id_and_nested_references_round_trip_through_file_and_page():
    schema = {
        '$id': 'https://example.org/root.json',
        '$defs': {'opt': {'type': 'object'}},
        'properties': {'options': {'$ref': '#/$defs/opt'}},
    }
    meta = {'fun': 'test.ping', 'json_schema': schema, 'ui_schema': {'nested': [{'$ref': 'opt'}, {'$id': 'opt'}]}}
    request = TemplateCreateRequestSchema.model_validate({'file_name': 'demo', 'meta': meta})
    async with AsyncMongoClient(connect=False) as client:
        repo = FileRepository(client.test)
        saved, content = FileService(repo).prepare_template(request)
        now = datetime.now(UTC)
        raw = BSON.encode(
            {
                '_id': PyObjectId(),
                'source_id': PyObjectId(),
                'file_set_id': PyObjectId(),
                'content_id': PyObjectId(),
                'path': 'demo.box.json',
                'created': now,
                'modified': now,
                'size': len(content),
                'sha256': 'c' * 64,
                'meta': saved,
            }
        )
        document = raw.decode(codec_options=repo.collection.codec_options)
        file = FileModel.model_validate(await repo.prepare_object_data(document))
        view = TemplateViewSchema.model_validate(await repo.prepare_object_data(document, TemplateViewSchema))
    detail = TemplateDetailSchema(_id=file.id, version=4, path=file.path, meta=file.meta, sls_content=None)
    assert view.id == detail.id == file.id
    assert view.fun == 'test.ping'
    assert 'meta' not in view.model_dump()
    assert json.loads(detail.model_dump_json())['meta'] == json.loads(content) == meta


@pytest.fixture
def source():
    now = datetime.now(UTC)
    return {
        '_id': PyObjectId(),
        'title': 'Example',
        'description': None,
        'file_set_id': PyObjectId(),
        'version': 4,
        'created': now,
        'modified': now,
    }


def test_source_projection_excludes_internal_and_legacy_fields(source):
    view = SourceViewSchema.model_validate({**source, 'lock': {'owner_id': 'former editor'}})
    assert set(view.model_dump()) == {'id', 'title', 'description', 'version'}


@pytest.mark.asyncio
async def test_get_by_id_distinguishes_missing_source_from_stale_version(mocked_db, mocker, source):
    repo = SourceRepository(mocked_db)
    session = mocker.Mock()
    with pytest.raises(SourceNotFoundException) as error:
        await repo.get_by_id(source['_id'], session, version=0)
    assert error.value.get_extra_fields() == {}
    assert str(source['_id']) not in error.value.detail

    await repo.collection.insert_one(source)
    with pytest.raises(SourceVersionMismatchException):
        await repo.get_by_id(source['_id'], session, version=0)


@pytest.mark.asyncio
async def test_advance_version_matches_snapshot_once_and_updates_attributes(mocked_db, mocker, source):
    repo = SourceRepository(mocked_db)
    await repo.collection.insert_one(source)
    snapshot = SourceModel.model_validate(source)
    tx = MongoTransaction(mocker.Mock(in_transaction=True))
    update = mocker.spy(repo.collection, 'update_one')
    await repo.advance_version(snapshot, tx, SourceUpdateSchema(title='New', description=None))
    update.assert_awaited_once_with(
        {'_id': snapshot.id, 'file_set_id': snapshot.file_set_id, 'version': 4},
        {'$set': {'title': 'New', 'description': None}, '$inc': {'version': 1}, '$currentDate': {'modified': True}},
        session=tx.session,
    )
    with pytest.raises(SourceVersionMismatchException):
        await repo.advance_version(snapshot, tx, SourceUpdateSchema(title='Stale', description='Stale'))
    current = await repo.get_by_id(snapshot.id, tx.session, version=5)
    assert current.title == 'New'
    assert current.description is None


@pytest.mark.asyncio
async def test_advance_version_rejects_replaced_file_set_and_missing_source(mocked_db, mocker, source):
    repo = SourceRepository(mocked_db)
    snapshot = SourceModel.model_validate(source)
    tx = MongoTransaction(mocker.Mock(in_transaction=True))
    with pytest.raises(SourceNotFoundException):
        await repo.advance_version(snapshot, tx)
    await repo.collection.insert_one({**source, 'file_set_id': PyObjectId()})
    with pytest.raises(SourceVersionMismatchException):
        await repo.advance_version(snapshot, tx)
    assert (await repo.get_by_id(snapshot.id, tx.session)).version == 4


def test_patch_distinguishes_null_from_omitted():
    assert SourceUpdateRequestSchema(title='New').model_dump(exclude_unset=True) == {'title': 'New'}
    assert SourceUpdateRequestSchema(description=None).model_dump(exclude_unset=True) == {'description': None}
    for invalid in ({}, {'title': None}, {'title': '  '}, {'version': 2}):
        with pytest.raises(ValidationError):
            SourceUpdateRequestSchema.model_validate(invalid)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('repository', 'data'),
    [
        (
            RevisionRepository,
            RevisionCreateSchema(source_id=PyObjectId(), source_version=0, file_set_id=PyObjectId(), checksum='c' * 64),
        ),
        (SourceRepository, SourceCreateSchema(title='Example', description=None, file_set_id=PyObjectId())),
        (
            FileRepository,
            FileCreateSchema(
                source_id=PyObjectId(),
                file_set_id=PyObjectId(),
                path='manifest.yaml',
                content_id=PyObjectId(),
                sha256='a' * 64,
                size=42,
            ),
        ),
    ],
)
async def test_insert_requires_active_transaction(mocked_db, mocker, repository, data):
    repo = repository(mocked_db)
    insert = mocker.spy(repo.collection, 'insert_one')
    session = mocker.Mock(in_transaction=True)
    tx = MongoTransaction(session)

    inserted_id = await repo.insert(data=data, tx=tx)
    assert isinstance(inserted_id, PyObjectId)
    assert insert.await_args.kwargs['session'] is session

    session.in_transaction = False
    with pytest.raises(InvalidOperation):
        await repo.insert(data=data, tx=tx)
    insert.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize('repository', [SourceRepository, FileRepository, RevisionRepository])
async def test_generic_writes_are_disabled(mocked_db, repository):
    repo = repository(mocked_db)
    for operation in (repo.create, repo.update, repo.delete, repo.bulk_create, repo.bulk_update, repo.delete_many):
        with pytest.raises(TypeError, match='configuration box transaction'):
            await operation({})


@pytest.mark.asyncio
@pytest.mark.parametrize('repository', [SourceRepository, FileRepository, RevisionRepository])
async def test_arbitrary_pipelines_are_disabled(mocked_db, repository):
    repo = repository(mocked_db)
    with pytest.raises(TypeError, match='aggregation'):
        await repo.aggregate([])
    with pytest.raises(TypeError, match='aggregation'):
        await repo.aggregate_paginated([])
    with pytest.raises(TypeError, match='aggregation'):
        async for _ in repo.aggregate_iter([]):
            pytest.fail('A raw pipeline must not return documents')


@pytest.mark.asyncio
async def test_file_insert_only_translates_duplicate_paths(mocked_db, mocker, source):
    repo = FileRepository(mocked_db)
    tx = MongoTransaction(mocker.Mock(in_transaction=True))
    key = {'source_id': source['_id'], 'file_set_id': source['file_set_id'], 'path': 'docs/notes'}
    data = FileCreateSchema(**key, content_id=PyObjectId(), sha256='a' * 64, size=1)
    insert = mocker.patch.object(repo.collection, 'insert_one')
    insert.side_effect = DuplicateKeyError('duplicate', 11000, {'keyValue': key})
    with pytest.raises(FilePathConflictException) as error:
        await repo.insert(data, tx)
    assert error.value.get_extra_fields() == {}
    assert error.value.detail == 'Path conflicts with an existing file or directory: docs/notes'

    for details in ({'keyValue': {'_id': PyObjectId()}}, None):
        insert.side_effect = DuplicateKeyError('duplicate', 11000, details)
        with pytest.raises(DuplicateKeyException):
            await repo.insert(data, tx)


@pytest.mark.asyncio
async def test_missing_file_operations_report_only_the_path(mocked_db, mocker, source):
    repo = FileRepository(mocked_db)
    tx = MongoTransaction(mocker.Mock(in_transaction=True))
    snapshot = SourceModel.model_validate(source)
    update = FileUpdateSchema(content_id=PyObjectId(), sha256='a' * 64, size=1)
    file = FileModel(
        _id=PyObjectId(),
        source_id=snapshot.id,
        file_set_id=snapshot.file_set_id,
        path='docs/notes',
        created=snapshot.created,
        modified=snapshot.modified,
        **update.model_dump(),
    )
    for operation in (
        lambda: repo.get_by_path(FileSet(snapshot.id, snapshot.file_set_id), file.path, tx.session),
        lambda: repo.replace(file, update, tx),
        lambda: repo.remove(file, tx),
    ):
        with pytest.raises(FileNotFoundException) as error:
            await operation()
        assert error.value.detail == 'File not found: docs/notes'
        assert error.value.get_extra_fields() == {}


@pytest.mark.asyncio
async def test_file_lookups_require_source_and_active_set(mocked_db):
    repo = FileRepository(mocked_db)
    now = datetime.now(UTC)
    source = SourceModel(_id=PyObjectId(), title='Example', file_set_id=PyObjectId(), created=now, modified=now)
    file_id = PyObjectId()
    await repo.collection.insert_one(
        {
            '_id': file_id,
            'source_id': source.id,
            'file_set_id': source.file_set_id,
            'path': 'demo.box.json',
            'meta': {'fun': 'test.ping'},
            'size': 42,
            'sha256': 'c' * 64,
            'content_id': PyObjectId(),
            'created': now,
            'modified': now,
        }
    )
    file_set = FileSet(source.id, source.file_set_id)
    assert (await repo.get_template(file_set, file_id, None)).id == file_id
    assert (await repo.find_by_path(file_set, 'demo.box.json', None)).id == file_id
    assert await repo.find_by_path(file_set, 'missing.box.json', None) is None
    with pytest.raises(TypeError, match='file set'):
        await FileService(repo).get(file_id)
    with pytest.raises(TypeError, match='file set'):
        await repo.get_list({'source_id': source.id})
    for field in ('id', 'file_set_id'):
        other = source.model_copy(update={field: PyObjectId()})
        assert await repo.find_by_path(FileSet(other.id, other.file_set_id), 'demo.box.json', None) is None
        with pytest.raises(TemplateNotFoundException):
            await repo.get_template(FileSet(other.id, other.file_set_id), file_id, None)


@pytest.mark.asyncio
async def test_revision_requires_a_source(mocked_db):
    repo = RevisionRepository(mocked_db)
    with pytest.raises(TypeError, match='require a source'):
        await repo.get_list({})
    with pytest.raises(TypeError, match='require a source'):
        await repo.get(PyObjectId())
