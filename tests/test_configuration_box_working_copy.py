import pytest
import pytest_asyncio
from bson import BSON
from pymongo.errors import OperationFailure

from saltbox_core.configuration_boxes.exceptions import (
    ConfigurationBoxStorageException,
    ConfigurationBoxValidationException,
    FileNotFoundException,
    FilePathConflictException,
    SourceVersionMismatchException,
)
from saltbox_core.configuration_boxes.repositories.file import FILE_DOCUMENT_RESERVE, FileRepository
from saltbox_core.configuration_boxes.repositories.source import SourceRepository
from saltbox_core.configuration_boxes.schemas.file import DESCRIPTION_SUFFIX, MAX_PATH_LENGTH, FileSet
from saltbox_core.configuration_boxes.schemas.source import SourceCreateRequestSchema
from saltbox_core.configuration_boxes.schemas.template import TemplateCreateRequestSchema, TemplateUpdateRequestSchema
from saltbox_core.configuration_boxes.services.file import FileService
from saltbox_core.configuration_boxes.services.source import SourceService
from saltbox_core.configuration_boxes.services.storage import ObjectStore
from saltbox_core.configuration_boxes.services.working_copy import WorkingCopyService
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.mongo.transaction import transact

STATE = {'fun': 'state.apply', 'json_schema': {}}
PLAIN = {'fun': 'test.ping', 'json_schema': {}}


@pytest.fixture
def source_repo(transactional_db):
    return SourceRepository(transactional_db)


@pytest.fixture
def file_repo(transactional_db):
    return FileRepository(transactional_db)


@pytest_asyncio.fixture
async def working_copy(source_repo, file_repo, tmp_path):
    service = WorkingCopyService(SourceService(source_repo), FileService(file_repo), ObjectStore(tmp_path))
    created = await service.create_source(SourceCreateRequestSchema(title='Example'))
    return service, await source_repo.get_by_id(created.id, None)


@pytest.mark.asyncio
async def test_longest_template_path_fits_bson_reserve(working_copy, file_repo):
    service, source = working_copy
    # Each character before the mandatory suffix takes four bytes in UTF-8.
    name = '\U00010000' * (MAX_PATH_LENGTH - len(DESCRIPTION_SUFFIX))
    request = TemplateCreateRequestSchema.model_validate({'file_name': name, 'meta': PLAIN})
    created = await service.create_template(source.id, 0, request)

    document = await file_repo.collection.find_one({'_id': created.id})
    assert document['path'] == name + DESCRIPTION_SUFFIX
    overhead = len(BSON.encode(document)) - len(BSON.encode({'meta': document['meta']}))
    assert overhead <= FILE_DOCUMENT_RESERVE


@pytest.mark.asyncio
async def test_file_and_source_are_read_in_the_same_session(working_copy, source_repo, file_repo, mocker):
    service, source = working_copy
    read_source = mocker.spy(source_repo.collection, 'find')
    read_file = mocker.spy(file_repo.collection, 'find')

    stream = await service.read_file(source.id, 'manifest.yaml', version=0)
    content = b''.join([chunk async for chunk in stream.chunks])

    assert len(content) == stream.size
    session = read_source.call_args.kwargs['session']
    assert read_file.call_args.kwargs['session'] is session
    assert session.has_ended


@pytest.mark.asyncio
async def test_missing_attachment_identifies_the_path_before_writing(working_copy, source_repo):
    service, source = working_copy
    with pytest.raises(FileNotFoundException, match=r'missing\.txt'):
        await service.delete_attachment(source.id, 0, 'missing.txt')
    assert (await source_repo.get_by_id(source.id, None)).version == 0


@pytest.mark.asyncio
async def test_concurrent_delete_during_upload_is_a_version_mismatch(working_copy, source_repo, file_repo):
    service, source = working_copy

    async def content():
        yield b'original'

    await service.write_attachment(source.id, 0, 'attachment', content())

    async def interrupted():
        yield b'first'
        await service.delete_attachment(source.id, 1, 'attachment')
        yield b'second'

    with pytest.raises(SourceVersionMismatchException):
        await service.write_attachment(source.id, 1, 'attachment', interrupted())
    assert await file_repo.find_by_path(FileSet(source.id, source.file_set_id), 'attachment', None) is None
    assert (await source_repo.get_by_id(source.id, None)).version == 2


def create_request():
    return TemplateCreateRequestSchema.model_validate(
        {'directory': 'sub', 'file_name': 'demo', 'meta': STATE, 'sls_raw': 'original'}
    )


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['manifest.yaml', 'manifest.yml', 'sub/demo.box.json', 'sub/demo.sls'])
async def test_protected_files_are_rejected_before_upload(working_copy, source_repo, path):
    service, source = working_copy
    await service.create_template(source.id, 0, create_request())

    async def unused():
        pytest.fail('A protected file must be rejected before consuming the upload')
        yield b''

    with pytest.raises(ConfigurationBoxValidationException, match='protected'):
        await service.write_attachment(source.id, 1, path, unused())
    assert (await source_repo.get_by_id(source.id, None)).version == 1


@pytest.mark.asyncio
async def test_edit_keeps_id_and_removes_only_owned_sls(working_copy, file_repo, mocker):
    service, source = working_copy
    created = await service.create_template(source.id, 0, create_request())
    item = created.id
    for name in ('manifest.yaml', 'manifest.yml', 'sub/demo.box.json', 'sub/demo.sls'):
        with pytest.raises(ConfigurationBoxValidationException):
            await service.delete_attachment(source.id, 1, name)

    change = TemplateUpdateRequestSchema.model_validate({'meta': PLAIN, 'sls_raw': ''})
    updated = await service.update_template(source.id, item, 1, change)
    assert updated.id == item
    assert (
        await file_repo.get_template(FileSet(source.id, source.file_set_id), item, None)
    ).path == 'sub/demo.box.json'
    assert await file_repo.find_by_path(FileSet(source.id, source.file_set_id), 'sub/demo.sls', None) is None

    async def content():
        yield b'auxiliary'

    await service.write_attachment(source.id, 2, 'sub/demo.sls', content())
    change = TemplateUpdateRequestSchema.model_validate({'meta': STATE, 'sls_raw': 'new'})
    read = mocker.spy(file_repo, 'get_template')
    check = mocker.spy(file_repo, 'ensure_path_available')
    with pytest.raises(FilePathConflictException):
        await service.update_template(source.id, item, 3, change)
    snapshot, _, session = read.await_args.args
    check.assert_awaited_once_with(snapshot, 'sub/demo.sls', session)
    await service.delete_template(source.id, item, 3)
    auxiliary = await file_repo.find_by_path(FileSet(source.id, source.file_set_id), 'sub/demo.sls', None)
    assert await service.store.read(auxiliary.content_id, auxiliary.size, path=auxiliary.path) == b'auxiliary'


@pytest.mark.asyncio
async def test_template_retry_reuses_both_stored_objects(working_copy, source_repo, file_repo, mocker):
    service, source = working_copy
    # Let PyMongo retry the second insert failure without committing writes to mongomock.
    failure = OperationFailure('insert failed', 112, details={'errorLabels': ['TransientTransactionError']})
    advance = mocker.patch.object(source_repo, 'advance_version')
    template_id = PyObjectId()
    insert = mocker.patch.object(file_repo, 'insert', side_effect=[PyObjectId(), failure, template_id, PyObjectId()])
    write = mocker.spy(service.store, 'write_bytes')

    result = await service.create_template(source.id, 0, create_request())

    assert result.id == template_id
    assert write.await_count == 2
    first, retry = [call.args[1] for call in advance.await_args_list]
    assert first is not retry
    assert [call.args[1] for call in insert.await_args_list] == [first, first, retry, retry]
    files = [call.args[0] for call in insert.await_args_list]
    assert [file.path for file in files[:2]] == ['sub/demo.box.json', 'sub/demo.sls']
    assert files[:2] == files[2:]


@pytest.mark.asyncio
async def test_failure_writing_pair_does_not_publish_description(working_copy, source_repo, file_repo, monkeypatch):
    service, source = working_copy
    created = await service.create_template(source.id, 0, create_request())
    item = created.id
    previous = await file_repo.get_template(FileSet(source.id, source.file_set_id), item, None)
    sls = await file_repo.find_by_path(FileSet(source.id, source.file_set_id), 'sub/demo.sls', None)
    create = service.store._create
    calls = 0

    def fail_second(content_id):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise OSError
        return create(content_id)

    monkeypatch.setattr(service.store, '_create', fail_second)
    change = TemplateUpdateRequestSchema.model_validate({'meta': {**STATE, 'title': 'Updated'}, 'sls_raw': 'new'})
    with pytest.raises(ConfigurationBoxStorageException, match=r'sub/demo\.sls'):
        await service.update_template(source.id, item, 1, change)
    assert await file_repo.get_template(FileSet(source.id, source.file_set_id), item, None) == previous
    assert await file_repo.find_by_path(FileSet(source.id, source.file_set_id), 'sub/demo.sls', None) == sls
    assert (await source_repo.get_by_id(source.id, None)).version == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['sub', 'sub/demo.sls/file', 'sub/demo.box.json/child'])
async def test_attachment_cannot_conflict_with_other_paths(working_copy, path):
    service, source = working_copy
    await service.create_template(source.id, 0, create_request())

    async def unused():
        pytest.fail('must reject path before upload')
        yield b''

    with pytest.raises(FilePathConflictException):
        await service.write_attachment(source.id, 1, path, unused())


@pytest.mark.asyncio
async def test_template_and_unrelated_upload_compete_for_one_source_version(working_copy, source_repo, file_repo):
    service, source = working_copy

    async def content():
        yield b'first'
        await service.create_template(source.id, 0, create_request())
        yield b'last'

    with pytest.raises(SourceVersionMismatchException):
        await service.write_attachment(source.id, 0, 'unrelated', content())
    assert await file_repo.find_by_path(FileSet(source.id, source.file_set_id), 'unrelated', None) is None
    assert (await source_repo.get_by_id(source.id, None)).version == 1

    async def stale():
        pytest.fail('A stale request should fail before consuming the upload')
        yield b''

    with pytest.raises(SourceVersionMismatchException):
        await service.write_attachment(source.id, 0, 'other', stale())

    async def retry():
        yield b'reviewed'

    await service.write_attachment(source.id, 1, 'unrelated', retry())
    assert (await source_repo.get_by_id(source.id, None)).version == 2


@pytest.mark.asyncio
async def test_shared_paths_are_isolated_by_file_set(working_copy, file_repo):
    service, source = working_copy
    request = TemplateCreateRequestSchema(file_name='demo', meta=STATE, sls_raw='original')
    created = await service.create_template(source.id, 0, request)
    other = FileSet(source.id, PyObjectId())
    for path in ('demo.box.json', 'demo.sls'):
        doc = await file_repo.collection.find_one({'path': path})
        doc.update(_id=PyObjectId(), file_set_id=other.file_set_id)
        await file_repo.collection.insert_one(doc)
    await service.update_template(source.id, created.id, 1, TemplateUpdateRequestSchema(meta=STATE, sls_raw='changed'))

    async def read(tx):
        page = await service.files.list_templates(other, tx, query={}, sort=None, skip=0, limit=1)
        assert page.total == len(page.data) == 1
        assert page.data[0].id != created.id
        empty = await service.files.list_templates(
            other, tx, query={'file_set_id': source.file_set_id}, sort=None, skip=0, limit=1
        )
        assert empty.total == 0 and not empty.data
        return await service.files.get_template_files(other, page.data[0].id, tx)

    pair = await transact(read)
    assert pair.description.file_set_id == pair.sls.file_set_id == other.file_set_id
    assert await service.store.read(pair.sls.content_id, pair.sls.size, path=pair.sls.path) == b'original'
    assert (await service.get_template(source.id, created.id)).sls_content == 'changed'
