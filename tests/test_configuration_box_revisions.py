from asyncio import CancelledError
from datetime import UTC, datetime
from hashlib import sha256

import pytest
import pytest_asyncio
from pymongo.errors import OperationFailure
from taskiq import AckableMessage
from taskiq.receiver import Receiver

from saltbox_core.configuration_boxes.repositories.file import FileRepository
from saltbox_core.configuration_boxes.repositories.revision import RevisionRepository
from saltbox_core.configuration_boxes.repositories.source import SourceRepository
from saltbox_core.configuration_boxes.schemas.source import SourceCreateRequestSchema, SourceUpdateRequestSchema
from saltbox_core.configuration_boxes.schemas.template import TemplateCreateRequestSchema
from saltbox_core.configuration_boxes.services.file import FileService
from saltbox_core.configuration_boxes.services.revision import RevisionService
from saltbox_core.configuration_boxes.services.source import SourceService
from saltbox_core.configuration_boxes.services.storage import ObjectStore
from saltbox_core.configuration_boxes.services.working_copy import WorkingCopyService
from saltbox_core.configuration_boxes.tiq_tasks import create_revision
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.exceptions import DuplicateKeyException

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def services(transactional_db, tmp_path, mocker):
    # The in-memory fixture retains microseconds for ID lookups only. MongoDB stores milliseconds.
    mocker.patch('saltbox_sdk.db.mongo.repository_base.utc_now', return_value=datetime(2026, 12, 24, tzinfo=UTC))
    copies = WorkingCopyService(
        SourceService(SourceRepository(transactional_db)),
        FileService(FileRepository(transactional_db)),
        ObjectStore(tmp_path),
    )
    revisions = RevisionService(RevisionRepository(transactional_db), copies.sources, copies.files, copies.store)
    source = await copies.create_source(SourceCreateRequestSchema(title='Example'))
    return copies, revisions, source.id


async def write(copies, source_id, version, path='a', content=b''):
    async def chunks():
        yield content

    return await copies.write_attachment(source_id, version, path, chunks())


async def test_revision_message_is_acknowledged_before_execution(mocker):
    broker = create_revision.broker
    kick = mocker.patch.object(broker, 'kick')
    await create_revision.kiq(str(PyObjectId()), 1, None)
    message = kick.await_args.args[0]
    ack = mocker.AsyncMock()

    async def interrupt_at_start(**_):
        ack.assert_awaited_once_with()
        raise CancelledError

    receiver = Receiver(broker, max_async_tasks=1)
    mocker.patch.object(receiver, 'run_task', interrupt_at_start)

    with pytest.raises(CancelledError):
        await receiver.callback(AckableMessage(data=message.message, ack=ack))


@pytest.mark.parametrize('reverse', [True, False])
async def test_checksum_is_ordered_by_utf8_path(services, reverse):
    copies, revisions, source = services
    files = [('a', b''), ('я.txt', b'abc')]
    for version, (path, data) in enumerate(reversed(files) if reverse else files):
        await write(copies, source, version, path, data)
    result = await create_revision(str(source), 2, None, service=revisions)
    assert result['status_code'] == 201
    revision = result['revision']
    assert revision['checksum'] == 'ee9dc9b633a919fd419431d21c98b47ab4fb67f10279ad63f125ba3e89458fd5'
    assert revision['description'] is None and revision['published'] is False
    assert revision['source_version'] == 2 and PyObjectId.is_valid(revision['id'])
    assert datetime.fromisoformat(revision['created']).utcoffset().total_seconds() == 0
    assert await create_revision(str(source), 2, 'ignored', service=revisions) == {**result, 'status_code': 200}


async def test_only_root_manifest_is_excluded_and_return_to_old_content_reuses_revision(services):
    copies, revisions, source = services
    await write(copies, source, 0)
    first, created = await revisions.create_revision(source, 1, 'initial')
    assert created and first.checksum == 'e720c786fd7d7ffcf7836e16b8a52548ec4a06a037211aa9ee4f4912fcce817e'
    await copies.update_source(source, 1, SourceUpdateRequestSchema(title='Renamed'))
    assert await revisions.create_revision(source, 2, None) == (first, False)
    await write(copies, source, 2, 'a', b'abc')
    second, created = await revisions.create_revision(source, 3, None)
    assert created and first.checksum != second.checksum
    await write(copies, source, 3)
    assert await revisions.create_revision(source, 4, 'ignored') == (first, False)
    await copies.delete_attachment(source, 4, 'a')
    await write(copies, source, 5, 'demo/manifest.yaml')
    third, created = await revisions.create_revision(source, 6, None)
    assert created and third.checksum == sha256(b'demo/manifest.yaml\x00' + sha256(b'').digest()).hexdigest()
    assert third.checksum != first.checksum
    assert [entry.path for entry in await revisions.get_file_tree(source, third.id)] == ['demo']


@pytest.mark.parametrize('mode', ['empty', 'missing', 'both', 'yml', 'pair', 'conflict'])
async def test_validate_saved_paths_before_writing(services, mode):
    copies, revisions, source = services
    collection = copies.files.repo.collection
    version = 0
    expected = ['manifest.yaml']
    code = 422
    if mode == 'pair':
        request = TemplateCreateRequestSchema(
            file_name='demo', meta={'fun': 'state.apply', 'json_schema': {}}, sls_raw='x'
        )
        await copies.create_template(source, 0, request)
        await collection.delete_one({'path': 'demo.sls'})
        version = 1
        expected = ['demo.box.json', 'demo.sls']
    elif mode != 'empty':
        await write(copies, source, 0, 'demo.sls')
        version = 1
        manifest = await collection.find_one({'path': 'manifest.yaml'})
        if mode == 'missing':
            await collection.delete_one({'_id': manifest['_id']})
        elif mode == 'yml':
            await collection.update_one({'_id': manifest['_id']}, {'$set': {'path': 'manifest.yml'}})
        else:
            path = 'manifest.yml' if mode == 'both' else 'demo/init.sls'
            await collection.insert_one({**manifest, '_id': PyObjectId(), 'path': path})
            if mode == 'conflict':
                code, expected = 409, ['demo.sls', 'demo/init.sls']
        if mode in ('missing', 'both'):
            expected.append('manifest.yml')
    before = await collection.count_documents({})
    result = await create_revision(str(source), version, None, service=revisions)
    if mode == 'yml':
        assert result['status_code'] == 201
        assert await collection.count_documents({}) == before + 1
    else:
        assert result['status_code'] == code
        assert all(path in result['detail'] for path in expected)
        assert not await revisions.repo.collection.count_documents({})
        assert await collection.count_documents({}) == before


@pytest.mark.parametrize(('path', 'missing'), [('a', True), ('a', False), ('manifest.yaml', False)])
async def test_corruption_cannot_be_hidden_by_known_checksum(services, path, missing):
    copies, revisions, source = services
    await write(copies, source, 0, content=b'abc')
    await revisions.create_revision(source, 1, None)
    record = await copies.files.repo.collection.find_one({'path': path})
    obj = copies.store.objects / str(record['content_id'])
    if missing:
        obj.unlink()
    else:
        obj.write_bytes(b'!' * record['size'])
    result = await create_revision(str(source), 1, 'retry', service=revisions)
    assert result['status_code'] == 503
    assert path in result['detail'] and str(obj) not in result['detail']
    assert ('unavailable' if missing else 'checksum') in result['detail']
    assert await revisions.repo.collection.count_documents({}) == 1


async def test_source_checked_before_files_and_deduplication(services, mocker):
    copies, revisions, source = services
    await write(copies, source, 0)
    await revisions.create_revision(source, 1, None)
    read = mocker.spy(revisions.files, 'get_snapshot')
    lookup = mocker.spy(revisions.repo, 'get_or_none')
    assert (await create_revision(str(PyObjectId()), 1, None, service=revisions))['status_code'] == 404
    assert await create_revision(str(source), 0, None, service=revisions) == {
        'status_code': 412,
        'detail': 'If-Match: working copy version has changed',
    }
    read.assert_not_awaited()
    lookup.assert_not_awaited()


@pytest.mark.parametrize('case', ['winner', 'absent', 'other', 'unknown'])
async def test_only_checksum_duplicate_with_visible_winner_is_success(services, mocker, case):
    copies, revisions, source = services
    await write(copies, source, 0)
    winner, _ = await revisions.create_revision(source, 1, 'winner')
    lookup = mocker.patch.object(
        revisions.repo, 'get_or_none', side_effect=[None, None if case == 'absent' else winner]
    )
    key = 'file_set_id' if case == 'other' else 'checksum'
    error = DuplicateKeyException(key_value={'source_id': source, key: 'conflict'})
    if case == 'unknown':
        error = OperationFailure('commit', 2, details={'errorLabels': ['UnknownTransactionCommitResult']})
    mocker.patch.object(revisions.repo, 'insert', side_effect=error)
    if case == 'winner':
        assert await revisions.create_revision(source, 1, 'loser') == (winner, False)
        assert lookup.await_args_list[0].kwargs['session'] is not lookup.await_args_list[1].kwargs['session']
    else:
        with pytest.raises(type(error)) as caught:
            await create_revision(str(source), 1, 'retry', service=revisions)
        assert caught.value is error
        assert lookup.await_count == (2 if case == 'absent' else 1)


async def test_write_retry_keeps_verified_snapshot(services, mocker):
    copies, revisions, source = services
    await write(copies, source, 0)
    capture = mocker.spy(revisions.files, 'get_snapshot')
    verify = mocker.spy(revisions.store, 'verify')
    original = revisions.repo.insert
    calls = 0

    async def insert(data, tx):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise OperationFailure('retry', 112, details={'errorLabels': ['TransientTransactionError']})
        return await original(data, tx)

    mocker.patch.object(revisions.repo, 'insert', insert)
    assert (await revisions.create_revision(source, 1, None))[1]
    assert calls == 2 and capture.await_count == 1 and verify.await_count == 2
