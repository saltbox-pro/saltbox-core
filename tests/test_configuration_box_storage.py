import os
import stat
from hashlib import sha256

import pytest

from saltbox_core.configuration_boxes.exceptions import ConfigurationBoxStorageException
from saltbox_core.configuration_boxes.services.storage import CHUNK_SIZE, ObjectStore
from saltbox_sdk.db.mongo.schemas_base import PyObjectId


@pytest.mark.asyncio
async def test_object_directory_is_private_to_core(tmp_path):
    store = ObjectStore(tmp_path)
    await store.write_bytes(b'draft', path='template.sls')
    assert stat.S_IMODE(store.objects.stat().st_mode) == 0o700


@pytest.mark.asyncio
@pytest.mark.parametrize('chunks', [[], [b''], [b'\x00\xff', b'', b'tail']])
async def test_objects_are_immutable(tmp_path, chunks):
    store = ObjectStore(tmp_path)

    async def stream():
        for chunk in chunks:
            yield chunk

    first = await store.write(stream(), path='file')
    second = await store.write_bytes(b'changed', path='file')
    data = b''.join(chunks)
    assert first.content_id != second.content_id
    assert first.size == len(data)
    assert first.sha256 == sha256(data).hexdigest()
    assert await store.read(first.content_id, first.size, path='file') == data
    assert await store.read(second.content_id, second.size, path='file') == b'changed'


@pytest.mark.asyncio
async def test_open_stream_prefetches_one_chunk_and_closes_on_early_exit(tmp_path, mocker):
    store = ObjectStore(tmp_path)
    obj = await store.write_bytes(b'a' * CHUNK_SIZE + b'tail', path='file')
    file = await store.open(obj.content_id, obj.size, path='file')
    mocker.patch.object(store, 'open', return_value=file)
    read = mocker.spy(file, 'read')

    stream = await store.open_stream(obj.content_id, obj.size, path='file')
    read.assert_awaited_once_with(CHUNK_SIZE)
    assert await anext(stream) == b'a' * CHUNK_SIZE
    await stream.aclose()
    read.assert_awaited_once()
    assert file.closed


@pytest.mark.asyncio
async def test_interrupted_upload_does_not_return_a_reference(tmp_path):
    async def stream():
        yield b'partial'
        raise OSError

    with pytest.raises(ConfigurationBoxStorageException):
        await ObjectStore(tmp_path).write(stream(), path='file')


@pytest.mark.asyncio
@pytest.mark.parametrize('fail_at', [1, 2, 3])
async def test_sync_failure_does_not_return_a_reference(tmp_path, monkeypatch, fail_at):
    calls = 0

    def fsync(fd):
        nonlocal calls
        calls += 1
        if calls == fail_at:
            raise OSError

    monkeypatch.setattr(os, 'fsync', fsync)
    with pytest.raises(ConfigurationBoxStorageException, match=r'sub/test\.sls'):
        await ObjectStore(tmp_path).write_bytes(b'data', path='sub/test.sls')


@pytest.mark.asyncio
async def test_truncated_object_reports_size_mismatch(tmp_path):
    store = ObjectStore(tmp_path)
    ref = await store.write_bytes(b'data', path='sub/test.sls')
    (store.objects / str(ref.content_id)).write_bytes(b'd')
    with pytest.raises(ConfigurationBoxStorageException) as error:
        await store.read(ref.content_id, ref.size, path='sub/test.sls')
    assert error.value.detail == 'File size mismatch: sub/test.sls'


@pytest.mark.asyncio
async def test_directory_in_place_of_object_reports_wrong_type(tmp_path):
    store = ObjectStore(tmp_path)
    content_id = PyObjectId()
    (store.objects / str(content_id)).mkdir(parents=True)
    with pytest.raises(ConfigurationBoxStorageException) as error:
        await store.read(content_id, 0, path='sub/test.sls')
    assert error.value.detail == 'Not a regular file: sub/test.sls'


@pytest.mark.asyncio
async def test_missing_or_symlink_object_is_unavailable(tmp_path):
    store = ObjectStore(tmp_path)
    ref = await store.write_bytes(b'data', path='file')
    other = PyObjectId()
    with pytest.raises(ConfigurationBoxStorageException) as error:
        await store.read(other, ref.size, path='sub/test.sls')
    assert error.value.detail == 'File content unavailable: sub/test.sls'
    (store.objects / str(other)).symlink_to(store.objects / str(ref.content_id))
    with pytest.raises(ConfigurationBoxStorageException) as error:
        await store.read(other, ref.size, path='sub/test.sls')
    assert error.value.detail == 'File content unavailable: sub/test.sls'


@pytest.mark.asyncio
async def test_write_failure_does_not_expose_paths(tmp_path, monkeypatch, mocker):
    log = mocker.patch('saltbox_core.config.logger.error')

    def fail(_):
        raise OSError(28, 'Full disk', str(tmp_path))

    store = ObjectStore(tmp_path)
    monkeypatch.setattr(store, '_create', fail)
    with pytest.raises(ConfigurationBoxStorageException) as error:
        await store.write_bytes(b'data', path='sub/demo.sls')
    assert str(tmp_path) not in str(error.value)
    assert 'sub/demo.sls' in error.value.detail
    log.assert_called_once()
    assert 28 in log.call_args.args
    assert str(tmp_path) not in str(log.call_args)
