import os
import stat
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator
from contextlib import aclosing
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import BinaryIO

import anyio

from saltbox_core.config import logger
from saltbox_core.configuration_boxes.exceptions import ConfigurationBoxStorageException
from saltbox_sdk.db.mongo.schemas_base import PyObjectId

CHUNK_SIZE = 256 * 1024


@dataclass(frozen=True)
class StoredObject:
    content_id: PyObjectId
    sha256: str
    size: int


def _sync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class ObjectStore:
    def __init__(self, root: Path = Path('/var/lib/configuration_boxes')) -> None:
        self.objects = root / 'objects'

    def _create(self, content_id: PyObjectId) -> BinaryIO:
        # The volume is shared with sshfs, but only published exports may be read over SSH.
        self.objects.mkdir(mode=0o700, exist_ok=True)
        if self.objects.is_symlink():
            raise ConfigurationBoxStorageException()
        _sync_directory(self.objects.parent)
        return (self.objects / str(content_id)).open('xb')

    async def write(self, chunks: AsyncIterable[bytes], *, path: str) -> StoredObject:
        content_id = PyObjectId()
        digest = sha256()
        size = 0
        try:
            async with anyio.wrap_file(await anyio.to_thread.run_sync(self._create, content_id)) as file:
                async for chunk in chunks:
                    if chunk:
                        await file.write(chunk)
                        digest.update(chunk)
                        size += len(chunk)
                await file.flush()
                await anyio.to_thread.run_sync(os.fsync, file.wrapped.fileno())
            await anyio.to_thread.run_sync(_sync_directory, self.objects)
        except (OSError, ConfigurationBoxStorageException) as exc:
            if isinstance(exc, OSError):
                logger.error('Configuration object write failed (errno=%s)', exc.errno)
            msg = f'Cannot write file: {path}'
            raise ConfigurationBoxStorageException(msg) from None
        return StoredObject(content_id, digest.hexdigest(), size)

    async def write_bytes(self, data: bytes, *, path: str) -> StoredObject:
        async def chunks() -> AsyncIterator[bytes]:
            yield data

        return await self.write(chunks(), path=path)

    def _open(self, content_id: PyObjectId, size: int) -> BinaryIO:
        if self.objects.is_symlink():
            msg = 'File content unavailable'
            raise ConfigurationBoxStorageException(msg)
        fd = os.open(self.objects / str(content_id), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                msg = 'Not a regular file'
                raise ConfigurationBoxStorageException(msg)
            if info.st_size != size:
                msg = 'File size mismatch'
                raise ConfigurationBoxStorageException(msg)
            return os.fdopen(fd, 'rb')
        except BaseException:
            os.close(fd)
            raise

    async def open(self, content_id: PyObjectId, size: int, *, path: str) -> anyio.AsyncFile[bytes]:
        try:
            return anyio.wrap_file(await anyio.to_thread.run_sync(self._open, content_id, size))
        except ConfigurationBoxStorageException as exc:
            msg = f'{exc.detail}: {path}'
            raise ConfigurationBoxStorageException(msg) from None
        except OSError as exc:
            logger.error('Configuration object open failed (errno=%s)', exc.errno)
            msg = f'File content unavailable: {path}'
            raise ConfigurationBoxStorageException(msg) from None

    async def read_chunks(self, content_id: PyObjectId, size: int, *, path: str) -> AsyncGenerator[bytes, None]:
        try:
            async with await self.open(content_id, size, path=path) as file:
                while chunk := await file.read(CHUNK_SIZE):
                    yield chunk
        except OSError as exc:
            logger.error('Configuration object read failed (errno=%s)', exc.errno)
            msg = f'File content unavailable: {path}'
            raise ConfigurationBoxStorageException(msg) from None

    async def verify(self, content_id: PyObjectId, size: int, sha256_hex: str, *, path: str) -> bytes:
        digest = sha256()
        async for chunk in self.read_chunks(content_id, size, path=path):
            digest.update(chunk)
        if digest.hexdigest() != sha256_hex:
            msg = f'File checksum mismatch: {path}'
            raise ConfigurationBoxStorageException(msg)
        return digest.digest()

    async def open_stream(self, content_id: PyObjectId, size: int, *, path: str) -> AsyncGenerator[bytes, None]:
        stream = self.read_chunks(content_id, size, path=path)
        # Surface open and first-read errors before the caller sends response headers.
        first = await anext(stream, b'')

        async def chunks() -> AsyncGenerator[bytes, None]:
            async with aclosing(stream):
                yield first
                async for chunk in stream:
                    yield chunk

        return chunks()

    async def read(self, content_id: PyObjectId, size: int, *, path: str) -> bytes:
        return b''.join([chunk async for chunk in self.read_chunks(content_id, size, path=path)])


def get_object_store() -> ObjectStore:
    return ObjectStore()
