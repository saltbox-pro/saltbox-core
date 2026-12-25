import asyncio
import os
from urllib.parse import quote_plus
from uuid import uuid4

import pytest
import pytest_asyncio
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from pymongo import AsyncMongoClient

from saltbox_core.configuration_boxes.repositories.file import FileRepository
from saltbox_core.configuration_boxes.repositories.revision import RevisionRepository
from saltbox_core.configuration_boxes.repositories.source import SourceRepository
from saltbox_core.configuration_boxes.routers.revision import router
from saltbox_core.configuration_boxes.schemas.revision import RevisionUpdateSchema
from saltbox_core.configuration_boxes.schemas.source import SourceCreateRequestSchema, SourceUpdateRequestSchema
from saltbox_core.configuration_boxes.schemas.template import TemplateCreateRequestSchema, TemplateUpdateRequestSchema
from saltbox_core.configuration_boxes.services.file import FileService
from saltbox_core.configuration_boxes.services.revision import RevisionService, get_revision_service
from saltbox_core.configuration_boxes.services.source import SourceService
from saltbox_core.configuration_boxes.services.storage import ObjectStore
from saltbox_core.configuration_boxes.services.working_copy import WorkingCopyService
from saltbox_sdk.exceptions import SaltBoxBaseException
from saltbox_sdk.fastapi_utils.exception_handlers import custom_http_handler

pytestmark = pytest.mark.asyncio
META = {'fun': 'state.apply', 'json_schema': {'type': 'object'}, 'custom': {'items': [1, 2]}}


@pytest_asyncio.fixture
async def database(mocker):
    socket = os.getenv('TEST_MONGO_SOCKET')
    if not socket:
        pytest.skip('Requires an isolated MongoDB replica set socket')
    async with AsyncMongoClient('mongodb://' + quote_plus(socket), directConnection=True) as client:
        mocker.patch('saltbox_sdk.db.mongo.transaction._get_mongo_client', return_value=client)
        db = client[f'test_revisions_{uuid4().hex}']
        try:
            yield db
        finally:
            await client.drop_database(db.name)


@pytest.fixture
def copies(database, tmp_path):
    return WorkingCopyService(
        SourceService(SourceRepository(database)), FileService(FileRepository(database)), ObjectStore(tmp_path)
    )


@pytest.fixture
def revisions(database, copies):
    return RevisionService(RevisionRepository(database), copies.sources, copies.files, copies.store)


async def initialize(database):
    for repo in (SourceRepository(database), FileRepository(database), RevisionRepository(database)):
        await repo.create_collection()


async def seed(copies):
    source = await copies.create_source(SourceCreateRequestSchema(title='Initial'))
    request = TemplateCreateRequestSchema(file_name='demo', meta=META, sls_raw='original')
    template = await copies.create_template(source.id, 0, request)
    return source.id, template.id


@pytest_asyncio.fixture
async def example(database, copies):
    await initialize(database)
    return await seed(copies)


@pytest.mark.parametrize('upgrade', [False, True])
async def test_initialize_twice_keeps_existing_documents_and_builds_indexes(database, copies, revisions, upgrade):
    if upgrade:
        await copies.sources.repo.create_collection()
        await copies.files.repo.create_collection()
        source, template = await seed(copies)
        before = await copies.files.repo.collection.find().to_list()
    for _ in range(2):
        await initialize(database)
        indexes = await revisions.repo.collection.index_information()
        assert {k: (v['key'], v.get('unique', False)) for k, v in indexes.items() if k != '_id_'} == {
            'source_checksum': ([('source_id', 1), ('checksum', 1)], True),
            'source_set': ([('source_id', 1), ('file_set_id', 1)], True),
            'source_published_created': ([('source_id', 1), ('published', 1), ('created', -1), ('_id', 1)], False),
        }
        if upgrade:
            assert await copies.files.repo.collection.find().to_list() == before
            assert (await copies.get_template(source, template)).sls_content == 'original'


@pytest.mark.parametrize('abort', [False, True])
async def test_snapshot_survives_edits_and_is_visible_only_after_commit(example, copies, revisions, mocker, abort):
    source, template = example
    collection = copies.files.repo.collection
    captured = await collection.find({'path': {'$ne': 'manifest.yaml'}}).sort('path').to_list()
    original_verify = revisions._verify_snapshot
    original_insert = copies.files.repo.insert_snapshot

    async def verify(files):
        await copies.update_template(
            source,
            template,
            1,
            TemplateUpdateRequestSchema(
                meta={'fun': 'state.apply', 'json_schema': {'type': 'string'}}, sls_raw='changed'
            ),
        )
        await copies.update_source(source, 2, SourceUpdateRequestSchema(title='Edited'))
        return await original_verify(files)

    async def insert(files, tx):
        await original_insert(files, tx)
        assert await collection.count_documents({}, session=tx.session) == 5
        assert await collection.count_documents({}) == 3
        assert await revisions.repo.collection.count_documents({}) == 0
        if abort:
            raise RuntimeError('abort before commit')

    mocker.patch.object(revisions, '_verify_snapshot', verify)
    mocker.patch.object(copies.files.repo, 'insert_snapshot', insert)
    if abort:
        with pytest.raises(RuntimeError, match='abort before commit'):
            await revisions.create_revision(source, 1, None)
        assert await collection.count_documents({}) == 3
        assert await revisions.repo.collection.count_documents({}) == 0
        return

    revision, created = await revisions.create_revision(source, 1, None)
    assert created and revision.source_version == 1
    doc = await revisions.repo.collection.find_one({'_id': revision.id})
    assert doc['file_set_id'] != captured[0]['file_set_id']
    frozen = await collection.find({'file_set_id': doc['file_set_id']}).sort('path').to_list()
    assert len(frozen) == len(captured) == 2
    for old, new in zip(captured, frozen, strict=True):
        assert old['_id'] != new['_id']
        for field in ('source_id', 'path', 'content_id', 'sha256', 'size', 'meta'):
            assert new[field] == old[field]
    assert len(list(copies.store.objects.iterdir())) == 6
    await copies.delete_template(source, template, 3)
    detail = await revisions.get_template(source, revision.id, frozen[0]['_id'])
    assert detail.meta == META and detail.sls_content == 'original'


async def test_two_writers_commit_exactly_one_snapshot(example, revisions, mocker):
    source, _ = example
    barrier = asyncio.Barrier(2)
    sessions = set()
    original = revisions.repo.insert

    async def insert(data, tx):
        if tx.session not in sessions:
            sessions.add(tx.session)
            await asyncio.wait_for(barrier.wait(), timeout=10)
        return await original(data, tx)

    mocker.patch.object(revisions.repo, 'insert', insert)
    results = await asyncio.gather(*(revisions.create_revision(source, 1, name) for name in ('one', 'two')))
    assert len(sessions) == 2
    (first, made_first), (second, made_second) = results
    assert made_first != made_second and first == second
    assert first.description == ('one' if made_first else 'two')
    assert await revisions.repo.collection.count_documents({}) == 1
    assert await revisions.files.repo.collection.count_documents({}) == 5


async def test_patch_and_read_require_source_and_template_ownership(example, copies, revisions):
    source, template = example
    other = await copies.create_source(SourceCreateRequestSchema(title='Other'))
    first, _ = await revisions.create_revision(source, 1, 'draft')
    await copies.update_template(source, template, 1, TemplateUpdateRequestSchema(meta=META, sls_raw='different'))
    second, _ = await revisions.create_revision(source, 2, 'other')
    app = FastAPI()
    app.include_router(router)
    app.add_exception_handler(SaltBoxBaseException, custom_http_handler)
    app.dependency_overrides[get_revision_service] = lambda: revisions
    before = await revisions.repo.collection.find_one({'_id': first.id})
    prefix = '/configuration-boxes/sources'
    wrong = f'{prefix}/{other.id}/revisions/{first.id}'
    url = f'{prefix}/{source}/revisions'
    async with AsyncClient(transport=ASGITransport(app=app), base_url='http://test') as client:
        assert (await client.post(f'{wrong}/tree')).status_code == 404
        assert (await client.get(f'{wrong}/files?path=demo.sls')).status_code == 404
        assert (await client.patch(wrong, json={'published': True})).status_code == 404
        page = await client.post(f'{url}/{second.id}/templates/list', json={})
        for foreign in (page.json()['data'][0]['id'], template):
            assert (await client.get(f'{url}/{first.id}/templates/{foreign}')).status_code == 404
    assert await revisions.repo.collection.find_one({'_id': first.id}) == before


async def test_concurrent_patch_and_independent_publication(example, copies, revisions):
    source, template = example
    first, _ = await revisions.create_revision(source, 1, None)
    await copies.update_template(source, template, 1, TemplateUpdateRequestSchema(meta=META, sls_raw='new'))
    second, _ = await revisions.create_revision(source, 2, None)

    async def patch(revision, **fields):
        return await revisions.update_revision(source, revision.id, RevisionUpdateSchema(**fields))

    await asyncio.gather(patch(first, description='edited'), patch(first, published=True))
    current = await revisions.repo.collection.find_one({'_id': first.id})
    assert current['description'] == 'edited' and current['published'] is True
    await patch(first, description='edited', published=True)
    assert await revisions.repo.collection.find_one({'_id': first.id}) == current
    await asyncio.gather(patch(first, published=False), patch(second, published=True))
    page = await revisions.list_revisions(source, query={'published': True}, sort=None, skip=0, limit=1)
    assert page.total == 1 and page.data[0].id == second.id
    assert (await copies.sources.get_source(source)).version == 2
