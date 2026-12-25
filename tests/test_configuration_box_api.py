from dataclasses import asdict
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pymongo.errors import DuplicateKeyError, OperationFailure
from ruamel.yaml import YAML
from taskiq.exceptions import SendTaskError

from saltbox_core.configuration_boxes.repositories.file import FileRepository
from saltbox_core.configuration_boxes.repositories.revision import RevisionRepository
from saltbox_core.configuration_boxes.repositories.source import SourceRepository
from saltbox_core.configuration_boxes.routers.file import router as file_router
from saltbox_core.configuration_boxes.routers.revision import router as revision_router
from saltbox_core.configuration_boxes.routers.source import router as source_router
from saltbox_core.configuration_boxes.routers.template import router as template_router
from saltbox_core.configuration_boxes.services.file import FileService
from saltbox_core.configuration_boxes.services.revision import RevisionService
from saltbox_core.configuration_boxes.services.source import SourceService
from saltbox_core.configuration_boxes.services.storage import CHUNK_SIZE, ObjectStore, get_object_store
from saltbox_core.configuration_boxes.services.working_copy import get_working_copy_service
from saltbox_core.configuration_boxes.tiq_tasks import create_revision
from saltbox_sdk.db.mongo.config import get_mongo
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.exceptions import SaltBoxBaseException, SaltBoxValidationException
from saltbox_sdk.fastapi_utils.exception_handlers import custom_http_handler

PREFIX = '/configuration-boxes/sources'


@pytest.fixture
def app():
    app = FastAPI()
    app.include_router(revision_router)
    app.include_router(source_router)
    app.include_router(file_router)
    app.include_router(template_router)
    app.add_exception_handler(SaltBoxBaseException, custom_http_handler)
    return app


def test_discovery_contract():
    from saltbox_core.main import app

    spec = app.openapi()
    paths = {path: methods for path, methods in spec['paths'].items() if path.startswith('/configuration-boxes/')}
    operations = [operation for path in paths.values() for operation in path.values()]
    assert len({op['operationId'] for op in operations}) == len(operations) == 20
    assert all(op['x-cache-ttl'] == 0 and op['x-opa-policy'] == 'public' for op in operations)

    files = paths[PREFIX + '/{source_id}/files']
    for method in ('get', 'put', 'delete'):
        parameter = next(p for p in files[method]['parameters'] if p['name'] == 'path')
        assert parameter['schema']['maxLength'] == 512
    uploads = [op for op in operations if op['x-request-body-stream']]
    assert uploads == [files['put']]
    binary_schema = {'type': 'string', 'format': 'binary'}
    assert files['put']['requestBody']['content']['application/octet-stream']['schema'] == binary_schema
    assert files['get']['responses']['200']['content']['application/octet-stream']['schema'] == binary_schema

    for op in operations:
        assert '401' not in op['responses']
        headers = {p['name'].lower() for p in op.get('parameters', []) if p['in'] == 'header' and p['required']}
        if op['operationId'] in {
            'configuration_source_update',
            'configuration_file_put',
            'configuration_file_delete',
            'configuration_template_create',
            'configuration_template_update',
            'configuration_template_delete',
            'configuration_revision_create',
        }:
            assert headers == {'if-match'}
        else:
            assert not headers

    assert not any(path.endswith('/lock') for path in paths)
    assert 'lock' not in spec['components']['schemas']['SourceViewSchema']['properties']
    schemas = spec['components']['schemas']
    assert set(schemas['TemplateResultSchema']['properties']) == {'id', 'version'}
    identity = {'id', 'name', 'path'}
    assert set(schemas['TemplateViewSchema']['properties']) == identity | {'fun', 'title', 'description', 'i18n'}
    assert set(schemas['TemplateViewSchema']['required']) == identity | {'fun'}
    detail_fields = identity | {'version', 'meta', 'sls_content'}
    assert set(schemas['TemplateDetailSchema']['properties']) == detail_fields
    assert set(schemas['TemplateDetailSchema']['required']) == detail_fields
    assert PREFIX + '/{source_id}/templates/{template_id}' in paths
    revisions = PREFIX + '/{source_id}/revisions'
    responses = paths[revisions]['post']['responses']
    assert '200' not in responses and '201' not in responses
    assert (
        responses['202']['content']['application/json']['schema']['$ref'] == '#/components/schemas/TaskiqTaskIdResponse'
    )
    assert set(schemas['RevisionTemplateDetailSchema']['properties']) == detail_fields - {'version'}
    assert set(schemas['RevisionViewSchema']['properties']) == {
        'id',
        'description',
        'created',
        'source_version',
        'checksum',
        'published',
    }
    download = paths[revisions + '/{revision_id}/files']['get']
    assert download['responses']['200']['content']['application/octet-stream']['schema'] == binary_schema


def test_tree_orders_files_and_implicit_directories_by_path(client, mocked_db, mocker):
    source_id = client.post(PREFIX, json={'title': 'Example'}).json()['id']
    source = f'{PREFIX}/{source_id}'
    for version, path in enumerate(('a/b/я.sls', 'root', 'a/b/a.sls', 'a/first')):
        saved = client.put(f'{source}/files', params={'path': path}, headers={'If-Match': str(version)}, content=b'x')
        assert saved.status_code == 200

    find = mocker.spy(FileRepository(mocked_db).collection, 'find')
    tree = client.post(f'{source}/tree').json()
    assert find.call_args.kwargs['sort'] == [('path', 1)]
    assert [entry['path'] for entry in tree] == ['a', 'manifest.yaml', 'root']
    children = tree[0]['children']
    assert [entry['path'] for entry in children] == ['a/b', 'a/first']
    assert [entry['path'] for entry in children[0]['children']] == ['a/b/a.sls', 'a/b/я.sls']
    assert tree[2]['children'] is None


def test_file_and_tree_at_path_limits(client):
    source_id = client.post(PREFIX, json={'title': 'Example'}).json()['id']
    source = f'{PREFIX}/{source_id}'
    prefix = 'a/' * 20
    name = 'end"file'.ljust(512 - len(prefix), 'я')
    path = prefix + name
    saved = client.put(f'{source}/files', params={'path': path}, headers={'If-Match': '0'}, content=b'data')
    assert saved.status_code == 200
    assert client.get(f'{source}/files', params={'path': path}).content == b'data'
    response = client.post(f'{source}/tree')
    assert response.status_code == 200
    assert response.headers['ETag'] == '"1"'
    assert response.headers['Cache-Control'] == 'no-store'
    directory, sibling = response.json()
    assert sibling == {'name': 'manifest.yaml', 'path': 'manifest.yaml', 'children': None}
    for _ in range(20):
        (directory,) = directory['children']
    assert directory == {'name': name, 'path': path, 'children': None}
    deleted = client.delete(f'{source}/files', params={'path': path}, headers={'If-Match': '1'})
    assert deleted.status_code == 200


@pytest.mark.parametrize('path', ['a/' * 21 + 'file', 'я' * 513])
def test_file_api_rejects_paths_over_limits(client, path):
    source_id = client.post(PREFIX, json={'title': 'Example'}).json()['id']
    source = f'{PREFIX}/{source_id}'
    for method in ('GET', 'PUT', 'DELETE'):
        response = client.request(method, f'{source}/files', params={'path': path}, headers={'If-Match': '0'})
        assert response.status_code == 422
        (error,) = response.json()['detail']
        assert error['loc'] == ['query', 'path']
    assert client.get(source).json()['version'] == 0


@pytest.mark.parametrize('char', ['я', '\U00010000'])
def test_template_path_limits_include_directory_and_description_suffix(client, char):
    source_id = client.post(PREFIX, json={'title': 'Example'}).json()['id']
    source = f'{PREFIX}/{source_id}'
    directory = '/'.join(['a'] * 20)
    name = char * (512 - len(directory) - len('/.box.json'))
    body = {'directory': directory, 'file_name': name, 'meta': {'fun': 'test.ping', 'json_schema': {}}}
    headers = {'If-Match': '0'}
    for change in ({'directory': f'{directory}/b', 'file_name': 'demo'}, {'file_name': name + 'x'}):
        response = client.post(f'{source}/templates', headers=headers, json={**body, **change})
        assert response.status_code == 422
        assert 'path' in response.json()['detail']
    assert client.get(source).json()['version'] == 0
    saved = client.post(f'{source}/templates', headers=headers, json=body)
    assert saved.status_code == 201
    template = client.get(f'{source}/templates/{saved.json()["id"]}').json()
    assert template['path'] == f'{directory}/{name}.box.json'
    description = client.get(f'{source}/files', params={'path': template['path']})
    assert description.status_code == 200
    assert description.json() == body['meta']


def test_first_read_error_returns_503_before_streaming(client, mocker, tmp_path):
    source_id = client.post(PREFIX, json={'title': 'Example'}).json()['id']
    stream = AsyncMock()
    stream.__aenter__.return_value = stream
    stream.read.side_effect = OSError(5, 'read failure', str(tmp_path))
    mocker.patch.object(ObjectStore, 'open', return_value=stream)
    response = client.get(f'{PREFIX}/{source_id}/files', params={'path': 'manifest.yaml'})
    assert response.status_code == 503
    assert 'manifest.yaml' in response.json()['detail'] and str(tmp_path) not in response.text
    stream.__aexit__.assert_awaited_once()


def test_source_list_uses_sdk_filters_and_stable_sort(client):
    ids = [client.post(PREFIX, json={'title': title}).json()['id'] for title in ('a', 'a', 'b')]
    params = {
        'query': {'file_set_id': {'$exists': True}, 'title': {'$not': {'$eq': 'missing'}}},
        'sort': {'_id': -1, 'title': 1},
        'skip': 1,
        'limit': 1,
    }
    page = client.post(f'{PREFIX}/list', json=params)
    assert page.status_code == 200
    assert page.json() == {'total': 3, 'data': [{'id': ids[0], 'title': 'a', 'description': None, 'version': 0}]}


def test_lists_default_to_ascending_mongo_id(client, mocked_db, mocker):
    source_id = client.post(PREFIX, json={'title': 'Source'}).json()['id']
    for path, repo in [('', SourceRepository), (f'/{source_id}/templates', FileRepository)]:
        find = mocker.spy(repo(mocked_db).collection, 'find')
        page = client.post(f'{PREFIX}{path}/list', json={})
        assert page.status_code == 200
        assert find.call_args.kwargs['sort'] == [('_id', 1)]


def test_lists_ignore_unknown_top_level_fields(client):
    source_id = client.post(PREFIX, json={'title': 'Source'}).json()['id']
    templates = f'{PREFIX}/{source_id}/templates'
    body = {'file_name': 'demo', 'meta': {'fun': 'test.ping', 'json_schema': {}}}
    assert client.post(templates, json=body, headers={'If-Match': '0'}).status_code == 201
    for url in (f'{PREFIX}/list', f'{templates}/list'):
        page = client.post(url, json={'unknown': 'ignored'})
        assert page.status_code == 200
        assert page.json() == client.post(url, json={}).json()


@pytest.mark.parametrize(
    'params', [{'query': {'$unsupported': 1}}, {'sort': {'title': 2}}, {'skip': -1}, {'limit': -1}]
)
def test_list_rejects_invalid_sdk_parameters(client, params):
    for url in (f'{PREFIX}/list', f'{PREFIX}/{PyObjectId()}/templates/list'):
        assert client.post(url, json=params).status_code == 422


def test_template_list_does_not_report_source_lookup_failure_as_invalid_filter(client, mocker):
    failure = OperationFailure('read failed', 2)
    mocker.patch.object(SourceRepository, 'get_by_id', side_effect=failure)
    with pytest.raises(OperationFailure) as error:
        client.post(f'{PREFIX}/{PyObjectId()}/templates/list', json={})
    assert error.value is failure


def test_list_retries_transient_transaction_error(client, mocked_db, mocker):
    failure = OperationFailure('read failed', 2, details={'errorLabels': ['TransientTransactionError']})
    count = mocker.patch.object(SourceRepository(mocked_db).collection, 'count_documents', side_effect=[failure, 0])
    response = client.post(f'{PREFIX}/list', json={})
    assert response.json() == {'data': [], 'total': 0}
    assert count.await_count == 2


def test_list_preserves_unknown_commit_result_during_read(client, mocked_db, mocker):
    failure = OperationFailure('read failed', 2, details={'errorLabels': ['UnknownTransactionCommitResult']})
    mocker.patch.object(SourceRepository(mocked_db).collection, 'count_documents', side_effect=failure)
    with pytest.raises(OperationFailure) as error:
        client.post(f'{PREFIX}/list', json={})
    assert error.value is failure


def test_sdk_validation_keeps_its_detail(client, mocker):
    mocker.patch.object(SourceRepository, 'count', side_effect=SaltBoxValidationException('Invalid argument'))
    response = client.post(f'{PREFIX}/list', json={})
    assert response.status_code == 422
    assert response.json() == {'detail': 'Invalid argument'}


@pytest.mark.parametrize('repository', [SourceRepository, FileRepository])
@pytest.mark.parametrize('details', [{'keyValue': {'_id': 'internal-id'}}, None])
def test_unrelated_duplicates_do_not_expose_mongo_details(client, mocker, mocked_db, repository, details):
    failure = DuplicateKeyError('private database details', 11000, details)
    mocker.patch.object(repository(mocked_db).collection, 'insert_one', side_effect=failure)
    response = client.post(PREFIX, json={'title': 'Example'})
    assert response.status_code == 400
    assert response.json() == {'detail': 'Duplicate key error.'}


@pytest.mark.parametrize('values', [[], [''], ['*'], ['W/"1"'], ['0, 1'], ['-1'], ['"1'], [str(2**63)], ['1', '2']])
def test_patch_requires_exactly_one_valid_version(app, values):
    copy = AsyncMock()
    app.dependency_overrides[get_working_copy_service] = lambda: copy
    response = TestClient(app).patch(
        f'{PREFIX}/{PyObjectId()}', headers=[('If-Match', value) for value in values], json={'title': 'New'}
    )
    assert response.status_code == 422
    detail = response.json()['detail']
    if values:
        assert 'If-Match' in detail
    else:
        assert detail[0]['loc'] == ['header', 'if-match']
        assert detail[0]['type'] == 'missing'
    copy.update_source.assert_not_awaited()


@pytest.fixture
def client(app, transactional_db, tmp_path):
    app.dependency_overrides[get_mongo] = lambda: transactional_db
    app.dependency_overrides[get_object_store] = lambda: ObjectStore(tmp_path)
    with TestClient(app) as http:
        yield http


def test_source_reads_do_not_require_the_working_copy_service(app, client):
    source_id = client.post(PREFIX, json={'title': 'Initial'}).json()['id']

    def unexpected_dependency():
        pytest.fail('Reading a source must not load the working copy service')

    app.dependency_overrides[get_working_copy_service] = unexpected_dependency
    expected = {'id': source_id, 'title': 'Initial', 'description': None, 'version': 0}
    source = client.get(f'{PREFIX}/{source_id}')
    assert source.json() == expected
    assert source.headers['ETag'] == '"0"'
    assert source.headers['Cache-Control'] == 'no-store'
    page = client.post(f'{PREFIX}/list', json={'query': {'title': 'Initial'}})
    assert page.json() == {'data': [expected], 'total': 1}
    assert page.headers['Cache-Control'] == 'no-store'


async def _seed_manifest(mocked_db, tmp_path, source_id, content):
    obj = await ObjectStore(tmp_path).write_bytes(content, path='manifest.yaml')
    files = mocked_db.db[FileRepository.Meta.collection_name]
    result = files.update_one({'source_id': PyObjectId(source_id), 'path': 'manifest.yaml'}, {'$set': asdict(obj)})
    assert result.matched_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('content', 'reason'),
    [
        (b'private: [', 'invalid YAML'),
        (b'private: 2026-99-99', 'invalid YAML'),
        (b'private: \xff', 'invalid encoding'),
        (b'- private', 'expected a mapping'),
    ],
)
async def test_source_patch_rejects_damaged_manifest(client, mocked_db, tmp_path, content, reason):
    source_id = client.post(PREFIX, json={'title': 'Initial'}).json()['id']
    source = f'{PREFIX}/{source_id}'
    await _seed_manifest(mocked_db, tmp_path, source_id, content)
    before = client.get(source)

    response = client.patch(source, headers={'If-Match': before.headers['ETag']}, json={'title': 'New'})
    assert response.status_code == 503
    assert response.json() == {'detail': f'manifest.yaml: {reason}'}
    current = client.get(source)
    assert current.json() == before.json()
    assert current.headers['ETag'] == before.headers['ETag']
    assert client.get(f'{source}/files?path=manifest.yaml').content == content


@pytest.mark.asyncio
async def test_source_patch_keeps_manifest_in_sync(client, mocked_db, tmp_path):
    yaml = YAML(typ='safe')
    initial = {'title': 'Initial', 'description': 'Original'}
    source_id = client.post(PREFIX, json=initial).json()['id']
    source = f'{PREFIX}/{source_id}'
    manifest = f'{source}/files?path=manifest.yaml'
    assert yaml.load(client.get(manifest).content) == initial

    # Seed an existing manifest with extra keys that the source API cannot set.
    content = b'title: Initial\ndescription: Original\ncustom:\n  name: other\n'
    await _seed_manifest(mocked_db, tmp_path, source_id, content)

    expected = initial.copy()
    for version, changes in enumerate(({'title': 'Renamed'}, {'description': None})):
        saved = client.patch(source, json=changes, headers={'If-Match': str(version)})
        assert saved.status_code == 200
        assert saved.json() == {'version': version + 1}
        expected.update(changes)
        current = client.get(source)
        assert current.json() == {'id': source_id, 'version': version + 1, **expected}
        file = client.get(manifest, headers={'If-Match': current.headers['ETag']})
        assert file.status_code == 200
        assert file.headers['ETag'] == current.headers['ETag']
        assert yaml.load(file.content) == {**expected, 'custom': {'name': 'other'}}


def test_core_uses_source_version_without_editor_identity(client):
    created = client.post(PREFIX, json={'title': 'Initial'})
    assert created.status_code == 201
    source_path = f'{PREFIX}/{created.json()["id"]}'
    version = client.get(source_path).headers['ETag']
    saved = client.patch(source_path, json={'title': 'Changed'}, headers={'If-Match': version})
    assert saved.status_code == 200
    assert saved.json() == {'version': 1}
    stale = client.patch(source_path, json={'title': 'Stale'}, headers={'If-Match': version})
    assert stale.status_code == 412
    assert client.get(source_path).json()['title'] == 'Changed'


def test_not_found_responses_identify_the_missing_resource(client):
    source_id = client.post(PREFIX, json={'title': 'Example'}).json()['id']
    source_path = f'{PREFIX}/{source_id}'
    missing = PyObjectId()
    for url, detail in (
        (f'{PREFIX}/{missing}', 'source_id: source not found'),
        (f'{source_path}/templates/{missing}', 'template_id: template not found'),
        (f'{source_path}/files?path=missing.sls', 'File not found: missing.sls'),
    ):
        response = client.get(url)
        assert response.status_code == 404
        assert response.json() == {'detail': detail}


@pytest.mark.parametrize('values', [['*'], ['"1'], ['0', '1']])
def test_file_read_rejects_malformed_or_repeated_if_match(app, values):
    working_copy_service = AsyncMock()
    app.dependency_overrides[get_working_copy_service] = lambda: working_copy_service
    response = TestClient(app).get(
        f'{PREFIX}/{PyObjectId()}/files', params={'path': 'manifest.yaml'}, headers=[('If-Match', v) for v in values]
    )
    assert response.status_code == 422
    assert 'If-Match' in response.json()['detail']
    working_copy_service.read_file.assert_not_awaited()


@pytest.mark.parametrize(
    'path',
    ['data/example', '2026-12-18', '2026-99-99', '2026-12-18T12:34:56.123Z', '2026-12-0', 'a' * 23, 'b' * 24],
)
def test_file_create_replace_and_delete(client, path):
    source_id = client.post(PREFIX, json={'title': 'Example'}).json()['id']
    url = f'{PREFIX}/{source_id}/files?path={path}'
    etag = '"0"'
    for version, data in enumerate((b'', b'\x00' * CHUNK_SIZE + b'\xffend'), start=1):
        saved = client.put(url, headers={'If-Match': etag}, content=data)
        assert saved.json() == {'version': version}
        etag = f'"{version}"'
        response = client.get(url, headers={'If-Match': etag})
        assert response.status_code == 200
        assert response.content == data
        assert response.headers['Content-Type'] == 'application/octet-stream'
        assert response.headers['Content-Length'] == str(len(data))
        assert response.headers['Cache-Control'] == 'no-store'
        assert response.headers['ETag'] == etag

    assert client.delete(url, headers={'If-Match': etag}).json() == {'version': 3}
    assert client.get(url).status_code == 404
    assert client.delete(url, headers={'If-Match': '"3"'}).status_code == 404


@pytest.mark.parametrize(
    ('first', 'second'),
    [
        ('notes', 'notes/child'),
        ('2026-12-18', '2026-12-18/child'),
        ('2026-99-99', '2026-99-99/sub/child'),
        ('2026-12-1/child', '2026-12-1'),
        ('a' * 23 + '/child', 'a' * 23),
        ('a.b[1]+/child', 'a.b[1]+'),
    ],
)
def test_attachment_cannot_be_a_parent_directory(client, first, second):
    source_id = client.post(PREFIX, json={'title': 'Example'}).json()['id']
    source = f'{PREFIX}/{source_id}'
    url = f'{source}/files'
    saved = client.put(url, params={'path': first}, headers={'If-Match': '0'}, content=b'file')
    assert saved.status_code == 200
    tree = client.post(f'{source}/tree').json()
    conflict = client.put(url, params={'path': second}, headers={'If-Match': '1'}, content=b'child')
    assert conflict.status_code == 409
    current = client.post(f'{source}/tree')
    assert current.headers['ETag'] == '"1"'
    assert current.json() == tree


@pytest.mark.parametrize(
    ('first', 'second'),
    [('axb11/child', 'a.b[1]+'), ('2026-12-18\n', '2026-12-18'), ('2026-12-18-extra', '2026-12-18/child')],
)
def test_similar_paths_are_independent(client, first, second):
    source_id = client.post(PREFIX, json={'title': 'Example'}).json()['id']
    url = f'{PREFIX}/{source_id}/files'
    for version, path in enumerate((first, second)):
        saved = client.put(url, params={'path': path}, headers={'If-Match': str(version)}, content=path.encode())
        assert saved.status_code == 200
    for path in (first, second):
        assert client.get(url, params={'path': path}).content == path.encode()


@pytest.mark.parametrize(
    ('first', 'second'), [('demo/message.sls', 'demo/message/init.sls'), ('demo/message/init.sls', 'demo/message.sls')]
)
@pytest.mark.parametrize('first_paired', [False, True])
@pytest.mark.parametrize('second_paired', [False, True])
def test_sls_state_conflict_preserves_working_copy(client, first, second, first_paired, second_paired):
    source_id = client.post(PREFIX, json={'title': 'Example'}).json()['id']
    source = f'{PREFIX}/{source_id}'

    def save(path, paired, version):
        headers = {'If-Match': str(version)}
        if not paired:
            return client.put(f'{source}/files', params={'path': path}, headers=headers, content=path.encode())
        directory, name = path.removesuffix('.sls').rsplit('/', 1)
        body = {
            'directory': directory,
            'file_name': name,
            'meta': {'fun': 'state.apply', 'json_schema': {}},
            'sls_raw': path,
        }
        return client.post(f'{source}/templates', json=body, headers=headers)

    assert save(first, first_paired, 0).json()['version'] == 1
    before = client.post(f'{source}/tree')
    conflict = save(second, second_paired, 1)
    assert conflict.status_code == 409
    assert first in conflict.json()['detail']
    assert second in conflict.json()['detail']
    current = client.post(f'{source}/tree')
    assert current.headers['ETag'] == before.headers['ETag'] == '"1"'
    assert current.json() == before.json()
    assert client.get(f'{source}/files', params={'path': first}).content == first.encode()


def test_sls_conflict_is_scoped_to_the_source_and_exact_state_name(client):
    first, second = [client.post(PREFIX, json={'title': 'Example'}).json()['id'] for _ in range(2)]

    def upload(source_id, path, version):
        return client.put(
            f'{PREFIX}/{source_id}/files', params={'path': path}, headers={'If-Match': str(version)}, content=b'state'
        )

    assert upload(first, 'a[1]/message.sls', 0).status_code == 200
    assert upload(second, 'a[1]/message/init.sls', 0).status_code == 200
    assert upload(second, 'a[1]/message/init/init.sls', 1).status_code == 200
    assert upload(second, 'a1/message.sls', 2).status_code == 200
    conflict = upload(second, 'a[1].message.sls', 3)
    assert conflict.status_code == 409
    assert 'a[1]/message/init.sls' in conflict.json()['detail']
    assert 'a[1].message.sls' in conflict.json()['detail']


def test_existing_conflict_does_not_block_replacement_or_a_different_state(client, mocked_db):
    source_id = client.post(PREFIX, json={'title': 'Example'}).json()['id']
    files = f'{PREFIX}/{source_id}/files'
    path = 'demo/message/init.sls'
    assert client.put(files, params={'path': path}, headers={'If-Match': '0'}, content=b'first').status_code == 200
    # A working copy saved before state names were checked can contain both spellings.
    collection = mocked_db.db[FileRepository.Meta.collection_name]
    original = collection.find_one({'path': path})
    collection.insert_one({**original, '_id': PyObjectId(), 'path': 'demo.message/init.sls'})

    replaced = client.put(files, params={'path': path}, headers={'If-Match': '1'}, content=b'replaced')
    assert replaced.json() == {'version': 2}
    assert client.get(files, params={'path': path}).content == b'replaced'
    other = client.put(files, params={'path': 'demo/message/init/init.sls'}, headers={'If-Match': '2'}, content=b'new')
    assert other.json() == {'version': 3}


def test_switch_to_state_apply_rejects_a_conflicting_pair_and_allows_retry(client):
    source_id = client.post(PREFIX, json={'title': 'Example'}).json()['id']
    source = f'{PREFIX}/{source_id}'
    attachment = f'{source}/files?path=demo/message/init.sls'
    assert client.put(attachment, content=b'first', headers={'If-Match': '0'}).json() == {'version': 1}
    body = {'directory': 'demo', 'file_name': 'message', 'meta': {'fun': 'test.ping', 'json_schema': {}}}
    created = client.post(f'{source}/templates', json=body, headers={'If-Match': '1'}).json()
    url = f'{source}/templates/{created["id"]}'
    original = client.get(url)
    change = {'meta': {'fun': 'state.apply', 'json_schema': {}}, 'sls_raw': 'new'}
    conflict = client.put(url, json=change, headers={'If-Match': original.headers['ETag']})
    assert conflict.status_code == 409
    assert 'demo/message/init.sls' in conflict.json()['detail']
    assert 'demo/message.sls' in conflict.json()['detail']
    assert client.get(url).json() == original.json()
    assert client.get(f'{source}/files?path=demo/message.sls').status_code == 404
    assert client.get(attachment).content == b'first'

    assert client.put(attachment, content=b'second', headers={'If-Match': '2'}).json() == {'version': 3}
    assert client.get(attachment).content == b'second'
    assert client.delete(attachment, headers={'If-Match': '3'}).json() == {'version': 4}
    assert client.put(url, json=change, headers={'If-Match': '4'}).json() == {'id': created['id'], 'version': 5}
    assert client.get(url).json()['sls_content'] == 'new'


def test_template_page_and_tree_only_show_the_active_file_set(client, mocked_db):
    source_id = client.post(PREFIX, json={'title': 'Example'}).json()['id']
    source = f'{PREFIX}/{source_id}'
    templates = f'{source}/templates'
    meta = {'fun': 'test.ping', 'json_schema': {}}
    for version, name in enumerate(('first', 'second')):
        response = client.post(templates, json={'file_name': name, 'meta': meta}, headers={'If-Match': str(version)})
        assert response.status_code == 201

    collection = mocked_db.db[FileRepository.Meta.collection_name]
    original = collection.find_one({'path': 'first.box.json'})
    for key in ('source_id', 'file_set_id'):
        collection.insert_one({**original, '_id': PyObjectId(), key: PyObjectId(), 'path': f'{key}.box.json'})

    page = client.post(f'{templates}/list', json={'sort': {'path': -1}, 'limit': 1})
    assert page.headers['ETag'] == '"2"'
    assert page.json()['total'] == 2
    assert [item['path'] for item in page.json()['data']] == ['second.box.json']

    query = {'path': {'$ne': 'second.box.json'}, 'content_id': {'$exists': True}}
    page = client.post(f'{templates}/list', json={'query': query, 'sort': {'content_id': 1}})
    assert page.status_code == 200
    assert page.json()['total'] == 1
    assert [item['path'] for item in page.json()['data']] == ['first.box.json']

    tree = client.post(f'{source}/tree')
    assert tree.headers['ETag'] == '"2"'
    assert [item['path'] for item in tree.json()] == ['first.box.json', 'manifest.yaml', 'second.box.json']


def test_template_lifecycle_keeps_id_and_versions_the_pair_once(client):
    source_id = client.post(PREFIX, json={'title': 'Example'}).json()['id']
    templates = f'{PREFIX}/{source_id}/templates'
    create_body = {'directory': 'sub', 'file_name': 'demo', 'meta': {'fun': 'test.ping', 'json_schema': {}}}
    state = {'fun': 'state.apply', 'json_schema': {}}
    created = client.post(templates, json=create_body, headers={'If-Match': '"0"'})
    assert created.status_code == 201
    template_id = created.json()['id']
    assert created.json() == {'id': template_id, 'version': 1}
    url = f'{templates}/{template_id}'
    assert client.get(url).json()['sls_content'] is None

    for version, text in enumerate(('first', '  новая строка\n'), start=1):
        updated = client.put(url, json={'meta': state, 'sls_raw': text}, headers={'If-Match': str(version)})
        assert updated.json() == {'id': template_id, 'version': version + 1}
        detail = client.get(url)
        assert detail.headers['ETag'] == f'"{version + 1}"'
        assert detail.headers['Cache-Control'] == 'no-store'
        assert detail.json() == {
            'id': template_id,
            'version': version + 1,
            'name': 'demo',
            'path': 'sub/demo.box.json',
            'meta': state,
            'sls_content': text,
        }

    assert client.delete(url, headers={'If-Match': '"3"'}).json() == {'version': 4}
    assert client.get(url).status_code == 404
    for path in ('sub/demo.box.json', 'sub/demo.sls'):
        assert client.get(f'{PREFIX}/{source_id}/files', params={'path': path}).status_code == 404

    recreated = client.post(templates, json=create_body, headers={'If-Match': '"4"'})
    assert recreated.status_code == 201
    assert recreated.json()['version'] == 5
    assert recreated.json()['id'] != template_id
    assert client.get(url).status_code == 404


@pytest.mark.parametrize(
    'display_fields',
    [
        {
            'title': {'ru': 'Сообщение', 'en': 'Message'},
            'description': 'Display a message',
            'i18n': {'ru': {'text': 'Текст'}, 'en': {'text': 'Text'}},
        },
        {'title': '', 'description': {}, 'i18n': {}},
    ],
    ids=['translations', 'explicit-empty'],
)
def test_template_list_preserves_display_fields_and_keeps_full_metadata_in_detail(
    client, display_fields, execute_revision
):
    source_id = client.post(PREFIX, json={'title': 'Example'}).json()['id']
    templates = f'{PREFIX}/{source_id}/templates'
    summary = {'fun': 'state.apply', **display_fields}
    meta = {**summary, 'json_schema': {'type': 'object'}, 'ui_schema': {'order': ['text']}, 'custom': [1, 2]}
    body = {'directory': 'demo/message', 'file_name': 'init', 'meta': meta, 'sls_raw': 'message'}
    created = client.post(templates, json=body, headers={'If-Match': '0'}).json()
    identity = {'id': created['id'], 'name': 'init', 'path': 'demo/message/init.box.json'}

    page = client.post(f'{templates}/list', json={'query': {'meta.fun': 'state.apply'}})
    assert page.json() == {'data': [{**identity, **summary}], 'total': 1}
    detail = client.get(f'{templates}/{created["id"]}')
    assert detail.json() == {**identity, 'meta': meta, 'sls_content': 'message', 'version': 1}

    revision = execute_revision(source_id, 1, None)['revision']
    frozen = f'{PREFIX}/{source_id}/revisions/{revision["id"]}/templates'
    listing = client.post(f'{frozen}/list', json={})
    new_id = listing.json()['data'][0]['id']
    assert new_id != created['id']
    assert listing.json() == {'data': [{**identity, **summary, 'id': new_id}], 'total': 1}
    card = client.get(f'{frozen}/{new_id}')
    assert card.json() == {**identity, 'id': new_id, 'meta': meta, 'sls_content': 'message'}
    for response in (listing, card):
        assert response.headers['Cache-Control'] == 'no-store' and 'ETag' not in response.headers


def test_template_update_keeps_files_detail_and_list_in_sync(client):
    source_id = client.post(PREFIX, json={'title': 'Example'}).json()['id']
    source = f'{PREFIX}/{source_id}'
    templates = f'{source}/templates'
    original = {
        'meta': {'fun': 'state.apply', 'json_schema': {}, 'custom': {'tags': ['original']}},
        'sls_raw': 'original\n',
    }
    created = client.post(templates, json={'file_name': 'demo', **original}, headers={'If-Match': '"0"'})
    assert created.status_code == 201
    template_id = created.json()['id']
    url = f'{templates}/{template_id}'

    def assert_template(version, *, meta, sls_raw):
        detail = client.get(url)
        page = client.post(f'{templates}/list', json={})
        description = client.get(f'{source}/files?path=demo.box.json')
        sls = client.get(f'{source}/files?path=demo.sls')
        for response in (detail, page, description, sls):
            assert response.status_code == 200
            assert response.headers['ETag'] == f'"{version}"'
        card = detail.json()
        assert card['version'] == version
        assert card['meta'] == meta
        assert card['sls_content'] == sls_raw
        assert description.json() == meta
        assert sls.content == sls_raw.encode()
        assert page.json() == {
            'data': [{'id': template_id, 'name': 'demo', 'path': 'demo.box.json', 'fun': 'state.apply'}],
            'total': 1,
        }

    headers = {'If-Match': '"1"'}
    meta = {'fun': 'state.apply', 'ui_schema': {'fields': [{'widget': 'custom'}]}, 'defaults': None}
    sls_raw = '  новая строка\n'
    invalid = {'meta': {**meta, 'json_schema': {'type': 'invalid'}}, 'sls_raw': sls_raw}
    rejected = client.put(url, json=invalid, headers=headers)
    assert rejected.status_code == 422
    assert rejected.json()['detail'][0]['loc'] == ['body', 'meta', 'json_schema']
    assert_template(1, **original)

    corrected = {'meta': {**meta, 'json_schema': {'type': 'object'}}, 'sls_raw': sls_raw}
    saved = client.put(url, json=corrected, headers=headers)
    assert saved.status_code == 200
    assert saved.json() == {'id': template_id, 'version': 2}
    assert_template(2, **corrected)


def test_template_creation_checks_version_and_both_paths_before_writing(client, mocker):
    source_id = client.post(PREFIX, json={'title': 'Example'}).json()['id']
    source = f'{PREFIX}/{source_id}'
    files = f'{source}/files'
    attachment = client.put(f'{files}?path=demo.sls', content=b'attachment', headers={'If-Match': '0'})
    assert attachment.json() == {'version': 1}
    write = mocker.spy(ObjectStore, 'write_bytes')
    data = {'file_name': 'demo', 'meta': {'fun': 'state.apply', 'json_schema': {}}, 'sls_raw': 'state'}
    templates = f'{source}/templates'
    stale = client.post(templates, json={**data, 'file_name': 'bad.name'}, headers={'If-Match': '0'})
    assert stale.status_code == 412
    conflict = client.post(templates, json=data, headers={'If-Match': '1'})
    assert conflict.status_code == 409
    assert 'demo.sls' in conflict.json()['detail']
    write.assert_not_awaited()
    assert client.get(source).json()['version'] == 1
    assert client.get(f'{files}?path=demo.box.json').status_code == 404
    assert client.get(f'{files}?path=demo.sls').content == b'attachment'


def test_source_version_is_shared_across_attributes_templates_and_attachments(client):
    created = client.post(PREFIX, json={'title': 'Initial'}).json()
    path = f'{PREFIX}/{created["id"]}'
    assert created['version'] == 0
    assert client.post(f'{PREFIX}/list', json={}).headers['Cache-Control'] == 'no-store'
    templates = f'{path}/templates'
    empty = client.post(f'{templates}/list', json={})
    assert empty.json() == {'data': [], 'total': 0}
    assert empty.headers['ETag'] == '"0"'
    assert empty.headers['Cache-Control'] == 'no-store'

    meta = {'fun': 'state.apply', 'json_schema': {}}
    item = client.post(
        templates, json={'file_name': 'demo', 'meta': meta, 'sls_raw': 'original'}, headers={'If-Match': '0'}
    ).json()
    assert item['version'] == 1
    page = client.post(f'{templates}/list', json={})
    assert page.json() == {
        'data': [{'id': item['id'], 'name': 'demo', 'path': 'demo.box.json', 'fun': 'state.apply'}],
        'total': 1,
    }
    assert page.headers['ETag'] == '"1"'
    url = f'{templates}/{item["id"]}'
    detail = client.get(url)
    assert detail.json()['version'] == 1
    assert detail.headers['ETag'] == '"1"'
    assert detail.headers['Cache-Control'] == 'no-store'
    headers = {'If-Match': detail.headers['ETag']}
    file = f'{path}/files?path=extra'
    assert client.put(file, headers=headers, content=b'data').json() == {'version': 2}

    stale = client.put(url, headers=headers, json={'meta': meta, 'sls_raw': 'lost update'})
    assert stale.status_code == 412
    assert 'If-Match' in stale.json()['detail']
    assert client.delete(url, headers=headers).status_code == 412
    assert client.patch(path, headers=headers, json={'title': 'Outdated'}).status_code == 412
    another = {'file_name': 'next', 'meta': meta, 'sls_raw': 'x'}
    assert client.post(templates, headers=headers, json=another).status_code == 412
    assert client.put(file, headers=headers, content=b'stale').status_code == 412
    assert client.delete(file, headers=headers).status_code == 412
    assert client.get(file, headers=headers).status_code == 412

    source = client.get(path)
    assert source.json() == {'id': created['id'], 'title': 'Initial', 'description': None, 'version': 2}
    assert source.headers['ETag'] == '"2"'
    assert source.headers['Cache-Control'] == 'no-store'
    assert client.get(url).json()['sls_content'] == 'original'
    current = client.get(file)
    assert current.content == b'data'
    assert current.headers['ETag'] == '"2"'
    assert current.headers['Cache-Control'] == 'no-store'
    saved = client.patch(path, headers={'If-Match': current.headers['ETag']}, json={'title': 'Reviewed'})
    assert saved.json() == {'version': 3}
    assert client.get(url).json()['version'] == 3


def test_sources_with_the_same_title_advance_independently(client):
    first, second = [client.post(PREFIX, json={'title': 'Same'}).json()['id'] for _ in range(2)]
    headers = {'If-Match': '"0"'}
    assert client.patch(f'{PREFIX}/{first}', headers=headers, json={'title': 'Changed'}).json() == {'version': 1}
    assert client.get(f'{PREFIX}/{second}').headers['ETag'] == '"0"'
    saved = client.put(f'{PREFIX}/{second}/files?path=extra', headers=headers, content=b'second')
    assert saved.json() == {'version': 1}
    assert client.get(f'{PREFIX}/{first}/files?path=extra').status_code == 404


def test_template_validation_reports_all_missing_fields(client):
    response = client.post(
        f'{PREFIX}/{PyObjectId()}/templates',
        headers={'If-Match': '0'},
        json={'meta': {'json_schema': {}}, 'sls_raw': 'example'},
    )
    assert response.status_code == 422
    errors = response.json()['detail']
    assert {tuple(error['loc']) for error in errors} == {('body', 'file_name'), ('body', 'meta', 'fun')}
    assert all(error['type'] == 'missing' for error in errors)


def test_invalid_schema_reports_the_field_and_reason_before_writing(app):
    working_copy_service = AsyncMock()
    app.dependency_overrides[get_working_copy_service] = lambda: working_copy_service
    client = TestClient(app)
    response = client.post(
        f'{PREFIX}/{PyObjectId()}/templates',
        headers={'If-Match': '0'},
        json={'file_name': 'demo', 'meta': {'fun': 'test.ping', 'json_schema': {'type': 'bad-value'}}},
    )
    assert response.status_code == 422
    (error,) = response.json()['detail']
    assert error['loc'] == ['body', 'meta', 'json_schema']
    assert 'type: invalid JSON Schema' in error['msg']
    working_copy_service.create_template.assert_not_awaited()


@pytest.mark.parametrize('method', ['POST', 'PUT'])
def test_incompatible_metadata_is_rejected_before_writing(client, method, mocker):
    transact = mocker.patch('saltbox_core.configuration_boxes.services.working_copy.transact')
    write = mocker.patch.object(ObjectStore, 'write_bytes')
    url = f'{PREFIX}/{PyObjectId()}/templates'
    body = {'meta': {'fun': 'test.ping', 'json_schema': {'$id': 'private-id', '$ref': '#'}}}
    if method == 'POST':
        body['file_name'] = 'demo'
    else:
        url += f'/{PyObjectId()}'
        body['sls_raw'] = ''
    response = client.request(method, url, json=body, headers={'If-Match': '0'})
    assert response.status_code == 422
    assert 'meta' in response.json()['detail'] and 'BSON' in response.json()['detail']
    assert 'private-id' not in response.text
    transact.assert_not_awaited()
    write.assert_not_awaited()


def test_source_list_finds_title_that_looks_like_an_object_id(client):
    title = '0123456789abcdef01234567'
    source_id = client.post(PREFIX, json={'title': title}).json()['id']
    client.post(PREFIX, json={'title': 'Other'})
    page = client.post(f'{PREFIX}/list', json={'query': {'title': title}}).json()
    assert page['total'] == 1
    assert page['data'][0]['id'] == source_id


def test_list_filters_use_mongo_id(client):
    source_id = client.post(PREFIX, json={'title': 'Source'}).json()['id']
    client.post(PREFIX, json={'title': 'Other'})
    page = client.post(f'{PREFIX}/list', json={'query': {'_id': source_id}}).json()
    assert page['total'] == 1
    assert page['data'][0]['id'] == source_id

    templates = f'{PREFIX}/{source_id}/templates'
    body = {'file_name': 'demo', 'meta': {'fun': 'test.ping', 'json_schema': {}}}
    template_id = client.post(templates, json=body, headers={'If-Match': '0'}).json()['id']
    other = client.post(templates, json={**body, 'file_name': 'other'}, headers={'If-Match': '1'})
    assert other.status_code == 201
    page = client.post(f'{templates}/list', json={'query': {'_id': template_id}}).json()
    assert page['total'] == 1
    assert page['data'][0]['id'] == template_id
    page = client.post(f'{templates}/list', json={'sort': {'_id': -1}, 'skip': 1, 'limit': 1}).json()
    assert page['total'] == 2
    assert [item['id'] for item in page['data']] == [template_id]


@pytest.fixture
def execute_revision(client, transactional_db, tmp_path):
    service = RevisionService(
        RevisionRepository(transactional_db),
        SourceService(SourceRepository(transactional_db)),
        FileService(FileRepository(transactional_db)),
        ObjectStore(tmp_path),
    )

    def execute(source_id, version, description):
        return client.portal.call(create_revision, source_id, version, description, service)

    return execute


def test_revision_submission_and_execution_are_separate(client, execute_revision, mocker):
    send = mocker.patch.object(create_revision, 'kiq', return_value=mocker.Mock(task_id='ticket'))
    source_id = client.post(PREFIX, json={'title': 'Example'}).json()['id']
    source = f'{PREFIX}/{source_id}'
    url = f'{source}/revisions'
    headers = {'If-Match': '"0"'}
    assert client.post(url).status_code == 422
    assert client.post(url, headers={'If-Match': '*'}).status_code == 422
    for invalid in ({'published': False}, {'description': 42}, {'source_version': 0}):
        assert client.post(url, headers=headers, json=invalid).status_code == 422
    send.assert_not_awaited()

    response = client.post(url, headers=headers, json={'description': 'first'})
    assert response.status_code == 202 and response.json() == {'task_id': 'ticket'}
    send.assert_awaited_once_with(source_id, 0, 'first')
    assert client.put(f'{source}/files?path=a', headers=headers, content=b'x').status_code == 200
    assert execute_revision(*send.await_args.args)['status_code'] == 412
    assert client.post(f'{url}/list', json={}).json() == {'data': [], 'total': 0}

    send.side_effect = SendTaskError()
    failed = client.post(url, headers=headers)
    send.assert_awaited_with(source_id, 0, None)
    assert failed.status_code == 503 and 'broker details' not in failed.text and 'task_id' not in failed.json()


def test_revision_patch_list_and_binary_read(client, execute_revision, mocker):
    source_id = client.post(PREFIX, json={'title': 'Example'}).json()['id']
    source = f'{PREFIX}/{source_id}'
    url = f'{source}/revisions'
    binary = b'\xff\x00' * CHUNK_SIZE

    def save(version, content):
        response = client.put(f'{source}/files?path=a', headers={'If-Match': str(version)}, content=content)
        assert response.status_code == 200
        return execute_revision(source_id, version + 1, 'draft')['revision']

    def listing(**params):
        response = client.post(f'{url}/list', json=params)
        assert response.status_code == 200
        assert response.headers['Cache-Control'] == 'no-store' and 'ETag' not in response.headers
        return response.json()

    clock = mocker.patch('saltbox_sdk.db.mongo.repository_base.utc_now')
    clock.return_value = datetime(2026, 12, 24, tzinfo=UTC)
    first = save(0, binary)
    clock.return_value = datetime(2026, 12, 25, tzinfo=UTC)
    second = save(1, b'')
    assert listing() == {'data': [second, first], 'total': 2}
    assert listing(sort={'created': 1}, limit=1) == {'data': [first], 'total': 2}
    assert listing(skip=2) == {'data': [], 'total': 2}
    assert listing(query={'source_id': str(PyObjectId())}) == {'data': [], 'total': 0}
    assert listing(query={'published': True}) == {'data': [], 'total': 0}
    item = f'{url}/{first["id"]}'

    def patch(**changes):
        response = client.patch(item, json=changes)
        assert response.status_code == 200
        first.update(changes)
        assert response.json() == first

    patch(description='')
    patch(published=True)
    assert listing(query={'published': True}) == {'data': [first], 'total': 1}
    update = mocker.patch.object(RevisionRepository, 'patch')
    patch(published=True)
    update.assert_not_awaited()
    mocker.stop(update)
    patch(description=None, published=False)
    for invalid in (
        {},
        {'published': None},
        {'published': 1},
        {'description': None, 'checksum': 'a' * 64},
        {'description': 123, 'published': True},
        {'published': True, 'source_id': source_id},
    ):
        assert client.patch(item, json=invalid).status_code == 422
        assert listing()['data'] == [second, first]
    patch(published=True)
    assert save(2, binary) == first
    assert client.get(source).json()['version'] == 3
    assert client.get(f'{item}/files?path=manifest.yaml').status_code == 404
    tree = client.post(f'{item}/tree')
    assert [entry['path'] for entry in tree.json()] == ['a']
    raw = client.get(f'{item}/files?path=a')
    assert raw.content == binary and int(raw.headers['Content-Length']) == len(binary)
    assert raw.headers['Content-Type'] == 'application/octet-stream'
    assert client.get(f'{url}/{second["id"]}/files?path=a').content == b''
    for response in (tree, raw):
        assert response.headers['Cache-Control'] == 'no-store' and 'ETag' not in response.headers
