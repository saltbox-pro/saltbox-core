import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from saltbox_core.jobs.routers import jobs_router as jobs
from saltbox_core.jobs.services.job_return_service import JobReturnService
from saltbox_core.minion_collections.repositories.extra_data_category import ExtraDataCategoryRepository
from saltbox_core.minion_collections.routers import extra_data, minion
from saltbox_core.minion_collections.schemas.extra_data_category import ExtraDataCategoryModel
from saltbox_core.minion_collections.schemas.minion import MinionModel
from saltbox_core.pillars import routers as pillars
from saltbox_core.pillars.repository import PillarRepository
from saltbox_core.utilities import audit
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.fastapi_utils.middlewares import AuditContextMiddleware
from saltbox_sdk.utilities.helpers import utc_now


@pytest.mark.parametrize(
    ('action', 'severity'),
    [
        ('collection.create', 'low'),
        ('minion.update', 'low'),
        ('job.create', 'medium'),
        ('policy.update', 'medium'),
        ('task.export', 'medium'),
        ('master.configuration.update', 'high'),
        ('salt_key.accept', 'high'),
        ('minion.delete', 'high'),
        ('minion.bulk_delete', 'critical'),
        ('salt_key.accept_all', 'critical'),
        ('salt_key.reject_all', 'critical'),
        ('salt_key.delete_all', 'critical'),
    ],
)
@pytest.mark.asyncio
async def test_publish_severity(mocker, action, severity):
    mocker.patch.object(audit.broker, 'connect')
    publish = mocker.patch.object(audit.publisher, 'publish')
    await audit.publish_action(action, audit.AuditResourceType.UNKNOWN, '/test')
    assert publish.await_args.args[0].severity == severity


@pytest.fixture
def api(mocker):
    app = FastAPI()
    app.add_middleware(AuditContextMiddleware, service='core')
    for module in (jobs, minion, extra_data, pillars):
        app.include_router(module.router)
    app.dependency_overrides[jobs.get_opa_query] = lambda: {'owner': 'operator'}
    publish = mocker.patch.object(audit, 'publish')
    with TestClient(app, headers={'X-User-Id': 'operator', 'X-User-Email': 'user@example.org'}) as client:
        yield client, publish


@pytest.mark.parametrize(('minions', 'updated', 'ttl'), [([], [], None), (['m1', 'm2'], ['m1'], 0), (['m2'], [], 10)])
def test_job_set_ttl(api, mocker, minions, updated, ttl):
    client, publish = api
    service = mocker.AsyncMock()
    service.set_ttl.return_value = jobs.JobSetTtlResponse(minions=updated, waiting_expires_at_dt=utc_now())
    client.app.dependency_overrides[jobs.get_job_service] = lambda: service
    job_id = str(PyObjectId())
    assert client.post('/jobs/set-ttl', json={'job_id': job_id, 'minions': minions, 'ttl': ttl}).status_code == 200
    if minions and not updated:
        publish.assert_not_awaited()
        return
    event = publish.await_args.args[0]
    assert (event.action, event.resource_id, event.subject_id) == ('job.set_ttl', job_id, 'operator')
    assert event.details['minions'] == updated
    assert event.details['ttl'] == ttl


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('functions', 'expected'),
    [([], None), (['test.ping', 'test.ping'], 'test.ping'), (['test.ping', 'test.version'], None)],
)
async def test_job_export_name(mocker, functions, expected):
    service = mocker.Mock()
    service.get_list = mocker.AsyncMock(return_value=[mocker.Mock(fun=fun) for fun in functions])
    service.repo.format_data.return_value = []
    result = await JobReturnService.get_data_list(service, query={})
    assert result.fun == expected
    assert 'fun' not in result.model_dump()


def test_job_export(api, mocker):
    client, publish = api
    service = mocker.AsyncMock()
    service.get_data_list.return_value = mocker.Mock(columns=['value'], data=[{'value': 'test'}], fun='test.ping')
    client.app.dependency_overrides[jobs.get_job_return_service] = lambda: service
    query = {'minion_id': 'm1'}
    assert client.post('/jobs/returns/csv', json={'query': query}).status_code == 200
    event = publish.await_args.args[0]
    assert (event.action, event.category) == ('job.export', 'data_access')
    assert event.details == {'query': query, 'row_count': 1, 'fun': 'test.ping'}


@pytest.mark.parametrize(('target', 'secret'), [('task', False), ('task', True), ('task_tpl', False)])
def test_pillar_audit(api, mocker, mocked_db, target, secret):
    client, publish = api
    crypto = mocker.Mock()
    crypto.encrypt_if_needed.side_effect = lambda data: data.value
    crypto.is_encrypted.return_value = secret
    service = pillars.PillarService(PillarRepository(mocked_db), mocker.Mock(), mocker.Mock(), crypto)
    client.app.dependency_overrides[pillars.get_pillar_service] = lambda: service
    metadata = {'name': 'region', 'tgt_type': target, 'tgt_id': str(PyObjectId()), 'is_secret': secret}
    response = client.post('/pillars', json={**metadata, 'value': 'north'})
    assert response.status_code == 200
    pid = response.json()['id']
    if not secret:
        assert client.put(f'/pillars/{pid}', json={'value': 'south'}).status_code == 200
    assert client.delete(f'/pillars/{pid}').status_code == 204
    if target == 'task_tpl':
        publish.assert_not_awaited()
        return
    events = [call.args[0] for call in publish.await_args_list]
    expected = ['pillar.create', 'pillar.delete'] if secret else ['pillar.create', 'pillar.update', 'pillar.delete']
    assert [event.action for event in events] == expected
    assert all(event.details == metadata and event.resource_id == pid for event in events)


@pytest.fixture
def category_api(api, mocker, mocked_db):
    client, publish = api
    service = extra_data.ExtraDataCategoryService(
        ExtraDataCategoryRepository(mocked_db), extra_data_service=mocker.AsyncMock()
    )
    client.app.dependency_overrides[extra_data.get_extra_data_category_service] = lambda: service
    return client, publish, service


def test_extra_data_category_and_fields(category_api):
    client, publish, _ = category_api
    url = '/extra-data/categories/manual/notes'
    assert client.post('/extra-data/categories', json={'name': 'notes', 'type': 'static'}).status_code == 200
    assert client.patch(url, json={'icon': 'note'}).status_code == 200
    assert client.post(f'{url}/fields', json={'name': 'text', 'type': 'str'}).status_code == 200
    assert client.post(f'{url}/fields/order', json={'field_names': ['text']}).status_code == 200
    assert client.delete(f'{url}/fields/text').status_code == 200
    assert client.delete(url).status_code == 204
    events = [call.args[0] for call in publish.await_args_list]
    assert [event.action for event in events] == [
        'extra_data.category.create',
        'extra_data.category.update',
        'extra_data.field.create',
        'extra_data.field.order',
        'extra_data.field.delete',
        'extra_data.category.delete',
    ]
    assert all(event.resource_path == url and event.subject_id == 'operator' for event in events)
    assert events[1].details == {'icon': 'note'}
    assert events[3].details == {'field_names': ['text']}


def test_category_create_is_audited_before_readback(category_api, mocker):
    client, publish, service = category_api
    mocker.patch.object(service, 'get', side_effect=TimeoutError)
    with pytest.raises(TimeoutError):
        client.post('/extra-data/categories', json={'name': 'notes', 'type': 'static'})
    publish.assert_awaited_once()
    assert publish.await_args.args[0].action == 'extra_data.category.create'


@pytest.fixture
def data_api(api, mocker):
    client, publish = api
    categories = mocker.AsyncMock()
    categories.get_by_id_or_source_and_name.return_value = ExtraDataCategoryModel(
        _id=PyObjectId(), source='manual', name='notes', type='static', created=utc_now(), modified=utc_now()
    )
    collections = mocker.AsyncMock()
    collections.get_by_slug.return_value = collections.get_by_id_or_slug.return_value = mocker.Mock(
        slug='root', full_query={}
    )
    items = mocker.AsyncMock()
    minions = mocker.AsyncMock()
    client.app.dependency_overrides[extra_data.get_collection_service] = lambda: collections
    client.app.dependency_overrides[extra_data.get_extra_data_category_service] = lambda: categories
    client.app.dependency_overrides[extra_data.get_extra_data_service] = lambda: items
    client.app.dependency_overrides[minion.get_minion_service] = lambda: minions
    client.app.dependency_overrides[minion.get_master_service] = lambda: mocker.AsyncMock()
    return client, publish, items, minions


def test_extra_data_items(data_api):
    client, publish, items, _ = data_api
    mid, iid = str(PyObjectId()), str(PyObjectId())
    ref = {'category_source': 'manual', 'category_name': 'notes'}
    row = {'_id': iid, 'minion_id': mid, 'updated_at': utc_now(), 'is_system': False, 'data': {'text': 'example'}}
    items.add_items.return_value = [row]
    items.update_item.return_value = row
    url = '/extra-data/items'
    assert (
        client.post(url, json={**ref, 'minion_ids': [mid, str(PyObjectId())], 'data': row['data']}).status_code == 200
    )
    params = {**ref, 'minion_id': mid}
    assert client.put(f'{url}/{iid}', json={**params, 'data': row['data']}).status_code == 200
    assert client.delete(f'{url}/{iid}', params=params).status_code == 204
    create, update, delete = [call.args[0] for call in publish.await_args_list]
    assert [create.action, update.action, delete.action] == [
        'extra_data.item.create',
        'extra_data.item.update',
        'extra_data.item.delete',
    ]
    assert create.details['minion_ids'] == [mid]
    assert create.details['item_ids'] == [iid]
    assert create.resource_id == update.resource_id == delete.resource_id == iid
    assert delete.details == params


def test_extra_data_import(data_api):
    client, publish, items, _ = data_api
    items.import_items.return_value = extra_data.ExtraDataImportResponseSchema(
        minions_count=1, created_minions_count=0, items_count=2, skipped_rows=[3]
    )
    data = {'category_source': 'manual', 'category_name': 'notes', 'collection_slug': 'root', 'mode': 'append'}
    response = client.post('/extra-data/items/import', data=data, files={'file': ('notes.csv', b'example')})
    assert response.status_code == 200
    event = publish.await_args.args[0]
    assert event.action == 'extra_data.import'
    assert event.details['items_count'] == 2
    assert event.details['skipped_rows_count'] == 1
    assert 'example' not in event.model_dump_json()


@pytest.mark.parametrize(
    'path',
    [
        '/minions/export',
        '/extra-data/items/by-minion/export',
        '/extra-data/items/by-collection/export',
        '/extra-data/items/export',
    ],
)
def test_streaming_export(data_api, mocker, path):
    client, publish, items, minions = data_api

    async def rows(*args, **kwargs):
        yield {}

    minions.get_export_columns.return_value = ['minion_id']
    minions.get_in_collection.return_value = mocker.Mock(minion_id='m1', master='master')
    minions.iter_export_rows = items.iter_minion_items = items.iter_grouped_items = rows
    body = {'collection_slug': 'root'}
    if path.startswith('/extra-data'):
        body['category_id'] = str(PyObjectId())
    if 'by-minion' in path:
        body['minion_id'] = str(PyObjectId())
    assert client.post(path, json=body).status_code == 200
    event = publish.await_args.args[0]
    assert (event.resource_path, event.category) == (path, 'data_access')
    assert event.details == {**body, 'stage': 'requested'}


def test_minion_update(data_api):
    client, publish, _, minions = data_api
    mid = PyObjectId()

    def update_never_active(mid, collection, data):
        data['modified'] = utc_now()

    minions.update_never_active.side_effect = update_never_active
    minions.get.return_value = MinionModel(
        _id=mid, minion_id='renamed', master='master', grains={}, created=utc_now(), modified=utc_now()
    )
    url = f'/minions/{mid}?collection_slug=root'
    assert client.patch(url, json={}).status_code == 200
    publish.assert_not_awaited()
    assert client.patch(url, json={'minion_id': 'renamed'}).status_code == 200
    event = publish.await_args.args[0]
    assert (event.action, event.resource_id) == ('minion.update', str(mid))
    assert event.details == {'collection_slug': 'root', 'minion_id': 'renamed'}
    publish.reset_mock()
    minions.update_never_active.side_effect = ValueError
    with pytest.raises(ValueError):
        client.patch(url, json={'minion_id': 'other'})
    publish.assert_not_awaited()


def test_publish_timeout_does_not_repeat_delete(data_api):
    client, publish, items, _ = data_api
    publish.side_effect = TimeoutError
    params = {'category_source': 'manual', 'category_name': 'notes', 'minion_id': str(PyObjectId())}
    assert client.delete(f'/extra-data/items/{PyObjectId()}', params=params).status_code == 204
    items.delete_item.assert_awaited_once()
    publish.assert_awaited_once()
