import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from saltbox_core.jobs.routers import jobs_router as jobs
from saltbox_core.jobs.services.job_return_service import JobReturnService
from saltbox_core.minion_collections.routers import extra_data, minion
from saltbox_core.minion_collections.schemas.extra_data_category import ExtraDataCategoryModel
from saltbox_core.minion_collections.schemas.minion import MinionModel
from saltbox_core.pillars import routers as pillars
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


@pytest.mark.parametrize(
    'path',
    [
        '/minions/export',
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
