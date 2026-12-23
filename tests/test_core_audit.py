import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from saltbox_core.jobs.routers import jobs_router as jobs
from saltbox_core.jobs.services.job_return_service import JobReturnService
from saltbox_core.minion_collections.routers import extra_data, minion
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
