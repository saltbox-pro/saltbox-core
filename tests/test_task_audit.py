from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from saltbox_core.tasks.routers import policy, task
from saltbox_core.utilities import audit
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.fastapi_utils.middlewares import AuditContextMiddleware
from saltbox_sdk.utilities.helpers import utc_now


@pytest.fixture(
    params=[
        ('task', '/tasks', task.router, task.get_task_service, task.get_task_minion_service, task.TaskModel),
        (
            'policy',
            '/policies',
            policy.router,
            policy.get_policy_service,
            policy.get_policy_minion_service,
            policy.PolicyModel,
        ),
    ]
)
def api(request, mocker):
    kind, path, router, dependency, minion_dependency, model = request.param
    app = FastAPI()
    app.include_router(router)
    app.add_middleware(AuditContextMiddleware, service='core')
    service = AsyncMock()
    minions = MagicMock()
    app.dependency_overrides[dependency] = lambda: service
    app.dependency_overrides[minion_dependency] = lambda: minions
    obj_id, collection_id = PyObjectId(), PyObjectId()
    service.create.return_value = obj_id
    service.get.return_value = model(
        _id=obj_id,
        created=utc_now(),
        modified=utc_now(),
        user={'sub': 'owner'},
        fun='test.ping',
        target_collection_id=collection_id,
        target_collection={'_id': collection_id, 'slug': 'pc', 'title': 'PC'},
        minions_count={},
        pillars={'private': 'value'},
    )
    minions.object_repository.get = AsyncMock(return_value=service.get.return_value)
    mocker.patch.object(audit.broker, 'connect')
    publish = mocker.patch.object(audit.publisher, 'publish')
    with TestClient(app, headers={'X-User-Id': 'operator', 'X-User-Email': 'user@example.org'}) as client:
        yield client, kind, path, obj_id, service, publish


def test_manual_actions(api):
    client, kind, path, obj_id, service, publish = api
    url = f'{path}/{obj_id}'
    service.run.return_value = True
    service.stop.return_value = [obj_id]
    service.restart_failed.return_value = 1

    def event(response, action):
        assert response.is_success, response.text
        publish.assert_awaited_once()
        result = publish.await_args.args[0]
        publish.reset_mock()
        assert result.action == f'{kind}.{action}'
        assert result.resource_path == url
        assert result.resource_id == str(obj_id)
        assert result.resource_type == path[1:]
        assert result.subject_id == 'operator'
        assert result.source_service == 'core'
        return result

    body = {'targeting': {'collection_slug': 'pc'}, 'task_template_id': str(PyObjectId())}
    if kind == 'task':
        body['targeting']['minions'] = [{'minion_id': 'pc1', 'salt_master': 'east'}]
    created = event(client.post(path, json=body), 'create')
    if kind == 'task':
        assert created.details['minions'] == body['targeting']['minions']
    assert created.details['fun'] == 'test.ping'
    assert 'pillars' not in created.details
    patch = {'ttl_jobs': None, 'description': 'updated'}
    service.get.return_value.description = 'updated'
    assert event(client.patch(url, json=patch), 'update').details == {**patch, 'name': 'updated'}
    assert event(client.post(f'{url}/run'), 'run').details['name'] == 'updated'
    assert event(client.post(f'{url}/stop'), 'stop').details['name'] == 'updated'
    retry = {'minions_by_ids': [str(PyObjectId())]}
    assert event(client.post(f'{url}/restart_failed', json=retry), 'restart_failed').details == {
        **retry,
        'restarted_count': 1,
        'name': 'updated',
    }
    export = event(client.post(f'{url}/minions/export', json={}), 'export')
    assert export.category == 'data_access'
    assert export.details == {'stage': 'requested', 'name': 'updated'}


def test_bulk_stop_records_only_affected_ids(api):
    client, kind, path, obj_id, service, publish = api
    service.stop.return_value = [obj_id]
    service.get_task_statuses.return_value = {obj_id: 'stopping'}
    key = f'{kind}_ids'
    response = client.post(f'{path}/bulk_stop', json={key: [str(obj_id), str(obj_id), str(PyObjectId())]})
    assert response.is_success
    publish.assert_awaited_once()
    event = publish.await_args.args[0]
    assert event.action == f'{kind}.bulk_stop'
    assert event.details == {key: [str(obj_id)]}


def test_skipped_actions_and_reads_are_silent(api):
    client, kind, path, obj_id, service, publish = api
    url = f'{path}/{obj_id}'
    service.run.return_value = False
    service.stop.return_value = []
    service.get_task_statuses.return_value = {}
    service.restart_failed.return_value = None
    assert client.get(url).is_success
    assert client.patch(url, json={}).is_success
    assert client.post(f'{url}/run').is_success
    assert client.post(f'{url}/stop').is_success
    assert client.post(f'{url}/restart_failed', json={}).is_success
    assert client.post(f'{path}/bulk_stop', json={f'{kind}_ids': [str(obj_id)]}).is_success
    publish.assert_not_awaited()


def test_audit_failure_does_not_break_run(api):
    client, _, path, obj_id, service, publish = api
    service.run.return_value = True
    publish.side_effect = TimeoutError
    assert client.post(f'{path}/{obj_id}/run').is_success
    publish.assert_awaited_once()


def test_run_failure(api):
    client, kind, path, obj_id, service, publish = api
    service.run.side_effect = RuntimeError('private-value')
    with pytest.raises(RuntimeError, match='private-value'):
        client.post(f'{path}/{obj_id}/run')
    publish.assert_awaited_once()
    event = publish.await_args.args[0]
    assert (event.action, event.status, event.resource_id) == (f'{kind}.run', 'failure', str(obj_id))
    assert event.details == {'error_type': 'RuntimeError'}


@pytest.mark.parametrize('changed', [True, False])
def test_run_readback_failure_preserves_outcome(api, changed):
    client, kind, path, obj_id, service, publish = api
    service.run.return_value = changed
    service.get.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        client.post(f'{path}/{obj_id}/run')
    service.run.assert_awaited_once()
    if not changed:
        publish.assert_not_awaited()
        return
    publish.assert_awaited_once()
    event = publish.await_args.args[0]
    assert (event.action, event.status, event.resource_id) == (f'{kind}.run', 'success', str(obj_id))
