from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from saltbox_core.masters.exceptions import TimeoutResponseToMasterException
from saltbox_core.salt.routers.salt_keys import router
from saltbox_core.salt.schemas.salt_keys import SaltKeyMinion
from saltbox_core.salt.services import salt_key
from saltbox_core.utilities import audit
from saltbox_sdk.fastapi_utils.middlewares import AuditContextMiddleware


@pytest.fixture
def service(mocker):
    masters = AsyncMock()
    masters.get_list.return_value = [SimpleNamespace(master_id=name) for name in ('east', 'west')]
    mocker.patch.object(salt_key, 'get_faststream_broker')
    mocker.patch.object(salt_key, 'send_message_and_wait_response_to_master')
    mocker.patch.object(audit.broker, 'connect')
    mocker.patch.object(audit.publisher, 'publish')
    return salt_key.SaltKeysService(masters)


@pytest.fixture
def client(service):
    app = FastAPI()
    app.add_middleware(AuditContextMiddleware, service='core')
    app.include_router(router)
    app.dependency_overrides[salt_key.get_salt_key_service] = lambda: service
    with TestClient(app, headers={'X-User-Id': 'operator'}) as http:
        yield http


@pytest.mark.parametrize(
    ('path', 'action'),
    [
        ('accept', 'accept'),
        ('reject', 'reject'),
        ('delete', 'delete'),
        ('accept_all_unaccepted', 'accept_all'),
        ('reject_all_unaccepted', 'reject_all'),
        ('delete_all', 'delete_all'),
    ],
)
def test_salt_key_audit_records_request_even_with_partial_reply(client, path, action):
    east = {'salt_master': 'east', 'minion_id': 'pc1'}
    west = {'salt_master': 'west', 'minion_id': 'pc2'}
    body = {'masters': ['east', 'west']} if action.endswith('_all') else {'minions': [east, west]}
    deleting = action.startswith('delete')
    reply = {'master': 'east'} if deleting else {'master': 'east', 'minions': ['pc1', 'already-processed']}
    salt_key.send_message_and_wait_response_to_master.side_effect = [reply, TimeoutResponseToMasterException()]

    response = client.post(f'/salt/keys/{path}', json=body)

    assert response.status_code == (204 if deleting else 200)
    audit.publisher.publish.assert_awaited_once()
    event = audit.publisher.publish.await_args.args[0]
    assert event.action == f'salt_key.{action}'
    assert event.subject_id == 'operator'
    assert event.resource_type == 'salt'
    assert event.resource_id is None
    assert event.resource_path == '/salt/keys'
    assert event.status == 'success'
    assert event.details == {**body, 'stage': 'requested', 'timed_out_masters': ['west']}


@pytest.mark.parametrize('action', ['accept', 'reject', 'delete'])
def test_single_key_history_includes_controller(client, action):
    for master in ('east', 'west'):
        salt_key.send_message_and_wait_response_to_master.return_value = {'master': master, 'minions': ['pc1']}
        body = {'minions': [{'salt_master': master, 'minion_id': 'pc1'}]}
        assert client.post(f'/salt/keys/{action}', json=body).is_success
    events = [call.args[0] for call in audit.publisher.publish.await_args_list]
    assert [event.resource_id for event in events] == ['east/pc1', 'west/pc1']
    assert all(event.resource_path == '/salt/keys' for event in events)


@pytest.mark.parametrize('path', ['accept', 'delete_all'])
def test_no_key_request_without_targets(client, service, path):
    service.master_service.get_list.return_value = []
    assert client.post(f'/salt/keys/{path}', json={}).is_success
    salt_key.send_message_and_wait_response_to_master.assert_not_awaited()
    audit.publisher.publish.assert_not_awaited()


def test_delete_without_replies_is_not_a_success(client):
    salt_key.send_message_and_wait_response_to_master.side_effect = TimeoutResponseToMasterException()
    body = {'minions': [{'salt_master': 'east', 'minion_id': 'pc1'}]}
    assert client.post('/salt/keys/delete', json=body).status_code == 204
    event = audit.publisher.publish.await_args.args[0]
    assert event.resource_id == 'east/pc1'
    assert event.status == 'failure'
    assert event.details == {**body, 'stage': 'requested', 'timed_out_masters': ['east']}


def test_service_error_does_not_publish_success(client):
    salt_key.send_message_and_wait_response_to_master.side_effect = RuntimeError('service unavailable')
    body = {'minions': [{'salt_master': 'east', 'minion_id': 'pc1'}]}
    with pytest.raises(RuntimeError, match='service unavailable'):
        client.post('/salt/keys/accept', json=body)
    audit.publisher.publish.assert_awaited_once()
    event = audit.publisher.publish.await_args.args[0]
    assert (event.action, event.status) == ('salt_key.accept', 'failure')
    assert event.resource_id == 'east/pc1'
    assert event.details == {'error_type': 'RuntimeError'}


@pytest.mark.asyncio
async def test_background_deletion_does_not_create_user_event(service):
    salt_key.send_message_and_wait_response_to_master.return_value = {'master': 'east'}
    await service.delete_keys([SaltKeyMinion(salt_master='east', minion_id='pc1')])
    audit.publisher.publish.assert_not_awaited()


def test_audit_timeout_does_not_repeat_key_operation(client):
    salt_key.send_message_and_wait_response_to_master.return_value = {'master': 'east', 'minions': ['pc1']}
    audit.broker.connect.side_effect = TimeoutError
    body = {'minions': [{'salt_master': 'east', 'minion_id': 'pc1'}]}
    assert client.post('/salt/keys/accept', json=body).status_code == 200
    salt_key.send_message_and_wait_response_to_master.assert_awaited_once()
