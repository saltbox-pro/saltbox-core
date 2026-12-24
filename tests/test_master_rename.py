from datetime import UTC, datetime

import pytest
import pytest_asyncio
from fastapi import FastAPI
from fastapi.testclient import TestClient

from saltbox_bridge_messages import (
    BridgeAuthRequest,
    BridgeSyncDoneMessage,
    MasterStatus,
    MasterSyncStatus,
    SshPubKeyModel,
)
from saltbox_core.event_bus.redis.masters_subscribers import auth, sync_saltbox_done
from saltbox_core.masters.routers.master_route import router
from saltbox_core.masters.schemas.master_schemas import MasterCreateSchema
from saltbox_core.masters.services.master_service import get_master_service
from saltbox_core.utilities import audit
from saltbox_sdk.fastapi_utils.middlewares import AuditContextMiddleware


@pytest.fixture
def master_service(presence_service):
    return get_master_service(presence_service.masters, presence_service)


@pytest.fixture
def key():
    return SshPubKeyModel(type_name='ssh-ed25519', public_key='test-key')


@pytest.fixture
def client(master_service, mocker):
    mocker.patch.object(audit.broker, 'connect')
    mocker.patch.object(audit.publisher, 'publish')
    app = FastAPI()
    app.include_router(router)
    app.add_middleware(AuditContextMiddleware, service='core')
    app.dependency_overrides[get_master_service] = lambda: master_service
    with TestClient(app, headers={'X-User-Id': 'operator'}) as test_client:
        yield test_client


@pytest_asyncio.fixture
async def master_id(master_service, key):
    return await master_service.create(
        MasterCreateSchema(
            master_id='salt-paris',
            title='salt-paris',
            status=MasterStatus.ACCEPTED,
            salt_conf_pubkey=key,
            sshfs_pubkey=key,
        )
    )


@pytest.mark.asyncio
async def test_rename_updates_title_on_same_controller(client, master_service, master_id):
    response = client.post(f'/masters/{master_id}/rename', json={'title': '  Парижский офис  '})

    assert response.status_code == 200
    assert response.json()['title'] == 'Парижский офис'
    controller = await master_service.get_by_master_id('salt-paris')
    assert controller.id == master_id
    assert controller.title == 'Парижский офис'
    assert controller.status is MasterStatus.ACCEPTED
    audit.publisher.publish.assert_awaited_once()
    event = audit.publisher.publish.await_args.args[0]
    assert event.action == 'master.rename'
    assert event.resource_id == str(master_id)
    assert event.details == {'title': 'Парижский офис'}


@pytest.mark.parametrize('body', [{'title': '  '}, {'title': 'ab'}, {'title': 'valid', 'master_id': 'other'}])
def test_rename_rejects_invalid_edits(client, body):
    response = client.post('/masters/0123456789abcdef01234567/rename', json=body)

    assert response.status_code == 422
    audit.publisher.publish.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize('action', ['accept', 'reject'])
async def test_controller_status_audit(client, master_service, master_id, transactional_db, mocker, action):
    mocker.patch('saltbox_core.masters.routers.master_route.notify_master_on_repos_update')
    if action == 'accept':
        await master_service.update(query=master_id, data={'status': MasterStatus.NEW})

    response = client.post(f'/masters/{master_id}/{action}')

    assert response.status_code == 200
    audit.publisher.publish.assert_awaited_once()
    event = audit.publisher.publish.await_args.args[0]
    assert event.action == f'master.{action}'
    assert event.subject_id == 'operator'
    assert event.resource_type == 'masters'
    assert event.resource_id == str(master_id)
    assert event.resource_path == '/masters/salt-paris'
    assert event.details == {'title': 'salt-paris'}


def test_rename_succeeds_when_audit_is_unavailable(client, master_id):
    audit.broker.connect.side_effect = TimeoutError
    response = client.post(f'/masters/{master_id}/rename', json={'title': 'New name'})
    assert response.status_code == 200
    assert response.json()['title'] == 'New name'


@pytest.mark.asyncio
@pytest.mark.parametrize('event', ['sync', 'auth'])
async def test_bridge_update_preserves_title_changed_after_it_reads_master(
    master_service, master_id, mocker, key, event
):
    if event == 'auth':
        await master_service.update(query=master_id, data={'status': MasterStatus.KEYS_STALE})

    original_get = master_service.get_by_master_id

    async def get_then_rename(master_id):
        master = await original_get(master_id)
        await master_service.update(query=master.id, data={'title': 'Paris office'})
        return master

    mocker.patch.object(master_service, 'get_by_master_id', side_effect=get_then_rename)

    if event == 'sync':
        message = BridgeSyncDoneMessage(
            master='salt-paris',
            status=MasterSyncStatus.SUCCEED,
            time=datetime(2026, 12, 11, tzinfo=UTC),
        )
        await sync_saltbox_done(message, master_service)
        assert (await original_get('salt-paris')).last_sync_status is MasterSyncStatus.SUCCEED
    else:
        message = BridgeAuthRequest(master='salt-paris', salt_conf_pubkey=key, sshfs_pubkey=key)
        result = await auth(message, master_service)
        assert result.status is MasterStatus.NEW

    assert (await original_get('salt-paris')).title == 'Paris office'


def test_rename_failure_keeps_target_and_omits_title(client, master_service, mocker):
    mid = '0123456789abcdef01234567'
    mocker.patch.object(master_service, 'update', side_effect=TimeoutError)
    with pytest.raises(TimeoutError):
        client.post(f'/masters/{mid}/rename', json={'title': 'Office'})
    audit.publisher.publish.assert_awaited_once()
    event = audit.publisher.publish.await_args.args[0]
    assert (event.action, event.resource_id, event.status) == ('master.rename', mid, 'failure')
    assert event.details == {'error_type': 'TimeoutError'}


@pytest.mark.asyncio
async def test_accept_read_failure_keeps_saved_status(client, master_service, master_id, mocker):
    await master_service.update(query=master_id, data={'status': MasterStatus.NEW})
    error = TimeoutError('read failed')
    mocker.patch.object(master_service, 'get', side_effect=error)
    with pytest.raises(TimeoutError) as raised:
        client.post(f'/masters/{master_id}/accept')
    assert raised.value is error
    assert (await master_service.get_by_master_id('salt-paris')).status == MasterStatus.ACCEPTED
    audit.publisher.publish.assert_awaited_once()
    event = audit.publisher.publish.await_args.args[0]
    assert (event.action, event.resource_id, event.status) == ('master.accept', str(master_id), 'success')
