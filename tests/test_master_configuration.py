from types import SimpleNamespace

import pytest
import pytest_asyncio
from pydantic import ValidationError

from saltbox_bridge_messages import MasterStatus, SshPubKeyModel
from saltbox_bridge_messages.configuration import (
    BridgeConfigurationResponse,
    ConfigurationValues,
    ControllerConfiguration,
)
from saltbox_core.masters.repositories.master_repository import MasterRepository
from saltbox_core.masters.schemas.master_schemas import MasterCreateSchema
from saltbox_core.masters.services.master_service import MasterService
from saltbox_sdk.exceptions import ObjectNotFoundException


def snapshot(running=60, saved=60):
    return ControllerConfiguration(
        salt_version='3008.5',
        bridge_version='0.4.0',
        running=ConfigurationValues(salt={'loop_interval': running}, bridge={'expire': None}),
        saved=ConfigurationValues(salt={'loop_interval': saved}, bridge={'expire': 0}),
    )


@pytest_asyncio.fixture
async def controller(mocked_db, mocker):
    async def transact(work):
        return await work(SimpleNamespace(session=None))

    mocker.patch('saltbox_core.masters.services.master_service.transact', transact)
    mocked_db['master'].database = mocked_db
    service = MasterService(MasterRepository(mocked_db))
    key = SshPubKeyModel(type_name='test', public_key='test')
    oid = await service.create(
        MasterCreateSchema(
            master_id='test-master',
            title='Controller',
            status=MasterStatus.ACCEPTED,
            salt_conf_pubkey=key,
            sshfs_pubkey=key,
        )
    )
    return service, await service.get(query=oid)


@pytest.mark.asyncio
async def test_history_only_on_change(controller, mocked_db):
    service, master = controller
    for sequence, value in [
        (1, snapshot()),
        (2, snapshot()),
        (4, snapshot(saved=120)),
        (3, snapshot()),
        (5, snapshot(120, 120)),
    ]:
        await service.record_configuration(master, sequence, value, None)

    history = mocked_db['master_configuration_history'].collection
    versions = list(history.find({'controller_id': master.id}).sort('revision'))
    assert [item['revision'] for item in versions] == [1, 2, 3]
    assert [item['snapshot']['saved']['salt']['loop_interval'] for item in versions] == [60, 120, 120]
    assert [item['snapshot']['running']['salt']['loop_interval'] for item in versions] == [60, 60, 120]


@pytest.mark.asyncio
async def test_error_retains_confirmed_snapshot(controller, mocked_db):
    service, master = controller
    await service.record_configuration(master, 1, snapshot(), None)
    collection = mocked_db['master'].collection
    before = collection.find_one()['configuration']
    await service.record_configuration(master, 2, None, 'read_failed')
    failed = collection.find_one()['configuration']
    assert failed['error'] == 'read_failed'
    assert failed['snapshot'] == before['snapshot']
    assert failed['confirmed_at'] == before['confirmed_at']
    await service.record_configuration(master, 3, snapshot(), None)
    state = collection.find_one()['configuration']
    assert state['error'] is None
    assert state['revision'] == 1


@pytest.mark.asyncio
async def test_rejection_during_request_prevents_writes(controller, mocked_db):
    service, master = controller
    await service.reject(master.id)
    with pytest.raises(ObjectNotFoundException):
        await service.record_configuration(master, 1, snapshot(), None)
    assert 'configuration' not in mocked_db['master'].collection.find_one()


@pytest.mark.asyncio
@pytest.mark.parametrize('case', ['timeout', 'wrong_master', 'bad_schema', 'unknown_field'])
async def test_untrusted_or_missing_response(controller, mocker, mocked_db, case):
    service, master = controller
    mocker.patch('saltbox_core.event_bus.redis.app.get_faststream_broker')
    send = mocker.patch('saltbox_core.event_bus.redis.masters_bus.send_message_and_wait_response_to_master')
    data = BridgeConfigurationResponse(master=master.master_id, schema_version=1, configuration=snapshot()).model_dump()
    if case == 'timeout':
        send.side_effect = TimeoutError
    elif case == 'wrong_master':
        data['master'] = 'another-controller'
    elif case == 'bad_schema':
        data['schema_version'] = 2
    else:
        data['configuration']['saved']['bridge'].update({'redis_password': 'private-marker'})
    send.return_value = data
    await service.refresh_configuration(master.master_id)
    state = mocked_db['master'].collection.find_one()['configuration']
    assert state['error'] == ('unavailable' if case == 'timeout' else 'invalid_response')
    assert state['snapshot'] is None and state['revision'] == 0
    assert 'private-marker' not in str(state)


@pytest.mark.parametrize(
    'invalid', [{'transport': 'private-marker'}, {'presence_events': 1}, {'password': 'private-marker'}]
)
def test_contract_rejects_unexpected_values(invalid):
    with pytest.raises(ValidationError) as error:
        ConfigurationValues.model_validate({'salt': invalid, 'bridge': {}})
    assert 'private-marker' not in str(error.value)
