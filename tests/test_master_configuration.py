from types import SimpleNamespace

import pytest
import pytest_asyncio
from pydantic import ValidationError

from saltbox_bridge_messages import (
    BridgeConfigurationResponse,
    ConfigurationValues,
    ControllerConfiguration,
    MasterStatus,
    SshPubKeyModel,
)
from saltbox_core.masters.repositories.master_repository import MasterRepository
from saltbox_core.masters.schemas.configuration import ConfigurationUpdateRequestSchema
from saltbox_core.masters.schemas.master_schemas import MasterCreateSchema
from saltbox_core.masters.services.master_service import get_master_service
from saltbox_sdk.exceptions import ObjectNotFoundException


def snapshot(running=60, saved=60):
    return ControllerConfiguration(
        write_protocol=2,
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
    mocker.patch('saltbox_core.masters.services.configuration_operations.transact', transact)
    mocker.patch('saltbox_core.monitoring.presence.transact', transact)
    mocker.patch('saltbox_core.masters.services.master_service.missing_configuration_channel', return_value=False)
    service = get_master_service(MasterRepository(mocked_db))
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
        value.running.bridge['expire'] = 0
        await service.record_configuration(master, sequence, value, None)

    history = mocked_db['master_configurations'].collection
    versions = list(history.find({'controller_id': master.id}).sort('revision'))
    assert [item['revision'] for item in versions] == [1, 2]
    assert [item['snapshot']['saved']['salt']['loop_interval'] for item in versions] == [60, 120]
    assert [item['snapshot']['running']['salt']['loop_interval'] for item in versions] == [60, 120]
    assert versions[0]['applied_at'] <= versions[1]['saved_at']
    assert versions[-1]['status'] == 'applied'
    assert versions[-1]['applied_at'] >= versions[-1]['saved_at']


@pytest.mark.asyncio
async def test_restart_without_value_changes_refreshes_token_only(controller):
    from saltbox_core.masters.schemas.configuration import MasterConfigurationProjection

    service, master = controller
    for sequence in (1, 2):
        config = snapshot().model_copy(update={'source_revision': str(sequence) * 64})
        await service.record_configuration(master, sequence, config, None)

    current = await service.repo.get(master.id, projection_model=MasterConfigurationProjection)
    assert (await service.get_configuration(master.master_id)).edit_token == '2' * 64
    assert current.configuration.revision == 1
    assert (await service.configuration_history(master.master_id, 0, 10)).total == 1


@pytest.mark.asyncio
async def test_error_retains_confirmed_snapshot(controller, mocked_db):
    service, master = controller
    await service.record_configuration(master, 1, snapshot(), None)
    collection = mocked_db['master'].collection
    before = collection.find_one()['configuration']
    await service.record_configuration(master, 2, None, 'read_failed')
    failed = collection.find_one()['configuration']
    assert failed['error'] == 'read_failed'
    assert 'snapshot' not in failed and 'snapshot' not in before
    assert (await service.get_configuration(master.master_id)).revision == 1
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
    assert 'snapshot' not in state and state['revision'] == 0
    assert mocked_db['master_configurations'].collection.count_documents({}) == 0
    assert 'private-marker' not in str(state)


@pytest.mark.parametrize(
    'invalid', [{'transport': 'private-marker'}, {'presence_events': 1}, {'password': 'private-marker'}]
)
def test_contract_rejects_unexpected_values(invalid):
    with pytest.raises(ValidationError) as error:
        ConfigurationValues.model_validate({'salt': invalid, 'bridge': {}})
    assert 'private-marker' not in str(error.value)


@pytest.mark.asyncio
async def test_configuration_uses_file_even_with_legacy_desired_values(controller, mocked_db):
    service, master = controller
    missing = await service.get_configuration(master.master_id)
    assert missing.revision == 0 and not missing.parameters and missing.checked_at is None
    mocked_db['master'].collection.update_one(
        {'_id': master.id}, {'$set': {'configuration_desired': {'salt': {'loop_interval': 120}, 'bridge': {}}}}
    )
    for sequence, saved in enumerate([120, 90], start=1):
        await service.record_configuration(master, sequence, snapshot(saved=saved), None)
        view = await service.get_configuration(master.master_id)
        interval, expire = view.parameters
        assert interval.values == {'running': 60, 'saved': saved}
        assert interval.pending
        assert expire.pending and expire.values == {'running': None, 'saved': 0}
        assert not view.stale
    await service.record_configuration(master, 3, None, 'unavailable')
    failed = await service.get_configuration(master.master_id)
    assert failed.stale and failed.error == 'unavailable' and failed.revision == 2
    assert failed.parameters == view.parameters and failed.confirmed_at == view.confirmed_at


@pytest.mark.asyncio
async def test_manual_file_change_can_be_applied_or_edited(controller, mocked_db):
    from uuid import uuid4

    from saltbox_core.masters.exceptions import MasterServiceException
    from saltbox_core.masters.services.configuration_operations import ConfigurationOperations, build_changes

    service, master = controller
    mocked_db['master'].collection.update_one(
        {'_id': master.id}, {'$set': {'configuration_desired': {'salt': {'loop_interval': 120}, 'bridge': {}}}}
    )
    changed = snapshot(60, 90)
    changed.running.bridge['expire'] = 0
    await service.record_configuration(master, 1, changed, None)
    view = await service.get_configuration(master.master_id)
    apply = ConfigurationUpdateRequestSchema(operation_id=uuid4(), revision=view.revision, action='apply', changes=[])
    assert build_changes(view, apply).salt == {}
    save = ConfigurationUpdateRequestSchema.model_validate(
        {
            'operation_id': uuid4(),
            'revision': view.revision,
            'action': 'save',
            'changes': [{'section': 'salt', 'name': 'loop_interval', 'value': 75}],
        }
    )
    assert build_changes(view, save).salt == {'loop_interval': 75}

    changed.running.salt['loop_interval'] = 90
    await service.record_configuration(master, 2, changed, None)
    applied = await service.get_configuration(master.master_id)
    assert not any(row.pending for row in applied.parameters)
    with pytest.raises(MasterServiceException) as error:
        await ConfigurationOperations(service).submit(
            master.master_id, apply.model_copy(update={'revision': applied.revision}), 'alice'
        )
    assert error.value.status_code == 409


@pytest.mark.asyncio
@pytest.mark.parametrize('action', ['apply', 'save_apply'])
async def test_applied_configuration_does_not_trigger_restart(controller, mocker, action):
    from uuid import uuid4

    from saltbox_core.masters.exceptions import ConfigurationConflictException
    from saltbox_core.masters.services import configuration_operations as control

    service, master = controller
    state = snapshot(60, 60)
    state.running.bridge['expire'] = 0
    await service.record_configuration(master, 1, state, None)
    dispatch = mocker.patch.object(control.ConfigurationOperations, 'dispatch')
    request = ConfigurationUpdateRequestSchema(
        revision=1,
        operation_id=uuid4(),
        action=action,
        changes=[] if action == 'apply' else [{'section': 'salt', 'name': 'loop_interval', 'value': 60}],
    )

    with pytest.raises(ConfigurationConflictException):
        await control.ConfigurationOperations(service).submit(master.master_id, request, 'alice')
    dispatch.assert_not_awaited()
    view = await service.get_configuration(master.master_id)
    assert view.revision == 1 and view.editable and view.operation is None


@pytest.mark.asyncio
async def test_configuration_history_is_scoped(controller, mocked_db):
    service, master = controller
    await service.record_configuration(master, 1, snapshot(), None)
    changed = snapshot(saved=120)
    changed.bridge_version = '0.5.0'
    del changed.running.bridge['expire']
    await service.record_configuration(master, 2, changed, None)
    history = mocked_db['master_configurations'].collection
    history.insert_one({'controller_id': 'other', 'revision': 3})
    page = await service.configuration_history(master.master_id, 0, 1)
    assert page.total == 2 and [item.revision for item in page.data] == [2]
    assert 'snapshot' not in page.model_dump_json()
    first = (await service.configuration_history(master.master_id, 1, 1)).data[0]
    assert first.revision == 1 and first.changes == []
    assert await service.compare_configuration(master.master_id, 1, 1) == []
    delta = await service.compare_configuration(master.master_id, 1, 2)
    assert page.data[0].changes == delta
    assert [(item.source, item.name, item.values) for item in delta] == [
        ('saved', 'loop_interval', {'before': 60, 'after': 120}),
        ('version', 'bridge_version', {'before': '0.4.0', 'after': '0.5.0'}),
        ('running', 'expire', {'before': None}),
    ]
    with pytest.raises(ObjectNotFoundException):
        await service.compare_configuration(master.master_id, 1, 3)
    assert history.count_documents({'controller_id': master.id}) == 2


@pytest.mark.asyncio
async def test_configuration_stale_after_two_checks(controller, mocker):
    from datetime import timedelta

    service, master = controller
    await service.record_configuration(master, 1, snapshot(), None)
    view = await service.get_configuration(master.master_id)
    clock = mocker.patch('saltbox_core.masters.services.configuration.utc_now')
    clock.return_value = view.confirmed_at + timedelta(minutes=10)
    assert (await service.get_configuration(master.master_id)).stale


def test_configuration_gateway_policy():
    from saltbox_core.masters.routers.master_route import router

    paths = {route.path: route.openapi_extra for route in router.routes}
    configuration = [
        policy for path, policy in paths.items() if '/configuration' in path and not path.endswith('/operations')
    ]
    assert paths['/masters/{master_id}/configuration/operations']['x-opa-policy'] == 'core.masters.configuration'
    assert len(configuration) == 4
    assert paths['/masters/{master_id}']
    assert all(policy == paths['/masters/{master_id}'] for policy in configuration)


@pytest.mark.asyncio
@pytest.mark.parametrize(('ping', 'configuration', 'missing'), [(0, 0, False), (1, 0, True), (1, 1, False)])
async def test_bridge_configuration_support(mocker, ping, configuration, missing):
    from saltbox_core.masters.services.configuration import missing_configuration_channel

    client = mocker.patch('saltbox_core.masters.services.configuration.get_redis_now')
    redis = client.return_value.__aenter__.return_value
    redis.pubsub_numsub = mocker.AsyncMock(return_value=[('ping', ping), ('configuration', configuration)])
    assert await missing_configuration_channel('test-master') is missing
    redis.pubsub_numsub.assert_awaited_once_with('master_test-master_ping', 'master_test-master_configuration')


@pytest.mark.asyncio
async def test_old_bridge_does_not_overwrite_state(controller, mocker):
    service, master = controller
    mocker.patch('saltbox_core.masters.services.master_service.missing_configuration_channel', return_value=True)
    view = await service.get_configuration(master.master_id)
    assert view.error == 'unsupported' and view.checked_at is None


@pytest.mark.parametrize(
    'body',
    [
        {'sort': {'configuration.revision': 1}},
        {'query': {'$and': [{'configuration_desired.salt.loop_interval': 120}]}},
        {'query': {'configuration': {'$exists': True}}},
        {'query': {'$expr': {'$eq': ['$configuration.revision', 1]}}},
    ],
)
def test_master_list_keeps_configuration_private(body):
    from saltbox_core.masters.schemas.master_schemas import MasterListBody

    with pytest.raises(ValidationError):
        MasterListBody.model_validate(body)
    assert MasterListBody.model_validate({'query': {'master_id': 'configuration'}, 'sort': {'created': -1}})


@pytest.mark.asyncio
async def test_configuration_submission_and_duplicate(controller, mocker):
    from uuid import uuid4

    from saltbox_bridge_messages import BridgeConfigurationCommandResponse
    from saltbox_core.masters.exceptions import MasterServiceException
    from saltbox_core.masters.services import configuration_operations as control

    service, master = controller
    await service.record_configuration(master, 1, snapshot(), None)
    request = ConfigurationUpdateRequestSchema.model_validate(
        {
            'operation_id': uuid4(),
            'revision': 1,
            'action': 'save',
            'changes': [{'section': 'salt', 'name': 'loop_interval', 'value': 120}],
        }
    )
    exchange = mocker.patch.object(
        control,
        'exchange',
        return_value=BridgeConfigurationCommandResponse(
            master=master.master_id,
            operation_id=request.operation_id,
            nonce=uuid4(),
            result='saved',
            snapshot=snapshot(saved=120),
        ),
    )
    operations = control.ConfigurationOperations(service)
    for _ in range(2):
        view = await operations.submit(master.master_id, request, 'alice')
        assert view.operation.result == 'saved'
        assert view.revision == 2
        assert view.parameters[0].values == {'running': 60, 'saved': 120}
    exchange.assert_awaited_once()
    record = (await service.configurations.get({'controller_id': master.id, 'revision': 2})).attempts[0]
    assert record.actor == 'alice' and record.result == 'saved'
    history = await service.configuration_history(master.master_id, 0, 10)
    latest, original = history.data
    assert (latest.actor, latest.result) == ('alice', 'saved')
    assert original.actor is None and original.result is None
    with pytest.raises(MasterServiceException) as conflict:
        await operations.submit(master.master_id, request, 'bob')
    assert conflict.value.status_code == 409
    request.changes[0].value = 150
    with pytest.raises(MasterServiceException) as reused:
        await operations.submit(master.master_id, request, 'alice')
    assert reused.value.status_code == 409
    exchange.assert_awaited_once()


def test_interval_preserves_existing_fractions_but_requires_whole_seconds_for_edits():
    from saltbox_core.masters.services.configuration import parameters

    interval = parameters(snapshot(2.5, 0.5))[0]
    assert interval.values == {'running': 2.5, 'saved': 0.5}
    assert interval.kind == 'integer' and interval.minimum == 1


@pytest.mark.parametrize(
    ('field', 'value'),
    [
        ('loop_interval', 0),
        ('loop_interval', 0.5),
        ('loop_interval', 2.5),
        ('loop_interval', 2**31),
        ('loop_interval', True),
        ('secret', 'invalid'),
        ('loop_interval', '10'),
    ],
)
def test_bad_parameter(field, value):
    from uuid import uuid4

    from saltbox_core.masters.exceptions import MasterServiceException
    from saltbox_core.masters.services.configuration import parameters
    from saltbox_core.masters.services.configuration_operations import build_changes

    body = ConfigurationUpdateRequestSchema.model_validate(
        {
            'operation_id': uuid4(),
            'revision': 1,
            'action': 'save',
            'changes': [{'section': 'salt', 'name': field, 'value': value}],
        }
    )
    with pytest.raises(MasterServiceException) as err:
        build_changes(SimpleNamespace(parameters=parameters(snapshot())), body)
    assert err.value.status_code == 422


def test_custom_configuration_lifecycle():
    from uuid import uuid4

    from saltbox_bridge_messages import OptionHint
    from saltbox_core.masters.exceptions import MasterServiceException
    from saltbox_core.masters.schemas.configuration import (
        MasterConfigurationModel,
        MasterConfigurationView,
    )
    from saltbox_core.masters.services.configuration import compare_snapshots, parameters
    from saltbox_core.masters.services.configuration_operations import build_changes, confirmed_values

    first = snapshot()
    first.catalog = {'feature_switch': OptionHint(kinds=['boolean'])}
    first.running.bridge['expire'] = 0
    candidate = first.model_copy(deep=True)
    candidate.saved.custom = {'notes': 'null', 'feature_switch': 'true'}
    rows = parameters(candidate)
    assert [r.name for r in rows if r.pending] == ['feature_switch', 'notes']
    assert len(compare_snapshots(first, candidate)) == 2

    def request(name, value):
        return ConfigurationUpdateRequestSchema.model_validate(
            {
                'operation_id': uuid4(),
                'action': 'save',
                'revision': 1,
                'changes': [{'section': 'salt', 'custom': True, 'name': name, 'value': value}],
            }
        )

    view = MasterConfigurationView.model_construct(parameters=rows, catalog=first.catalog)
    version = MasterConfigurationModel.model_construct(snapshot=candidate)
    expected = version.snapshot.saved.with_changes(build_changes(view, request('notes', 'null')))
    assert confirmed_values(expected, candidate, False)
    assert not confirmed_values(expected, candidate, True)
    candidate.running.custom = candidate.saved.custom.copy()
    assert confirmed_values(expected, candidate, True)
    expected = version.snapshot.saved.with_changes(build_changes(view, request('notes', None)))
    assert 'notes' in version.snapshot.saved.custom
    assert not confirmed_values(expected, candidate, False)
    del candidate.saved.custom['notes']
    assert confirmed_values(expected, candidate, False)
    assert not confirmed_values(expected, candidate, True)
    del candidate.running.custom['notes']
    assert confirmed_values(expected, candidate, True)
    assert not any(row.pending for row in parameters(candidate))
    for name, value in [
        ('feature_switch', '1'),
        ('feature_switch', '"false"'),
        ('notes', '{"password":"a"}'),
        ('include', '[]'),
        ('transport', '"tcp"'),
        ('new_field', None),
        ('x', 'NaN'),
        ('worker_pools', '{}'),
        ('saltbox_bridge', '{}'),
        ('environment', '"dev"'),
    ]:
        with pytest.raises(MasterServiceException) as error:
            build_changes(view, request(name, value))
        assert error.value.status_code == 422
    view.catalog = None
    with pytest.raises(MasterServiceException):
        build_changes(view, request('notes', 'true'))


@pytest.mark.parametrize(
    'name',
    [
        'id',
        'open_mode',
        'ret_port',
        'new_password',
        'constructor',
        'reactor',
        'netapi_enable_clients',
        'default_include',
    ],
)
def test_custom_edits_cannot_bypass_standard_fields(name):
    with pytest.raises(ValidationError):
        ConfigurationValues(salt={}, bridge={}, custom={name: 'null'})


def test_inherited_file_log_level_is_not_pending():
    from saltbox_core.masters.services.configuration import parameters
    from saltbox_core.masters.services.configuration_operations import confirmed_values

    state = snapshot()
    state.running.bridge['expire'] = 0
    state.saved.salt.update(log_level='warning', log_level_logfile=None)
    state.running.salt.update(log_level='warning', log_level_logfile='warning')
    assert confirmed_values(state.saved, state, True)
    assert not any(row.pending for row in parameters(state))
    state.running.salt['log_level_logfile'] = 'error'
    assert not confirmed_values(state.saved, state, True)
    assert [row.name for row in parameters(state) if row.pending] == ['log_level_logfile']


@pytest.mark.parametrize(
    'value',
    [
        '{"headers":{"Authorization":"example"}}',
        '[{"Proxy-Authorization":"example"}]',
        '"Bearer example"',
        '"Basic example"',
        '"Cookie: example"',
    ],
)
def test_additional_credentials_rejected(value):
    with pytest.raises(ValidationError) as error:
        ConfigurationValues(salt={}, bridge={}, custom={'extra_setting': value})
    assert 'example' not in str(error.value)


@pytest.mark.asyncio
@pytest.mark.parametrize('result', [None, 'unknown', 'restarting'])
async def test_silent_controller_stops_polling_without_resending(controller, mocker, result):
    from uuid import uuid4

    from saltbox_bridge_messages import BridgeConfigurationCommandResponse
    from saltbox_core.masters.exceptions import MasterServiceException
    from saltbox_core.masters.services import configuration_operations as control

    service, master = controller
    await service.record_configuration(master, 1, snapshot(), None)
    request = ConfigurationUpdateRequestSchema.model_validate(
        {
            'operation_id': uuid4(),
            'revision': 1,
            'action': 'save_apply',
            'changes': [{'section': 'salt', 'name': 'loop_interval', 'value': 120}],
        }
    )
    exchange = mocker.patch.object(
        control,
        'exchange',
        side_effect=control.TimeoutResponseToMasterException() if result is None else None,
        return_value=None
        if result is None
        else BridgeConfigurationCommandResponse(
            master=master.master_id,
            operation_id=request.operation_id,
            nonce=uuid4(),
            result=result,
        ),
    )
    operations = control.ConfigurationOperations(service)
    view = await operations.submit(master.master_id, request, 'alice')
    assert view.operation.result in control.ACTIVE
    assert not view.editable
    assert await operations.reconcile(master)
    deadline = view.operation.requested_at + control.CONFIRMATION_TIMEOUT
    mocker.patch.object(control, 'utc_now', return_value=deadline)
    mocker.patch('saltbox_core.masters.services.configuration.utc_now', return_value=deadline)
    expired = await service.get_configuration(master.master_id)
    assert expired.operation.result == 'unconfirmed' and not expired.editable
    assert not await operations.reconcile(master)
    assert not await operations.reconcile(master)
    assert [call.args[2] for call in exchange.await_args_list] == ['save_apply', 'status']
    view = await service.get_configuration(master.master_id)
    assert view.operation.result == 'unconfirmed' and view.error == 'unavailable'
    request.operation_id = uuid4()
    with pytest.raises(MasterServiceException) as stale:
        await operations.submit(master.master_id, request, 'alice')
    assert stale.value.status_code == 409
    await service.record_configuration(master, 2**60, snapshot(), None)
    assert (await service.get_configuration(master.master_id)).error is None


def test_configuration_update_openapi_contract():
    from fastapi import FastAPI

    from saltbox_core.masters.routers.configuration import router

    app = FastAPI()
    app.include_router(router)
    post = app.openapi()['paths']['/{master_id}/configuration/operations']['post']
    assert post['operationId'] == 'master_configuration_update'
    schema = post['requestBody']['content']['application/json']['schema']
    assert schema == {'$ref': '#/components/schemas/ConfigurationUpdate'}


@pytest.mark.asyncio
async def test_configuration_access(controller):
    from saltbox_core.masters.routers import configuration as routes

    service, master = controller
    await service.record_configuration(master, 1, snapshot(), None)
    for role, allowed in [('masters_admin', False), ('saltbox_admin', True)]:
        view = await service.get_configuration(master.master_id)
        assert routes.with_access(view, SimpleNamespace(headers={'x-user-roles': role})).editable is allowed
    await service.record_configuration(master, 2, snapshot().model_copy(update={'write_protocol': None}), None)
    assert not (await service.get_configuration(master.master_id)).editable
    await service.record_configuration(master, 3, None, 'read_failed')
    assert not (await service.get_configuration(master.master_id)).editable


@pytest.mark.asyncio
@pytest.mark.parametrize('reason', ['timeout', 'transport', 'invalid_response', 'internal'])
async def test_failure_diagnostics(controller, mocker, reason):
    from uuid import uuid4

    from redis.exceptions import RedisError

    from saltbox_core.masters.exceptions import ConfigurationExchangeException, TimeoutResponseToMasterException
    from saltbox_core.masters.services import configuration_operations as control

    failures = {
        'timeout': TimeoutResponseToMasterException(),
        'transport': RedisError(),
        'invalid_response': ConfigurationExchangeException(),
        'internal': RuntimeError(),
    }
    service, master = controller
    await service.record_configuration(master, 1, snapshot(), None)
    mocker.patch.object(control, 'exchange', side_effect=failures[reason])
    request = ConfigurationUpdateRequestSchema(operation_id=uuid4(), revision=1, action='apply', changes=[])
    view = await control.ConfigurationOperations(service).submit(master.master_id, request, 'alice')
    assert view.operation.reason == reason
    assert view.operation.result == 'unknown'


@pytest.mark.parametrize(('section', 'name'), [('salt', 'maintenance_interval'), ('bridge', 'delator_wait_time')])
def test_interval_preserves_zero_but_rejects_new_zero(section, name):
    from saltbox_core.masters.services.configuration import parameters

    current = snapshot()
    getattr(current.saved, section)[name] = 0
    row = next(item for item in parameters(current) if item.name == name)
    assert row.values['saved'] == 0 and row.minimum == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('outcome', ['applied', 'saved', 'failed', 'invalid', 'conflict'])
async def test_missing_confirmation_snapshot_blocks_writes(controller, mocker, outcome):
    from uuid import uuid4

    from saltbox_bridge_messages import BridgeConfigurationCommandResponse
    from saltbox_core.masters.services import configuration_operations as control

    service, master = controller
    await service.record_configuration(master, 1, snapshot(), None)
    request = ConfigurationUpdateRequestSchema.model_validate(
        {
            'operation_id': uuid4(),
            'revision': 1,
            'action': 'save_apply',
            'changes': [{'section': 'salt', 'name': 'loop_interval', 'value': 120}],
        }
    )
    mocker.patch.object(
        control,
        'exchange',
        return_value=BridgeConfigurationCommandResponse(
            master=master.master_id,
            operation_id=request.operation_id,
            nonce=uuid4(),
            result=outcome,
        ),
    )
    view = await control.ConfigurationOperations(service).submit(master.master_id, request, 'alice')
    assert view.operation.result == (outcome if outcome in {'invalid', 'conflict'} else 'failed')
    assert not view.editable and view.stale and view.revision == 2
    await service.record_configuration(master, 2**60, snapshot(), None)
    assert (await service.get_configuration(master.master_id)).editable


@pytest.mark.asyncio
async def test_external_file_change_invalidates_open_form(controller, mocker):
    from uuid import uuid4

    from saltbox_core.masters.exceptions import ConfigurationConflictException
    from saltbox_core.masters.services import configuration_operations as control

    service, master = controller
    await service.record_configuration(master, 1, snapshot().model_copy(update={'source_revision': 'a' * 64}), None)
    form = await service.get_configuration(master.master_id)
    await service.record_configuration(master, 2, snapshot().model_copy(update={'source_revision': 'b' * 64}), None)
    current = await service.get_configuration(master.master_id)
    assert current.revision == form.revision
    assert current.edit_token != form.edit_token
    send = mocker.patch.object(control, 'exchange')
    update = ConfigurationUpdateRequestSchema.model_validate(
        {
            'operation_id': uuid4(),
            'revision': form.revision,
            'edit_token': form.edit_token,
            'action': 'save',
            'changes': [{'section': 'salt', 'name': 'loop_interval', 'value': 120}],
        }
    )
    for token in (None, form.edit_token):
        with pytest.raises(ConfigurationConflictException):
            await control.ConfigurationOperations(service).submit(
                master.master_id, update.model_copy(update={'edit_token': token}), 'admin'
            )
    send.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize('repeat_edit', [True, False])
async def test_apply_retry_is_embedded_and_idempotent(controller, mocked_db, mocker, repeat_edit):
    from uuid import uuid4

    from saltbox_bridge_messages import BridgeConfigurationCommandResponse
    from saltbox_core.masters.services import configuration_operations as control

    service, master = controller

    def state(running, saved):
        data = snapshot(running, saved)
        data.running.bridge['expire'] = 0
        return data

    await service.record_configuration(master, 1, state(60, 60), None)
    request = ConfigurationUpdateRequestSchema.model_validate(
        {
            'operation_id': uuid4(),
            'revision': 1,
            'action': 'save_apply',
            'changes': [{'section': 'salt', 'name': 'loop_interval', 'value': 120}],
        }
    )

    def reply(result, running):
        return BridgeConfigurationCommandResponse(
            master=master.master_id,
            operation_id=request.operation_id,
            nonce=uuid4(),
            result=result,
            snapshot=state(running, 120),
        )

    exchange = mocker.patch.object(
        control,
        'exchange',
        side_effect=[reply('restarting', 60), reply('failed', 60), reply('restarting', 60), reply('applied', 120)],
    )
    ops = control.ConfigurationOperations(service)
    waiting = await ops.submit(master.master_id, request, 'alice')
    assert waiting.revision == 2 and not waiting.editable
    await ops.reconcile(master)
    failed = await service.get_configuration(master.master_id)
    assert failed.operation.result == 'failed'
    assert failed.revision == 2
    retry = ConfigurationUpdateRequestSchema(operation_id=uuid4(), revision=2, action='apply', changes=[])
    if repeat_edit:
        retry = request.model_copy(update={'operation_id': uuid4(), 'revision': 2})
    await ops.submit(master.master_id, retry, 'bob')
    await ops.reconcile(master)
    for repeat, actor in [(request, 'alice'), (retry, 'bob')]:
        view = await ops.submit(master.master_id, repeat, actor)
        assert view.revision == 2 and view.operation.result == 'applied'
    assert [call.args[2] for call in exchange.await_args_list] == ['save_apply', 'status', 'apply', 'status']
    docs = mocked_db['master_configurations'].collection
    assert docs.count_documents({}) == 2
    assert docs.find_one({'revision': 1})['attempts'] == []
    doc = docs.find_one({'revision': 2})
    assert doc['status'] == 'applied'
    assert [a['operation_id'] for a in doc['attempts']] == [str(request.operation_id), str(retry.operation_id)]
    assert [a['result'] for a in doc['attempts']] == ['failed', 'applied']
    assert all(a['finished_at'] for a in doc['attempts'])
    assert doc['attempts'][0]['actor'] == 'alice'
    latest = (await service.configuration_history(master.master_id, 0, 1)).data[0]
    assert (latest.actor, latest.result) == ('bob', 'applied')
    assert latest.confirmed_at.replace(tzinfo=None) == doc['attempts'][-1]['finished_at'].replace(tzinfo=None)
    assert 'configuration_operation' not in mocked_db['master'].collection.find_one()


@pytest.mark.asyncio
@pytest.mark.parametrize('result', ['unknown', 'restarting', 'conflict'])
async def test_external_snapshot_does_not_hide_attempt(controller, mocker, result):
    from uuid import uuid4

    from saltbox_bridge_messages import BridgeConfigurationCommandResponse
    from saltbox_core.masters.services import configuration_operations as control

    service, master = controller
    await service.record_configuration(master, 1, snapshot(), None)
    request = ConfigurationUpdateRequestSchema(operation_id=uuid4(), revision=1, action='apply', changes=[])
    reply = BridgeConfigurationCommandResponse(
        master=master.master_id,
        operation_id=request.operation_id,
        nonce=uuid4(),
        result=result,
        snapshot=snapshot(saved=90),
    )
    send = mocker.patch.object(control, 'exchange', return_value=reply)
    ops = control.ConfigurationOperations(service)
    view = await ops.submit(master.master_id, request, 'alice')
    assert view.operation.result == result
    assert view.editable == (result == 'conflict')
    if result in {'unknown', 'restarting'}:
        assert view.revision == 1
        assert await ops.reconcile(master)
        assert [call.args[2] for call in send.await_args_list] == ['apply', 'status']
    else:
        assert view.revision == 2
        assert (await service.get_configuration(master.master_id)).operation.result == result
        assert (await service.configuration_history(master.master_id, 0, 1)).data[0].actor is None


@pytest.mark.asyncio
@pytest.mark.parametrize('action', ['save', 'save_apply'])
async def test_terminal_receipt_wins_over_later_status_request(controller, mocker, action):
    from uuid import uuid4

    from saltbox_bridge_messages import BridgeConfigurationCommandResponse
    from saltbox_core.masters.services import configuration_operations as control

    service, master = controller
    original = snapshot()
    original.running.bridge['expire'] = 0
    await service.record_configuration(master, 1, original, None)
    ops = control.ConfigurationOperations(service)
    request = ConfigurationUpdateRequestSchema(
        operation_id=uuid4(),
        revision=1,
        action=action,
        changes=[{'section': 'salt', 'name': 'loop_interval', 'value': 120}],
    )
    expected = 'saved' if action == 'save' else 'applied'

    async def concurrent_status(_master, _record, command, _expected):
        result = 'unknown'
        returned = None
        if command == action:
            await ops.reconcile(master)
            result = expected
            returned = snapshot(60 if action == 'save' else 120, 120)
            returned.running.bridge['expire'] = 0
        return BridgeConfigurationCommandResponse(
            master=master.master_id, operation_id=request.operation_id, nonce=uuid4(), result=result, snapshot=returned
        )

    exchange = mocker.patch.object(control, 'exchange', side_effect=concurrent_status)
    mocker.patch.object(control, 'time_ns', side_effect=[10000, 20000])
    view = await ops.submit(master.master_id, request, 'alice')
    assert view.operation.result == expected and view.editable
    assert [call.args[2] for call in exchange.await_args_list] == [action, 'status']
    assert (await service.get_configuration(master.master_id)).revision == 2
    await service.record_configuration(master, 15, snapshot(), None)
    assert (await service.get_configuration(master.master_id)).revision == 2


@pytest.mark.asyncio
@pytest.mark.parametrize('edit_interval', [False, True])
async def test_retry_saved_custom_deletion_only_sends_new_changes(controller, mocker, edit_interval):
    from uuid import uuid4

    from saltbox_bridge_messages import BridgeConfigurationCommandResponse
    from saltbox_core.masters.services import configuration_operations as control

    service, master = controller
    state = snapshot()
    state.running.bridge['expire'] = 0
    state.catalog = {}
    state.running.custom = state.saved.custom = {'foo': 'true'}
    await service.record_configuration(master, 1, state, None)
    request = ConfigurationUpdateRequestSchema(
        operation_id=uuid4(),
        revision=1,
        action='save_apply',
        changes=[{'section': 'salt', 'custom': True, 'name': 'foo', 'value': None}],
    )

    async def reply(_master, record, action, _expected):
        if state.saved.custom:
            assert record.changes.custom == {'foo': None}
            state.saved.custom = {}
            result = 'failed'
        else:
            assert not record.changes.custom
            assert record.changes.salt == ({'loop_interval': 120} if edit_interval else {})
            state.saved.salt.update(record.changes.salt)
            state.running.salt.update(record.changes.salt)
            state.running.custom = {}
            result = 'applied'
        return BridgeConfigurationCommandResponse(
            master=master.master_id,
            operation_id=record.operation_id,
            nonce=uuid4(),
            result=result,
            snapshot=state,
        )

    exchange = mocker.patch.object(control, 'exchange', side_effect=reply)
    ops = control.ConfigurationOperations(service)
    failed = await ops.submit(master.master_id, request, 'alice')
    assert failed.operation.result == 'failed' and failed.revision == 2
    changes = [change.model_dump() for change in request.changes]
    if edit_interval:
        changes.append({'section': 'salt', 'name': 'loop_interval', 'value': 120})
    retry = ConfigurationUpdateRequestSchema(operation_id=uuid4(), revision=2, action='save_apply', changes=changes)
    result = await ops.submit(master.master_id, retry, 'alice')
    assert result.operation.result == 'applied' and result.revision == (3 if edit_interval else 2)
    assert [call.args[2] for call in exchange.await_args_list] == [
        'save_apply',
        'save_apply' if edit_interval else 'apply',
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize('pending', [False, True])
async def test_external_running_change_preserves_applied_version(controller, pending):
    service, master = controller
    for sequence, level in enumerate(('INFO', 'DEBUG'), 1):
        current = snapshot(60 if pending and sequence == 1 else 120, 120)
        current.running.bridge.update(expire=0, log_level=level)
        await service.record_configuration(master, sequence, current, None)

    history = await service.configuration_history(master.master_id, 0, 10)
    assert history.total == 2
    latest = history.data[0]
    assert latest.revision == 2 and latest.actor is None
    changes = {item.name: item.values for item in latest.changes}
    assert changes['log_level'] == {'before': 'INFO', 'after': 'DEBUG'}
    if pending:
        assert changes['loop_interval'] == {'before': 60, 'after': 120}


@pytest.mark.asyncio
@pytest.mark.parametrize(('count', 'value'), [(128, 'true'), (8, '"' + 'x' * 16382 + '"')])
async def test_custom_limits_apply_to_whole_configuration_before_reserving(controller, mocker, count, value):
    from uuid import uuid4

    from saltbox_core.masters.exceptions import InvalidConfigurationException
    from saltbox_core.masters.services import configuration_operations as control

    service, master = controller
    initial = snapshot()
    initial.catalog = {}
    initial.saved.custom = {f'option_{i}': value for i in range(count)}
    await service.record_configuration(master, 1, initial, None)
    request = ConfigurationUpdateRequestSchema(
        operation_id=uuid4(),
        revision=1,
        action='save',
        changes=[{'section': 'salt', 'name': 'additional', 'value': 'true', 'custom': True}],
    )
    ops = control.ConfigurationOperations(service)
    dispatch = mocker.patch.object(ops, 'dispatch')
    with pytest.raises(InvalidConfigurationException) as error:
        await ops.submit(master.master_id, request, 'alice')
    assert error.value.status_code == 422
    dispatch.assert_not_awaited()
    assert (await service.get_configuration(master.master_id)).revision == 1

    # Free space in the same edit. Only the resulting configuration must fit.
    request.changes.append(request.changes[0].model_copy(update={'name': 'option_0', 'value': None}))
    await ops.submit(master.master_id, request, 'alice')
    dispatch.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize('late', [False, True])
async def test_confirmed_transport_change_closes_intermediate_tcp_signal(controller, mocked_db, mocker, late):
    from datetime import UTC, datetime, timedelta
    from uuid import uuid4

    from saltbox_bridge_messages import BridgeConfigurationCommandResponse
    from saltbox_core.masters.services import configuration_operations as control
    from saltbox_core.monitoring import presence

    service, master = controller
    before = datetime(2026, 12, 15, 15, tzinfo=UTC)
    requested = before + timedelta(minutes=1)
    tick = requested + timedelta(seconds=2)
    confirmed = requested + timedelta(seconds=5)
    await mocked_db['master'].update_one({'_id': master.id}, {'$set': {'created': before}})
    client = await mocked_db['minions'].insert_one({'master': master.master_id, 'minion_id': 'm', 'created': before})
    current = snapshot()
    current.running.bridge['expire'] = 0
    for values in (current.running, current.saved):
        values.salt.update(transport='tcp', presence_events=True, minion_data_cache=True)
    mocker.patch('saltbox_core.masters.services.master_service.utc_now', side_effect=[before, confirmed])
    mocker.patch('saltbox_core.masters.services.configuration.utc_now', return_value=confirmed)
    mocker.patch.object(control, 'utc_now', return_value=requested)
    mocker.patch.object(presence, 'utc_now', return_value=confirmed)
    await service.record_configuration(master, 1, current, None)
    request = ConfigurationUpdateRequestSchema(
        operation_id=uuid4(),
        revision=1,
        action='save_apply',
        changes=[{'section': 'salt', 'name': 'transport', 'value': 'zeromq'}],
    )
    if not late:
        await service.presence.observe(master.master_id, tick, ['m'])
    current.running.salt['transport'] = current.saved.salt['transport'] = 'zeromq'
    mocker.patch.object(
        control,
        'exchange',
        return_value=BridgeConfigurationCommandResponse(
            master=master.master_id,
            operation_id=request.operation_id,
            nonce=uuid4(),
            result='applied',
            snapshot=current,
        ),
    )
    view = await control.ConfigurationOperations(service).submit(master.master_id, request, 'alice')
    assert view.operation.result == 'applied'
    if late:
        await service.presence.observe(master.master_id, tick, ['m'])
    row = await mocked_db['minions'].find_one({'_id': client.inserted_id})
    assert row['presence_status'] == 'unknown'
    assert not await mocked_db['availability_periods'].find_one({'subject_id': client.inserted_id, 'ended_at': None})


@pytest.mark.asyncio
@pytest.mark.parametrize('received_before_apply', [False, True])
async def test_delayed_loss_without_previous_settings(controller, mocked_db, mocker, received_before_apply):
    from datetime import UTC, datetime, timedelta

    from saltbox_core.monitoring import presence

    service, master = controller
    before = datetime(2026, 12, 15, 15, tzinfo=UTC)
    applied = before + timedelta(minutes=5)
    await mocked_db['master'].update_one({'_id': master.id}, {'$set': {'created': before}})
    client = await mocked_db['minions'].insert_one({'master': master.master_id, 'minion_id': 'm', 'created': before})
    current = snapshot()
    current.running.bridge['expire'] = 0
    current.running.salt.update(transport='tcp', presence_events=True)
    current.saved.salt.update(transport='tcp', presence_events=False)
    mocker.patch('saltbox_core.masters.services.master_service.utc_now', side_effect=[before, applied])
    mocker.patch.object(presence, 'utc_now', return_value=applied)
    await service.record_configuration(master, 1, current, None)
    await service.presence.observe(master.master_id, before + timedelta(seconds=1), ['m'])
    loss = before + timedelta(minutes=2)
    if received_before_apply:
        await service.presence.observe(master.master_id, loss, [], lost=['m'])
    current.running.salt['presence_events'] = False
    await service.record_configuration(master, 2, current, None)
    await service.presence.observe(master.master_id, loss, [], lost=['m'])
    rows = list(
        mocked_db['availability_periods'].collection.find({'subject_id': client.inserted_id}).sort('started_at')
    )
    if received_before_apply:
        assert [row['status'] for row in rows] == ['online', 'offline']
        assert rows[1]['ended_at'] == applied.replace(tzinfo=None)
    else:
        assert [row['status'] for row in rows] == ['online']
    assert rows[0]['ended_at'] == loss.replace(tzinfo=None)
    row = await mocked_db['minions'].find_one({'_id': client.inserted_id})
    assert row['presence_status'] == 'unknown'
    assert (await service.configuration_history(master.master_id, 0, 10)).total == 1


@pytest.mark.asyncio
async def test_partial_apply_records_observed_version(controller):
    service, master = controller
    await service.record_configuration(master, 1, snapshot(60, 120), None)
    await service.record_configuration(master, 2, snapshot(120, 120), None)
    current = snapshot(120, 120)
    current.running.bridge['expire'] = 0
    await service.record_configuration(master, 3, current, None)
    original = await service.configurations.get({'controller_id': master.id, 'revision': 1})
    version = await service.configurations.get({'controller_id': master.id, 'revision': 2})
    assert original.snapshot.running.salt['loop_interval'] == 60
    assert version.status == 'applied'
    assert (await service.configuration_history(master.master_id, 0, 10)).total == 2


@pytest.mark.asyncio
async def test_reservation_limit_keeps_space_for_receipt(controller, mocker):
    from uuid import uuid4

    from saltbox_bridge_messages import BridgeConfigurationCommandResponse
    from saltbox_core.masters.exceptions import ConfigurationConflictException
    from saltbox_core.masters.repositories import configuration
    from saltbox_core.masters.services import configuration_operations as control

    service, master = controller
    await service.record_configuration(master, 1, snapshot(), None)
    request = ConfigurationUpdateRequestSchema(operation_id=uuid4(), revision=1, action='apply', changes=[])
    ops = control.ConfigurationOperations(service)
    send = mocker.patch.object(control, 'exchange')
    mocker.patch.object(configuration, 'MAX_RESERVATION_BYTES', 1)
    with pytest.raises(ConfigurationConflictException):
        await ops.submit(master.master_id, request, 'alice')
    send.assert_not_awaited()
    assert (await service.get_configuration(master.master_id)).operation is None
    mocker.patch.object(configuration, 'MAX_RESERVATION_BYTES', 2**20)

    async def fail(*_args):
        mocker.patch.object(configuration, 'MAX_RESERVATION_BYTES', 1)
        return BridgeConfigurationCommandResponse(
            master=master.master_id,
            operation_id=request.operation_id,
            nonce=uuid4(),
            result='failed',
            snapshot=snapshot(),
        )

    send.side_effect = fail
    assert (await ops.submit(master.master_id, request, 'alice')).operation.result == 'failed'


@pytest.mark.asyncio
@pytest.mark.parametrize(('action', 'value', 'revision'), [('save', 120, 2), ('save', 150, 3), ('apply', 90, 3)])
async def test_failed_write_preserves_proposal(controller, mocker, action, value, revision):
    from uuid import uuid4

    from saltbox_bridge_messages import BridgeConfigurationCommandResponse
    from saltbox_core.masters.services import configuration_operations as control

    service, master = controller
    ops = control.ConfigurationOperations(service)
    old = snapshot(60, 90)
    old.running.bridge['expire'] = 0
    await service.record_configuration(master, 1, old, None)

    def request(number, mode, seconds):
        changes = [] if mode == 'apply' else [{'section': 'salt', 'name': 'loop_interval', 'value': seconds}]
        return ConfigurationUpdateRequestSchema(revision=number, action=mode, operation_id=uuid4(), changes=changes)

    async def exchange(mid, attempt, mode, expected):
        during = await service.get_configuration(mid)
        assert not during.editable and during.operation.operation_id == attempt.operation_id
        if during.operation.actor == 'alice':
            assert during.revision == 2
            result, actual = 'failed', old
        else:
            assert during.revision == revision
            result = 'applied' if mode == 'apply' else 'saved'
            actual = snapshot(value if mode == 'apply' else 60, value)
            actual.running.bridge['expire'] = 0
        return BridgeConfigurationCommandResponse(
            master=mid, operation_id=attempt.operation_id, nonce=uuid4(), result=result, snapshot=actual
        )

    send = mocker.patch.object(control, 'exchange', side_effect=exchange)
    first = request(1, 'save', 120)
    failed = await ops.submit(master.master_id, first, 'alice')
    assert failed.operation.result == 'failed' and failed.parameters[0].values['saved'] == 90
    await ops.submit(master.master_id, first, 'alice')
    view = await ops.submit(master.master_id, request(2, action, value), 'bob')
    assert send.await_count == 2 and view.revision == revision
    assert view.parameters[0].values['saved'] == value
    version = await service.configurations.get({'controller_id': master.id, 'revision': 2})
    assert version.target.saved.salt['loop_interval'] == 120
    assert len(version.attempts) == (2 if revision == 2 else 1)
    if revision == 3:
        assert version.saved_at is None and version.status == 'failed'


@pytest.mark.asyncio
async def test_reject_keeps_missed_deadline(controller, mocked_db, mocker):
    from datetime import UTC, datetime, timedelta

    service, master = controller
    due = datetime(2026, 1, 1, tzinfo=UTC)
    mocker.patch('saltbox_core.masters.services.master_service.utc_now', return_value=due + timedelta(minutes=4))
    await mocked_db['master'].update_one({'_id': master.id}, {'$set': {'ping_due': due, 'availability': 'available'}})
    periods = mocked_db['availability_periods']
    await periods.insert_one(
        {
            'kind': 'master',
            'subject_id': master.id,
            'master_id': master.master_id,
            'status': 'available',
            'started_at': due - timedelta(minutes=1),
            'ended_at': None,
        }
    )
    await service.reject(master.id)
    period = await periods.find_one({'subject_id': master.id})
    assert period['ended_at'].replace(tzinfo=UTC) == due


@pytest.mark.asyncio
async def test_confirmed_restart_invalidates_tcp_observations(controller, mocker):
    from uuid import uuid4

    from saltbox_bridge_messages import BridgeConfigurationCommandResponse
    from saltbox_core.masters.services import configuration_operations as control

    service, master = controller
    pause = mocker.patch('saltbox_core.monitoring.presence.PresenceService.pause_observations')
    current = snapshot()
    current.running.salt.update(transport='tcp', presence_events=True)
    current.saved.salt.update(transport='tcp', presence_events=True)
    await service.record_configuration(master, 1, current, None)

    request = ConfigurationUpdateRequestSchema(operation_id=uuid4(), revision=1, action='apply', changes=[])

    def reply(result):
        return BridgeConfigurationCommandResponse(
            master=master.master_id, operation_id=request.operation_id, nonce=uuid4(), result=result, snapshot=current
        )

    failed = reply('failed').model_copy(deep=True)
    current.running.bridge['expire'] = 0
    mocker.patch.object(control, 'exchange', side_effect=[failed, reply('applied')])
    ops = control.ConfigurationOperations(service)
    await ops.submit(master.master_id, request, 'alice')
    pause.assert_not_awaited()
    request.operation_id = uuid4()
    mocker.patch.object(control, 'utc_now', return_value=control.utc_now().replace(microsecond=123000))
    view = await ops.submit(master.master_id, request, 'bob')
    pause.assert_awaited_once()
    assert pause.await_args.args[1] == view.operation.requested_at
