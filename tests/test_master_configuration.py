from types import SimpleNamespace
from uuid import uuid4

import pytest
import pytest_asyncio
from fastapi import BackgroundTasks
from pydantic import ValidationError

from saltbox_bridge_messages import (
    BridgeConfigurationCommandResponse,
    BridgeConfigurationResponse,
    ConfigurationValues,
    ControllerConfiguration,
    MasterStatus,
    OptionHint,
    SshPubKeyModel,
)
from saltbox_core.masters.exceptions import ConfigurationExchangeException, InvalidConfigurationException
from saltbox_core.masters.repositories.master_repository import MasterRepository
from saltbox_core.masters.schemas.configuration import ConfigurationUpdateRequestSchema
from saltbox_core.masters.schemas.master_schemas import MasterCreateSchema
from saltbox_core.masters.services import configuration_audit as audit
from saltbox_core.masters.services.configuration_operations import ConfigurationOperations, build_target
from saltbox_core.masters.services.master_service import get_master_service
from saltbox_sdk.db.schemas_base import UserShort


def snapshot(running=60, saved=60):
    return ControllerConfiguration(
        managed=ConfigurationValues(salt={'loop_interval': saved}, bridge={}),
        catalog={},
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
    mocker.patch.object(audit.broker, 'connect')
    mocker.patch.object(audit.publisher, 'publish')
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
    await service.repo.update(oid, {'availability': 'available'})
    return service, await service.get(query=oid)


@pytest.mark.parametrize(
    'invalid', [{'transport': 'private-marker'}, {'presence_events': 1}, {'password': 'private-marker'}]
)
def test_contract_rejects_unexpected_values(invalid):
    with pytest.raises(ValidationError) as error:
        ConfigurationValues.model_validate({'salt': invalid, 'bridge': {}})
    assert 'private-marker' not in str(error.value)


@pytest.mark.asyncio
@pytest.mark.parametrize(('ping', 'configuration', 'missing'), [(0, 0, False), (1, 0, True), (1, 1, False)])
async def test_bridge_configuration_support(mocker, ping, configuration, missing):
    from saltbox_core.masters.services.configuration import missing_configuration_channel

    client = mocker.patch('saltbox_core.masters.services.configuration.get_redis_now')
    redis = client.return_value.__aenter__.return_value
    redis.pubsub_numsub = mocker.AsyncMock(return_value=[('ping', ping), ('configuration', configuration)])
    assert await missing_configuration_channel('test-master') is missing
    redis.pubsub_numsub.assert_awaited_once_with('master_test-master_ping', 'master_test-master_configuration')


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
    from saltbox_core.masters.services.configuration_operations import build_target

    body = ConfigurationUpdateRequestSchema.model_validate(
        {
            'operation_id': uuid4(),
            'action': 'save',
            'changes': [{'section': 'salt', 'name': field, 'value': value}],
        }
    )
    with pytest.raises(MasterServiceException) as err:
        build_target(SimpleNamespace(parameters=parameters(snapshot())), body, snapshot().managed)
    assert err.value.status_code == 422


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

    state = snapshot()
    state.running.bridge['expire'] = 0
    state.saved.salt.update(log_level='warning', log_level_logfile=None)
    state.running.salt.update(log_level='warning', log_level_logfile='warning')
    assert state.is_applied()
    assert not any(row.pending for row in parameters(state))
    state.running.salt['log_level_logfile'] = 'error'
    assert not state.is_applied()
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
async def test_bulk_delete_only_removes_matching_controller_periods(controller, mocked_db):
    service, master = controller
    periods = mocked_db['availability_periods'].collection
    periods.insert_many([{'kind': kind, 'subject_id': master.id} for kind in ('master', 'minion')])

    assert await service.delete_many({'master_id': master.master_id}) == 1
    assert [row['kind'] for row in periods.find()] == ['minion']


@pytest.fixture
def locks(mocker):
    lock = mocker.AsyncMock()
    lock.acquire.return_value = True
    lock.owned.return_value = True
    mocker.patch('saltbox_core.masters.services.configuration_lock.AsyncRedisLockFactory.create', return_value=lock)
    return lock


def request(action='save', changes=None):
    return ConfigurationUpdateRequestSchema(
        operation_id=uuid4(), session_id=uuid4(), action=action, changes=changes or []
    )


@pytest.mark.asyncio
async def test_card_and_external_change(controller, locks, mocked_db):
    service, master = controller
    name = master.master_id
    assert not (await service.get_configuration(name)).editable
    for value in [snapshot(), snapshot(), snapshot(saved=120), snapshot(saved=120)]:
        await service.record_configuration(await service.configuration_card(name), value, locks)
    doc = mocked_db['master'].collection.find_one({})
    assert set(doc['configuration']) == {'running', 'saved', 'managed', 'catalog', 'confirmed_at'}
    assert doc['bridge_version'] == '0.4.0' and doc['salt_version'] == '3008.5'
    view = await service.get_configuration(name)
    assert view.editable and view.parameters[0].managed and view.parameters[0].pending
    assert 'session_id' not in view.model_dump()
    audit.publisher.publish.assert_awaited_once()
    event = audit.publisher.publish.await_args.args[0]
    assert event.subject_type == 'system' and event.subject_id is None
    assert event.details['changes'] == [{'section': 'salt', 'name': 'loop_interval', 'before': 60, 'after': 120}]


@pytest.mark.asyncio
@pytest.mark.parametrize('external', [False, True])
@pytest.mark.parametrize('interval', [120, 60])
async def test_audit_override_and_reset_use_saved_values(controller, locks, external, interval):
    service, master = controller
    name = master.master_id
    context = None if external else audit.actor(UserShort(sub='admin'))
    inherited = snapshot()
    inherited.managed.salt.clear()
    overridden = snapshot(saved=interval)
    for value in [inherited, overridden, inherited, inherited]:
        await service.record_configuration(await service.configuration_card(name), value, locks, context)

    added, removed = [call.args[0] for call in audit.publisher.publish.await_args_list]
    for event in (added, removed):
        assert event.action == ('master.configuration.external' if external else 'master.configuration.save')
        assert event.subject_id == (None if external else 'admin')
    field = {'section': 'salt', 'name': 'loop_interval'}
    assert added.details['changes'] == [{**field, 'before': 60, 'after': interval, 'override': 'added'}]
    assert removed.details['changes'] == [{**field, 'before': interval, 'after': 60, 'override': 'removed'}]


def test_audit_distinguishes_null_from_missing_and_scopes_user_changes():
    before = snapshot()
    after = snapshot()
    after.saved.salt['auto_accept'] = True
    after.managed.bridge['expire'] = after.saved.bridge['expire'] = None
    after.managed.custom['state_output_diff'] = after.saved.custom['state_output_diff'] = 'false'
    changes = [
        {'section': 'bridge', 'name': 'expire', 'before': 0, 'after': None, 'override': 'added'},
        {'section': 'custom', 'name': 'state_output_diff', 'after': 'false', 'override': 'added'},
    ]
    assert audit.differences(before, after, external=False) == changes
    assert audit.differences(before, after, external=True) == [
        {'section': 'salt', 'name': 'auto_accept', 'after': True},
        *changes,
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize('bad', ['unsupported', 'old', 'malformed', 'wrong', 'read_failed'])
async def test_refresh_failure_only_in_response(controller, locks, bad, mocker):
    service, master = controller
    name = master.master_id
    value = snapshot()
    await service.record_configuration(await service.configuration_card(name), value, locks)
    before = await service.get_configuration(name)
    response = BridgeConfigurationResponse(master=name, schema_version=1, configuration=value).model_dump()
    if bad == 'unsupported':
        response['schema_version'] = 2
    if bad == 'old':
        del response['configuration']['managed']
    if bad == 'malformed':
        response['configuration']['extra'] = 'private-marker'
    if bad == 'wrong':
        response['master'] = 'other'
    if bad == 'read_failed':
        response.update(configuration=None, error='read_failed')
    mocker.patch(
        'saltbox_core.event_bus.redis.masters_bus.send_message_and_wait_response_to_master', return_value=response
    )
    view = await service.refresh_configuration(name)
    assert view.error == (
        {'old': 'unsupported', 'unsupported': 'unsupported', 'read_failed': 'read_failed'}.get(bad, 'invalid_response')
    )
    assert await service.get_configuration(name) == before
    audit.publisher.publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_lost_lock_discards_response(controller, locks):
    service, master = controller
    locks.owned.return_value = False
    with pytest.raises(ConfigurationExchangeException):
        await service.record_configuration(await service.configuration_card(master.master_id), snapshot(), locks)
    assert not (await service.get_configuration(master.master_id)).confirmed_at


@pytest.mark.asyncio
async def test_save_and_apply_with_separate_actors(controller, locks, mocker):
    service, master = controller
    name = master.master_id

    async def record(value):
        await service.record_configuration(await service.configuration_card(name), value, locks)

    await record(snapshot())
    operations = ConfigurationOperations(service)

    async def send(command, *args, **kwargs):
        assert command.managed.salt == {'loop_interval': 120}
        return BridgeConfigurationCommandResponse(
            master=name,
            operation_id=command.operation_id,
            nonce=command.nonce,
            result='saved' if command.action == 'save' else 'restarting',
            snapshot=snapshot(saved=120),
        ).model_dump()

    mocker.patch('saltbox_core.event_bus.redis.masters_bus.send_message_and_wait_response_to_master', send)
    tasks = BackgroundTasks()
    saved = await operations.submit(
        name,
        request(changes=[{'section': 'salt', 'name': 'loop_interval', 'value': 120}]),
        UserShort(sub='first'),
        tasks,
    )
    assert saved.result == 'saved' and saved.parameters[0].pending
    started = await operations.submit(name, request('apply'), UserShort(sub='second'), tasks)
    assert started.result == 'restarting'
    mocker.patch('saltbox_core.masters.services.configuration_operations.asyncio.sleep')
    mocker.patch(
        'saltbox_core.masters.repositories.configuration.utc_now', return_value=started.confirmed_at.replace(year=2035)
    )
    await record(snapshot(saved=120))
    intermediate = await service.configuration_card(name)
    value = snapshot(120, 120)
    value.running.bridge['expire'] = 0
    await record(value)
    final = await service.configuration_card(name)
    read = mocker.patch.object(service, 'configuration_card', side_effect=[intermediate, final])
    await tasks()
    assert read.await_count == 2
    events = [call.args[0] for call in audit.publisher.publish.await_args_list]
    assert [(event.action, event.subject_id) for event in events] == [
        ('master.configuration.save', 'first'),
        ('master.configuration.apply', 'second'),
    ]
    assert events[-1].details['result'] == 'applied'


@pytest.mark.asyncio
async def test_noop_apply_and_override_reset(controller, locks, mocker):
    service, master = controller
    name = master.master_id
    value = snapshot()
    value.running.bridge['expire'] = 0
    value.saved.salt.update(log_level_logfile='info', presence_events=True)
    value.running.salt.update(value.saved.salt)
    await service.record_configuration(await service.configuration_card(name), value, locks)
    send = mocker.patch('saltbox_core.masters.services.configuration_operations.exchange')
    view = await ConfigurationOperations(service).submit(
        name, request('apply'), UserShort(sub='first'), BackgroundTasks()
    )
    send.assert_not_awaited()
    assert view.result == 'applied'
    body = request(
        changes=[
            {'section': 'salt', 'name': 'loop_interval', 'value': None, 'reset': True},
            {'section': 'salt', 'name': 'log_level_logfile', 'value': None},
        ]
    )
    assert build_target(view, body, value.managed).salt == {'log_level_logfile': None}
    for action in [{'value': False}, {'value': None, 'reset': True}, {'value': 'false', 'custom': True}]:
        with pytest.raises(InvalidConfigurationException):
            build_target(
                view, request(changes=[{'section': 'salt', 'name': 'presence_events', **action}]), value.managed
            )


def test_openapi_and_permissions():
    from saltbox_core.masters.routers.master_route import router

    paths = {
        route.path.split('/configuration')[-1]: route.openapi_extra
        for route in router.routes
        if '/configuration' in route.path
    }
    assert set(paths) == {'', '/refresh', '/operations', '/edit', '/edit/renew', '/edit/release'}
    for path in ['/operations', '/edit', '/edit/renew', '/edit/release']:
        assert paths[path]['x-opa-policy'] == 'core.masters.configuration'


@pytest.mark.asyncio
async def test_ready_refreshes_existing_snapshot_and_coalesces_reconnection(controller, locks, mocker):
    service, master = controller
    name = master.master_id
    await service.record_configuration(await service.configuration_card(name), snapshot(), locks)
    previous = await service.get_configuration(name)
    value = snapshot()
    value.bridge_version = '0.5.0'
    send = mocker.patch(
        'saltbox_core.event_bus.redis.masters_bus.send_message_and_wait_response_to_master',
        return_value=BridgeConfigurationResponse(master=name, schema_version=1, configuration=value).model_dump(),
    )
    mocker.patch(
        'saltbox_core.masters.repositories.configuration.utc_now', return_value=previous.confirmed_at.replace(year=2035)
    )
    await service.on_connect(name, None)
    await service.on_connect(name, previous.confirmed_at)
    assert (await service.get_configuration(name)).bridge_version == '0.5.0'
    send.assert_awaited_once()
    await service.refresh_configuration(name)
    assert send.await_count == 2
    audit.publisher.publish.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize('mismatch', ['master', 'nonce', 'operation_id'])
async def test_foreign_receipt_does_not_update_card(controller, locks, mocker, mismatch):
    service, master = controller
    name = master.master_id
    await service.record_configuration(await service.configuration_card(name), snapshot(), locks)
    before = await service.get_configuration(name)

    async def send(command, *args, **kwargs):
        response = BridgeConfigurationCommandResponse(
            master=name,
            operation_id=command.operation_id,
            nonce=command.nonce,
            result='saved',
            snapshot=snapshot(saved=120),
        ).model_dump()
        response[mismatch] = 'other' if mismatch == 'master' else uuid4()
        return response

    mocker.patch('saltbox_core.event_bus.redis.masters_bus.send_message_and_wait_response_to_master', send)
    response = await ConfigurationOperations(service).submit(
        name,
        request(changes=[{'section': 'salt', 'name': 'loop_interval', 'value': 120}]),
        UserShort(sub='first'),
        BackgroundTasks(),
    )
    assert response.result == 'unknown'
    assert await service.get_configuration(name) == before
    audit.publisher.publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_audit_outage_does_not_repeat_or_undo_a_save(controller, locks, mocker):
    service, master = controller
    name = master.master_id
    await service.record_configuration(await service.configuration_card(name), snapshot(), locks)
    audit.broker.connect.side_effect = OSError('private-marker')
    warning = mocker.patch.object(audit.logger, 'warning')
    send = mocker.patch(
        'saltbox_core.masters.services.configuration_operations.exchange',
        return_value=SimpleNamespace(result='saved', snapshot=snapshot(saved=120)),
    )
    response = await ConfigurationOperations(service).submit(
        name,
        request(changes=[{'section': 'salt', 'name': 'loop_interval', 'value': 120}]),
        UserShort(sub='first'),
        BackgroundTasks(),
    )
    send.assert_awaited_once()
    assert response.result == 'saved'
    assert (await service.configuration_card(name)).configuration.saved.salt['loop_interval'] == 120
    audit.publisher.publish.assert_not_awaited()
    warning.assert_called_once()
    assert 'private-marker' not in str(warning.call_args)


@pytest.mark.asyncio
async def test_catalog_is_scoped_to_its_controller(controller, locks):
    service, master = controller
    other = 'other-master'
    await service.create(
        MasterCreateSchema(
            master_id=other,
            title='Other',
            status=MasterStatus.ACCEPTED,
            salt_conf_pubkey=master.salt_conf_pubkey,
            sshfs_pubkey=master.sshfs_pubkey,
        )
    )
    for name, kind in [(master.master_id, 'integer'), (other, 'boolean'), (master.master_id, 'string')]:
        value = snapshot()
        value.catalog = {'extra_setting': OptionHint(kinds=[kind])}
        await service.record_configuration(await service.configuration_card(name), value, locks)
    first = await service.get_configuration(master.master_id)
    second = await service.get_configuration(other)
    assert first.catalog['extra_setting'].kinds == ['string']
    assert second.catalog['extra_setting'].kinds == ['boolean']
    update = request(changes=[{'section': 'salt', 'name': 'extra_setting', 'custom': True, 'value': 'false'}])
    with pytest.raises(InvalidConfigurationException):
        build_target(first, update, snapshot().managed)
    assert build_target(second, update, snapshot().managed).custom == {'extra_setting': 'false'}
    audit.publisher.publish.assert_not_awaited()
