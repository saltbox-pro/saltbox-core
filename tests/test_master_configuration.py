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
    get_pending_parameters,
)
from saltbox_core.config import logger
from saltbox_core.masters.exceptions import ConfigurationExchangeException, InvalidConfigurationException
from saltbox_core.masters.schemas.configuration import ConfigurationUpdateRequestSchema
from saltbox_core.masters.schemas.master_schemas import MasterCreateSchema
from saltbox_core.masters.services.configuration_audit import differences
from saltbox_core.masters.services.configuration_operations import ConfigurationOperations, build_target
from saltbox_core.masters.services.master_service import get_master_service
from saltbox_core.utilities import audit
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
async def controller(presence_service, mocker):
    async def transact(work):
        return await work(SimpleNamespace(session=None))

    mocker.patch('saltbox_core.masters.services.master_service.transact', transact)
    mocker.patch.object(audit.broker, 'connect')
    mocker.patch.object(audit.publisher, 'publish')
    mocker.patch('saltbox_core.monitoring.services.presence.transact', transact)
    mocker.patch('saltbox_core.masters.services.master_service.missing_configuration_channel', return_value=False)
    service = get_master_service(presence_service.masters, presence_service)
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


def test_saved_null_needs_a_confirmed_running_value():
    from saltbox_core.masters.services.configuration import parameters

    state = snapshot()
    state.saved.bridge['expire'] = None
    assert not get_pending_parameters(state)
    del state.running.bridge['expire']
    assert get_pending_parameters(state) == {('bridge', 'expire')}
    assert [(row.section, row.name) for row in parameters(state) if row.pending] == [('bridge', 'expire')]


def test_pending_includes_custom_additions_changes_and_removals_only():
    from saltbox_core.masters.services.configuration import parameters

    state = snapshot()
    state.running.bridge.update(expire=0, log_level='INFO')
    state.running.custom = {'removed_option': 'null', 'changed_option': '1', 'same_option': 'true'}
    state.saved.custom = {'added_option': 'null', 'changed_option': '1.0', 'same_option': 'true'}
    changed = {'added_option', 'changed_option', 'removed_option'}
    assert get_pending_parameters(state) == {('custom', name) for name in changed}
    assert {row.name for row in parameters(state) if row.pending} == changed


def test_inherited_file_log_level_is_not_pending():
    from saltbox_core.masters.services.configuration import parameters

    state = snapshot()
    state.running.bridge['expire'] = 0
    state.saved.salt.update(log_level='warning', log_level_logfile=None)
    state.running.salt.update(log_level='warning', log_level_logfile='warning')
    assert not get_pending_parameters(state)
    assert not any(row.pending for row in parameters(state))
    state.running.salt['log_level_logfile'] = 'error'
    assert get_pending_parameters(state) == {('salt', 'log_level_logfile')}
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
        await service.record_configuration(await service.get_configuration_card(name), value, locks)
    doc = mocked_db['master'].collection.find_one({})
    assert set(doc['configuration']) == {'running', 'saved', 'managed', 'catalog', 'confirmed_at'}
    assert doc['bridge_version'] == '0.4.0' and doc['salt_version'] == '3008.5'
    view = await service.get_configuration(name)
    assert view.editable and view.parameters[0].managed and view.parameters[0].pending
    assert 'session_id' not in view.model_dump()
    audit.publisher.publish.assert_awaited_once()
    event = audit.publisher.publish.await_args.args[0]
    assert event.subject_type == 'system' and event.subject_id is None
    assert event.resource_id == str(master.id)
    assert event.resource_path == f'/masters/{name}/configuration'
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
        await service.record_configuration(await service.get_configuration_card(name), value, locks, context)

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
    assert differences(before, after, external=False) == changes
    assert differences(before, after, external=True) == [
        {'section': 'salt', 'name': 'auto_accept', 'after': True},
        *changes,
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize('bad', ['unsupported', 'old', 'malformed', 'wrong', 'read_failed', 'both', 'neither'])
async def test_refresh_failure_only_in_response(controller, locks, bad, mocker):
    service, master = controller
    name = master.master_id
    value = snapshot()
    await service.record_configuration(await service.get_configuration_card(name), value, locks)
    before = await service.get_configuration(name)
    response = BridgeConfigurationResponse(master=name, schema_version=1, configuration=value).model_dump()
    if bad == 'unsupported':
        response['schema_version'] = 2
    if bad == 'old':
        del response['configuration']['managed']
    if bad == 'malformed':
        response['configuration']['extra'] = 'private-marker'
    if bad == 'both':
        response['error'] = 'read_failed'
    if bad == 'neither':
        response['configuration'] = None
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
        await service.record_configuration(await service.get_configuration_card(master.master_id), snapshot(), locks)
    assert not (await service.get_configuration(master.master_id)).confirmed_at


@pytest.mark.asyncio
async def test_save_and_apply_with_separate_actors(controller, locks, mocker):
    service, master = controller
    name = master.master_id

    async def record(value):
        await service.record_configuration(await service.get_configuration_card(name), value, locks)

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
    intermediate = await service.get_configuration_card(name)
    value = snapshot(120, 120)
    value.running.bridge['expire'] = 0
    await record(value)
    final = await service.get_configuration_card(name)
    read = mocker.patch.object(service, 'get_configuration_card', side_effect=[intermediate, final])
    await tasks()
    assert read.await_count == 2
    events = [call.args[0] for call in audit.publisher.publish.await_args_list]
    assert [(event.action, event.subject_id) for event in events] == [
        ('master.configuration.save', 'first'),
        ('master.configuration.apply', 'second'),
    ]
    assert all(event.resource_id == str(master.id) for event in events)
    assert events[-1].details['result'] == 'applied'


@pytest.mark.asyncio
async def test_noop_apply_and_override_reset(controller, locks, mocker):
    service, master = controller
    name = master.master_id
    value = snapshot()
    value.running.bridge['expire'] = 0
    value.saved.salt.update(log_level_logfile='info', presence_events=True)
    value.running.salt.update(value.saved.salt)
    await service.record_configuration(await service.get_configuration_card(name), value, locks)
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


@pytest.fixture
def contract_app():
    from fastapi import FastAPI

    from saltbox_core.masters.routers.master_route import router as masters
    from saltbox_core.minion_collections.routers.minion import router as minions
    from saltbox_sdk.exceptions import SaltBoxBaseException
    from saltbox_sdk.fastapi_utils.exception_handlers import custom_http_handler

    app = FastAPI()
    app.include_router(masters)
    app.include_router(minions)
    app.add_exception_handler(SaltBoxBaseException, custom_http_handler)
    return app


def test_openapi_and_permissions(contract_app):
    api = contract_app.openapi()
    paths = api['paths']
    prefix = '/masters/{master_id}/configuration'
    operations = {
        '': ('get', None, 'MasterConfigurationView'),
        '/refresh': ('refresh', None, 'MasterConfigurationView'),
        '/edit': ('edit', None, 'ConfigurationEditorSchema'),
        '/edit/renew': ('renew', 'EditSessionSchema', None),
        '/edit/release': ('release', 'EditSessionSchema', None),
        '/operations': ('update', 'ConfigurationUpdate', 'MasterConfigurationView'),
    }
    assert {path.removeprefix(prefix) for path in paths if path.startswith(prefix)} == set(operations)
    for suffix, (action, body, response) in operations.items():
        op = paths[prefix + suffix]['post' if suffix else 'get']
        read = action in ('get', 'refresh')
        assert op['operationId'] == 'master_configuration_' + action
        assert op['x-opa-policy'] == ('core.masters.base' if read else 'core.masters.configuration')
        assert op['x-opa-action'] == ('read' if read else 'configure')
        if body:
            assert op['requestBody']['required']
            assert op['requestBody']['content']['application/json']['schema']['$ref'] == '#/components/schemas/' + body
        else:
            assert 'requestBody' not in op
        result = op['responses']['200']['content']['application/json']['schema']
        assert result == ({'$ref': '#/components/schemas/' + response} if response else {})
    for path, operation, policy in [
        ('/masters/{master_id}/availability-periods', 'master_availability_periods', 'core.masters.base'),
        ('/minions/{mid}/activity-periods', 'minion_activity_periods', 'core.minions.read'),
    ]:
        op = paths[path]['get']
        assert op['operationId'] == operation
        assert op['x-opa-policy'] == policy and op['x-opa-action'] == 'read'
        params = {p['name'] for p in op['parameters'] if p['in'] == 'query' and p['required']}
        assert params == ({'from', 'to', 'collection_slug'} if 'minions' in path else {'from', 'to'})
        assert op['responses']['200']['content']['application/json']['schema']['$ref'] == '#/components/schemas/History'
    schemas = api['components']['schemas']
    assert schemas['EditSessionSchema']['required'] == ['session_id']
    assert schemas['EditSessionSchema']['additionalProperties'] is False
    assert schemas['EditSessionSchema']['properties']['session_id']['format'] == 'uuid'
    assert set(schemas['ConfigurationEditorSchema']['required']) == {'session_id', 'configuration'}
    assert set(schemas['ConfigurationUpdate']['required']) == {'operation_id', 'action', 'changes'}
    assert schemas['OptionHint']['required'] == ['kinds']


def test_history_http_windows(contract_app, mocker):
    from bson import ObjectId
    from fastapi.testclient import TestClient

    from saltbox_core.minion_collections.services.collection import get_collection_service
    from saltbox_core.minion_collections.services.minion import get_minion_service
    from saltbox_core.monitoring.utils.periods import timeline

    masters, clients, collections = mocker.AsyncMock(), mocker.AsyncMock(), mocker.AsyncMock()
    masters.get_availability_history.side_effect = lambda name, window: timeline(window, [])
    clients.get_activity_history.side_effect = lambda mid, collection, window: timeline(window, [])
    contract_app.dependency_overrides.update(
        {
            get_master_service: lambda: masters,
            get_minion_service: lambda: clients,
            get_collection_service: lambda: collections,
        }
    )
    mid = ObjectId()
    with TestClient(contract_app) as client:
        for path, query in [
            ('/masters/test-master/availability-periods', {}),
            (f'/minions/{mid}/activity-periods', {'collection_slug': 'fleet'}),
        ]:
            params = {**query, 'from': '2025-01-01T00:00:00Z', 'to': '2025-01-31T00:00:00Z'}
            response = client.get(path, params=params)
            assert response.status_code == 200 and response.headers['content-type'] == 'application/json'
            body = response.json()
            assert body['periods'] == [{'status': 'unknown', 'started_at': body['start'], 'ended_at': body['end']}]
            for end in ('2025-01-31T00:00:01Z', '2025-01-01T00:00:00Z', '2025-01-02T00:00:00'):
                assert client.get(path, params={**params, 'to': end}).status_code == 422
    collections.get_by_slug.assert_awaited_with('fleet')
    clients.get_activity_history.assert_awaited_once_with(mid, collections.get_by_slug.return_value, mocker.ANY)
    masters.get_availability_history.assert_awaited_once_with('test-master', mocker.ANY)


def test_renew_edit_uses_injected_configuration_operations(contract_app, mocker):
    from fastapi.testclient import TestClient

    from saltbox_core.masters.deps import require_admin
    from saltbox_core.masters.services.configuration_operations import get_configuration_operations

    user = UserShort(sub='admin')
    session_id = uuid4()
    operations = mocker.AsyncMock(spec=ConfigurationOperations)
    contract_app.dependency_overrides[require_admin] = lambda: user
    contract_app.dependency_overrides[get_configuration_operations] = lambda: operations

    with TestClient(contract_app) as client:
        response = client.post('/masters/test-master/configuration/edit/renew', json={'session_id': str(session_id)})

    assert response.status_code == 200
    operations.renew.assert_awaited_once_with('test-master', user, session_id)


@pytest.mark.asyncio
async def test_editor_http_permissions_and_session_body(contract_app, controller, locks):
    from fastapi.testclient import TestClient
    from redis.exceptions import LockNotOwnedError

    service, master = controller
    name = master.master_id
    await service.record_configuration(await service.get_configuration_card(name), snapshot(), locks)
    contract_app.dependency_overrides[get_master_service] = lambda: service
    path = f'/masters/{name}/configuration'
    with TestClient(contract_app) as client:
        client.headers.update(
            {'x-user-id': 'one', 'x-user-email': 'one@example.invalid', 'x-user-roles': 'masters_admin'}
        )
        assert client.get(path).json()['editable'] is False
        assert client.post(path + '/edit').status_code == 403
        client.headers['x-user-roles'] = 'masters_admin,saltbox_admin'
        result = client.post(path + '/edit')
        assert result.status_code == 200 and result.headers['content-type'] == 'application/json'
        assert result.json()['configuration']['editable'] is True
        body = {'session_id': result.json()['session_id']}
        renew = path + '/edit/renew'
        assert client.post(renew, json={**body, 'extra': True}).status_code == 422
        assert client.post(renew, json=body).status_code == 200
        operation = {'action': 'save', 'operation_id': str(uuid4()), 'changes': [], **body}
        assert client.post(path + '/operations', json=operation).json()['result'] == 'saved'
        locks.reacquire.side_effect = LockNotOwnedError('expired')
        assert client.post(renew, json=body).status_code == 409
        released = client.post(path + '/edit/release', json=body)
        assert released.status_code == 200 and released.json() is None


@pytest.mark.asyncio
async def test_configuration_size_limit_before_exchange(controller, locks, mocker):
    service, master = controller
    name = master.master_id
    await service.record_configuration(await service.get_configuration_card(name), snapshot(), locks)
    before = await service.get_configuration(name)
    exchange = mocker.patch('saltbox_core.masters.services.configuration_operations.exchange')
    exchange.return_value.result = 'failed'
    operations = ConfigurationOperations(service)

    def option(name, value):
        return {'section': 'salt', 'name': name, 'value': value, 'custom': True}

    changes = [option(f'option_{i}', '"' + 'a' * 14998 + '"') for i in range(8)]
    user = UserShort(sub='one')
    for invalid in [
        option('open_mode', 'true'),
        option('extra_option', '['),
        option('last_option', '"' + 'a' * 11071 + '"'),
    ]:
        with pytest.raises(InvalidConfigurationException):
            await operations.submit(name, request(changes=[*changes, invalid]), user, BackgroundTasks())
    exchange.assert_not_awaited()
    assert await service.get_configuration(name) == before
    changes.append(option('last_option', '"' + 'a' * 11070 + '"'))
    await operations.submit(name, request(changes=changes), user, BackgroundTasks())
    exchange.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(('result', 'level'), [('failed', 'ERROR'), ('unknown', 'WARNING'), ('timeout', 'WARNING')])
async def test_save_failure_logs_once_without_values(controller, locks, mocker, caplog, result, level):
    service, master = controller
    name = master.master_id
    await service.record_configuration(await service.get_configuration_card(name), snapshot(), locks)
    exchange = mocker.patch('saltbox_core.masters.services.configuration_operations.exchange')
    if result == 'timeout':
        exchange.side_effect = ConfigurationExchangeException()
    else:
        exchange.return_value.result = result
    body = request(changes=[{'section': 'salt', 'name': 'extra_option', 'value': '"private-marker"', 'custom': True}])
    caplog.clear()
    response = await ConfigurationOperations(service).submit(name, body, UserShort(sub='one'), BackgroundTasks())
    assert response.result == ('unknown' if result == 'timeout' else result)
    logs = [record for record in caplog.records if name in record.getMessage()]
    assert [r.levelname for r in logs] == [level]
    assert 'private-marker' not in caplog.text
    audit.publisher.publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_ready_refreshes_existing_snapshot_and_coalesces_reconnection(controller, locks, mocker):
    service, master = controller
    name = master.master_id
    await service.record_configuration(await service.get_configuration_card(name), snapshot(), locks)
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
    await service.record_configuration(await service.get_configuration_card(name), snapshot(), locks)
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
    await service.record_configuration(await service.get_configuration_card(name), snapshot(), locks)
    audit.broker.connect.side_effect = OSError('private-marker')
    warning = mocker.patch.object(logger, 'warning')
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
    assert (await service.get_configuration_card(name)).configuration.saved.salt['loop_interval'] == 120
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
        await service.record_configuration(await service.get_configuration_card(name), value, locks)
    first = await service.get_configuration(master.master_id)
    second = await service.get_configuration(other)
    assert first.catalog['extra_setting'].kinds == ['string']
    assert second.catalog['extra_setting'].kinds == ['boolean']
    update = request(changes=[{'section': 'salt', 'name': 'extra_setting', 'custom': True, 'value': 'false'}])
    with pytest.raises(InvalidConfigurationException):
        build_target(first, update, snapshot().managed)
    assert build_target(second, update, snapshot().managed).custom == {'extra_setting': 'false'}
    audit.publisher.publish.assert_not_awaited()
