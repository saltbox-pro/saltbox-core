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
from saltbox_core.pillars.exceptions import PillarUpdateSecretNotAllowedException
from saltbox_core.pillars.repository import PillarRepository
from saltbox_core.utilities import audit
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.exceptions import DuplicateKeyException, PermissionDeniedException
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
    async with audit.operation(action, audit.AuditResourceType.UNKNOWN, '/test'):
        pass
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


@pytest.fixture
def ttl_api(api, mocker):
    client, publish = api
    returns = mocker.AsyncMock()
    service = jobs.JobService(mocker.Mock(), mocker.Mock(), mocker.Mock(), returns, mocker.Mock())
    job_id = PyObjectId()
    job = mocker.Mock(id=job_id, created=utc_now(), ttl=60, template_id=None)
    mocker.patch.object(service, 'get', return_value=job)
    mocker.patch.object(service, 'update')
    client.app.dependency_overrides[jobs.get_job_service] = lambda: service
    return client, publish, returns, str(job_id)


@pytest.mark.parametrize(('minions', 'updated', 'ttl'), [([], [], None), (['m1', 'm2'], ['m1'], 0), (['m2'], [], 10)])
def test_job_set_ttl(ttl_api, mocker, minions, updated, ttl):
    client, publish, returns, job_id = ttl_api
    returns.bulk_update.return_value = [PyObjectId() for _ in updated]
    returns.get_list.return_value = [mocker.Mock(minion_id=name) for name in updated]
    assert client.post('/jobs/set-ttl', json={'job_id': job_id, 'minions': minions, 'ttl': ttl}).status_code == 200
    if minions and not updated:
        publish.assert_not_awaited()
        return
    event = publish.await_args.args[0]
    assert (event.action, event.resource_id, event.subject_id) == ('job.set_ttl', job_id, 'operator')
    assert event.details['minions'] == updated
    assert event.details['ttl'] == ttl


@pytest.mark.parametrize('failed_step', ['write', 'read'])
def test_ttl_audit_follows_write_result(ttl_api, failed_step):
    client, publish, returns, job_id = ttl_api
    returns.bulk_update.return_value = [PyObjectId()]
    error = TimeoutError('private')
    failed = returns.bulk_update if failed_step == 'write' else returns.get_list
    failed.side_effect = error
    with pytest.raises(TimeoutError) as raised:
        client.post('/jobs/set-ttl', json={'job_id': job_id, 'ttl': 30, 'minions': ['pc1']})
    assert raised.value is error
    returns.bulk_update.assert_awaited_once()
    publish.assert_awaited_once()
    event = publish.await_args.args[0]
    assert (event.action, event.resource_id) == ('job.set_ttl', job_id)
    if failed_step == 'write':
        assert event.status == 'failure' and event.details == {'error_type': 'TimeoutError'}
    else:
        assert event.status == 'success' and event.details['ttl'] == 30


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


@pytest.mark.parametrize(
    ('target', 'secret'), [('task', False), ('task', True), ('task_tpl', False), ('task_tpl', True)]
)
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
    if secret:
        with pytest.raises(PillarUpdateSecretNotAllowedException):
            client.put(f'/pillars/{pid}', json={'value': 'private-value'})
    else:
        assert client.put(f'/pillars/{pid}', json={'value': 'south'}).status_code == 200
    assert client.delete(f'/pillars/{pid}').status_code == 204
    if target == 'task_tpl':
        publish.assert_not_awaited()
        return
    events = [call.args[0] for call in publish.await_args_list]
    assert [event.action for event in events] == ['pillar.create', 'pillar.update', 'pillar.delete']
    assert all(event.resource_id == pid for event in events)
    assert events[0].details == events[2].details == metadata
    if secret:
        assert events[1].status == 'failure'
        assert events[1].details == {'error_type': 'PillarUpdateSecretNotAllowedException', 'status_code': 400}
    else:
        assert events[1].details == metadata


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


@pytest.mark.parametrize('publisher_error', [None, TimeoutError])
def test_category_failure_keeps_original_exception(category_api, mocker, publisher_error):
    client, publish, service = category_api
    error = DuplicateKeyException(key_value={'name': 'private-value'})
    create = mocker.patch.object(service, 'create', side_effect=error)
    publish.side_effect = publisher_error

    with pytest.raises(DuplicateKeyException) as caught:
        client.post('/extra-data/categories', json={'name': 'notes', 'type': 'static'})

    assert caught.value is error
    create.assert_awaited_once()
    publish.assert_awaited_once()
    event = publish.await_args.args[0]
    assert (event.action, event.status, event.subject_id) == ('extra_data.category.create', 'failure', 'operator')
    assert event.resource_id == 'manual/notes'
    assert event.details == {'error_type': 'DuplicateKeyException', 'status_code': 400}
    assert 'private-value' not in event.model_dump_json()


def test_category_create_is_audited_before_readback(category_api, mocker):
    client, publish, service = category_api
    mocker.patch.object(service, 'get', side_effect=TimeoutError)
    with pytest.raises(TimeoutError):
        client.post('/extra-data/categories', json={'name': 'notes', 'type': 'static'})
    publish.assert_awaited_once()
    assert publish.await_args.args[0].action == 'extra_data.category.create'
    assert publish.await_args.args[0].status == 'success'


@pytest.fixture
def data_api(api, mocker):
    client, publish = api
    categories = mocker.AsyncMock()
    category = ExtraDataCategoryModel(
        _id=PyObjectId(),
        source='manual',
        name='notes',
        type='static',
        fields=[{'name': 'text', 'type': 'str'}],
        created=utc_now(),
        modified=utc_now(),
    )
    categories.get_by_id_or_source_and_name.return_value = category
    categories.get_manual_data_category.return_value = category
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
    publish.assert_awaited_once()
    failed = publish.await_args.args[0]
    assert (failed.action, failed.status, failed.resource_id) == ('minion.update', 'failure', str(mid))
    assert failed.details == {'error_type': 'ValueError'}


def test_publish_timeout_does_not_repeat_delete(data_api):
    client, publish, items, _ = data_api
    publish.side_effect = TimeoutError
    params = {'category_source': 'manual', 'category_name': 'notes', 'minion_id': str(PyObjectId())}
    assert client.delete(f'/extra-data/items/{PyObjectId()}', params=params).status_code == 204
    items.delete_item.assert_awaited_once()
    publish.assert_awaited_once()


def test_category_denied_does_not_expose_input(category_api, mocker):
    client, publish, service = category_api
    mocker.patch.object(service, 'update', side_effect=PermissionDeniedException('private-detail'))
    with pytest.raises(PermissionDeniedException):
        client.patch('/extra-data/categories/manual/notes', json={'icon': 'private-icon'})
    publish.assert_awaited_once()
    event = publish.await_args.args[0]
    assert (event.action, event.status) == ('extra_data.category.update', 'denied')
    assert event.details == {'error_type': 'PermissionDeniedException', 'status_code': 403}


def test_export_failure_keeps_category_and_omits_query(api, mocker):
    client, publish = api
    service = mocker.AsyncMock()
    service.get_data_list.side_effect = TimeoutError
    client.app.dependency_overrides[jobs.get_job_return_service] = lambda: service
    with pytest.raises(TimeoutError):
        client.post('/jobs/returns/csv', json={'query': {'minion_id': 'private-id'}})
    publish.assert_awaited_once()
    event = publish.await_args.args[0]
    assert (event.action, event.category, event.status) == ('job.export', 'data_access', 'failure')
    assert event.details == {'error_type': 'TimeoutError'}


@pytest.mark.parametrize('matched', [True, False])
def test_item_read_failure_requires_confirmed_update(data_api, mocker, matched):
    client, publish, _, _ = data_api
    repo = mocker.AsyncMock()
    repo.set_manual_static_extra_data_item_data.return_value = mocker.Mock(matched_count=int(matched))
    service = extra_data.ExtraDataService(mocker.Mock(), repo)
    error = TimeoutError('private')
    mocker.patch.object(service, '_get_item', side_effect=error)
    client.app.dependency_overrides[extra_data.get_extra_data_service] = lambda: service
    mid, iid = str(PyObjectId()), str(PyObjectId())
    body = {'category_source': 'manual', 'category_name': 'notes', 'minion_id': mid, 'data': {'text': 'new'}}
    with pytest.raises(TimeoutError) as raised:
        client.put(f'/extra-data/items/{iid}', json=body)
    assert raised.value is error
    repo.set_manual_static_extra_data_item_data.assert_awaited_once()
    publish.assert_awaited_once()
    event = publish.await_args.args[0]
    assert (event.action, event.resource_id) == ('extra_data.item.update', iid)
    if matched:
        assert event.status == 'success'
        assert event.details == {'category_source': 'manual', 'category_name': 'notes', 'minion_id': mid}
    else:
        assert event.status == 'failure' and event.details == {'error_type': 'TimeoutError'}


@pytest.mark.parametrize('bulk', [False, True])
@pytest.mark.parametrize('failed_step', ['write', 'commit', 'enqueue', None])
def test_minion_delete_audit_follows_transaction(data_api, mocker, bulk, failed_step):
    client, publish, _, _ = data_api
    service = minion.MinionService(mocker.Mock(), mocker.Mock())
    targets = [minion.MinionTgtOnlySchema(_id=PyObjectId(), master='east', minion_id=name) for name in ('pc1', 'pc2')]
    if not bulk:
        targets = targets[:1]
    ids = [str(target.id) for target in targets]
    mocker.patch.object(service, 'get_list', return_value=targets)
    mocker.patch.object(service, 'get_in_collection', return_value=targets[0])
    write = mocker.patch.object(service, '_delete_records', return_value=len(targets))
    enqueue = mocker.patch(
        'saltbox_core.salt.tiq_tasks.delete_minion_salt_keys_task.kiq', new_callable=mocker.AsyncMock
    )
    client.app.dependency_overrides[minion.get_minion_service] = lambda: service

    def delete():
        if bulk:
            return client.request('DELETE', '/minions/bulk_delete', json={'collection_slug': 'root', 'minions': ids})
        return client.delete(f'/minions/delete/{ids[0]}?collection_slug=root')

    if failed_step:
        error = ConnectionError('private')
        if failed_step == 'write':
            write.side_effect = error
        elif failed_step == 'commit':
            transaction = mocker.patch(
                'saltbox_core.minion_collections.services.minion.get_mongo_session_with_transaction'
            )
            transaction.return_value.__aexit__.side_effect = error
        else:
            enqueue.side_effect = [None] * (len(targets) - 1) + [error]
        with pytest.raises(ConnectionError) as raised:
            delete()
        assert raised.value is error
    else:
        assert delete().status_code == 204
    write.assert_awaited_once()
    publish.assert_awaited_once()
    event = publish.await_args.args[0]
    assert event.action == ('minion.bulk_delete' if bulk else 'minion.delete')
    assert event.resource_id == (None if bulk else ids[0])
    if failed_step in {'write', 'commit'}:
        enqueue.assert_not_awaited()
        assert event.status == 'failure' and event.details == {'error_type': 'ConnectionError'}
        return
    assert enqueue.await_count == len(targets)
    assert event.status == 'success'
    details = {'minions': ids, 'deleted_count': len(ids)} if bulk else {'master': 'east', 'minion_id': 'pc1'}
    if failed_step == 'enqueue':
        details.update(salt_key_cleanup='enqueue_failed', error_type='ConnectionError')
    assert event.details == {'collection_slug': 'root', **details}
