from datetime import timedelta

import pytest
from pymongo import AsyncMongoClient

from saltbox_core.config import SETTINGS
from saltbox_core.tasks.schemas.base.base_task import TaskForStatusUpdateSchema
from saltbox_core.tasks.schemas.base.minion import TaskMinionLockedSchema
from saltbox_core.tasks.schemas.policy.policy import PolicyForLifespanModel
from saltbox_core.tasks.schemas.task.task import TaskForLifespanModel
from saltbox_core.tasks.tasks_watcher import TasksWatcher
from saltbox_sdk.db.mongo.config import get_mongo_session_with_transaction
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.schemas_base import SYSTEM_SHORT_USER
from saltbox_sdk.utilities.helpers import utc_now

pytestmark = pytest.mark.asyncio


@pytest.fixture
def watcher(mocker, mocked_db):
    mocker.patch('saltbox_core.tasks.tasks_watcher.get_mongo_db', return_value=mocked_db)
    return TasksWatcher(mocker.Mock())


async def test_active_objects_are_routed_in_id_order(watcher, mocker):
    first = PolicyForLifespanModel.model_construct(id=PyObjectId())
    second = TaskForLifespanModel.model_construct(id=PyObjectId())
    third = PolicyForLifespanModel.model_construct(id=PyObjectId())
    tasks = mocker.patch.object(watcher.task_service, 'get_list', return_value=[second])
    policies = mocker.patch.object(watcher.policy_service, 'get_list', return_value=[third, first])
    seen = []

    async def prepare(policies):
        seen.append('prepared')
        return set()

    mocker.patch.object(watcher.policy_lifespan_service, 'prepare', side_effect=prepare)
    task_process = mocker.patch.object(watcher.task_lifespan_service, 'process', side_effect=seen.append)
    policy_process = mocker.patch.object(
        watcher.policy_lifespan_service, 'process', side_effect=lambda obj, **kw: seen.append(obj)
    )

    await watcher.process_active()

    tasks.assert_awaited_once_with(
        query={'status.type': {'$in': watcher.task_service.status_code_type.get_active_codes()}},
        projection_model=TaskForLifespanModel,
    )
    policies.assert_awaited_once_with(
        query={'status.type': {'$in': watcher.policy_service.status_code_type.get_active_codes()}},
        projection_model=PolicyForLifespanModel,
    )
    task_process.assert_awaited_once_with(second)
    assert policy_process.await_args_list == [
        mocker.call(first, minions_added=False),
        mocker.call(third, minions_added=False),
    ]
    assert seen == ['prepared', first, second, third]


@pytest.mark.parametrize('resource', ['task_service', 'policy_service'])
async def test_locked_clients_use_own_retry_limit(watcher, mocker, resource):
    now = utc_now()
    mocker.patch('saltbox_core.tasks.tasks_watcher.utc_now', return_value=now)
    service = getattr(watcher, resource)
    minion_service = service.task_minion_service
    codes = minion_service.status_code_type
    owner = TaskForStatusUpdateSchema.model_validate({'_id': PyObjectId(), 'max_retries': 2})
    clients = [
        TaskMinionLockedSchema.model_validate(
            {'_id': PyObjectId(), 'obj_id': owner.id, 'minion_id': str(attempt), 'count_runs': attempt}
        )
        for attempt in (1, 2)
    ]
    lookup = mocker.patch.object(service, 'get', return_value=owner)
    locked = mocker.patch.object(minion_service, 'get_list', return_value=clients)
    update = mocker.patch.object(minion_service, 'update')

    await watcher.release_locked_minions(service)

    locked.assert_awaited_once_with(
        query={
            'status': codes.in_work,
            'start_last_dt': {'$lt': now - timedelta(seconds=SETTINGS.tasks_locked_minion_min_age)},
            'unfinished_job_returns_count': 0,
        },
        projection_model=TaskMinionLockedSchema,
    )
    assert lookup.await_args_list == [mocker.call(query=owner.id, projection_model=TaskForStatusUpdateSchema)] * 2
    assert update.await_args_list == [
        mocker.call(query={'_id': clients[0].id, 'status': codes.in_work}, data={'status': codes.pending}),
        mocker.call(
            query={'_id': clients[1].id, 'status': codes.in_work}, data={'status': codes.failed, 'finished_dt': now}
        ),
    ]


async def test_prepare_once_before_dispatch(watcher, mocker):
    scope, key, expired, stopping = [PyObjectId() for _ in range(4)]
    now = utc_now()

    def policy(pid, status='running'):
        return PolicyForLifespanModel.model_construct(
            id=pid,
            target_collection_id=scope,
            status=mocker.Mock(type=status),
            ttl_task=0 if pid == expired else None,
            last_started_dt=now,
        )

    first, second = policy(PyObjectId()), policy(PyObjectId(), 'wait_minions')
    policies = [first, second, policy(expired), policy(stopping, 'stopping')]
    mocker.patch.object(watcher.task_service, 'get_list', return_value=[])
    mocker.patch.object(watcher.policy_service, 'get_list', return_value=[*policies, object()])
    warning = mocker.patch('saltbox_core.tasks.tasks_watcher.logger.warning')
    mocker.patch.object(
        watcher.policy_service.collections_service, 'get', return_value=mocker.Mock(full_query={'os': 'Linux'})
    )
    load = mocker.patch.object(watcher.policy_service.minion_service, 'get_list', return_value=[mocker.Mock(id=key)])
    policy_minion_service = watcher.policy_service.task_minion_service
    mocker.patch.object(policy_minion_service, 'get_list', return_value=[])
    create = mocker.patch.object(policy_minion_service, 'bulk_create', return_value=[PyObjectId()])

    def process(obj, *, minions_added):
        assert create.await_count == 2
        assert minions_added == (obj.id in {first.id, second.id})

    dispatch = mocker.patch.object(watcher.policy_lifespan_service, 'process', side_effect=process)
    await watcher.process_active()
    assert dispatch.await_count == 4
    warning.assert_called_once()
    load.assert_awaited_once()
    assert load.await_args.kwargs['query'] == {'os': 'Linux'}
    assert {(item.obj_id, item.minion_inner_id) for call in create.await_args_list for item in call.kwargs['data']} == {
        (first.id, key),
        (second.id, key),
    }


async def test_incomplete_queue_is_not_dispatched(watcher, mocker):
    mocker.patch.object(watcher.task_service, 'get_list', return_value=[])
    obj = PolicyForLifespanModel.model_construct(id=PyObjectId(), status=mocker.Mock(type='running'))
    mocker.patch.object(watcher.policy_service, 'get_list', return_value=[obj])
    mocker.patch.object(watcher.policy_lifespan_service, 'prepare', side_effect=RuntimeError('failed to load'))
    dispatch = mocker.patch.object(watcher.policy_lifespan_service, 'process')
    await watcher.process_active()
    dispatch.assert_not_called()


@pytest.mark.parametrize('kind', ['task_service', 'policy_service'])
@pytest.mark.parametrize('failure', ['status', 'clients', None])
@pytest.mark.parametrize('use_template', [False, True])
async def test_create_is_atomic_and_notifies_only_after_commit(watcher, mocker, kind, failure, use_template):
    service = getattr(watcher, kind)
    key, scope = PyObjectId(), PyObjectId()
    template_id = PyObjectId() if use_template else None
    template = mocker.Mock(id=template_id, fun='test.ping', defaults=None, json_schema={}, secret_pillars=[])
    read_template = mocker.patch.object(service.task_template_service, 'get', return_value=template)
    collection = mocker.Mock(id=scope, full_query={})
    read_by_id = mocker.patch.object(service.collections_service, 'get', return_value=collection)
    read_by_slug = mocker.patch.object(service.collections_service, 'get_by_slug', return_value=collection)
    owner = mocker.patch.object(service.repo, 'create', return_value=key)
    mocker.patch.object(
        service, 'get', return_value=mocker.Mock(id=key, target_collection_id=scope, task_template_id=template_id)
    )
    status = mocker.patch.object(service.task_status_service, 'create')
    mocker.patch.object(service.task_minion_service, 'get_list', return_value=[])
    mocker.patch.object(service.minion_service, 'get_list', return_value=[mocker.Mock(id=PyObjectId())])
    clients = mocker.patch.object(service.task_minion_service, 'bulk_create', return_value=[PyObjectId()])
    send = mocker.patch.object(service.notify_taskiq_task, 'kiq')
    if failure:
        failed = status if failure == 'status' else clients
        failed.side_effect = RuntimeError('write failed')

    async with AsyncMongoClient(connect=False) as client:
        mocker.patch('saltbox_sdk.db.mongo.config._get_mongo_client', return_value=client)
        if use_template:
            data = {
                'task_template_id': template_id,
                'targeting': {'collection_slug': 'root'},
                'user': SYSTEM_SHORT_USER,
            }
        else:
            data = {'fun': 'test.ping', 'targeting': {'collection_id': scope}, 'user': SYSTEM_SHORT_USER}
        if failure:
            with pytest.raises(RuntimeError, match='write failed'):
                await service.create(data)
            send.assert_not_awaited()
        else:
            async with get_mongo_session_with_transaction() as session:
                assert await service.create(data, session=session) == key
                assert owner.await_args.kwargs['session'] is session
                send.assert_not_awaited()
            send.assert_awaited_once_with(service_name=service.service_name, document_id=str(key), action='create')

        transaction = owner.await_args.kwargs['session']
        assert transaction is not None and status.await_args.kwargs['session'] is transaction
        if use_template:
            read_by_slug.assert_awaited_once_with(slug='root', session=transaction)
            assert read_template.await_args_list == [
                mocker.call(query=template_id, session=transaction),
                mocker.call(query={'_id': template_id}, session=transaction),
                mocker.call(query=template_id, session=transaction),
            ]
        else:
            read_by_id.assert_any_await(query=scope, session=transaction)
            read_template.assert_not_awaited()
        assert all(call.kwargs.get('session') is transaction for call in read_by_id.await_args_list)
        if failure == 'status':
            clients.assert_not_awaited()
        else:
            assert clients.await_args.kwargs['session'] is transaction
            assert clients.await_args.kwargs['notify'] is False


async def test_new_clients_resume_waiting_policy_before_queue_check(watcher, mocker):
    now = utc_now()
    obj = PolicyForLifespanModel.model_validate(
        {
            '_id': PyObjectId(),
            'target_collection_id': PyObjectId(),
            'fun': 'test.version',
            'user': SYSTEM_SHORT_USER,
            'created': now,
            'modified': now,
            'status': {'type': 'wait_minions', 'created': now, 'modified': now},
        }
    )
    mocker.patch.object(watcher.task_service, 'get_list', return_value=[])
    policy_service = watcher.policy_service
    mocker.patch.object(policy_service, 'get_list', return_value=[obj])
    mocker.patch.object(policy_service.collections_service, 'get', return_value=mocker.Mock(full_query={}))
    member = mocker.Mock(id=PyObjectId())
    mocker.patch.object(policy_service.minion_service, 'get_list', return_value=[member])
    mocker.patch.object(policy_service.task_minion_service, '_notify')
    update = mocker.patch.object(policy_service, 'update')
    check = mocker.patch.object(watcher.policy_lifespan_service, '_check_requirements', return_value=set())
    dispatch = mocker.patch.object(watcher.policy_lifespan_service, '_dispatch_jobs', return_value=False)

    await watcher.process_active()

    check.assert_not_awaited()
    dispatch.assert_not_awaited()
    update.assert_awaited_once_with(
        query=obj.id, expected_status='wait_minions', data={'status': 'running', 'status_data': {'reason': 'resumed'}}
    )

    obj.status.type = policy_service.status_code_type.running
    await watcher.process_active()
    check.assert_awaited_once_with(obj.id)
    dispatch.assert_awaited_once()
