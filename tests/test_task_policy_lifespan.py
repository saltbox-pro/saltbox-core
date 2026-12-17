from datetime import timedelta

import pytest

from saltbox_core.tasks.schemas.policy.minion import PolicyMinionForPolicySchema
from saltbox_core.tasks.schemas.policy.policy import PolicyForLifespanModel, PolicyStatusOnlySchema
from saltbox_core.tasks.schemas.task.task import TaskForLifespanModel
from saltbox_core.tasks.services.policy.lifespan import PolicyLifespanService
from saltbox_core.tasks.services.policy.policy import PolicyService
from saltbox_core.tasks.services.task.lifespan import TaskLifespanService
from saltbox_core.tasks.services.task.task import TaskService
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.schemas_base import SYSTEM_SHORT_USER, Source
from saltbox_sdk.utilities.helpers import utc_now

pytestmark = pytest.mark.asyncio


@pytest.fixture(params=['task', 'policy'])
def lifecycle(request, mocker, task_minion_service, policy_minion_service):
    kind = request.param
    if kind == 'task':
        handler, model, service_type = TaskLifespanService, TaskForLifespanModel, TaskService
        minion_service, other_minion_service = task_minion_service, policy_minion_service
    else:
        handler, model, service_type = PolicyLifespanService, PolicyForLifespanModel, PolicyService
        minion_service, other_minion_service = policy_minion_service, task_minion_service

    now = utc_now()
    obj = model.model_validate(
        {
            '_id': PyObjectId(),
            'target_collection_id': PyObjectId(),
            'target_query': {'grains.os': 'Linux'},
            'fun': 'test.version',
            'user': SYSTEM_SHORT_USER,
            'created': now,
            'modified': now,
            'status': {'type': 'running', 'created': now, 'modified': now},
        }
    )
    service = mocker.AsyncMock(spec=service_type)
    service.status_code_type = type(obj.status.type)
    service.pillar_tgt_type = service_type.repository_class.Meta.pillar_tgt_type
    service.object_channel = kind
    service.job_service = mocker.AsyncMock()
    service.get_task_statuses.return_value = {obj.id: obj.status.type}
    service.fill_task_minions.return_value = 0
    master_service = mocker.AsyncMock()
    master_service.get_accepted_list.return_value = []
    mocker.patch.object(minion_service, '_notify', new_callable=mocker.AsyncMock)
    lifespan_service = handler(
        service=service,
        minion_service=minion_service,
        other_minion_service=other_minion_service,
        master_service=master_service,
        job_return_service=mocker.AsyncMock(),
    )
    return lifespan_service, obj, service


async def test_running_without_work(lifecycle):
    lifespan_service, obj, service = lifecycle
    await lifespan_service.process(obj)

    update = service.update.await_args.kwargs
    assert update['query'] == obj.id
    assert update['expected_status'] == obj.status.type
    if isinstance(obj, PolicyForLifespanModel):
        assert update['data']['status'] == 'wait_minions'
        service.fill_task_minions.assert_not_awaited()
    else:
        assert update['data']['status'] == 'finished'
        assert update['data']['status_data']['reason'] == 'completed'
        service.fill_task_minions.assert_not_awaited()


async def test_ttl_stops_before_issuing_jobs(lifecycle):
    lifespan_service, obj, service = lifecycle
    obj.ttl_task = 60
    obj.last_started_dt = utc_now() - timedelta(minutes=2)

    await lifespan_service.process(obj)

    service.stop.assert_awaited_once_with(query=obj.id, reason='timeout')
    service.job_service.create.assert_not_awaited()
    service.fill_task_minions.assert_not_awaited()


@pytest.mark.parametrize('lifecycle', ['policy'], indirect=True)
async def test_waiting_policy_rechecks_existing_clients_before_resuming(lifecycle, mocked_db, mocker):
    lifespan_service, obj, service = lifecycle
    obj.status.type = service.status_code_type.wait_minions
    await mocked_db['policy_minions'].insert_one(
        {'obj_id': obj.id, 'minion_inner_id': PyObjectId(), 'status': 'pending'}
    )
    check = mocker.patch.object(lifespan_service, '_check_requirements')
    await lifespan_service.process(obj)
    check.assert_awaited_once_with(obj.id)
    update = service.update.await_args.kwargs
    assert update['query'] == obj.id
    assert update['expected_status'] == obj.status.type
    assert update['data']['status'] == 'running'
    assert update['data']['status_data']['reason'] == 'resumed'


@pytest.mark.parametrize('lifecycle', ['policy'], indirect=True)
async def test_policy_expiring_during_preparation_does_not_resume(lifecycle):
    lifespan_service, obj, service = lifecycle
    obj.status.type = service.status_code_type.wait_minions
    obj.ttl_task = 60
    obj.last_started_dt = utc_now() - timedelta(minutes=2)

    await lifespan_service.process(obj, minions_added=True)

    service.stop.assert_awaited_once_with(query=obj.id, reason='timeout')
    service.update.assert_not_awaited()
    service.job_service.create.assert_not_awaited()


@pytest.mark.parametrize('lifecycle', ['policy'], indirect=True)
@pytest.mark.parametrize(
    ('prior', 'parent', 'condition', 'expected'),
    [
        ('failed', 'running', 'only_success', 'unreachable'),
        ('success', 'stopped', 'only_success', 'unreachable'),
        ('success', 'stopped', 'any', 'unreachable'),
        ('pending', 'running', 'any', 'blocked'),
        ('in_work', 'stopping', 'any', 'blocked'),
    ],
)
async def test_recheck_busy_client(lifecycle, mocked_db, mocker, prior, parent, condition, expected):
    lifespan_service, obj, service = lifecycle
    predecessor_id = PyObjectId()
    clients = mocked_db['policy_minions']
    await clients.insert_one({'obj_id': obj.id, 'minion_inner_id': PyObjectId(), 'status': 'busy'})
    dependency = {'parent_id': predecessor_id, 'condition': condition}
    policies = [
        PolicyMinionForPolicySchema.model_validate(
            {
                '_id': PyObjectId(),
                'obj_id': owner,
                'status': status,
                'task': {'_id': owner, 'created': obj.created, **dependencies},
                'target_collection': {'_id': obj.target_collection_id, 'slug': 'scope', 'title': 'Scope'},
                'created': obj.created,
                'modified': obj.modified,
            }
        )
        for owner, status, dependencies in [(predecessor_id, prior, {}), (obj.id, 'busy', dependency)]
    ]
    mocker.patch.object(lifespan_service.minion_service, 'get_collections_order_map', return_value={})
    mocker.patch.object(lifespan_service.minion_service, 'get_policies_for_minion', return_value=policies)
    service.get_list.return_value = [PolicyStatusOnlySchema(_id=p.obj_id, status=obj.status) for p in policies]

    service.get_list.return_value[0].status = obj.status.model_copy(update={'type': service.status_code_type(parent)})
    dispatch = mocker.patch.object(lifespan_service, '_dispatch_jobs', return_value=False)
    await lifespan_service.process(obj)
    dispatch.assert_awaited_once()
    assert (await clients.find_one({'obj_id': obj.id}))['status'] == expected
    service.update.assert_not_awaited()


async def test_busy_in_other_collection_with_same_owner_id(lifecycle, mocked_db):
    lifespan_service, obj, service = lifecycle
    own, other = 'task_minions', 'policy_minions'
    if service.object_channel == 'policy':
        own, other = other, own
    for name, collection in [('owned', own), ('other', other)]:
        inner_id = PyObjectId()
        await mocked_db['minions'].insert_one({'_id': inner_id, 'minion_id': name, 'master': 'm1'})
        await mocked_db[collection].insert_one({'obj_id': obj.id, 'minion_inner_id': inner_id, 'status': 'in_work'})

    busy = await lifespan_service.get_busy_minions_by_tgt(obj, {'m1': ['owned', 'other'], 'm2': ['other']})

    assert busy == {('m1', 'other')}


async def test_regular_and_system_jobs_have_owner_sources(lifecycle, mocked_db):
    lifespan_service, obj, service = lifecycle
    collection = 'task_minions' if service.object_channel == 'task' else 'policy_minions'
    for name, last_activity in [('online', utc_now()), ('offline', utc_now() - timedelta(days=1))]:
        inner_id = PyObjectId()
        await mocked_db['minions'].insert_one(
            {'_id': inner_id, 'minion_id': name, 'master': 'm1', 'last_activity': last_activity}
        )
        await mocked_db[collection].insert_one({'obj_id': obj.id, 'minion_inner_id': inner_id, 'status': 'pending'})

    ready_minion_ids = await lifespan_service._check_busy_minions(obj, None)
    assert await lifespan_service.create_job(obj, 'm1', 1, ready_minion_ids) == 1
    await lifespan_service.check_unactive_minions(obj, 'm1', 1, ready_minion_ids)

    job_call, ping_call = service.job_service.create.await_args_list
    job = job_call.kwargs['data']
    assert (job.tgt, job.fun, job.source) == (['online'], obj.fun, Source(type=service.object_channel, id=str(obj.id)))
    assert job_call.kwargs['extra_pillarenv'] == [f'{service.object_channel}:{obj.id}']
    ping = ping_call.kwargs['data']
    assert (ping.tgt, ping.fun, ping.source) == (
        ['offline'],
        'test.ping',
        Source(type=f'{service.object_channel}_system', id=str(obj.id)),
    )


async def test_stopping_only_completes_from_stopping(lifecycle):
    lifespan_service, obj, service = lifecycle
    obj.status.type = service.status_code_type.stopping
    service.job_service.exists.return_value = False
    await lifespan_service.process(obj)
    update = service.update.await_args.kwargs
    assert update['expected_status'] == 'stopping'
    assert update['data']['status'] == 'stopped'


@pytest.mark.parametrize('offline', [False, True])
async def test_stop_before_batch_aborts_all_masters(lifecycle, mocked_db, mocker, offline):
    lifespan_service, obj, service = lifecycle
    service.job_service.count.return_value = 0
    lifespan_service.master_service.get_accepted_list.return_value = [mocker.Mock(master_id=m) for m in ('m1', 'm2')]
    clients = mocked_db[f'{service.object_channel}_minions']
    for name in ['first', 'second']:
        inner_id = PyObjectId()
        activity = utc_now() - timedelta(days=int(offline))
        await mocked_db['minions'].insert_one(
            {'_id': inner_id, 'minion_id': name, 'master': 'm1', 'last_activity': activity}
        )
        await clients.insert_one({'obj_id': obj.id, 'minion_inner_id': inner_id, 'status': 'pending'})
    obj.batch_size = 1
    obj.max_jobs_count_at_same_time = 3
    statuses = [{obj.id: service.status_code_type.stopping}]
    if not offline:
        statuses.insert(0, {obj.id: service.status_code_type.running})
    service.get_task_statuses.side_effect = statuses

    assert not await lifespan_service._dispatch_jobs(obj, (lifespan_service.minion_service.status_code_type.pending,))
    assert service.job_service.create.await_count == (0 if offline else 1)
    assert service.get_task_statuses.await_count == len(statuses)
    service.job_service.count.assert_awaited_once()
    assert await clients.count_documents({'status': 'pending'}) == (2 if offline else 1)
    assert not await clients.find_one({'check_unactive_last_job_dt': {'$exists': True}})


async def test_empty_batches_skip_status_check(lifecycle):
    lifespan_service, obj, service = lifecycle
    ready_minion_ids = {PyObjectId()}
    assert await lifespan_service.create_job(obj, 'm1', 1, ready_minion_ids) == 0
    await lifespan_service.check_unactive_minions(obj, 'm1', 1, ready_minion_ids)
    service.get_task_statuses.assert_not_awaited()


@pytest.mark.parametrize('lifecycle', ['policy'], indirect=True)
async def test_cycle_blocks_only_clients_with_a_broken_queue(lifecycle, mocked_db, mocker):
    lifespan_service, obj, service = lifecycle
    db = mocked_db.db
    scope = obj.target_collection_id
    db.minion_collections.insert_one({'_id': scope, 'slug': 'scope', 'title': 'Scope'})
    broken, healthy, first, second = [PyObjectId() for _ in range(4)]
    for key, name in [(broken, 'broken'), (healthy, 'healthy')]:
        db.minions.insert_one({'_id': key, 'minion_id': name, 'master': 'm1', 'last_activity': utc_now()})
    dates = {'created': obj.created, 'modified': obj.modified}
    for owner, parent in [(first, second), (second, first), (obj.id, None)]:
        db.policies.insert_one(
            {'_id': owner, **dates, 'target_collection_id': scope, 'parent_id': parent, 'task_template_id': None}
        )
        db.policy_minions.insert_one({'obj_id': owner, 'minion_inner_id': broken, 'status': 'pending', **dates})
    db.policy_minions.insert_one({'obj_id': obj.id, 'minion_inner_id': healthy, 'status': 'busy', **dates})
    mocker.patch.object(lifespan_service.minion_service, 'get_collections_order_map', return_value={scope: 0})
    service.get_list.return_value = [PolicyStatusOnlySchema(_id=obj.id, status=obj.status)]
    service.job_service.count.return_value = 0
    lifespan_service.master_service.get_accepted_list.return_value = [mocker.Mock(master_id='m1')]

    await lifespan_service.process(obj)

    assert db.policy_minions.find_one({'obj_id': obj.id, 'minion_inner_id': broken})['status'] == 'blocked'
    service.job_service.create.assert_awaited_once()
    assert service.job_service.create.await_args.kwargs['data'].tgt == ['healthy']


@pytest.mark.parametrize('offline', [False, True])
async def test_retry_after_busy_check_waits_until_next_pass(lifecycle, mocked_db, mocker, offline):
    lifespan_service, obj, service = lifecycle
    inner_id = PyObjectId()
    activity = utc_now() - timedelta(days=int(offline))
    await mocked_db['minions'].insert_one(
        {'_id': inner_id, 'minion_id': 'late', 'master': 'm1', 'last_activity': activity}
    )
    clients = mocked_db[f'{service.object_channel}_minions']
    await clients.insert_one({'obj_id': obj.id, 'minion_inner_id': inner_id, 'status': 'failed'})

    async def retry():
        await clients.update_one({'obj_id': obj.id}, {'$set': {'status': 'pending'}})
        return [mocker.Mock(master_id='m1')]

    lifespan_service.master_service.get_accepted_list.side_effect = retry
    service.job_service.count.return_value = 0
    await lifespan_service.process(obj)

    service.job_service.create.assert_not_awaited()
    service.update.assert_not_awaited()
    assert (await clients.find_one({}))['status'] == 'pending'


async def test_retry_between_batches_is_not_sent_twice(lifecycle, mocked_db, mocker):
    lifespan_service, obj, service = lifecycle
    inner_id = PyObjectId()
    await mocked_db['minions'].insert_one(
        {'_id': inner_id, 'minion_id': 'online', 'master': 'm1', 'last_activity': utc_now()}
    )
    clients = mocked_db[f'{service.object_channel}_minions']
    await clients.insert_one({'obj_id': obj.id, 'minion_inner_id': inner_id, 'status': 'pending'})

    async def retry(**kwargs):
        await clients.update_one({'obj_id': obj.id}, {'$set': {'status': 'pending'}})

    obj.batch_size = 1
    obj.retry_delay = 0
    obj.max_jobs_count_at_same_time = 2
    lifespan_service.master_service.get_accepted_list.return_value = [mocker.Mock(master_id='m1')]
    service.job_service.count.return_value = 0
    service.job_service.create.side_effect = retry

    await lifespan_service._dispatch_jobs(obj, (lifespan_service.minion_service.status_code_type.pending,))

    service.job_service.create.assert_awaited_once()


@pytest.mark.parametrize('lifecycle', ['policy'], indirect=True)
async def test_retry_after_dependency_check_cannot_displace_checked_client(lifecycle, mocked_db, mocker):
    lifespan_service, obj, service = lifecycle
    db = mocked_db.db
    scope = obj.target_collection_id
    db.minion_collections.insert_one({'_id': scope, 'slug': 'scope', 'title': 'Scope'})
    db.policies.insert_one(
        {'_id': obj.id, 'created': obj.created, 'target_collection_id': scope, 'task_template_id': None}
    )
    for name, status in [('late', 'failed'), ('ready', 'pending')]:
        key = PyObjectId()
        db.minions.insert_one({'_id': key, 'minion_id': name, 'master': 'm1', 'last_activity': utc_now()})
        db.policy_minions.insert_one(
            {
                'obj_id': obj.id,
                'minion_inner_id': key,
                'status': status,
                'created': obj.created,
                'modified': obj.modified,
            }
        )

    async def retry(**kwargs):
        db.policy_minions.update_one({'status': 'failed'}, {'$set': {'status': 'pending'}})
        return [PolicyStatusOnlySchema(_id=obj.id, status=obj.status)]

    mocker.patch.object(lifespan_service.minion_service, 'get_collections_order_map', return_value={scope: 0})
    obj.batch_size = 1
    obj.max_jobs_count_at_same_time = 1
    service.get_list.side_effect = retry
    service.job_service.count.return_value = 0
    lifespan_service.master_service.get_accepted_list.return_value = [mocker.Mock(master_id='m1')]

    await lifespan_service.process(obj)

    service.job_service.create.assert_awaited_once()
    assert service.job_service.create.await_args.kwargs['data'].tgt == ['ready']
