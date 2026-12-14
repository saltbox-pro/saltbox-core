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
        minions, other_minions = task_minion_service, policy_minion_service
    else:
        handler, model, service_type = PolicyLifespanService, PolicyForLifespanModel, PolicyService
        minions, other_minions = policy_minion_service, task_minion_service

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
    service.fill_task_minions.return_value = 0
    masters = mocker.AsyncMock()
    masters.get_accepted_list.return_value = []
    mocker.patch.object(minions, '_notify', new_callable=mocker.AsyncMock)
    lifespan = handler(
        service=service,
        minions=minions,
        other_minions=other_minions,
        master_service=masters,
        job_return_service=mocker.AsyncMock(),
    )
    return lifespan, obj, service


async def test_running_without_work(lifecycle):
    lifespan, obj, service = lifecycle
    await lifespan.process(obj)

    update = service.update.await_args.kwargs
    assert update['query'] == obj.id
    if isinstance(obj, PolicyForLifespanModel):
        assert update['data']['status'] == 'wait_minions'
        service.fill_task_minions.assert_awaited_once_with(
            task_id=obj.id, target_collection_id=obj.target_collection_id, target_query=obj.target_query
        )
    else:
        assert update['data']['status'] == 'finished'
        assert update['data']['status_data']['reason'] == 'completed'
        service.fill_task_minions.assert_not_awaited()


async def test_ttl_stops_before_issuing_jobs(lifecycle):
    lifespan, obj, service = lifecycle
    obj.ttl_task = 60
    obj.last_started_dt = utc_now() - timedelta(minutes=2)

    await lifespan.process(obj)

    service.stop.assert_awaited_once_with(query=obj.id, reason='timeout')
    service.job_service.create.assert_not_awaited()
    service.fill_task_minions.assert_not_awaited()


@pytest.mark.parametrize('lifecycle', ['policy'], indirect=True)
async def test_waiting_policy_resumes_after_adding_clients(lifecycle):
    lifespan, obj, service = lifecycle
    obj.status.type = service.status_code_type.wait_minions
    service.fill_task_minions.return_value = 1

    await lifespan.process(obj)

    service.fill_task_minions.assert_awaited_once_with(
        task_id=obj.id, target_collection_id=obj.target_collection_id, target_query=obj.target_query
    )
    update = service.update.await_args.kwargs
    assert update['query'] == obj.id
    assert update['data']['status'] == 'running'
    assert update['data']['status_data']['reason'] == 'resumed'


@pytest.mark.parametrize('lifecycle', ['policy'], indirect=True)
async def test_failed_required_policy_makes_client_unreachable(lifecycle, mocked_db, mocker):
    lifespan, obj, service = lifecycle
    obj.status.type = service.status_code_type.wait_minions
    predecessor_id = PyObjectId()
    clients = mocked_db['policy_minions']
    await clients.insert_one({'obj_id': obj.id, 'minion_inner_id': PyObjectId(), 'status': 'blocked'})
    requirements = [{'task_id': predecessor_id, 'result_type': 'only_success'}]
    policies = [
        PolicyMinionForPolicySchema.model_validate(
            {
                '_id': PyObjectId(),
                'obj_id': owner,
                'status': status,
                'task': {'_id': owner, 'requirements': dependencies},
                'target_collection': {'_id': obj.target_collection_id, 'slug': 'scope', 'title': 'Scope'},
                'created': obj.created,
                'modified': obj.modified,
            }
        )
        for owner, status, dependencies in [(predecessor_id, 'failed', []), (obj.id, 'blocked', requirements)]
    ]
    mocker.patch.object(lifespan.minions, 'get_policies_for_minion', return_value=policies)
    service.get_list.return_value = [PolicyStatusOnlySchema(_id=p.obj_id, status=obj.status) for p in policies]

    await lifespan.process(obj)

    assert (await clients.find_one({'obj_id': obj.id}))['status'] == 'unreachable'
    service.update.assert_not_awaited()


async def test_busy_in_other_collection_with_same_owner_id(lifecycle, mocked_db):
    lifespan, obj, service = lifecycle
    own, other = 'task_minions', 'policy_minions'
    if service.object_channel == 'policy':
        own, other = other, own
    for name, collection in [('owned', own), ('other', other)]:
        inner_id = PyObjectId()
        await mocked_db['minions'].insert_one({'_id': inner_id, 'minion_id': name, 'master': 'm1'})
        await mocked_db[collection].insert_one({'obj_id': obj.id, 'minion_inner_id': inner_id, 'status': 'in_work'})

    busy = await lifespan.get_busy_minions_by_tgt(obj, {'m1': ['owned', 'other'], 'm2': ['other']})

    assert busy == {('m1', 'other')}


async def test_regular_and_system_jobs_have_owner_sources(lifecycle, mocked_db):
    lifespan, obj, service = lifecycle
    collection = 'task_minions' if service.object_channel == 'task' else 'policy_minions'
    for name, last_activity in [('online', utc_now()), ('offline', utc_now() - timedelta(days=1))]:
        inner_id = PyObjectId()
        await mocked_db['minions'].insert_one(
            {'_id': inner_id, 'minion_id': name, 'master': 'm1', 'last_activity': last_activity}
        )
        await mocked_db[collection].insert_one({'obj_id': obj.id, 'minion_inner_id': inner_id, 'status': 'pending'})

    assert await lifespan.create_job(obj, 'm1', 1) == 1
    await lifespan.check_unactive_minions(obj, 'm1', 1)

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
