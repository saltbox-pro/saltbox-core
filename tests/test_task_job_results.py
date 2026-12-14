import pytest

from saltbox_core.jobs.schemas.job_return_schemas import JobReturnStatus
from saltbox_core.tasks.schemas.base.minion import TaskMinionForTaskStatusUpdateSchema
from saltbox_sdk.db.mongo.schemas_base import PyObjectId

pytestmark = pytest.mark.asyncio


@pytest.mark.parametrize('collection', ['tasks', 'policies'])
@pytest.mark.parametrize(
    ('result', 'count_runs', 'expected'),
    [
        (JobReturnStatus.success, 1, 'success'),
        (JobReturnStatus.failed, 1, 'pending'),
        (JobReturnStatus.failed, 2, 'failed'),
        (JobReturnStatus.timeout, 1, 'pending'),
        (JobReturnStatus.timeout, 2, 'failed'),
    ],
)
async def test_job_result_uses_owner_retries(
    collection, result, count_runs, expected, mocked_db, task_minion_service, policy_minion_service, mocker
):
    obj_id, client_id = PyObjectId(), PyObjectId()
    clients = task_minion_service if collection == 'tasks' else policy_minion_service
    await mocked_db[collection].insert_one({'_id': obj_id, 'max_retries': 2})
    await clients.repo.collection.insert_one({'_id': client_id, 'obj_id': obj_id})
    minion = TaskMinionForTaskStatusUpdateSchema(_id=client_id, count_runs=count_runs)
    get_client = mocker.patch.object(clients, 'get', mocker.AsyncMock(return_value=minion))
    notify = mocker.patch.object(clients, '_notify', mocker.AsyncMock())

    await clients.apply_job_result(obj_id, 'salt', 'client', result)

    query = {'obj_id': obj_id, 'master': 'salt', 'minion_id': 'client'}
    if result == JobReturnStatus.timeout:
        query['status'] = {'$ne': clients.status_code_type.pending}
    get_client.assert_awaited_once_with(query=query, projection_model=TaskMinionForTaskStatusUpdateSchema)
    stored = await clients.repo.collection.find_one({'_id': client_id})
    assert stored['status'] == expected
    assert ('finished_dt' in stored) == (expected != 'pending')
    owner = await mocked_db[collection].find_one({'_id': obj_id})
    assert ('modified' in owner) == (result == JobReturnStatus.timeout)
    notify.assert_awaited_once_with(obj_id=client_id, action='update', session=None)


async def test_launch_failure_updates_only_targeted_clients_of_policy(
    mocked_db, policy_minion_service, mocker
):
    obj_id, target_id, other_id = PyObjectId(), PyObjectId(), PyObjectId()
    await mocked_db['policies'].insert_one({'_id': obj_id, 'max_retries': 2})
    for inner_id, master in [(target_id, 'salt'), (other_id, 'another-master')]:
        await mocked_db['minions'].insert_one({'_id': inner_id, 'master': master, 'minion_id': 'client'})
        await mocked_db['policy_minions'].insert_one(
            {'_id': PyObjectId(), 'obj_id': obj_id, 'minion_inner_id': inner_id, 'status': 'running'}
        )
    mocker.patch.object(policy_minion_service, '_notify', mocker.AsyncMock())

    await policy_minion_service.fail_job_launch(obj_id, 'salt', ['client'])

    assert (await mocked_db['policy_minions'].find_one({'minion_inner_id': target_id}))['status'] == 'failed'
    assert (await mocked_db['policy_minions'].find_one({'minion_inner_id': other_id}))['status'] == 'running'
