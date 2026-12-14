from datetime import timedelta

import pytest

from saltbox_core.config import SETTINGS
from saltbox_core.tasks.schemas.base.base_task import TaskForStatusUpdateSchema
from saltbox_core.tasks.schemas.base.minion import TaskMinionLockedSchema
from saltbox_core.tasks.schemas.policy.policy import PolicyForLifespanModel
from saltbox_core.tasks.schemas.task.task import TaskForLifespanModel
from saltbox_core.tasks.tasks_watcher import TasksWatcher
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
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
    tasks = mocker.patch.object(watcher.tasks, 'get_list', return_value=[second])
    policies = mocker.patch.object(watcher.policies, 'get_list', return_value=[third, first])
    seen = []
    task_process = mocker.patch.object(watcher.task_lifespan, 'process', side_effect=seen.append)
    policy_process = mocker.patch.object(watcher.policy_lifespan, 'process', side_effect=seen.append)

    await watcher.process_active()

    tasks.assert_awaited_once_with(
        query={'status.type': {'$in': watcher.tasks.status_code_type.get_active_codes()}},
        projection_model=TaskForLifespanModel,
    )
    policies.assert_awaited_once_with(
        query={'status.type': {'$in': watcher.policies.status_code_type.get_active_codes()}},
        projection_model=PolicyForLifespanModel,
    )
    task_process.assert_awaited_once_with(second)
    assert policy_process.await_args_list == [mocker.call(first), mocker.call(third)]
    assert seen == [first, second, third]


@pytest.mark.parametrize('resource', ['tasks', 'policies'])
async def test_locked_clients_use_own_retry_limit(watcher, mocker, resource):
    now = utc_now()
    mocker.patch('saltbox_core.tasks.tasks_watcher.utc_now', return_value=now)
    service = getattr(watcher, resource)
    minions = service.task_minion_service
    codes = minions.status_code_type
    owner = TaskForStatusUpdateSchema.model_validate({'_id': PyObjectId(), 'max_retries': 2})
    clients = [
        TaskMinionLockedSchema.model_validate(
            {'_id': PyObjectId(), 'obj_id': owner.id, 'minion_id': str(attempt), 'count_runs': attempt}
        )
        for attempt in (1, 2)
    ]
    lookup = mocker.patch.object(service, 'get', return_value=owner)
    locked = mocker.patch.object(minions, 'get_list', return_value=clients)
    update = mocker.patch.object(minions, 'update')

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
