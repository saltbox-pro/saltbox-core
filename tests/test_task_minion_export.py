from datetime import UTC, datetime

import pytest
from bson import ObjectId

from saltbox_core.tasks.repositories.task.minion import TaskMinionRepository
from saltbox_core.tasks.repositories.task.task import TaskRepository
from saltbox_core.tasks.schemas.task.minion import TaskMinionExportSchema, TaskMinionStatusCode
from saltbox_core.tasks.services.task.minion import TaskMinionService
from saltbox_sdk.db.mongo.schemas_base import SortOrder


@pytest.mark.asyncio
async def test_iter_export_rows(mocked_db, mocker):
    task_minion_service = TaskMinionService(
        repo=TaskMinionRepository(mocked_db), rdb=mocker.MagicMock(), object_repository=TaskRepository(mocked_db)
    )

    started = datetime(2026, 10, 12, 10, 0, tzinfo=UTC)
    finished = datetime(2026, 10, 12, 10, 5, tzinfo=UTC)
    task_minions = [
        TaskMinionExportSchema(
            minion_id='m2',
            master='master2',
            status=TaskMinionStatusCode.failed,
            count_runs=2,
            start_last_dt=started,
            finished_dt=finished,
        ),
        TaskMinionExportSchema(minion_id='m1', master='master1', count_runs=0),
    ]

    async def iter_list(*args, **kwargs):
        for task_minion in task_minions:
            yield task_minion

    mocked_iter_list = mocker.patch.object(task_minion_service, 'iter_list', side_effect=iter_list)

    query = {'obj_id': ObjectId()}
    sort = {'start_last_dt': SortOrder.DESC}
    rows = [row async for row in task_minion_service.iter_export_rows(query, sort=sort)]

    mocked_iter_list.assert_called_once_with(query, sort=sort, projection_model=TaskMinionExportSchema)
    assert rows == [
        {
            'minion_id': 'm2',
            'master': 'master2',
            'status': TaskMinionStatusCode.failed,
            'count_runs': 2,
            'start_last_dt': started,
            'finished_dt': finished,
        },
        {
            'minion_id': 'm1',
            'master': 'master1',
            'status': TaskMinionStatusCode.pending,
            'count_runs': 0,
            'start_last_dt': None,
            'finished_dt': None,
        },
    ]
