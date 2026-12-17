from datetime import UTC, datetime

import pytest

from saltbox_core.jobs.jobs_watcher import JobsWatcher
from saltbox_core.jobs.schemas.job_return_schemas import JobReturnForJobWatcherSchema, JobReturnStatus
from saltbox_core.jobs.schemas.job_schemas import JobSimpleWithSourceSchema, JobStatus
from saltbox_sdk.db.mongo.schemas_base import PyObjectId

pytestmark = pytest.mark.asyncio


def _job(jid, source_type, status=JobStatus.starting):
    return JobSimpleWithSourceSchema.model_validate(
        {
            '_id': PyObjectId(),
            'jid': jid,
            'salt_master': 'salt',
            'status': status,
            'source': {'type': source_type, 'id': 'source-id'},
        }
    )


@pytest.mark.parametrize('source_type', ['task', 'policy'])
async def test_timeout_updates_only_source_minion_service(source_type, mocked_db, mocker):
    mocker.patch('saltbox_core.jobs.jobs_watcher.get_mongo_db', return_value=mocked_db)
    watcher = JobsWatcher(mocker.Mock())
    mocker.patch.object(watcher.job_return_service, 'update')
    task_result = mocker.patch.object(watcher.task_minion_service, 'apply_job_result')
    policy_result = mocker.patch.object(watcher.policy_minion_service, 'apply_job_result')
    source_id = PyObjectId()
    job_return = JobReturnForJobWatcherSchema.model_validate(
        {
            '_id': PyObjectId(),
            'job_id': PyObjectId(),
            'jid': '20261103120000000001',
            'salt_master': 'salt',
            'minion_id': 'client',
            'source': {'type': source_type, 'id': str(source_id)},
        }
    )

    await watcher.timeout_job_return(job_return)

    expected, other = (task_result, policy_result) if source_type == 'task' else (policy_result, task_result)
    expected.assert_awaited_once_with(source_id, 'salt', 'client', JobReturnStatus.timeout)
    other.assert_not_awaited()


@pytest.fixture
def watcher(mocker):
    watcher = object.__new__(JobsWatcher)
    watcher.job_service = mocker.MagicMock()
    watcher.job_service.get_list = mocker.AsyncMock()
    watcher.job_service.bulk_update = mocker.AsyncMock()
    watcher.job_return_service = mocker.MagicMock()
    watcher.job_return_service.get_list = mocker.AsyncMock(return_value=[])
    watcher.finish_completed_jobs = mocker.AsyncMock()

    return watcher


async def test_expired_jobs_are_selected_once_and_split_by_status(watcher):
    starting_job = _job('20261103120000000001', 'system')
    running_job = _job('20261103120000000002', 'system', status=JobStatus.running)
    watcher.job_service.get_list.return_value = [starting_job, running_job]
    watcher.job_service.bulk_update.return_value = [starting_job.id]
    now = datetime(2026, 11, 3, 12, tzinfo=UTC)

    await watcher.process_expired_jobs(now)

    watcher.job_service.get_list.assert_awaited_once_with(
        query={'status': {'$in': [JobStatus.starting, JobStatus.running]}, 'waiting_expires_at_dt': {'$lt': now}},
        projection_model=JobSimpleWithSourceSchema,
    )
    watcher.job_service.bulk_update.assert_awaited_once_with(
        query={'_id': {'$in': [starting_job.id]}, 'status': JobStatus.starting},
        data={'status': JobStatus.launch_error, 'launch_error_type': 'expired'},
    )
    watcher.finish_completed_jobs.assert_awaited_once_with({running_job.id})


@pytest.mark.parametrize('source_type', ['task', 'task_system', 'policy', 'policy_system'])
async def test_expired_starting_jobs_notify_only_changed_task_jobs(watcher, mocker, source_type):
    kiq = mocker.patch('saltbox_core.tasks.tiq_tasks.process_task_job_error.kiq', mocker.AsyncMock())
    task_job = _job('20261103120000000001', source_type)
    system_job = _job('20261103120000000002', 'system')
    started_meanwhile_job = _job('20261103120000000003', 'task')
    watcher.job_service.bulk_update.return_value = [task_job.id, system_job.id]

    await watcher._process_expired_starting_jobs([task_job, system_job, started_meanwhile_job])

    watcher.job_service.bulk_update.assert_awaited_once_with(
        query={'_id': {'$in': [task_job.id, system_job.id, started_meanwhile_job.id]}, 'status': JobStatus.starting},
        data={'status': JobStatus.launch_error, 'launch_error_type': 'expired'},
    )
    kiq.assert_awaited_once_with(jid=task_job.jid, salt_master=task_job.salt_master)


async def test_starting_jobs_not_removed_from_queue_are_kept(watcher, mocker):
    mocker.patch.object(watcher, '_remove_from_create_queue', mocker.AsyncMock(return_value=False))

    await watcher._process_expired_starting_jobs([_job('20261103120000000001', 'task')])

    watcher.job_service.bulk_update.assert_not_awaited()
