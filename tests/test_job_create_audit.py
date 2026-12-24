import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from saltbox_core.jobs.repositories.job_repository import JobRepository
from saltbox_core.jobs.routers.jobs_router import job_create
from saltbox_core.jobs.schemas.job_schemas import CreateJobRequest, JobCreateSchema, JobStatus
from saltbox_core.jobs.services.job_services import JobService
from saltbox_core.utilities import audit
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.schemas_base import Source, UserShort

pytestmark = pytest.mark.asyncio


@pytest.fixture
def service(mocked_db, mocker):
    mocker.patch.object(audit.broker, 'connect')
    mocker.patch.object(audit.publisher, 'publish')
    jobs = JobService(
        rdb=AsyncMock(),
        job_repository=JobRepository(mocked_db),
        task_template_service=AsyncMock(),
        job_return_service=AsyncMock(),
        master_service=AsyncMock(),
    )
    jobs.master_service.exists.return_value = True
    jobs.task_template_service.get_validated_data.side_effect = lambda **kwargs: kwargs['data']
    mocker.patch.object(jobs, '_notify')
    return jobs


async def test_manual_job_uses_resolved_command_and_authenticated_user(service, mocker):
    template_id = PyObjectId()
    service.task_template_service.get.return_value = SimpleNamespace(
        fun='service.restart', defaults=SimpleNamespace(ttl=120)
    )
    request = CreateJobRequest(template_id=template_id, tgt=['pc1', 'pc2'], tgt_type='list', arg=['nginx'])
    mocker.patch.object(service, 'get', new=AsyncMock(side_effect=lambda query: query))
    job_id = await job_create(request, UserShort(sub='operator', name='Operator'), service)

    service.rdb.rpush.assert_awaited_once()
    queued = json.loads(service.rdb.rpush.await_args.args[1])
    audit.publisher.publish.assert_awaited_once()
    event = audit.publisher.publish.await_args.args[0]
    assert event.action == 'job.create'
    assert event.category == 'lifecycle'
    assert event.status == 'success'
    assert event.subject_id == 'operator'
    assert event.subject_name == 'Operator'
    assert event.source_service == 'core'
    assert event.resource_type == 'jobs'
    assert event.resource_id == str(job_id)
    assert event.resource_path == f'/jobs/{job_id}'
    assert event.details['jid'] == queued['jid']
    assert event.details['salt_master'] == 'salt-master'
    assert event.details['fun'] == queued['fun'] == 'service.restart'
    assert event.details['arg'] == ['nginx']
    assert event.details['tgt'] == ['pc1', 'pc2']
    assert event.details['tgt_type'] == 'list'
    assert event.details['ttl'] == 120
    assert event.details['template_id'] == str(template_id)
    assert event.details['source']['type'] == 'rest'
    event.model_dump_json()


def manual_job(**kwargs):
    return JobCreateSchema(
        source=Source(type='rest'), user=UserShort(sub='user'), salt_master='m', tgt='pc1', tgt_type='glob', **kwargs
    )


async def test_audit_preserves_command_parameters(service):
    await service.create(manual_job(fun='test.echo', arg=['token-count'], kwarg={'label': 'basic'}))

    queued = json.loads(service.rdb.rpush.await_args.args[1])
    event = audit.publisher.publish.await_args.args[0]
    for field in ('arg', 'kwarg', 'tgt'):
        assert event.details[field] == queued[field]


async def test_audit_includes_pillarenv_sent_to_redis(service):
    await service.create(manual_job(fun='pillar.items'), extra_pillarenv=['office'])
    queued = json.loads(service.rdb.rpush.await_args.args[1])
    event = audit.publisher.publish.await_args.args[0]
    assert event.details['kwarg'] == queued['kwarg'] == {'pillarenv': 'base,office'}


async def test_queue_error_records_failed_manual_job(service):
    service.rdb.rpush.side_effect = OSError
    with pytest.raises(OSError):
        await service.create(manual_job(fun='test.ping'))
    audit.publisher.publish.assert_awaited_once()
    event = audit.publisher.publish.await_args.args[0]
    assert (event.action, event.status, event.subject_id) == ('job.create', 'failure', 'user')
    assert event.details == {'error_type': 'OSError'}
    service.rdb.rpush.assert_awaited_once()


async def test_audit_failure_does_not_retry_job_or_mask_result(service):
    audit.broker.connect.side_effect = OSError('unavailable')
    job_id = await service.create(manual_job(fun='test.ping'))
    assert job_id
    service.rdb.rpush.assert_awaited_once()
    service._notify.assert_awaited_once()
    audit.publisher.publish.assert_not_awaited()


async def test_automatic_and_already_running_jobs_are_excluded(service):
    task_job = manual_job(fun='test.ping')
    task_job.source = Source(type='task', id='parent')
    await service.create(task_job)
    await service.create(manual_job(fun='test.ping', status=JobStatus.running))
    audit.broker.connect.assert_not_awaited()
    audit.publisher.publish.assert_not_awaited()


async def test_audit_context_error_does_not_prevent_sending(service, mocker):
    mocker.patch.object(audit, 'actor', side_effect=ValueError)
    assert await service.create(manual_job(fun='test.ping'))
    service.rdb.rpush.assert_awaited_once()
    audit.publisher.publish.assert_not_awaited()


async def test_automatic_job_failure_is_not_a_manual_event(service):
    task_job = manual_job(fun='test.ping')
    task_job.source = Source(type='task', id='parent')
    service.rdb.rpush.side_effect = OSError
    with pytest.raises(OSError):
        await service.create(task_job)
    audit.publisher.publish.assert_not_awaited()
