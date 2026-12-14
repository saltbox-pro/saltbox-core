from typing import Annotated

from taskiq import TaskiqDepends

from saltbox_core.jobs.schemas.job_return_schemas import JobReturnForTaskStatusUpdate, JobReturnStatus
from saltbox_core.jobs.schemas.job_schemas import JobForTaskStatusUpdateSchema
from saltbox_core.jobs.services.job_return_service import JobReturnService, get_job_return_service
from saltbox_core.jobs.services.job_services import JobService, get_job_service
from saltbox_core.tasks.services.policy.minion import PolicyMinionService, get_policy_minion_service
from saltbox_core.tasks.services.task.minion import TaskMinionService, get_task_minion_service
from saltbox_core.tkq import broker, queue_default
from saltbox_sdk.db.mongo.schemas_base import PyObjectId


@broker.task(queue_name=queue_default.name)
async def process_task_job_return(
    jid: str,
    salt_master: str,
    minion_id: str,
    job_return_service: Annotated[JobReturnService, TaskiqDepends(get_job_return_service)],
    task_minions: Annotated[TaskMinionService, TaskiqDepends(get_task_minion_service)],
    policy_minions: Annotated[PolicyMinionService, TaskiqDepends(get_policy_minion_service)],
) -> None:
    job_return = await job_return_service.get(
        query={'jid': jid, 'salt_master': salt_master, 'minion_id': minion_id},
        projection_model=JobReturnForTaskStatusUpdate,
    )
    if job_return.source and job_return.source.type in ('task', 'policy') and job_return.source.id:
        minions = task_minions if job_return.source.type == 'task' else policy_minions
        await minions.apply_job_result(
            PyObjectId(job_return.source.id),
            salt_master,
            minion_id,
            JobReturnStatus.success if job_return.retcode == 0 else JobReturnStatus.failed,
        )


@broker.task(queue_name=queue_default.name)
async def process_task_job_error(
    jid: str,
    salt_master: str,
    job_service: Annotated[JobService, TaskiqDepends(get_job_service)],
    task_minions: Annotated[TaskMinionService, TaskiqDepends(get_task_minion_service)],
    policy_minions: Annotated[PolicyMinionService, TaskiqDepends(get_policy_minion_service)],
) -> None:
    job = await job_service.get(
        query={'jid': jid, 'salt_master': salt_master}, projection_model=JobForTaskStatusUpdateSchema
    )
    if job.source and job.source.type in ('task', 'task_system', 'policy', 'policy_system') and job.source.id:
        minions = task_minions if job.source.type in ('task', 'task_system') else policy_minions
        minion_ids = job.tgt if isinstance(job.tgt, list) else [job.tgt]
        await minions.fail_job_launch(PyObjectId(job.source.id), salt_master, minion_ids)
