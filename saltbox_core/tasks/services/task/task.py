from typing import Annotated

from fastapi import Depends
from redis.asyncio import Redis

from saltbox_core.jobs.services.job_services import JobService, get_job_service
from saltbox_core.minion_collections.services.collection import CollectionService, get_collection_service
from saltbox_core.minion_collections.services.minion import MinionService, get_minion_service
from saltbox_core.pillars.services.pillar import PillarService, get_pillar_service
from saltbox_core.task_templates.services.template import TaskTemplateService, get_task_tpl_service
from saltbox_core.tasks.repositories.task.task import TaskRepository, get_task_repository
from saltbox_core.tasks.schemas.task.minion import TaskMinionCreateSchema
from saltbox_core.tasks.schemas.task.status import TaskStatusCode, TaskStatusCreateSchema
from saltbox_core.tasks.schemas.task.task import (
    TaskCreateInputSchema,
    TaskCreateSchema,
    TaskModel,
    TaskShortForUpdateSchema,
    TaskUpdateSchema,
)
from saltbox_core.tasks.services.base.base_task import BaseTaskService
from saltbox_core.tasks.services.task.minion import TaskMinionService, get_task_minion_service
from saltbox_core.tasks.services.task.status import TaskStatusService, get_task_status_service
from saltbox_sdk.db.redis.config import get_redis


class TaskService(
    BaseTaskService[TaskRepository, TaskModel, TaskCreateInputSchema, TaskUpdateSchema, TaskShortForUpdateSchema]
):
    repository_class = TaskRepository
    object_channel = 'task'
    input_schema = TaskCreateInputSchema
    create_schema = TaskCreateSchema
    short_schema = TaskShortForUpdateSchema
    minion_create_schema = TaskMinionCreateSchema
    status_create_schema = TaskStatusCreateSchema

    @property
    def status_code_type(self) -> type[TaskStatusCode]:
        return self.repo.status_code_type


def get_task_service(
    repo: Annotated[TaskRepository, Depends(get_task_repository)],
    rdb: Annotated[Redis, Depends(get_redis)],
    task_status_service: Annotated[TaskStatusService, Depends(get_task_status_service)],
    task_template_service: Annotated[TaskTemplateService, Depends(get_task_tpl_service)],
    task_minion_service: Annotated[TaskMinionService, Depends(get_task_minion_service)],
    collections_service: Annotated[CollectionService, Depends(get_collection_service)],
    minion_service: Annotated[MinionService, Depends(get_minion_service)],
    job_service: Annotated[JobService, Depends(get_job_service)],
    pillar_service: Annotated[PillarService | None, Depends(get_pillar_service)] = None,
) -> TaskService:
    return TaskService(
        repo=repo,
        rdb=rdb,
        task_status_service=task_status_service,
        task_template_service=task_template_service,
        task_minion_service=task_minion_service,
        collections_service=collections_service,
        minion_service=minion_service,
        job_service=job_service,
        pillar_service=pillar_service,
    )
