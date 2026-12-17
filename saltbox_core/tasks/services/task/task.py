from typing import Annotated, Any, override

from fastapi import Depends
from redis.asyncio import Redis

from saltbox_core.jobs.services.job_services import JobService, get_job_service
from saltbox_core.minion_collections.schemas.collection import CollectionModel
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
    TaskTargetingSchema,
    TaskUpdateSchema,
)
from saltbox_core.tasks.services.base.base_task import BaseTaskService
from saltbox_core.tasks.services.task.minion import TaskMinionService, get_task_minion_service
from saltbox_core.tasks.services.task.status import TaskStatusService, get_task_status_service
from saltbox_sdk.db.redis.config import get_redis


class TaskService(
    BaseTaskService[
        TaskRepository,
        TaskModel,
        TaskCreateInputSchema,
        TaskTargetingSchema,
        TaskUpdateSchema,
        TaskShortForUpdateSchema,
    ]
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

    @override
    def _get_targeting_fields(self, targeting: TaskTargetingSchema) -> dict[str, Any]:
        return {'target_query': targeting.query}

    @override
    def _build_targeting_queries(
        self,
        target_collection: CollectionModel,
        targeting: TaskTargetingSchema | None = None,
    ) -> list[dict[str, Any]]:
        queries = super()._build_targeting_queries(target_collection, targeting)
        if targeting is None:
            return queries

        if targeting.query:
            queries.append(targeting.query)

        if targeting.minions:
            queries.append(
                {
                    '$or': [
                        {'minion_id': target_minion.minion_id, 'master': target_minion.salt_master}
                        for target_minion in targeting.minions
                    ]
                }
            )

        return queries


def get_task_service(
    task_repository: Annotated[TaskRepository, Depends(get_task_repository)],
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
        repo=task_repository,
        rdb=rdb,
        task_status_service=task_status_service,
        task_template_service=task_template_service,
        task_minion_service=task_minion_service,
        collections_service=collections_service,
        minion_service=minion_service,
        job_service=job_service,
        pillar_service=pillar_service,
    )
