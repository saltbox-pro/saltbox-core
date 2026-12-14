from typing import Annotated

from fastapi import Depends
from redis.asyncio import Redis

from saltbox_core.tasks.repositories.task.minion import TaskMinionRepository, get_task_minion_repository
from saltbox_core.tasks.repositories.task.task import TaskRepository, get_task_repository
from saltbox_core.tasks.schemas.task.minion import (
    TaskMinionCreateSchema,
    TaskMinionExportSchema,
    TaskMinionModel,
    TaskMinionStatusCode,
    TaskMinionUpdateSchema,
)
from saltbox_core.tasks.services.base.minion import BaseMinionService
from saltbox_sdk.db.redis.config import get_redis


class TaskMinionService(
    BaseMinionService[TaskMinionRepository, TaskMinionModel, TaskMinionCreateSchema, TaskMinionUpdateSchema]
):
    object_channel = 'task'
    export_schema = TaskMinionExportSchema

    @property
    def status_code_type(self) -> type[TaskMinionStatusCode]:
        return self.repo.status_code_type


def get_task_minion_service(
    repo: Annotated[TaskMinionRepository, Depends(get_task_minion_repository)],
    rdb: Annotated[Redis, Depends(get_redis)],
    object_repository: Annotated[TaskRepository, Depends(get_task_repository)],
) -> TaskMinionService:
    return TaskMinionService(repo, rdb, object_repository)
