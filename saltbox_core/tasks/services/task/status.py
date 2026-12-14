from typing import Annotated

from fastapi import Depends

from saltbox_core.tasks.repositories.task.status import TaskStatusRepository, get_task_status_repository
from saltbox_core.tasks.schemas.task.status import TaskStatusCode, TaskStatusCreateSchema, TaskStatusModel
from saltbox_core.tasks.services.base.status import BaseTaskStatusService


class TaskStatusService(BaseTaskStatusService[TaskStatusRepository, TaskStatusModel, TaskStatusCreateSchema]):
    @property
    def status_code_type(self) -> type[TaskStatusCode]:
        return self.repo.status_code_type


def get_task_status_service(
    repo: Annotated[TaskStatusRepository, Depends(get_task_status_repository)],
) -> TaskStatusService:
    return TaskStatusService(repo)
