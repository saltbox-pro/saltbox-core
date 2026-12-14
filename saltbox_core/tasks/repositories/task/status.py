from typing import Annotated

from fastapi import Depends
from pymongo.asynchronous.database import AsyncDatabase

from saltbox_core.tasks.repositories.base.status import BaseTaskStatusRepository
from saltbox_core.tasks.schemas.task.status import TaskStatusCode, TaskStatusModel
from saltbox_sdk.db.mongo.config import get_mongo


class TaskStatusRepository(BaseTaskStatusRepository[TaskStatusModel]):
    status_code_type: type[TaskStatusCode]

    class Meta(BaseTaskStatusRepository.Meta):
        collection_name = 'task_statuses'


def get_task_status_repository(db: Annotated[AsyncDatabase, Depends(get_mongo)]) -> TaskStatusRepository:
    return TaskStatusRepository(db)
