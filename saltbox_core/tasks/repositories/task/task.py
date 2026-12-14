from typing import Annotated

from fastapi import Depends
from pymongo.asynchronous.database import AsyncDatabase

from saltbox_core.pillars.schemas import PillarTgtType
from saltbox_core.tasks.repositories.base.base_task import BaseTaskRepository
from saltbox_core.tasks.repositories.task.minion import TaskMinionRepository
from saltbox_core.tasks.repositories.task.status import TaskStatusRepository
from saltbox_core.tasks.schemas.task.status import TaskStatusCode
from saltbox_core.tasks.schemas.task.task import TaskModel
from saltbox_sdk.db.mongo.config import get_mongo


class TaskRepository(BaseTaskRepository[TaskModel]):
    status_code_type: type[TaskStatusCode]

    class Meta(BaseTaskRepository.Meta):
        collection_name = 'tasks'
        pillar_tgt_type = PillarTgtType.TASK
        status_repository = TaskStatusRepository
        minion_repository = TaskMinionRepository


def get_task_repository(db: Annotated[AsyncDatabase, Depends(get_mongo)]) -> TaskRepository:
    return TaskRepository(db)
