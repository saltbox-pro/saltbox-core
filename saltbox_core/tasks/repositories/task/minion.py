from typing import Annotated

from fastapi import Depends
from pymongo.asynchronous.database import AsyncDatabase

from saltbox_core.tasks.repositories.base.minion import BaseMinionRepository, build_minion_aggregations
from saltbox_core.tasks.schemas.task.minion import TaskMinionModel, TaskMinionStatusCode
from saltbox_sdk.db.mongo.config import get_mongo


class TaskMinionRepository(BaseMinionRepository[TaskMinionModel]):
    status_code_type: type[TaskMinionStatusCode]

    class Meta(BaseMinionRepository.Meta):
        collection_name = 'task_minions'
        aggregations = build_minion_aggregations('tasks', job_source_type='task')


def get_task_minion_repository(db: Annotated[AsyncDatabase, Depends(get_mongo)]) -> TaskMinionRepository:
    return TaskMinionRepository(db)
