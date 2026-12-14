from pydantic import BaseModel, Field

from saltbox_core.tasks.schemas.base.base_task import (
    BaseTaskBulkStopResult,
    BaseTaskCreateInputSchema,
    BaseTaskCreateRequestSchema,
    BaseTaskCreateSchema,
    BaseTaskForLifespanModel,
    BaseTaskMinionsCountAggregation,
    BaseTaskModel,
    BaseTaskSafeUpdateSchema,
    BaseTaskStatusOnlySchema,
    BaseTaskUpdateSchema,
)
from saltbox_core.tasks.schemas.task.status import TaskStatusCode
from saltbox_sdk.db.mongo.schemas_base import PyObjectId

# Task


class TaskCreateSchema(BaseTaskCreateSchema): ...


class TaskUpdateSchema(BaseTaskUpdateSchema[TaskStatusCode]): ...


class TaskModel(BaseTaskModel[TaskStatusCode, BaseTaskMinionsCountAggregation]): ...


# System


class TaskForLifespanModel(BaseTaskForLifespanModel[TaskStatusCode]): ...


class TaskStatusOnlySchema(BaseTaskStatusOnlySchema[TaskStatusCode]): ...


class TaskShortForUpdateSchema(TaskStatusOnlySchema): ...


# REST


class TaskCreateRequestSchema(BaseTaskCreateRequestSchema): ...


class TaskCreateInputSchema(TaskCreateRequestSchema, BaseTaskCreateInputSchema): ...


class TaskBulkStopBody(BaseModel):
    task_ids: list[PyObjectId] = Field(min_length=1)


class TaskBulkStopResult(BaseTaskBulkStopResult[TaskStatusCode]):
    task_id: PyObjectId


class TaskListResponseSchema(TaskModel): ...


class TaskSafeUpdateSchema(BaseTaskSafeUpdateSchema): ...
