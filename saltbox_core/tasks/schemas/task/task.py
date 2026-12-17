from pydantic import BaseModel, Field

from saltbox_core.tasks.schemas.base.base_task import (
    BaseTargetingMastersRequestSchema,
    BaseTargetingSchema,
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
    TaskTargetMinion,
)
from saltbox_core.tasks.schemas.task.status import TaskStatusCode
from saltbox_sdk.db.mongo.schemas_base import PyObjectId

# Task


class TaskQueryMixin(BaseModel):
    target_query: dict = Field(title='Target query', default_factory=dict)


class TaskCreateSchema(BaseTaskCreateSchema, TaskQueryMixin): ...


class TaskUpdateSchema(BaseTaskUpdateSchema[TaskStatusCode]): ...


class TaskModel(BaseTaskModel[TaskStatusCode, BaseTaskMinionsCountAggregation], TaskQueryMixin): ...


# System


class TaskForLifespanModel(BaseTaskForLifespanModel[TaskStatusCode], TaskQueryMixin): ...


class TaskStatusOnlySchema(BaseTaskStatusOnlySchema[TaskStatusCode]): ...


class TaskShortForUpdateSchema(TaskStatusOnlySchema): ...


# REST


class TaskTargetingSchema(BaseTargetingSchema):
    query: dict = Field(title='Query', default_factory=dict)
    minions: list[TaskTargetMinion] = Field(title='Minions', default_factory=list)


class TaskTargetingMastersRequestSchema(BaseTargetingMastersRequestSchema[TaskTargetingSchema]): ...


class TaskCreateRequestSchema(BaseTaskCreateRequestSchema[TaskTargetingSchema]): ...


class TaskCreateInputSchema(BaseTaskCreateInputSchema[TaskTargetingSchema]): ...


class TaskBulkStopBody(BaseModel):
    task_ids: list[PyObjectId] = Field(min_length=1)


class TaskBulkStopResult(BaseTaskBulkStopResult[TaskStatusCode]):
    task_id: PyObjectId


class TaskListResponseSchema(TaskModel): ...


class TaskSafeUpdateSchema(BaseTaskSafeUpdateSchema): ...
