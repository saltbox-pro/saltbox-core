from saltbox_core.tasks.schemas.base.status import (
    BaseTaskStatusCode,
    BaseTaskStatusCreateSchema,
    BaseTaskStatusModel,
)
from saltbox_sdk.utilities.advanced_str_enum import EnumItem


class TaskStatusCode(BaseTaskStatusCode):
    finished = EnumItem()


class TaskStatusCreateSchema(BaseTaskStatusCreateSchema[TaskStatusCode]): ...


class TaskStatusModel(BaseTaskStatusModel[TaskStatusCode]): ...
