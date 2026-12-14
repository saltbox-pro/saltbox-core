from saltbox_core.tasks.schemas.base.status import (
    BaseTaskStatusCode,
    BaseTaskStatusCreateSchema,
    BaseTaskStatusModel,
)

# Task status


class TaskStatusCode(BaseTaskStatusCode): ...


class TaskStatusCreateSchema(BaseTaskStatusCreateSchema[TaskStatusCode]): ...


class TaskStatusModel(BaseTaskStatusModel[TaskStatusCode]): ...
