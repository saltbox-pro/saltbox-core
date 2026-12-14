from saltbox_core.tasks.schemas.base.minion import (
    BaseMinionCreateSchema,
    BaseMinionExportSchema,
    BaseMinionListResponse,
    BaseMinionModel,
    BaseMinionStatusCode,
    BaseMinionUpdateSchema,
)

# Task minion


class TaskMinionStatusCode(BaseMinionStatusCode): ...


class TaskMinionCreateSchema(BaseMinionCreateSchema[TaskMinionStatusCode]): ...


class TaskMinionUpdateSchema(BaseMinionUpdateSchema[TaskMinionStatusCode]): ...


class TaskMinionModel(BaseMinionModel[TaskMinionStatusCode]): ...


# REST


class TaskMinionListResponse(BaseMinionListResponse[TaskMinionStatusCode]): ...


class TaskMinionExportSchema(BaseMinionExportSchema[TaskMinionStatusCode]): ...
