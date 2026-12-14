from enum import StrEnum
from typing import Self

from pydantic import BaseModel, ConfigDict, Field

from saltbox_sdk.db.mongo.schemas_base import IDMixin, PyObjectId, QueryParams, SortParams
from saltbox_sdk.db.schemas_base import CreatedModifiedMixin, SkipLimitParams
from saltbox_sdk.utilities.advanced_str_enum import AdvancedStrEnum, EnumItem

# Task status


class BaseTaskStatusCode(AdvancedStrEnum):
    created = EnumItem()
    running = EnumItem()
    stopping = EnumItem()
    stopped = EnumItem()
    finished = EnumItem()

    @classmethod
    def get_active_codes(cls) -> tuple[Self, ...]:
        return cls.running, cls.stopping


class TaskRunReason(StrEnum):
    started = 'started'
    resumed = 'resumed'


class TaskStopReason(StrEnum):
    user = 'user'
    timeout = 'timeout'
    completed = 'completed'


class BaseTaskStatusReadOnlyFieldsMixin[TaskStatusCodeT: BaseTaskStatusCode](BaseModel):
    obj_id: PyObjectId = Field(title='Object ID')

    type: TaskStatusCodeT = Field(title='Status')


class BaseTaskStatusEditableFieldsMixin(BaseModel):
    data: dict = Field(title='Status data', default_factory=dict)


class BaseTaskStatusCreateSchema[TaskStatusCodeT: BaseTaskStatusCode](
    BaseTaskStatusReadOnlyFieldsMixin[TaskStatusCodeT], BaseTaskStatusEditableFieldsMixin
): ...


class BaseTaskStatusUpdateSchema(BaseTaskStatusEditableFieldsMixin):
    model_config = ConfigDict(extra='ignore')


class BaseTaskStatusModel[TaskStatusCodeT: BaseTaskStatusCode](
    BaseTaskStatusReadOnlyFieldsMixin[TaskStatusCodeT],
    BaseTaskStatusEditableFieldsMixin,
    CreatedModifiedMixin,
    IDMixin,
    BaseModel,
): ...


# REST


class TaskStatusListBody(SkipLimitParams, QueryParams, SortParams):
    model_config = ConfigDict(
        extra='ignore',
    )
