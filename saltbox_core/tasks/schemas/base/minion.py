from typing import cast

from pydantic import BaseModel, ConfigDict, Field

from saltbox_core.jobs.schemas.job_return_schemas import JobReturnStatus
from saltbox_sdk.db.mongo.schemas_base import IDMixin, PyObjectId, QueryParams, SortParams
from saltbox_sdk.db.schemas_base import CreatedModifiedMixin, SkipLimitParams
from saltbox_sdk.utilities.advanced_str_enum import AdvancedStrEnum, EnumItem
from saltbox_sdk.utilities.helpers import Iso8601ZDatetime as TimezoneAwareDatetime

# Task minion


class BaseMinionStatusCode(AdvancedStrEnum):
    pending = EnumItem()
    busy = EnumItem()
    in_work = EnumItem()
    success = EnumItem()
    failed = EnumItem()


class BaseMinionStatusFields[MinionStatusCodeT: BaseMinionStatusCode](BaseModel):
    status: MinionStatusCodeT = Field(title='Status', default=cast(MinionStatusCodeT, 'pending'), validate_default=True)


class TaskMinionReadOnlyFieldsMixin(BaseModel):
    obj_id: PyObjectId = Field(title='Object ID')
    minion_inner_id: PyObjectId = Field(title='Minion Mongo ID')


class BaseMinionEditableFieldsMixin[MinionStatusCodeT: BaseMinionStatusCode](BaseMinionStatusFields[MinionStatusCodeT]):
    start_last_dt: TimezoneAwareDatetime | None = Field(title='Last job start dt', default=None)
    finished_dt: TimezoneAwareDatetime | None = Field(title='Processing finished dt', default=None)
    check_unactive_last_job_dt: TimezoneAwareDatetime | None = Field(title='Last check unactive dt', default=None)


class BaseMinionCreateSchema[MinionStatusCodeT: BaseMinionStatusCode](
    TaskMinionReadOnlyFieldsMixin, BaseMinionEditableFieldsMixin[MinionStatusCodeT]
): ...


class BaseMinionUpdateSchema[MinionStatusCodeT: BaseMinionStatusCode](BaseMinionEditableFieldsMixin[MinionStatusCodeT]):
    model_config = ConfigDict(extra='ignore')


class TaskMinionJoinedFieldsMixin(BaseModel):
    minion_id: str = Field(title='Minion ID')
    master: str = Field(title='Master')
    last_activity: TimezoneAwareDatetime | None = Field(title='Last activity', default=None)
    jobs: dict[str, JobReturnStatus] = Field(title='Jobs', default={})
    count_runs: int = Field(title='Count runs')


class BaseMinionModel[MinionStatusCodeT: BaseMinionStatusCode](
    TaskMinionJoinedFieldsMixin,
    CreatedModifiedMixin,
    TaskMinionReadOnlyFieldsMixin,
    BaseMinionEditableFieldsMixin[MinionStatusCodeT],
    IDMixin,
): ...


# System


class TaskMinionInnerIdOnly(IDMixin):
    obj_id: PyObjectId = Field(title='Object ID')
    minion_inner_id: PyObjectId = Field(title='Minion Mongo ID')


class TaskMinionTgtOnlySchema(IDMixin):
    minion_id: str = Field(title='Minion ID')
    master: str = Field(title='Master')


class TaskMinionForBusyCheckSchema(TaskMinionTgtOnlySchema):
    status: BaseMinionStatusCode


class TaskMinionForTaskStatusUpdateSchema(IDMixin):
    count_runs: int = Field(title='Count runs')


class TaskMinionLockedSchema(IDMixin):
    obj_id: PyObjectId = Field(title='Object ID')
    minion_id: str = Field(title='Minion ID')
    count_runs: int = Field(title='Count runs')


# REST


class TaskMinionListBody(SkipLimitParams, QueryParams, SortParams):
    model_config = ConfigDict(
        extra='ignore',
    )


class BaseMinionListResponse[MinionStatusCodeT: BaseMinionStatusCode](
    BaseMinionStatusFields[MinionStatusCodeT], CreatedModifiedMixin, IDMixin
):
    minion_inner_id: PyObjectId = Field(title='Minion Mongo ID')
    start_last_dt: TimezoneAwareDatetime | None = Field(title='Last job start dt', default=None)
    finished_dt: TimezoneAwareDatetime | None = Field(title='Processing finished dt', default=None)

    # Joined fields
    minion_id: str = Field(title='Minion ID')
    master: str = Field(title='Master')
    count_runs: int = Field(title='Count runs')


class TaskMinionExportBody(QueryParams, SortParams):
    model_config = ConfigDict(
        extra='ignore',
    )


class BaseMinionExportSchema[MinionStatusCodeT: BaseMinionStatusCode](BaseMinionStatusFields[MinionStatusCodeT]):
    minion_id: str = Field(title='Minion ID')
    master: str = Field(title='Master')
    count_runs: int = Field(title='Count runs')
    start_last_dt: TimezoneAwareDatetime | None = Field(title='Last job start dt', default=None)
    finished_dt: TimezoneAwareDatetime | None = Field(title='Processing finished dt', default=None)
