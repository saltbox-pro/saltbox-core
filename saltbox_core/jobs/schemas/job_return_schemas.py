from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from saltbox_core.config import SETTINGS
from saltbox_core.jobs.schemas.job_schemas import StrJid
from saltbox_sdk.db.mongo.schemas_base import IDMixin, PyObjectId, QueryParams, SortParams
from saltbox_sdk.db.schemas_base import (
    SYSTEM_SHORT_USER,
    CreatedModifiedMixin,
    PaginatedResponse,
    SkipLimitParams,
    SourceMixin,
    UserShort,
)
from saltbox_sdk.utilities.helpers import Iso8601ZDatetime as TimezoneAwareDatetime

# Job returns


class JobReturnStatus(StrEnum):
    waiting = 'waiting'
    success = 'success'
    failed = 'failed'
    timeout = 'timeout'
    ignored = 'ignored'


class JobReturnReadOnlyFieldsMixin(SourceMixin):
    minion_id: str
    salt_master: str
    job_id: PyObjectId
    jid: StrJid
    fun: str
    user: UserShort | None = Field(default=SYSTEM_SHORT_USER)


class JobReturnEditableFieldsMixin(BaseModel):
    status: JobReturnStatus = Field(default=JobReturnStatus.waiting)
    ttl: int | None = Field(
        description='If is `null` means there is no override and the job TTL is used',
        ge=0,
        le=SETTINGS.jobs_max_ttl,
        default=None,
    )
    retcode: int | None = None
    fun_args: list | None = None
    fun_kwarg: dict | None = None
    system_user: str | None = None
    stamp: TimezoneAwareDatetime | None = None
    stamp_job: TimezoneAwareDatetime | None = Field(default=None)
    duration_ms: int | None = Field(default=None)


class JobReturnAggregatedFieldsMixin(BaseModel):
    success: bool | None = None


class JobReturnCreateSchema(JobReturnReadOnlyFieldsMixin, JobReturnEditableFieldsMixin):
    model_config = ConfigDict(extra='ignore')


class JobReturnUpdateSchema(JobReturnEditableFieldsMixin):
    model_config = ConfigDict(extra='ignore')


class JobReturnDataMixin(BaseModel):
    data: Any = Field(default=None)


class JobReturnModel(
    JobReturnAggregatedFieldsMixin,
    CreatedModifiedMixin,
    JobReturnReadOnlyFieldsMixin,
    JobReturnEditableFieldsMixin,
    JobReturnDataMixin,
    IDMixin,
): ...


# Notify


class JobReturnNotifySchema(
    JobReturnAggregatedFieldsMixin,
    CreatedModifiedMixin,
    JobReturnReadOnlyFieldsMixin,
    JobReturnEditableFieldsMixin,
    IDMixin,
): ...


# System


class JobReturnTgtOnlySchema(IDMixin):
    minion_id: str
    salt_master: str


class JobReturnForJobWatcherSchema(SourceMixin, IDMixin):
    job_id: PyObjectId
    jid: StrJid
    minion_id: str
    salt_master: str


class JobReturnForTaskStatusUpdate(SourceMixin, IDMixin):
    salt_master: str
    retcode: int | None = None


class JobReturnForDataList(BaseModel):
    fun: str | None = None
    jid: StrJid
    minion_id: str
    salt_master: str
    data: Any = Field(default=None)


class JobReturnDataListSchema(BaseModel):
    fun: str | None = Field(default=None, exclude=True)
    columns: list[str]
    data: list[dict[str, Any]] = Field(default_factory=list)


# REST


class JobReturnsListBody(SkipLimitParams, QueryParams, SortParams):
    model_config = ConfigDict(extra='ignore')


class JobReturnDataOnlyScheme(JobReturnDataMixin, IDMixin):
    jid: StrJid
    minion_id: str
    salt_master: str


class JobReturnListResponse(
    JobReturnAggregatedFieldsMixin,
    CreatedModifiedMixin,
    JobReturnReadOnlyFieldsMixin,
    JobReturnEditableFieldsMixin,
    IDMixin,
): ...


class JobReturnsDataCSVBody(QueryParams, SortParams):
    model_config = ConfigDict(extra='ignore')


class JobReturnDataListPaginatedResponse(PaginatedResponse[dict], JobReturnDataListSchema): ...
