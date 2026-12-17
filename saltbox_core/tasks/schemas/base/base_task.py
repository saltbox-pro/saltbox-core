from enum import StrEnum
from typing import Any, Self

from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator

from saltbox_bridge_messages import MasterStatus
from saltbox_core.config import SETTINGS
from saltbox_core.task_templates.schemas.template import TaskTemplateDefaultsSchema
from saltbox_core.tasks.schemas.base.status import BaseTaskStatusCode
from saltbox_sdk.db.mongo.schemas_base import IDMixin, PyObjectId, QueryParams, SortParams
from saltbox_sdk.db.schemas_base import CreatedModifiedMixin, SkipLimitParams, SourceMixin, UserShort
from saltbox_sdk.exceptions import SaltBoxValidationException
from saltbox_sdk.utilities.helpers import Iso8601ZDatetime as TimezoneAwareDatetime
from saltbox_sdk.utilities.helpers import utc_now

# Task


class TaskTemplateShort(IDMixin):
    title: str | dict[str, str] = Field(title='Template title')
    name: str = Field(title='Template name')
    defaults: TaskTemplateDefaultsSchema | None = Field(title='Default values', default=None)


class CollectionShort(IDMixin):
    slug: str = Field(title='Collection slug')
    title: str = Field(title='Collection title')


class BaseTaskStatusShort[StatusCodeT: BaseTaskStatusCode](CreatedModifiedMixin):
    type: StatusCodeT = Field(title='Status')
    data: dict = Field(title='Status data', default_factory=dict)


class BaseTaskReadOnlyFieldsMixin(SourceMixin):
    target_collection_id: PyObjectId = Field(title='Target ID')

    task_template_id: PyObjectId | None = Field(title='Task template id', default=None)

    fun: str = Field(title='Salt fun')
    arg: list[str] | None = Field(title='Arg', default=None)
    kwarg: dict[str, Any] | None = Field(title='Kwarg', default=None)

    user: UserShort


class BaseTaskEditableFieldsMixin(BaseModel):
    description: str = Field(title='Description', default='')

    batch_size: int = Field(title='Batch size', ge=0, default=SETTINGS.tasks_defaults_batch_size)
    max_jobs_count_at_same_time: int = Field(
        title='Max jobs count at some time', ge=1, default=SETTINGS.tasks_defaults_max_jobs_count_at_same_time
    )

    max_retries: int = Field(title='Max retries', ge=0, default=SETTINGS.tasks_defaults_max_retries)
    retry_delay: int = Field(
        title='Retry delay', description='in seconds', ge=0, default=SETTINGS.tasks_defaults_retry_delay
    )
    ttl_jobs: int | None = Field(title='TTL of jobs created by this task', ge=0, le=SETTINGS.jobs_max_ttl, default=None)
    ttl_task: int | None = Field(title='TTL of the task itself', ge=0, default=None)

    last_sync_dt: TimezoneAwareDatetime | None = Field(title='Last sync datetime', default=None)


class TaskTemplateJoinedFieldsMixin(BaseModel):
    task_template: TaskTemplateShort | None = Field(title='Task template', default=None)


class TaskTargetCollectionJoinedFieldsMixin(BaseModel):
    target_collection: CollectionShort = Field(title='Target collection')


class BaseTaskStatusJoinedFieldsMixin[StatusCodeT: BaseTaskStatusCode](BaseModel):
    status: BaseTaskStatusShort[StatusCodeT] = Field(
        title='Status',
        default_factory=lambda: BaseTaskStatusShort(
            type=BaseTaskStatusCode.created, created=utc_now(), modified=utc_now()
        ),
        validate_default=True,
    )


class TaskStatusDataJoinedFieldsMixin(BaseModel):
    status_data: dict = Field(title='Status data', default_factory=dict)
    status_dt: TimezoneAwareDatetime | None = Field(title='Status datetime', default=None)


class TaskLastStartedJoinedFieldsMixin(BaseModel):
    last_started_dt: TimezoneAwareDatetime | None = Field(title='Last started datetime', default=None)


class BaseTaskMinionsCountAggregation(BaseModel):
    total: int = Field(title='Total number of minions', default=0)
    pending: int = Field(title='Pending minions', default=0)
    busy: int = Field(title='Busy', default=0)
    in_work: int = Field(title='In work', default=0)
    success: int = Field(title='Success', default=0)
    failed: int = Field(title='Failed', default=0)


class TaskAggregatedFieldsMixin[MinionsCountT: BaseTaskMinionsCountAggregation](BaseModel):
    minions_count: MinionsCountT = Field()
    pillars: dict[str, JsonValue] = Field(title='Pillars', default_factory=dict)


class BaseTaskCreateSchema(BaseTaskEditableFieldsMixin, BaseTaskReadOnlyFieldsMixin): ...


class BaseTaskUpdateSchema[StatusCodeT: BaseTaskStatusCode](BaseTaskEditableFieldsMixin):
    status: StatusCodeT | None = Field(title='Status', default=None, exclude=True)

    model_config = ConfigDict(
        extra='ignore',
    )


class BaseTaskModel[StatusCodeT: BaseTaskStatusCode, MinionsCountT: BaseTaskMinionsCountAggregation](
    CreatedModifiedMixin,
    TaskTemplateJoinedFieldsMixin,
    TaskTargetCollectionJoinedFieldsMixin,
    BaseTaskStatusJoinedFieldsMixin[StatusCodeT],
    TaskStatusDataJoinedFieldsMixin,
    TaskLastStartedJoinedFieldsMixin,
    TaskAggregatedFieldsMixin[MinionsCountT],
    BaseTaskEditableFieldsMixin,
    BaseTaskReadOnlyFieldsMixin,
    IDMixin,
): ...


# System


class BaseTaskForLifespanModel[StatusCodeT: BaseTaskStatusCode](
    CreatedModifiedMixin,
    TaskTemplateJoinedFieldsMixin,
    BaseTaskStatusJoinedFieldsMixin[StatusCodeT],
    TaskLastStartedJoinedFieldsMixin,
    BaseTaskEditableFieldsMixin,
    BaseTaskReadOnlyFieldsMixin,
    IDMixin,
): ...


class TaskForStatusUpdateSchema(IDMixin):
    max_retries: int = Field(title='Max retries', default=SETTINGS.tasks_defaults_max_retries)


class BaseTaskStatusOnlySchema[StatusCodeT: BaseTaskStatusCode](
    BaseTaskStatusJoinedFieldsMixin[StatusCodeT], IDMixin
): ...


# REST


class TaskTargetMinion(BaseModel):
    minion_id: str = Field(title='Target minion ID')
    salt_master: str = Field(title='Target minion master')


class TaskData(BaseModel):  # type: ignore[no-redef]
    args: list[str] | None = Field(title='Arg', default=None)
    kwargs: dict[str, Any] | None = Field(title='Kwarg', default=None)


class BaseTargetingSchema(BaseModel):
    model_config = ConfigDict(extra='forbid')

    collection_id: PyObjectId | None = Field(title='Collection ID', default=None)
    collection_slug: str | None = Field(title='Collection slug', default=None)

    @model_validator(mode='after')
    def validate_collection(self) -> Self:
        if self.collection_id is None and self.collection_slug is None:
            msg = 'One of `collection_id` or `collection_slug` must be set'
            raise SaltBoxValidationException(msg)

        if self.collection_id is not None and self.collection_slug is not None:
            msg = 'Only one of `collection_id` or `collection_slug` can be set'
            raise SaltBoxValidationException(msg)

        return self


class BaseTaskCreateRequestSchema[TargetingT: BaseTargetingSchema](BaseModel):
    model_config = ConfigDict(extra='forbid')

    targeting: TargetingT
    description: str = Field(title='Description', default='')

    task_template_id: PyObjectId | None = Field(title='Task template id', default=None)

    fun: str | None = Field(title='Salt fun', default=None)
    data: TaskData | None = Field(title='Data data', default=None)

    batch_size: int | None = Field(title='Batch size', ge=0, default=None)
    max_jobs_count_at_same_time: int | None = Field(title='Max jobs count at some time', ge=1, default=None)

    max_retries: int | None = Field(title='Max retries', ge=0, default=None)
    retry_delay: int | None = Field(title='Retry delay', description='in seconds', ge=0, default=None)

    ttl_jobs: int | None = Field(title='TTL of jobs created by this task', ge=0, le=SETTINGS.jobs_max_ttl, default=None)
    ttl_task: int | None = Field(title='TTL of the task itself', ge=0, default=None)
    save_pillars_as_default: bool = Field(title='Whether to save pillars as default for template', default=False)

    @model_validator(mode='after')
    def validate_fun(self) -> Self:
        if self.task_template_id is None and self.fun is None:
            msg = 'One of `task_template` or `fun` must be set'
            raise SaltBoxValidationException(msg)

        if self.task_template_id is not None and self.fun is not None:
            msg = 'Only one of `task_template` or `fun` can be set'
            raise SaltBoxValidationException(msg)

        return self


class TaskCreateInputFieldsMixin(SourceMixin):
    user: UserShort


class BaseTaskCreateInputSchema[TargetingT: BaseTargetingSchema](
    BaseTaskCreateRequestSchema[TargetingT], TaskCreateInputFieldsMixin
): ...


class BaseTargetingMastersRequestSchema[TargetingT: BaseTargetingSchema](SortParams):
    model_config = ConfigDict(extra='forbid')

    targeting: TargetingT
    task_template_id: PyObjectId | None = Field(title='Task template id', default=None)


class TaskTargetingMasterSchema(BaseModel):
    master_id: str | None = Field(title='Master ID', default=None)
    title: str | None = Field(title='Title', default=None)
    status: MasterStatus | None = Field(title='Status', default=None)
    minions_count: int = Field(title='Minions count', default=0)
    never_active_minions_count: int = Field(title='Never active minions count', default=0)
    not_active_minions_count: int = Field(title='Not active minions count', default=0)


class BaseTaskBulkStopResult[StatusCodeT: BaseTaskStatusCode](BaseModel):
    status: StatusCodeT


class RestartFailedBody(BaseModel):
    minions_by_tgt: list[TaskTargetMinion] | None = Field(title='Minions by target', default=None)
    minions_by_ids: list[PyObjectId] | None = Field(title='Minions by ids', default=None)


class TaskListBody(SkipLimitParams, QueryParams, SortParams):
    model_config = ConfigDict(extra='ignore')


class BaseTaskSafeUpdateSchema(BaseModel):
    description: str | None = Field(title='Description', default=None)

    batch_size: int | None = Field(title='Batch size', ge=0, default=None)
    max_jobs_count_at_same_time: int | None = Field(title='Max jobs count at some time', ge=1, default=None)

    max_retries: int | None = Field(title='Max retries', ge=0, default=None)
    retry_delay: int | None = Field(title='Retry delay', description='in seconds', ge=0, default=None)

    ttl_jobs: int | None = Field(title='TTL of jobs created by this task', ge=0, le=SETTINGS.jobs_max_ttl, default=None)
    ttl_task: int | None = Field(title='TTL of the task itself', ge=0, default=None)

    model_config = ConfigDict(extra='forbid')


# OPA


class TasksActions(StrEnum):
    CREATE = 'create'
    READ = 'read'
    LIST = 'list'
    RUN = 'run'
    UPDATE = 'update'
    TARGETING = 'targeting'
