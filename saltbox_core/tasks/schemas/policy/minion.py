from pydantic import BaseModel, Field

from saltbox_core.tasks.schemas.base.base_task import CollectionShort, TaskTemplateShort
from saltbox_core.tasks.schemas.base.minion import (
    BaseMinionCreateSchema,
    BaseMinionExportSchema,
    BaseMinionListResponse,
    BaseMinionModel,
    BaseMinionStatusCode,
    BaseMinionStatusFields,
    BaseMinionUpdateSchema,
)
from saltbox_core.tasks.schemas.policy.policy import PolicyOrderingFieldsMixin
from saltbox_sdk.db.mongo.schemas_base import IDMixin, PyObjectId
from saltbox_sdk.db.schemas_base import CreatedModifiedMixin
from saltbox_sdk.utilities.advanced_str_enum import EnumItem
from saltbox_sdk.utilities.helpers import Iso8601ZDatetime as TimezoneAwareDatetime

# Policy minion


class PolicyMinionStatusCode(BaseMinionStatusCode):
    blocked = EnumItem()
    unreachable = EnumItem()


class PolicyMinionCreateSchema(BaseMinionCreateSchema[PolicyMinionStatusCode]): ...


class PolicyMinionUpdateSchema(BaseMinionUpdateSchema[PolicyMinionStatusCode]): ...


class PolicyMinionModel(BaseMinionModel[PolicyMinionStatusCode]): ...


# System


class PolicyMinionForRequirementsCheckSchema(BaseMinionStatusFields[PolicyMinionStatusCode], IDMixin):
    minion_inner_id: PyObjectId = Field(title='Minion Mongo ID')


class PolicyForMinionSchema(PolicyOrderingFieldsMixin, IDMixin):
    created: TimezoneAwareDatetime
    description: str = Field(title='Description', default='')


class PolicyMinionForPolicySchema(BaseMinionStatusFields[PolicyMinionStatusCode], CreatedModifiedMixin, IDMixin):
    obj_id: PyObjectId = Field(title='Object ID')
    start_last_dt: TimezoneAwareDatetime | None = Field(title='Last job start dt', default=None)
    finished_dt: TimezoneAwareDatetime | None = Field(title='Processing finished dt', default=None)

    # Joined fields
    task: PolicyForMinionSchema = Field(title='Task')
    task_template: TaskTemplateShort | None = Field(title='Task template', default=None)
    target_collection: CollectionShort = Field(title='Target collection', exclude=True)


# REST


class PolicyMinionListResponse(BaseMinionListResponse[PolicyMinionStatusCode]): ...


class PolicyMinionExportSchema(BaseMinionExportSchema[PolicyMinionStatusCode]): ...


class MinionPolicyGroupSchema(BaseModel):
    target_collection: CollectionShort = Field(title='Target collection')
    policies: list[PolicyMinionForPolicySchema] = Field(title='Policies', default_factory=list)
