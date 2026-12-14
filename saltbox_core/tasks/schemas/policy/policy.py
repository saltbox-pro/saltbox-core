from enum import StrEnum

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
    BaseTaskStatusJoinedFieldsMixin,
    BaseTaskStatusOnlySchema,
    BaseTaskUpdateSchema,
    TaskTemplateShort,
)
from saltbox_core.tasks.schemas.policy.status import PolicyStatusCode
from saltbox_sdk.db.mongo.schemas_base import IDMixin, PyObjectId
from saltbox_sdk.db.schemas_base import CreatedModifiedMixin

# Policy


class PolicyRequirementResultType(StrEnum):
    only_success = 'only_success'
    only_failed = 'only_failed'
    any = 'any'


class PolicyRequirement(BaseModel):
    task_id: PyObjectId = Field(title='Task ID')
    result_type: PolicyRequirementResultType = Field(title='Task result type')


class PolicyOrderingFieldsMixin(BaseModel):
    weight: int = Field(title='Weight', default=1000)
    requirements: list[PolicyRequirement] = Field(title='Requirements', default_factory=list)


class PolicyMinionsCountAggregation(BaseTaskMinionsCountAggregation):
    blocked: int = Field(title='Blocked', default=0)
    unreachable: int = Field(title='Unreachable', default=0)


class PolicyCreateSchema(BaseTaskCreateSchema, PolicyOrderingFieldsMixin): ...


class PolicyUpdateSchema(BaseTaskUpdateSchema[PolicyStatusCode], PolicyOrderingFieldsMixin): ...


class PolicyModel(BaseTaskModel[PolicyStatusCode, PolicyMinionsCountAggregation], PolicyOrderingFieldsMixin): ...


# System


class PolicyForLifespanModel(BaseTaskForLifespanModel[PolicyStatusCode], PolicyOrderingFieldsMixin): ...


class PolicyStatusOnlySchema(BaseTaskStatusOnlySchema[PolicyStatusCode]): ...


class PolicyShortForUpdateSchema(PolicyStatusOnlySchema):
    target_collection_id: PyObjectId = Field(title='Target collection id')


class PolicyWithTargetCollectionIdOnlySchema(IDMixin):
    target_collection_id: PyObjectId = Field(title='Target collection id')


class PolicyForCollectionSchema(
    BaseTaskStatusJoinedFieldsMixin[PolicyStatusCode], PolicyOrderingFieldsMixin, CreatedModifiedMixin, IDMixin
):
    description: str = Field(title='Description', default='')
    weight: int = Field(title='Weight', default=1000, exclude=True)

    task_template: TaskTemplateShort | None = Field(title='Task template', default=None)


# REST


class PolicyCreateRequestSchema(BaseTaskCreateRequestSchema, PolicyOrderingFieldsMixin): ...


class PolicyCreateInputSchema(PolicyCreateRequestSchema, BaseTaskCreateInputSchema): ...


class PolicyBulkStopBody(BaseModel):
    policy_ids: list[PyObjectId] = Field(min_length=1)


class PolicyBulkStopResult(BaseTaskBulkStopResult[PolicyStatusCode]):
    policy_id: PyObjectId


class PolicyListResponseSchema(PolicyModel): ...


class PolicySafeUpdateSchema(BaseTaskSafeUpdateSchema):
    weight: int | None = Field(title='Weight', default=None)
    requirements: list[PolicyRequirement] | None = Field(title='Requirements', default=None)
