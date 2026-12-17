from enum import StrEnum
from typing import Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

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
    BaseTaskStatusJoinedFieldsMixin,
    BaseTaskStatusOnlySchema,
    BaseTaskUpdateSchema,
    TaskTemplateShort,
)
from saltbox_core.tasks.schemas.policy.status import PolicyStatusCode
from saltbox_sdk.db.mongo.schemas_base import IDMixin, PyObjectId, TreeMixin
from saltbox_sdk.db.schemas_base import CreatedModifiedMixin

# Policy


class PolicyCondition(StrEnum):
    only_success = 'only_success'
    any = 'any'


class PolicyOrderingFieldsMixin(TreeMixin):
    weight: int = Field(title='Weight', default=1000)
    condition: PolicyCondition | None = None


class PolicyDependencySchema(PolicyOrderingFieldsMixin):
    @model_validator(mode='after')
    def validate_dependency(self) -> Self:
        if (self.parent_id is None) != (self.condition is None):
            msg = 'Parent and condition must both be null or both have a value'
            raise ValueError(msg)
        return self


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


class PolicyParentSchema(IDMixin, TreeMixin):
    target_collection_id: PyObjectId = Field(title='Target collection id')


class PolicyForCollectionSchema(
    BaseTaskStatusJoinedFieldsMixin[PolicyStatusCode], PolicyOrderingFieldsMixin, CreatedModifiedMixin, IDMixin
):
    description: str = Field(title='Description', default='')

    task_template: TaskTemplateShort | None = Field(title='Task template', default=None)


# REST


class PolicyTargetingSchema(BaseTargetingSchema): ...


class PolicyTargetingMastersRequestSchema(BaseTargetingMastersRequestSchema[PolicyTargetingSchema]): ...


class PolicyCreateRequestSchema(BaseTaskCreateRequestSchema[PolicyTargetingSchema], PolicyDependencySchema): ...


class PolicyCreateInputSchema(BaseTaskCreateInputSchema[PolicyTargetingSchema], PolicyDependencySchema): ...


class PolicyBulkStopBody(BaseModel):
    policy_ids: list[PyObjectId] = Field(min_length=1)


class PolicyBulkStopResult(BaseTaskBulkStopResult[PolicyStatusCode]):
    policy_id: PyObjectId


class PolicyListResponseSchema(PolicyModel): ...


class PolicySafeUpdateSchema(BaseTaskSafeUpdateSchema, PolicyDependencySchema):
    model_config = ConfigDict(extra='forbid')

    @model_validator(mode='after')
    def validate_patch(self) -> Self:
        if len(self.model_fields_set & {'parent_id', 'condition'}) == 1:
            msg = 'Supply both parent_id and condition when updating a dependency'
            raise ValueError(msg)
        return self
