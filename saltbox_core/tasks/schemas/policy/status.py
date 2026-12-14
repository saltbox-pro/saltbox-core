from typing import Self

from saltbox_core.tasks.schemas.base.status import (
    BaseTaskStatusCode,
    BaseTaskStatusCreateSchema,
    BaseTaskStatusModel,
)
from saltbox_sdk.utilities.advanced_str_enum import EnumItem

# Policy status


class PolicyStatusCode(BaseTaskStatusCode):
    wait_minions = EnumItem()

    @classmethod
    def get_active_codes(cls) -> tuple[Self, ...]:
        return cls.wait_minions, *super().get_active_codes()


class PolicyStatusCreateSchema(BaseTaskStatusCreateSchema[PolicyStatusCode]): ...


class PolicyStatusModel(BaseTaskStatusModel[PolicyStatusCode]): ...
