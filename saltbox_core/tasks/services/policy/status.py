from typing import Annotated

from fastapi import Depends

from saltbox_core.tasks.repositories.policy.status import PolicyStatusRepository, get_policy_status_repository
from saltbox_core.tasks.schemas.policy.status import (
    PolicyStatusCode,
    PolicyStatusCreateSchema,
    PolicyStatusModel,
)
from saltbox_core.tasks.services.base.status import BaseTaskStatusService


class PolicyStatusService(BaseTaskStatusService[PolicyStatusRepository, PolicyStatusModel, PolicyStatusCreateSchema]):
    @property
    def status_code_type(self) -> type[PolicyStatusCode]:
        return self.repo.status_code_type


def get_policy_status_service(
    repo: Annotated[PolicyStatusRepository, Depends(get_policy_status_repository)],
) -> PolicyStatusService:
    return PolicyStatusService(repo)
