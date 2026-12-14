from typing import Annotated

from fastapi import Depends
from pymongo.asynchronous.database import AsyncDatabase

from saltbox_core.tasks.repositories.base.status import BaseTaskStatusRepository
from saltbox_core.tasks.schemas.policy.status import PolicyStatusCode, PolicyStatusModel
from saltbox_sdk.db.mongo.config import get_mongo


class PolicyStatusRepository(BaseTaskStatusRepository[PolicyStatusModel]):
    status_code_type: type[PolicyStatusCode]

    class Meta(BaseTaskStatusRepository.Meta):
        collection_name = 'policy_statuses'


def get_policy_status_repository(db: Annotated[AsyncDatabase, Depends(get_mongo)]) -> PolicyStatusRepository:
    return PolicyStatusRepository(db)
