from typing import Annotated

from fastapi import Depends
from pymongo.asynchronous.database import AsyncDatabase

from saltbox_core.tasks.repositories.base.minion import BaseMinionRepository, build_minion_aggregations
from saltbox_core.tasks.schemas.policy.minion import PolicyMinionModel, PolicyMinionStatusCode
from saltbox_sdk.db.mongo.config import get_mongo


class PolicyMinionRepository(BaseMinionRepository[PolicyMinionModel]):
    status_code_type: type[PolicyMinionStatusCode]

    class Meta(BaseMinionRepository.Meta):
        collection_name = 'policy_minions'
        aggregations = build_minion_aggregations('policies', job_source_type='policy')


def get_policy_minion_repository(db: Annotated[AsyncDatabase, Depends(get_mongo)]) -> PolicyMinionRepository:
    return PolicyMinionRepository(db)
