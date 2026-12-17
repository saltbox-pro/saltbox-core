from typing import Annotated, ClassVar

from fastapi import Depends
from pymongo import ASCENDING
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.operations import _IndexKeyHint

from saltbox_core.tasks.repositories.base.minion import BaseMinionRepository, build_minion_aggregations
from saltbox_core.tasks.schemas.policy.minion import PolicyMinionModel, PolicyMinionStatusCode
from saltbox_sdk.db.mongo.config import get_mongo


class PolicyMinionRepository(BaseMinionRepository[PolicyMinionModel]):
    status_code_type: type[PolicyMinionStatusCode]

    class Meta(BaseMinionRepository.Meta):
        collection_name = 'policy_minions'
        collection_index_to_keys: ClassVar[dict[str, _IndexKeyHint]] = {
            **BaseMinionRepository.Meta.collection_index_to_keys,
            'minion_inner_id_asc': [('minion_inner_id', ASCENDING)],
        }
        aggregations = build_minion_aggregations('policies', job_source_type='policy')


def get_policy_minion_repository(db: Annotated[AsyncDatabase, Depends(get_mongo)]) -> PolicyMinionRepository:
    return PolicyMinionRepository(db)
