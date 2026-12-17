from typing import Annotated, ClassVar

from fastapi import Depends
from pymongo import ASCENDING
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.operations import _IndexKeyHint

from saltbox_core.pillars.schemas import PillarTgtType
from saltbox_core.tasks.repositories.base.base_task import BaseTaskRepository
from saltbox_core.tasks.repositories.policy.minion import PolicyMinionRepository
from saltbox_core.tasks.repositories.policy.status import PolicyStatusRepository
from saltbox_core.tasks.schemas.policy.policy import PolicyModel
from saltbox_core.tasks.schemas.policy.status import PolicyStatusCode
from saltbox_sdk.db.mongo.config import get_mongo


class PolicyRepository(BaseTaskRepository[PolicyModel]):
    status_code_type: type[PolicyStatusCode]

    class Meta(BaseTaskRepository.Meta):
        collection_name = 'policies'
        collection_index_to_keys: ClassVar[dict[str, _IndexKeyHint]] = {
            **BaseTaskRepository.Meta.collection_index_to_keys,
            'collection_parent_asc': [('target_collection_id', ASCENDING), ('parent_id', ASCENDING)],
        }
        pillar_tgt_type = PillarTgtType.POLICY
        status_repository = PolicyStatusRepository
        minion_repository = PolicyMinionRepository


def get_policy_repository(db: Annotated[AsyncDatabase, Depends(get_mongo)]) -> PolicyRepository:
    return PolicyRepository(db)
