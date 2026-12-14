from collections import defaultdict
from typing import Annotated

from fastapi import Depends
from redis.asyncio import Redis

from saltbox_core.minion_collections.repositories.collection import CollectionRepository, get_collection_repository
from saltbox_core.minion_collections.schemas.collection import CollectionOrderOnlySchema
from saltbox_core.tasks.policy_ordering import (
    PolicyOrderingItem,
    collection_order_path,
    order_ids_by_requirements,
)
from saltbox_core.tasks.repositories.policy.minion import PolicyMinionRepository, get_policy_minion_repository
from saltbox_core.tasks.repositories.policy.policy import PolicyRepository, get_policy_repository
from saltbox_core.tasks.schemas.policy.minion import (
    MinionPolicyGroupSchema,
    PolicyMinionCreateSchema,
    PolicyMinionExportSchema,
    PolicyMinionForPolicySchema,
    PolicyMinionModel,
    PolicyMinionStatusCode,
    PolicyMinionUpdateSchema,
)
from saltbox_core.tasks.services.base.minion import BaseMinionService
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.redis.config import get_redis


class PolicyMinionService(
    BaseMinionService[PolicyMinionRepository, PolicyMinionModel, PolicyMinionCreateSchema, PolicyMinionUpdateSchema]
):
    object_channel = 'policy'
    export_schema = PolicyMinionExportSchema

    @property
    def status_code_type(self) -> type[PolicyMinionStatusCode]:
        return self.repo.status_code_type

    def __init__(
        self,
        repo: PolicyMinionRepository,
        rdb: Redis,
        object_repository: PolicyRepository,
        collection_repository: CollectionRepository,
    ):
        super().__init__(repo, rdb, object_repository)
        self.collection_repository = collection_repository

    async def get_collections_order_map(self) -> dict[PyObjectId, CollectionOrderOnlySchema]:
        collections = await self.collection_repository.get_list(query=None, projection_model=CollectionOrderOnlySchema)
        return {collection.id: collection for collection in collections}

    async def get_policies_for_minion(
        self,
        minion_inner_id: PyObjectId,
        *,
        collections_by_id: dict[PyObjectId, CollectionOrderOnlySchema] | None = None,
    ) -> list[PolicyMinionForPolicySchema]:
        policies = await self.get_list(
            query={'minion_inner_id': minion_inner_id},
            projection_model=PolicyMinionForPolicySchema,
        )

        if not policies:
            return []

        if collections_by_id is None:
            collections_by_id = await self.get_collections_order_map()

        groups: dict[PyObjectId, list[PolicyMinionForPolicySchema]] = defaultdict(list)
        for policy in policies:
            groups[policy.target_collection.id].append(policy)

        ordered_collection_ids = sorted(
            groups.keys(), key=lambda collection_id: collection_order_path(collection_id, collections_by_id)
        )

        result: list[PolicyMinionForPolicySchema] = []
        for collection_id in ordered_collection_ids:
            result.extend(self.__order_group_by_requirements(groups[collection_id]))

        return result

    @staticmethod
    def __order_group_by_requirements(
        policies: list[PolicyMinionForPolicySchema],
    ) -> list[PolicyMinionForPolicySchema]:
        by_task_id = {policy.task.id: policy for policy in policies}
        ordering_items = [
            PolicyOrderingItem(id=policy.task.id, weight=policy.task.weight, requirements=policy.task.requirements)
            for policy in policies
        ]

        return [by_task_id[task_id] for task_id in order_ids_by_requirements(ordering_items)]

    async def get_policy_groups_for_minion(
        self,
        minion_inner_id: PyObjectId,
        *,
        collections_by_id: dict[PyObjectId, CollectionOrderOnlySchema] | None = None,
    ) -> list[MinionPolicyGroupSchema]:
        policies = await self.get_policies_for_minion(
            minion_inner_id=minion_inner_id, collections_by_id=collections_by_id
        )

        groups: dict[PyObjectId, list[PolicyMinionForPolicySchema]] = {}
        for policy in policies:
            groups.setdefault(policy.target_collection.id, []).append(policy)

        return [
            MinionPolicyGroupSchema(target_collection=group_policies[0].target_collection, policies=group_policies)
            for group_policies in groups.values()
        ]


def get_policy_minion_service(
    repo: Annotated[PolicyMinionRepository, Depends(get_policy_minion_repository)],
    rdb: Annotated[Redis, Depends(get_redis)],
    object_repository: Annotated[PolicyRepository, Depends(get_policy_repository)],
    collection_repository: Annotated[CollectionRepository, Depends(get_collection_repository)],
) -> PolicyMinionService:
    return PolicyMinionService(repo, rdb, object_repository, collection_repository)
