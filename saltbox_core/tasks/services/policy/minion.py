from collections import defaultdict
from typing import Annotated

from fastapi import Depends
from redis.asyncio import Redis

from saltbox_core.minion_collections.services.collection import CollectionService, get_collection_service
from saltbox_core.tasks.policy_ordering import PolicyTree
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
        policy_minion_repository: PolicyMinionRepository,
        rdb: Redis,
        object_repository: PolicyRepository,
        collection_service: CollectionService,
    ):
        super().__init__(policy_minion_repository, rdb, object_repository)
        self.collection_service = collection_service

    async def get_collections_order_map(self) -> dict[PyObjectId, int]:
        return await self.collection_service.get_execution_order()

    async def get_policies_for_minion(
        self,
        minion_inner_id: PyObjectId,
        *,
        collections_by_id: dict[PyObjectId, int] | None = None,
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

        if not groups.keys() <= collections_by_id.keys():
            collections_by_id = await self.collection_service.get_execution_order(use_cache=False)
        ordered_collection_ids = sorted(groups, key=collections_by_id.__getitem__)

        result: list[PolicyMinionForPolicySchema] = []
        for collection_id in ordered_collection_ids:
            result.extend(self.__order_group(groups[collection_id]))

        return result

    @staticmethod
    def __order_group(
        policies: list[PolicyMinionForPolicySchema],
    ) -> list[PolicyMinionForPolicySchema]:
        by_task_id = {policy.task.id: policy for policy in policies}
        tree = PolicyTree(policy.task for policy in policies)
        return [by_task_id[task_id] for task_id in tree.get_ordered_ids()]

    async def get_policy_groups_for_minion(
        self,
        minion_inner_id: PyObjectId,
        *,
        collections_by_id: dict[PyObjectId, int] | None = None,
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
    policy_minion_repository: Annotated[PolicyMinionRepository, Depends(get_policy_minion_repository)],
    rdb: Annotated[Redis, Depends(get_redis)],
    object_repository: Annotated[PolicyRepository, Depends(get_policy_repository)],
    collection_service: Annotated[CollectionService, Depends(get_collection_service)],
) -> PolicyMinionService:
    return PolicyMinionService(policy_minion_repository, rdb, object_repository, collection_service)
