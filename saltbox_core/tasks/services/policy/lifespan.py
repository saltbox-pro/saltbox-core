from collections import defaultdict
from typing import override

from saltbox_core.config import logger
from saltbox_core.tasks.exceptions import PolicyTreeCycleError
from saltbox_core.tasks.policy_ordering import PolicyExecutionInfo, PolicyExecutionQueue
from saltbox_core.tasks.schemas.base.status import TaskRunReason
from saltbox_core.tasks.schemas.policy.minion import PolicyMinionForRequirementsCheckSchema, PolicyMinionStatusCode
from saltbox_core.tasks.schemas.policy.policy import PolicyForLifespanModel, PolicyStatusOnlySchema
from saltbox_core.tasks.schemas.policy.status import PolicyStatusCode
from saltbox_core.tasks.services.base.lifespan import BaseTaskLifespanService
from saltbox_core.tasks.services.policy.minion import PolicyMinionService
from saltbox_core.tasks.services.policy.policy import PolicyService
from saltbox_sdk.db.mongo.schemas_base import PyObjectId


class PolicyLifespanService(BaseTaskLifespanService[PolicyService, PolicyMinionService, PolicyForLifespanModel]):
    def needs_preparation(self, obj: PolicyForLifespanModel) -> bool:
        return obj.status.type in (PolicyStatusCode.running, PolicyStatusCode.wait_minions) and not self.is_expired(obj)

    async def prepare(self, policies: list[PolicyForLifespanModel]) -> set[PyObjectId]:
        groups: dict[PyObjectId, list[PyObjectId]] = defaultdict(list)
        for policy in policies:
            if self.needs_preparation(policy):
                groups[policy.target_collection_id].append(policy.id)

        updated: set[PyObjectId] = set()
        for collection_id, policy_ids in groups.items():
            updated.update(await self.service.fill_collection_policies(collection_id, policy_ids))

        return updated

    @override
    async def process(self, obj: PolicyForLifespanModel, *, minions_added: bool = False) -> None:
        if minions_added and obj.status.type == PolicyStatusCode.wait_minions and not self.is_expired(obj):
            # The next pass checks the queue before issuing any jobs.
            await self._resume(obj)
            return

        await super().process(obj)

    async def _resume(self, obj: PolicyForLifespanModel) -> None:
        await self.service.update(
            query=obj.id,
            expected_status=obj.status.type,
            data={'status': PolicyStatusCode.running, 'status_data': {'reason': TaskRunReason.resumed}},
        )

    @override
    async def _process_active(self, obj: PolicyForLifespanModel) -> None:
        codes = self.service.status_code_type
        minion_codes = self.minion_service.status_code_type
        allowed_minion_ids = await self._check_requirements(obj.id)

        if obj.status.type == codes.wait_minions:
            if await self.minion_service.exists(query={'obj_id': obj.id, 'status': minion_codes.pending}):
                await self._resume(obj)
            return

        if await self._dispatch_jobs(
            obj,
            (minion_codes.pending, minion_codes.busy, minion_codes.in_work, minion_codes.blocked),
            allowed_minion_ids=allowed_minion_ids,
        ):
            await self.service.update(
                query=obj.id, expected_status=obj.status.type, data={'status': codes.wait_minions}
            )

    async def _check_requirements(self, policy_id: PyObjectId) -> set[PyObjectId]:
        codes = self.minion_service.status_code_type
        candidate_statuses = [codes.pending, codes.busy, codes.blocked, codes.unreachable]
        candidates = await self.minion_service.get_list(
            query={
                'obj_id': policy_id,
                'status': {'$in': candidate_statuses},
            },
            projection_model=PolicyMinionForRequirementsCheckSchema,
        )

        if not candidates:
            return set()

        collections = await self.minion_service.get_collections_order_map()
        statuses: dict[PyObjectId, PolicyStatusCode] = {}
        allowed_minion_ids: set[PyObjectId] = set()
        ids_by_status: dict[PolicyMinionStatusCode, list[PyObjectId]] = defaultdict(list)
        broken_queues = 0

        for candidate in candidates:
            try:
                new_status = await self._resolve_status(policy_id, candidate.minion_inner_id, collections, statuses)
            except PolicyTreeCycleError:
                # Skipping just the cyclic branch could let a later policy run out of order.
                broken_queues += 1
                new_status = codes.blocked

            if new_status == codes.pending:
                allowed_minion_ids.add(candidate.id)
                if candidate.status == codes.busy:
                    # Only the shared busy check can release a client claimed by another task.
                    continue

            if new_status != candidate.status:
                ids_by_status[new_status].append(candidate.id)

        if broken_queues:
            logger.error('Policy tree cycle blocks %d client queues for policy %s', broken_queues, policy_id)

        for new_status, ids in ids_by_status.items():
            await self.minion_service.bulk_update(
                query={
                    '_id': {'$in': ids},
                    'status': {'$in': candidate_statuses},
                },
                data={'status': new_status},
            )

        return allowed_minion_ids

    async def _resolve_status(
        self,
        policy_id: PyObjectId,
        minion_inner_id: PyObjectId,
        collections: dict[PyObjectId, int],
        statuses: dict[PyObjectId, PolicyStatusCode],
    ) -> PolicyMinionStatusCode:
        policies = await self.minion_service.get_policies_for_minion(
            minion_inner_id=minion_inner_id, collections_by_id=collections
        )
        missing_ids = [policy.obj_id for policy in policies if policy.obj_id not in statuses]

        if missing_ids:
            owners = await self.service.get_list(
                query={'_id': {'$in': missing_ids}}, projection_model=PolicyStatusOnlySchema
            )
            statuses.update((owner.id, owner.status.type) for owner in owners)

        ordered_policies = []
        for policy in policies:
            entry = PolicyExecutionInfo(
                task_id=policy.obj_id,
                status=policy.status,
                parent_id=policy.task.parent_id,
                condition=policy.task.condition,
            )
            if policy.obj_id == policy_id or entry.is_active_predecessor(statuses.get(policy.obj_id)):
                ordered_policies.append(entry)

        new_status = PolicyExecutionQueue(ordered_policies).resolve_status(policy_id)
        if new_status is None:
            logger.warning('Policy %s not found in its own minion policies list', policy_id)
            return PolicyMinionStatusCode.blocked

        return new_status
