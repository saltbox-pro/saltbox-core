from collections import defaultdict

from saltbox_core.config import logger
from saltbox_core.tasks.policy_ordering import PolicyExecutionInfo, is_active_predecessor, resolve_execution_status
from saltbox_core.tasks.schemas.base.status import TaskRunReason
from saltbox_core.tasks.schemas.policy.minion import PolicyMinionForRequirementsCheckSchema, PolicyMinionStatusCode
from saltbox_core.tasks.schemas.policy.policy import PolicyForLifespanModel, PolicyStatusOnlySchema
from saltbox_core.tasks.schemas.policy.status import PolicyStatusCode
from saltbox_core.tasks.services.base.lifespan import BaseTaskLifespanService
from saltbox_core.tasks.services.policy.minion import PolicyMinionService
from saltbox_core.tasks.services.policy.policy import PolicyService
from saltbox_sdk.db.mongo.schemas_base import PyObjectId


class PolicyLifespanService(BaseTaskLifespanService[PolicyService, PolicyMinionService, PolicyForLifespanModel]):
    async def _process_active(self, obj: PolicyForLifespanModel) -> None:
        codes = self.service.status_code_type
        minion_codes = self.minions.status_code_type
        added = await self.service.fill_task_minions(
            task_id=obj.id, target_collection_id=obj.target_collection_id, target_query=obj.target_query
        )

        if obj.status.type == codes.wait_minions:
            if not added:
                await self._check_requirements(obj.id)
                if not await self.minions.exists(query={'obj_id': obj.id, 'status': minion_codes.pending}):
                    return

            await self.service.update(
                query=obj.id, data={'status': codes.running, 'status_data': {'reason': TaskRunReason.resumed}}
            )
            return

        await self._check_requirements(obj.id)
        if await self._dispatch_jobs(
            obj, (minion_codes.pending, minion_codes.busy, minion_codes.in_work, minion_codes.blocked)
        ):
            await self.service.update(query=obj.id, data={'status': codes.wait_minions})

    async def _check_requirements(self, policy_id: PyObjectId) -> None:
        codes = self.minions.status_code_type
        candidates = await self.minions.get_list(
            query={'obj_id': policy_id, 'status': {'$in': [codes.pending, codes.blocked, codes.unreachable]}},
            projection_model=PolicyMinionForRequirementsCheckSchema,
        )
        if not candidates:
            return

        collections = await self.minions.get_collections_order_map()
        statuses: dict[PyObjectId, PolicyStatusCode] = {}
        ids_by_status: dict[PolicyMinionStatusCode, list[PyObjectId]] = defaultdict(list)
        for candidate in candidates:
            policies = await self.minions.get_policies_for_minion(
                minion_inner_id=candidate.minion_inner_id, collections_by_id=collections
            )
            missing_ids = [policy.obj_id for policy in policies if policy.obj_id not in statuses]
            if missing_ids:
                owners = await self.service.get_list(
                    query={'_id': {'$in': missing_ids}}, projection_model=PolicyStatusOnlySchema
                )
                statuses.update((owner.id, owner.status.type) for owner in owners)

            ordered_policies = [
                PolicyExecutionInfo(task_id=policy.obj_id, status=policy.status, requirements=policy.task.requirements)
                for policy in policies
                if policy.obj_id == policy_id or is_active_predecessor(statuses.get(policy.obj_id), policy.status)
            ]
            new_status = resolve_execution_status(task_id=policy_id, ordered_policies=ordered_policies)
            if new_status is None:
                logger.warning('Policy %s not found in its own minion policies list', policy_id)
            elif new_status != candidate.status:
                ids_by_status[new_status].append(candidate.id)

        for new_status, ids in ids_by_status.items():
            await self.minions.bulk_update(query={'_id': {'$in': ids}}, data={'status': new_status})
