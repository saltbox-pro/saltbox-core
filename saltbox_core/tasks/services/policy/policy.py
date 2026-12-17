from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated, Any, override

from fastapi import Depends
from pymongo.asynchronous.client_session import AsyncClientSession as MongoAsyncClientSession
from redis.asyncio import Redis
from redis.exceptions import RedisError

from saltbox_core.jobs.services.job_services import JobService, get_job_service
from saltbox_core.minion_collections.services.collection import CollectionService, get_collection_service
from saltbox_core.minion_collections.services.minion import MinionService, get_minion_service
from saltbox_core.pillars.services.pillar import PillarService, get_pillar_service
from saltbox_core.task_templates.services.template import TaskTemplateService, get_task_tpl_service
from saltbox_core.tasks.policy_ordering import PolicyTree
from saltbox_core.tasks.repositories.policy.policy import PolicyRepository, get_policy_repository
from saltbox_core.tasks.schemas.base.minion import TaskMinionInnerIdOnly
from saltbox_core.tasks.schemas.policy.minion import PolicyMinionCreateSchema
from saltbox_core.tasks.schemas.policy.policy import (
    PolicyCreateInputSchema,
    PolicyCreateSchema,
    PolicyForCollectionSchema,
    PolicyModel,
    PolicyParentSchema,
    PolicyShortForUpdateSchema,
    PolicyTargetingSchema,
    PolicyUpdateSchema,
)
from saltbox_core.tasks.schemas.policy.status import PolicyStatusCode, PolicyStatusCreateSchema
from saltbox_core.tasks.services.base.base_task import BaseTaskService
from saltbox_core.tasks.services.policy.minion import PolicyMinionService, get_policy_minion_service
from saltbox_core.tasks.services.policy.status import PolicyStatusService, get_policy_status_service
from saltbox_sdk.db.mongo.repository_base import MongoUpdateOperator
from saltbox_sdk.db.mongo.schemas_base import EmptyModel, PyObjectId
from saltbox_sdk.db.redis.config import get_redis
from saltbox_sdk.exceptions import ObjectNotFoundException, SaltBoxBaseException, SaltBoxValidationException


class PolicyService(
    BaseTaskService[
        PolicyRepository,
        PolicyModel,
        PolicyCreateInputSchema,
        PolicyTargetingSchema,
        PolicyUpdateSchema,
        PolicyShortForUpdateSchema,
    ]
):
    transactional_fields = frozenset({'parent_id', 'condition'})
    repository_class = PolicyRepository
    object_channel = 'policy'
    input_schema = PolicyCreateInputSchema
    create_schema = PolicyCreateSchema
    short_schema = PolicyShortForUpdateSchema
    minion_create_schema = PolicyMinionCreateSchema
    status_create_schema = PolicyStatusCreateSchema

    @property
    def status_code_type(self) -> type[PolicyStatusCode]:
        return self.repo.status_code_type

    async def fill_collection_policies(
        self, collection_id: PyObjectId, policy_ids: list[PyObjectId]
    ) -> set[PyObjectId]:
        updated: set[PyObjectId] = set()
        collection = await self.collections_service.get(query=collection_id)
        members = await self.minion_service.get_list(query=collection.full_query or {}, projection_model=EmptyModel)

        if not members:
            return updated

        for policy_id in policy_ids:
            clients = await self.task_minion_service.get_list(
                query={'obj_id': policy_id}, projection_model=TaskMinionInnerIdOnly
            )
            existing = {client.minion_inner_id for client in clients}
            new_ids = [member.id for member in members if member.id not in existing]
            if await self._add_minions(policy_id, new_ids):
                updated.add(policy_id)

        return updated

    @override
    @asynccontextmanager
    async def _update_lock(self, data: dict[str, Any], session: MongoAsyncClientSession | None) -> AsyncIterator[None]:
        parent_id = data.get('parent_id')
        if parent_id is None:
            yield
            return

        if session is not None and session.in_transaction:
            msg = 'Assign the policy parent outside an active transaction'
            raise SaltBoxValidationException(msg)

        # All policies in a bulk move must belong to the new parent's collection.
        # The transaction revalidates the parent and the tree under the lock.
        try:
            parent = await self.get(query=parent_id, projection_model=PolicyParentSchema)
        except ObjectNotFoundException as exc:
            msg = 'Parent policy must exist in the same collection'
            raise SaltBoxValidationException(msg) from exc

        try:
            async with self.rdb.lock(f'policy-tree:{parent.target_collection_id}', timeout=60, blocking_timeout=5):
                yield
        except RedisError as exc:
            msg = 'Cannot lock the policy tree. Retry the change.'
            raise SaltBoxBaseException(detail=msg, status_code=503) from exc

    @override
    async def update_or_create(
        self,
        query: dict[str, Any],
        data: dict[str, Any],
        exclude_unset: bool = True,
        *,
        operator: MongoUpdateOperator = MongoUpdateOperator.set,
        session: MongoAsyncClientSession | None = None,
    ) -> PyObjectId:
        self._check_field_rename(data, operator)
        if self.transactional_fields.intersection(data):
            msg = 'Use update or bulk_update to change policy dependencies'
            raise SaltBoxValidationException(msg)

        return await super().update_or_create(
            query=query, data=data, exclude_unset=exclude_unset, operator=operator, session=session
        )

    def _validate_run(self, task: PolicyShortForUpdateSchema) -> None:
        if task.status.data.get('reason') == 'incompatible_dependencies':
            msg = (
                'Incompatible policy dependencies. Review status.data.requirements '
                'and save parent_id and condition before starting.'
            )
            raise SaltBoxBaseException(detail=msg, status_code=409)

    def _status_after_edit(self, task: PolicyShortForUpdateSchema, fields: set[str]) -> PolicyStatusCreateSchema | None:
        if self.transactional_fields <= fields and task.status.data.get('reason') == 'incompatible_dependencies':
            return PolicyStatusCreateSchema(
                obj_id=task.id, type=task.status.type, data={'reason': 'dependencies_resolved'}
            )

        return None

    async def _validate_create(
        self, data: PolicyCreateInputSchema, collection_id: PyObjectId, session: MongoAsyncClientSession
    ) -> None:
        if data.parent_id is not None:
            await self._validate_parent(collection_id, data.parent_id, set(), session)

    async def _validate_update(
        self, tasks: list[PolicyShortForUpdateSchema], data: dict[str, Any], session: MongoAsyncClientSession | None
    ) -> None:
        if data.get('parent_id') is None:
            return

        for collection_id in {task.target_collection_id for task in tasks}:
            await self._validate_parent(collection_id, data['parent_id'], {task.id for task in tasks}, session)

    async def _validate_parent(
        self,
        collection_id: PyObjectId,
        parent_id: PyObjectId,
        seen: set[PyObjectId],
        session: MongoAsyncClientSession | None,
    ) -> None:
        policies = await self.get_list(
            query={'target_collection_id': collection_id}, projection_model=PolicyParentSchema, session=session
        )
        parents = {policy.id: policy.parent_id for policy in policies}
        current: PyObjectId | None = parent_id

        while current is not None:
            if current in seen:
                msg = 'A policy cannot depend on itself or its descendants'
                raise SaltBoxValidationException(msg)
            if current not in parents:
                msg = 'Parent policy must exist in the same collection'
                raise SaltBoxValidationException(msg)
            seen.add(current)
            current = parents[current]

    async def get_policies_for_collection(self, target_collection_id: PyObjectId) -> list[PolicyForCollectionSchema]:
        policies = await self.get_list(
            query={'target_collection_id': target_collection_id},
            projection_model=PolicyForCollectionSchema,
        )
        by_task_id = {policy.id: policy for policy in policies}

        return [by_task_id[task_id] for task_id in PolicyTree(policies).get_ordered_ids()]


def get_policy_service(
    policy_repository: Annotated[PolicyRepository, Depends(get_policy_repository)],
    rdb: Annotated[Redis, Depends(get_redis)],
    task_status_service: Annotated[PolicyStatusService, Depends(get_policy_status_service)],
    task_template_service: Annotated[TaskTemplateService, Depends(get_task_tpl_service)],
    task_minion_service: Annotated[PolicyMinionService, Depends(get_policy_minion_service)],
    collections_service: Annotated[CollectionService, Depends(get_collection_service)],
    minion_service: Annotated[MinionService, Depends(get_minion_service)],
    job_service: Annotated[JobService, Depends(get_job_service)],
    pillar_service: Annotated[PillarService | None, Depends(get_pillar_service)] = None,
) -> PolicyService:
    return PolicyService(
        repo=policy_repository,
        rdb=rdb,
        task_status_service=task_status_service,
        task_template_service=task_template_service,
        task_minion_service=task_minion_service,
        collections_service=collections_service,
        minion_service=minion_service,
        job_service=job_service,
        pillar_service=pillar_service,
    )
