from typing import Annotated, Any

from fastapi import Depends
from pymongo.asynchronous.client_session import AsyncClientSession as MongoAsyncClientSession
from redis.asyncio import Redis

from saltbox_core.jobs.services.job_services import JobService, get_job_service
from saltbox_core.minion_collections.services.collection import CollectionService, get_collection_service
from saltbox_core.minion_collections.services.minion import MinionService, get_minion_service
from saltbox_core.pillars.services.pillar import PillarService, get_pillar_service
from saltbox_core.task_templates.services.template import TaskTemplateService, get_task_tpl_service
from saltbox_core.tasks.policy_ordering import PolicyOrderingItem, order_ids_by_requirements
from saltbox_core.tasks.repositories.policy.policy import PolicyRepository, get_policy_repository
from saltbox_core.tasks.schemas.policy.minion import PolicyMinionCreateSchema
from saltbox_core.tasks.schemas.policy.policy import (
    PolicyCreateInputSchema,
    PolicyCreateSchema,
    PolicyForCollectionSchema,
    PolicyModel,
    PolicyRequirement,
    PolicyShortForUpdateSchema,
    PolicyUpdateSchema,
    PolicyWithTargetCollectionIdOnlySchema,
)
from saltbox_core.tasks.schemas.policy.status import PolicyStatusCode, PolicyStatusCreateSchema
from saltbox_core.tasks.services.base.base_task import BaseTaskService
from saltbox_core.tasks.services.policy.minion import PolicyMinionService, get_policy_minion_service
from saltbox_core.tasks.services.policy.status import PolicyStatusService, get_policy_status_service
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.redis.config import get_redis
from saltbox_sdk.exceptions import SaltBoxValidationException


class PolicyService(
    BaseTaskService[
        PolicyRepository, PolicyModel, PolicyCreateInputSchema, PolicyUpdateSchema, PolicyShortForUpdateSchema
    ]
):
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

    async def _validate_create(
        self, data: PolicyCreateInputSchema, collection_id: PyObjectId, session: MongoAsyncClientSession
    ) -> None:
        await self.__validate_requirements({collection_id}, data.requirements, session=session)

    async def _validate_update(
        self, tasks: list[PolicyShortForUpdateSchema], data: dict[str, Any], session: MongoAsyncClientSession | None
    ) -> None:
        if 'requirements' in data:
            await self.__validate_requirements(
                {task.target_collection_id for task in tasks},
                [PolicyRequirement.model_validate(item) for item in data['requirements']],
                exclude_task_ids={task.id for task in tasks},
                session=session,
            )

    async def __validate_requirements(
        self,
        target_collection_ids: set[PyObjectId],
        requirements: list[PolicyRequirement],
        *,
        exclude_task_ids: set[PyObjectId] | None = None,
        session: MongoAsyncClientSession | None = None,
    ) -> None:
        if not requirements:
            return

        requirement_task_ids = [requirement.task_id for requirement in requirements]

        if exclude_task_ids and not exclude_task_ids.isdisjoint(requirement_task_ids):
            msg = 'A policy cannot list itself as a requirement'
            raise SaltBoxValidationException(msg)

        referenced_tasks = await self.get_list(
            query={'_id': {'$in': requirement_task_ids}},
            session=session,
            projection_model=PolicyWithTargetCollectionIdOnlySchema,
        )
        referenced_by_id = {task.id: task for task in referenced_tasks}

        missing_ids = [task_id for task_id in requirement_task_ids if task_id not in referenced_by_id]
        if missing_ids:
            msg = f'Requirement task(s) not found: {", ".join(str(task_id) for task_id in missing_ids)}'
            raise SaltBoxValidationException(msg)

        wrong_collection_ids = [
            str(task_id)
            for task_id in requirement_task_ids
            if target_collection_ids != {referenced_by_id[task_id].target_collection_id}
        ]
        if wrong_collection_ids:
            msg = (
                'Requirement task(s) must belong to the same collection as the policy: '
                f'{", ".join(wrong_collection_ids)}'
            )
            raise SaltBoxValidationException(msg)

    async def get_policies_for_collection(self, target_collection_id: PyObjectId) -> list[PolicyForCollectionSchema]:
        policies = await self.get_list(
            query={'target_collection_id': target_collection_id},
            projection_model=PolicyForCollectionSchema,
        )

        by_task_id = {policy.id: policy for policy in policies}
        ordering_items = [
            PolicyOrderingItem(id=policy.id, weight=policy.weight, requirements=policy.requirements)
            for policy in policies
        ]

        return [by_task_id[task_id] for task_id in order_ids_by_requirements(ordering_items)]


def get_policy_service(
    repo: Annotated[PolicyRepository, Depends(get_policy_repository)],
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
        repo=repo,
        rdb=rdb,
        task_status_service=task_status_service,
        task_template_service=task_template_service,
        task_minion_service=task_minion_service,
        collections_service=collections_service,
        minion_service=minion_service,
        job_service=job_service,
        pillar_service=pillar_service,
    )
