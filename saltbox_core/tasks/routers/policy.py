from typing import Annotated, Any

from fastapi import APIRouter, Body, Depends
from fastapi.responses import StreamingResponse

from saltbox_core.jobs.schemas.job_return_schemas import JobReturnModel
from saltbox_core.jobs.schemas.job_schemas import JobListBody, JobsListResponse
from saltbox_core.jobs.services.job_return_service import JobReturnService, get_job_return_service
from saltbox_core.jobs.services.job_services import JobService, get_job_service
from saltbox_core.minion_collections.schemas.filter import FiltersActions, MinionFilterSchema
from saltbox_core.tasks.schemas.base.base_task import (
    RestartFailedBody,
    TaskListBody,
    TasksActions,
    TaskTargetingMasterSchema,
)
from saltbox_core.tasks.schemas.base.minion import TaskMinionExportBody, TaskMinionListBody, TaskMinionTgtOnlySchema
from saltbox_core.tasks.schemas.base.status import TaskStatusListBody
from saltbox_core.tasks.schemas.policy.minion import PolicyMinionExportSchema, PolicyMinionListResponse
from saltbox_core.tasks.schemas.policy.policy import (
    PolicyBulkStopBody,
    PolicyBulkStopResult,
    PolicyCreateInputSchema,
    PolicyCreateRequestSchema,
    PolicyListResponseSchema,
    PolicyModel,
    PolicySafeUpdateSchema,
    PolicyTargetingMastersRequestSchema,
)
from saltbox_core.tasks.schemas.policy.status import PolicyStatusModel
from saltbox_core.tasks.services import task_audit
from saltbox_core.tasks.services.policy.minion import PolicyMinionService, get_policy_minion_service
from saltbox_core.tasks.services.policy.policy import PolicyService, get_policy_service
from saltbox_core.tasks.services.policy.status import PolicyStatusService, get_policy_status_service
from saltbox_core.utilities.model_schema import get_model_schema
from saltbox_sdk.db.mongo.schemas_base import EmptyModel, PyObjectId
from saltbox_sdk.db.schemas_base import PaginatedResponse, Source, UserShort
from saltbox_sdk.discovery_client.schemas import GatewayEndpointConfig
from saltbox_sdk.fastapi_utils.csv_export import csv_response
from saltbox_sdk.fastapi_utils.dependencies import get_current_user, get_opa_query

router = APIRouter(prefix='/policies', tags=['Policies'])


@router.post(
    '/list',
    operation_id='policies_list',
    openapi_extra=GatewayEndpointConfig(
        policy='core.policies.list',
        action=TasksActions.LIST,
    ).model_dump(by_alias=True),
)
async def policies_list(
    opa_query: Annotated[dict, Depends(get_opa_query)],
    body: Annotated[TaskListBody, Body()],
    policy_service: Annotated[PolicyService, Depends(get_policy_service)],
) -> PaginatedResponse[PolicyListResponseSchema]:
    query = body.query
    if opa_query:
        query = {'$and': [query, opa_query]}

    policy_list = await policy_service.get_list_paginated(
        query=query,
        limit=body.limit,
        skip=body.skip,
        projection_model=PolicyListResponseSchema,
        sort=body.sort,
    )

    return policy_list


@router.get(
    '/filter-schema',
    operation_id='policies_filter_schema',
    openapi_extra=GatewayEndpointConfig(
        policy='core.policies.list',
        action=FiltersActions.GET_SCHEMA,
    ).model_dump(by_alias=True),
)
async def filter_schema() -> list[MinionFilterSchema]:
    return [MinionFilterSchema(**field) for field in get_model_schema(PolicyModel)]


@router.post(
    '',
    operation_id='policy_create',
    openapi_extra=GatewayEndpointConfig(
        policy='core.policies.create',
        action=TasksActions.CREATE,
    ).model_dump(by_alias=True),
)
async def policy_create(
    item: PolicyCreateRequestSchema,
    user: Annotated[UserShort, Depends(get_current_user)],
    policy_service: Annotated[PolicyService, Depends(get_policy_service)],
) -> PolicyModel:
    async with task_audit.operation('policy', 'create') as event:
        obj_id = await policy_service.create(
            data=PolicyCreateInputSchema.model_validate(
                {
                    'user': user.model_dump(),
                    'source': Source.model_validate({'type': 'rest', 'id': user.sub}),
                    **item.model_dump(by_alias=True),
                }
            )
        )
        event.resource_id = obj_id
        event.complete()
        policy = await policy_service.get(query=obj_id)
        event.body = policy
    return policy


@router.post(
    '/targeting/masters',
    operation_id='policy_targeting_masters',
    openapi_extra=GatewayEndpointConfig(
        policy='core.policies.targeting',
        action=TasksActions.TARGETING,
    ).model_dump(by_alias=True),
)
async def policy_targeting_masters(
    body: Annotated[PolicyTargetingMastersRequestSchema, Body()],
    policy_service: Annotated[PolicyService, Depends(get_policy_service)],
) -> list[TaskTargetingMasterSchema]:
    return await policy_service.get_targeting_masters(body)


@router.get(
    '/{pid}',
    operation_id='policy_retrieve',
    openapi_extra=GatewayEndpointConfig(
        policy='core.policies.read',
        action=TasksActions.READ,
    ).model_dump(by_alias=True),
)
async def policy_retrieve(
    pid: PyObjectId,
    policy_service: Annotated[PolicyService, Depends(get_policy_service)],
) -> PolicyModel:
    return await policy_service.get(query=pid)


@router.patch(
    '/{pid}',
    operation_id='policy_update',
    openapi_extra=GatewayEndpointConfig(
        policy='core.policies.update',
        action=TasksActions.UPDATE,
    ).model_dump(by_alias=True),
)
async def policy_update(
    pid: PyObjectId,
    item: PolicySafeUpdateSchema,
    policy_service: Annotated[PolicyService, Depends(get_policy_service)],
) -> PolicyModel:
    async with task_audit.operation('policy', 'update', pid, item) as event:
        await policy_service.update(query=pid, data=item.model_dump(exclude_unset=True))
        event.complete(changed=bool(item.model_fields_set))
        policy = await policy_service.get(query=pid)
        event.details['name'] = policy.description or policy.fun
    return policy


@router.post(
    '/{pid}/statuses',
    operation_id='policies_statuses',
    openapi_extra=GatewayEndpointConfig(
        policy='core.policies.read',
        action=TasksActions.READ,
    ).model_dump(by_alias=True),
)
async def policy_statuses(
    pid: PyObjectId,
    body: Annotated[TaskStatusListBody, Body()],
    policy_status_service: Annotated[PolicyStatusService, Depends(get_policy_status_service)],
) -> PaginatedResponse[PolicyStatusModel]:
    query = {'$and': [{'obj_id': pid}, body.query]}

    policy_statuses_list = await policy_status_service.get_list_paginated(
        query=query,
        limit=body.limit,
        skip=body.skip,
        projection_model=PolicyStatusModel,
        sort=body.sort,
    )

    return policy_statuses_list


@router.post(
    '/{pid}/minions',
    operation_id='policies_minions',
    openapi_extra=GatewayEndpointConfig(
        policy='core.policies.read',
        action=TasksActions.READ,
    ).model_dump(by_alias=True),
)
async def policy_minions_list(
    pid: PyObjectId,
    body: Annotated[TaskMinionListBody, Body()],
    policy_minion_service: Annotated[PolicyMinionService, Depends(get_policy_minion_service)],
) -> PaginatedResponse[PolicyMinionListResponse]:
    query = {'$and': [{'obj_id': pid}, body.query]}

    result = await policy_minion_service.get_list_paginated(
        query=query,
        limit=body.limit,
        skip=body.skip,
        projection_model=PolicyMinionListResponse,
        sort=body.sort,
    )

    return result


@router.post(
    '/{pid}/minions/export',
    operation_id='policies_minions_export',
    openapi_extra=GatewayEndpointConfig(
        policy='core.policies.read',
        action=TasksActions.READ,
    ).model_dump(by_alias=True),
    response_class=StreamingResponse,
)
async def policy_minions_export(
    pid: PyObjectId,
    body: Annotated[TaskMinionExportBody, Body()],
    policy_minion_service: Annotated[PolicyMinionService, Depends(get_policy_minion_service)],
) -> StreamingResponse:
    async with task_audit.operation('policy', 'export', pid, body) as event:
        query = {'$and': [{'obj_id': pid}, body.query]}

        columns = [(name, name) for name in PolicyMinionExportSchema.model_fields]
        rows = policy_minion_service.iter_export_rows(query, sort=body.sort)

        response = csv_response(columns, rows, ['policy_results', str(pid)])
        name = await task_audit.export_name('policy', pid, policy_minion_service)
        event.details.update(stage='requested', name=name)
    return response


@router.post(
    '/{pid}/jobs',
    operation_id='policy_jobs',
    openapi_extra=GatewayEndpointConfig(
        policy='core.policies.read',
        action=TasksActions.READ,
    ).model_dump(by_alias=True),
)
async def policy_jobs(
    pid: PyObjectId,
    body: Annotated[JobListBody, Body()],
    job_service: Annotated[JobService, Depends(get_job_service)],
    policy_service: Annotated[PolicyService, Depends(get_policy_service)],
) -> PaginatedResponse[JobsListResponse]:
    await policy_service.get(query=pid, projection_model=EmptyModel)
    query = {'$and': [{'source.type': 'policy', 'source.id': str(pid)}, body.query]}
    return await job_service.get_list_paginated(
        query=query, limit=body.limit, skip=body.skip, projection_model=JobsListResponse, sort=body.sort
    )


@router.get(
    '/{pid}/jobs/returns',
    operation_id='policy_jobs_returns',
    openapi_extra=GatewayEndpointConfig(
        policy='core.policies.read',
        action=TasksActions.READ,
    ).model_dump(by_alias=True),
)
async def policy_return_data(
    pid: PyObjectId,
    policy_minion_mongo_id: PyObjectId,
    opa_query: Annotated[dict, Depends(get_opa_query)],
    policy_minion_service: Annotated[PolicyMinionService, Depends(get_policy_minion_service)],
    job_return_service: Annotated[JobReturnService, Depends(get_job_return_service)],
) -> list[JobReturnModel]:
    client = await policy_minion_service.get(
        query={'_id': policy_minion_mongo_id, 'obj_id': pid}, projection_model=TaskMinionTgtOnlySchema
    )
    query: dict[str, Any] = {
        'source.type': 'policy',
        'source.id': str(pid),
        'salt_master': client.master,
        'minion_id': client.minion_id,
    }
    if opa_query:
        query = {'$and': [query, opa_query]}
    return await job_return_service.get_list(query=query, projection_model=JobReturnModel)


@router.post(
    '/{pid}/run',
    operation_id='policy_run',
    openapi_extra=GatewayEndpointConfig(policy='core.policies.run', action=TasksActions.RUN).model_dump(by_alias=True),
)
async def policy_run(
    pid: PyObjectId, policy_service: Annotated[PolicyService, Depends(get_policy_service)]
) -> PolicyModel:
    async with task_audit.operation('policy', 'run', pid) as event:
        changed = await policy_service.run(query=pid)
        event.complete(changed=bool(changed))
        policy = await policy_service.get(query=pid)
        event.details['name'] = policy.description or policy.fun
    return policy


@router.post(
    '/{pid}/stop',
    operation_id='policy_stop',
    openapi_extra=GatewayEndpointConfig(policy='core.policies.run', action=TasksActions.RUN).model_dump(by_alias=True),
)
async def policy_stop(
    pid: PyObjectId, policy_service: Annotated[PolicyService, Depends(get_policy_service)]
) -> PolicyModel:
    async with task_audit.operation('policy', 'stop', pid) as event:
        changed = await policy_service.stop(query=pid)
        event.complete(changed=bool(changed))
        policy = await policy_service.get(query=pid)
        event.details['name'] = policy.description or policy.fun
    return policy


@router.post(
    '/bulk_stop',
    operation_id='policies_bulk_stop',
    openapi_extra=GatewayEndpointConfig(policy='core.policies.run', action=TasksActions.RUN).model_dump(by_alias=True),
)
async def policies_bulk_stop(
    body: Annotated[PolicyBulkStopBody, Body()],
    policy_service: Annotated[PolicyService, Depends(get_policy_service)],
) -> list[PolicyBulkStopResult]:
    policy_ids = list(dict.fromkeys(body.policy_ids))
    async with task_audit.operation('policy', 'bulk_stop') as event:
        stopped = await policy_service.stop(query=policy_ids)
        if stopped:
            event.details['policy_ids'] = [str(obj_id) for obj_id in stopped]
        else:
            event.status = None
    statuses = await policy_service.get_task_statuses(policy_ids)
    return [
        PolicyBulkStopResult.model_validate({'policy_id': policy_id, 'status': statuses[policy_id]})
        for policy_id in policy_ids
        if policy_id in statuses
    ]


@router.post(
    '/{pid}/restart_failed',
    operation_id='policy_restart_failed',
    openapi_extra=GatewayEndpointConfig(policy='core.policies.run', action=TasksActions.RUN).model_dump(by_alias=True),
)
async def policy_restart_failed(
    pid: PyObjectId,
    body: Annotated[RestartFailedBody, Body()],
    policy_service: Annotated[PolicyService, Depends(get_policy_service)],
) -> PolicyModel:
    async with task_audit.operation('policy', 'restart_failed', pid, body) as event:
        restarted = await policy_service.restart_failed(pid, body)
        event.complete(changed=restarted is not None)
        policy = await policy_service.get(query=pid)
        event.details['name'] = policy.description or policy.fun
        event.details['restarted_count'] = restarted
    return policy
