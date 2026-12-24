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
from saltbox_core.tasks.schemas.task.minion import TaskMinionExportSchema, TaskMinionListResponse
from saltbox_core.tasks.schemas.task.status import TaskStatusModel
from saltbox_core.tasks.schemas.task.task import (
    TaskBulkStopBody,
    TaskBulkStopResult,
    TaskCreateInputSchema,
    TaskCreateRequestSchema,
    TaskListResponseSchema,
    TaskModel,
    TaskSafeUpdateSchema,
    TaskTargetingMastersRequestSchema,
)
from saltbox_core.tasks.services import task_audit
from saltbox_core.tasks.services.task.minion import TaskMinionService, get_task_minion_service
from saltbox_core.tasks.services.task.status import TaskStatusService, get_task_status_service
from saltbox_core.tasks.services.task.task import TaskService, get_task_service
from saltbox_core.utilities.model_schema import get_model_schema
from saltbox_sdk.db.mongo.schemas_base import EmptyModel, PyObjectId
from saltbox_sdk.db.schemas_base import PaginatedResponse, Source, UserShort
from saltbox_sdk.discovery_client.schemas import GatewayEndpointConfig
from saltbox_sdk.fastapi_utils.csv_export import csv_response
from saltbox_sdk.fastapi_utils.dependencies import get_current_user, get_opa_query

router = APIRouter(prefix='/tasks', tags=['Tasks'])


@router.post(
    '/list',
    operation_id='tasks_list',
    openapi_extra=GatewayEndpointConfig(
        policy='core.tasks.list',
        action=TasksActions.LIST,
    ).model_dump(by_alias=True),
)
async def tasks_list(
    opa_query: Annotated[dict, Depends(get_opa_query)],
    body: Annotated[TaskListBody, Body()],
    task_service: Annotated[TaskService, Depends(get_task_service)],
) -> PaginatedResponse[TaskListResponseSchema]:
    query = body.query
    if opa_query:
        query = {'$and': [query, opa_query]}

    task_list = await task_service.get_list_paginated(
        query=query,
        limit=body.limit,
        skip=body.skip,
        projection_model=TaskListResponseSchema,
        sort=body.sort,
    )

    return task_list


@router.get(
    '/filter-schema',
    operation_id='tasks_filter_schema',
    openapi_extra=GatewayEndpointConfig(
        policy='core.tasks.list',
        action=FiltersActions.GET_SCHEMA,
    ).model_dump(by_alias=True),
)
async def filter_schema() -> list[MinionFilterSchema]:
    return [MinionFilterSchema(**field) for field in get_model_schema(TaskModel)]


@router.post(
    '',
    operation_id='task_create',
    openapi_extra=GatewayEndpointConfig(
        policy='core.tasks.create',
        action=TasksActions.CREATE,
    ).model_dump(by_alias=True),
)
async def task_create(
    item: TaskCreateRequestSchema,
    user: Annotated[UserShort, Depends(get_current_user)],
    task_service: Annotated[TaskService, Depends(get_task_service)],
) -> TaskModel:
    async with task_audit.operation('task', 'create') as event:
        obj_id = await task_service.create(
            data=TaskCreateInputSchema.model_validate(
                {
                    'user': user.model_dump(),
                    'source': Source.model_validate({'type': 'rest', 'id': user.sub}),
                    **item.model_dump(by_alias=True),
                }
            )
        )
        event.resource_id = obj_id
        event.complete()
        task = await task_service.get(query=obj_id)
        event.body = task
        event.details['minions'] = [minion.model_dump() for minion in item.targeting.minions]
    return task


@router.post(
    '/targeting/masters',
    operation_id='task_targeting_masters',
    openapi_extra=GatewayEndpointConfig(
        policy='core.tasks.targeting',
        action=TasksActions.TARGETING,
    ).model_dump(by_alias=True),
)
async def task_targeting_masters(
    body: Annotated[TaskTargetingMastersRequestSchema, Body()],
    task_service: Annotated[TaskService, Depends(get_task_service)],
) -> list[TaskTargetingMasterSchema]:
    return await task_service.get_targeting_masters(body)


@router.get(
    '/{tid}',
    operation_id='task_retrieve',
    openapi_extra=GatewayEndpointConfig(
        policy='core.tasks.read',
        action=TasksActions.READ,
    ).model_dump(by_alias=True),
)
async def task_retrieve(
    tid: PyObjectId,
    task_service: Annotated[TaskService, Depends(get_task_service)],
) -> TaskModel:
    return await task_service.get(query=tid)


@router.patch(
    '/{tid}',
    operation_id='task_update',
    openapi_extra=GatewayEndpointConfig(
        policy='core.tasks.update',
        action=TasksActions.UPDATE,
    ).model_dump(by_alias=True),
)
async def task_update(
    tid: PyObjectId,
    item: TaskSafeUpdateSchema,
    task_service: Annotated[TaskService, Depends(get_task_service)],
) -> TaskModel:
    async with task_audit.operation('task', 'update', tid, item) as event:
        await task_service.update(query=tid, data=item.model_dump(exclude_unset=True))
        event.complete(changed=bool(item.model_fields_set))
        task = await task_service.get(query=tid)
        event.details['name'] = task.description or task.fun
    return task


@router.post(
    '/{tid}/statuses',
    operation_id='tasks_statuses',
    openapi_extra=GatewayEndpointConfig(
        policy='core.tasks.read',
        action=TasksActions.READ,
    ).model_dump(by_alias=True),
)
async def task_statuses(
    tid: PyObjectId,
    body: Annotated[TaskStatusListBody, Body()],
    task_status_service: Annotated[TaskStatusService, Depends(get_task_status_service)],
) -> PaginatedResponse[TaskStatusModel]:
    query = {'$and': [{'obj_id': tid}, body.query]}

    task_statuses_list = await task_status_service.get_list_paginated(
        query=query,
        limit=body.limit,
        skip=body.skip,
        projection_model=TaskStatusModel,
        sort=body.sort,
    )

    return task_statuses_list


@router.post(
    '/{tid}/minions',
    operation_id='tasks_minions',
    openapi_extra=GatewayEndpointConfig(
        policy='core.tasks.read',
        action=TasksActions.READ,
    ).model_dump(by_alias=True),
)
async def task_minions_list(
    tid: PyObjectId,
    body: Annotated[TaskMinionListBody, Body()],
    task_minion_service: Annotated[TaskMinionService, Depends(get_task_minion_service)],
) -> PaginatedResponse[TaskMinionListResponse]:
    query = {'$and': [{'obj_id': tid}, body.query]}

    result = await task_minion_service.get_list_paginated(
        query=query,
        limit=body.limit,
        skip=body.skip,
        projection_model=TaskMinionListResponse,
        sort=body.sort,
    )

    return result


@router.post(
    '/{tid}/minions/export',
    operation_id='tasks_minions_export',
    openapi_extra=GatewayEndpointConfig(
        policy='core.tasks.read',
        action=TasksActions.READ,
    ).model_dump(by_alias=True),
    response_class=StreamingResponse,
)
async def task_minions_export(
    tid: PyObjectId,
    body: Annotated[TaskMinionExportBody, Body()],
    task_minion_service: Annotated[TaskMinionService, Depends(get_task_minion_service)],
) -> StreamingResponse:
    async with task_audit.operation('task', 'export', tid, body) as event:
        query = {'$and': [{'obj_id': tid}, body.query]}

        columns = [(name, name) for name in TaskMinionExportSchema.model_fields]
        rows = task_minion_service.iter_export_rows(query, sort=body.sort)

        response = csv_response(columns, rows, ['task_results', str(tid)])
        name = await task_audit.export_name('task', tid, task_minion_service)
        event.details.update(stage='requested', name=name)
    return response


@router.post(
    '/{tid}/jobs',
    operation_id='task_jobs',
    openapi_extra=GatewayEndpointConfig(
        policy='core.tasks.read',
        action=TasksActions.READ,
    ).model_dump(by_alias=True),
)
async def task_jobs(
    tid: PyObjectId,
    body: Annotated[JobListBody, Body()],
    job_service: Annotated[JobService, Depends(get_job_service)],
    task_service: Annotated[TaskService, Depends(get_task_service)],
) -> PaginatedResponse[JobsListResponse]:
    await task_service.get(query=tid, projection_model=EmptyModel)
    query = {'$and': [{'source.type': 'task', 'source.id': str(tid)}, body.query]}

    task_jobs_list = await job_service.get_list_paginated(
        query=query,
        limit=body.limit,
        skip=body.skip,
        projection_model=JobsListResponse,
        sort=body.sort,
    )

    return task_jobs_list


@router.get(
    '/{tid}/jobs/returns',
    operation_id='task_jobs_returns',
    openapi_extra=GatewayEndpointConfig(
        policy='core.tasks.read',
        action=TasksActions.READ,
    ).model_dump(by_alias=True),
)
async def task_return_data(
    tid: PyObjectId,
    task_minion_mongo_id: PyObjectId,
    opa_query: Annotated[dict, Depends(get_opa_query)],
    task_minion_service: Annotated[TaskMinionService, Depends(get_task_minion_service)],
    job_return_service: Annotated[JobReturnService, Depends(get_job_return_service)],
) -> list[JobReturnModel]:
    task_minion = await task_minion_service.get(
        query={'_id': task_minion_mongo_id, 'obj_id': tid}, projection_model=TaskMinionTgtOnlySchema
    )

    query: dict[str, Any] = {
        'source.type': 'task',
        'source.id': str(tid),
        'salt_master': task_minion.master,
        'minion_id': task_minion.minion_id,
    }

    if opa_query:
        query = {'$and': [query, opa_query]}

    return await job_return_service.get_list(query=query, projection_model=JobReturnModel)


@router.post(
    '/{tid}/run',
    operation_id='task_run',
    openapi_extra=GatewayEndpointConfig(policy='core.tasks.run', action=TasksActions.RUN).model_dump(by_alias=True),
)
async def task_run(tid: PyObjectId, task_service: Annotated[TaskService, Depends(get_task_service)]) -> TaskModel:
    async with task_audit.operation('task', 'run', tid) as event:
        changed = await task_service.run(query=tid)
        event.complete(changed=bool(changed))
        task = await task_service.get(query=tid)
        event.details['name'] = task.description or task.fun
    return task


@router.post(
    '/{tid}/stop',
    operation_id='task_stop',
    openapi_extra=GatewayEndpointConfig(policy='core.tasks.run', action=TasksActions.RUN).model_dump(by_alias=True),
)
async def task_stop(tid: PyObjectId, task_service: Annotated[TaskService, Depends(get_task_service)]) -> TaskModel:
    async with task_audit.operation('task', 'stop', tid) as event:
        changed = await task_service.stop(query=tid)
        event.complete(changed=bool(changed))
        task = await task_service.get(query=tid)
        event.details['name'] = task.description or task.fun
    return task


@router.post(
    '/bulk_stop',
    operation_id='tasks_bulk_stop',
    openapi_extra=GatewayEndpointConfig(policy='core.tasks.run', action=TasksActions.RUN).model_dump(by_alias=True),
)
async def tasks_bulk_stop(
    body: Annotated[TaskBulkStopBody, Body()],
    task_service: Annotated[TaskService, Depends(get_task_service)],
) -> list[TaskBulkStopResult]:
    task_ids = list(dict.fromkeys(body.task_ids))
    async with task_audit.operation('task', 'bulk_stop') as event:
        stopped = await task_service.stop(query=task_ids)
        if stopped:
            event.details['task_ids'] = [str(obj_id) for obj_id in stopped]
        else:
            event.status = None
    statuses = await task_service.get_task_statuses(task_ids)
    return [
        TaskBulkStopResult.model_validate({'task_id': task_id, 'status': statuses[task_id]})
        for task_id in task_ids
        if task_id in statuses
    ]


@router.post(
    '/{tid}/restart_failed',
    operation_id='restart_failed',
    openapi_extra=GatewayEndpointConfig(policy='core.tasks.run', action=TasksActions.RUN).model_dump(by_alias=True),
)
async def restart_failed(
    tid: PyObjectId,
    body: Annotated[RestartFailedBody, Body()],
    task_service: Annotated[TaskService, Depends(get_task_service)],
) -> TaskModel:
    async with task_audit.operation('task', 'restart_failed', tid, body) as event:
        restarted = await task_service.restart_failed(tid, body)
        event.complete(changed=restarted is not None)
        task = await task_service.get(query=tid)
        event.details['name'] = task.description or task.fun
        event.details['restarted_count'] = restarted
    return task
