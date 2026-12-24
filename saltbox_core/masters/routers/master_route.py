from typing import Annotated

from fastapi import APIRouter, Body, Depends

from saltbox_core.event_bus.redis.masters_bus import notify_master_on_repos_update
from saltbox_core.masters.routers.configuration import router as configuration_router
from saltbox_core.masters.schemas.master_schemas import (
    MasterListBody,
    MasterModel,
    MasterRenameSchema,
    MastersActions,
    MasterViewSchema,
)
from saltbox_core.masters.services import master_audit
from saltbox_core.masters.services.master_service import MasterService, get_master_service
from saltbox_core.monitoring.deps import history_window
from saltbox_core.monitoring.schemas.periods import History, HistoryWindowSchema
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.schemas_base import PaginatedResponse
from saltbox_sdk.discovery_client.schemas import GatewayEndpointConfig

router = APIRouter(prefix='/masters', tags=['Masters'])
router.include_router(configuration_router)


@router.post(
    '',
    operation_id='masters_list',
    openapi_extra=GatewayEndpointConfig(
        policy='core.masters.list',
        action=MastersActions.LIST,
    ).model_dump(by_alias=True),
)
async def masters_list(
    body: Annotated[MasterListBody, Body()],
    master_service: Annotated[MasterService, Depends(get_master_service)],
) -> PaginatedResponse[MasterViewSchema]:
    query = body.query

    if body.status:
        query = {'$and': [query, {'status': body.status}]}

    master_list: PaginatedResponse[MasterViewSchema] = await master_service.get_list_paginated(
        query=query,
        limit=body.limit,
        skip=body.skip,
        projection_model=MasterViewSchema,
        sort=body.sort,
    )

    return master_list


@router.get(
    '/{master_id}/availability-periods',
    operation_id='master_availability_periods',
    openapi_extra=GatewayEndpointConfig(policy='core.masters.base', action=MastersActions.READ).model_dump(
        by_alias=True
    ),
)
async def master_availability_periods(
    master_id: str,
    window: Annotated[HistoryWindowSchema, Depends(history_window)],
    master_service: Annotated[MasterService, Depends(get_master_service)],
) -> History:
    return await master_service.get_availability_history(master_id, window)


@router.get(
    '/{master_id}',
    operation_id='master_get',
    openapi_extra=GatewayEndpointConfig(
        policy='core.masters.base',
        action=MastersActions.READ,
    ).model_dump(by_alias=True),
)
async def master_get(
    master_id: str,
    master_service: Annotated[MasterService, Depends(get_master_service)],
) -> MasterViewSchema:
    return await master_service.get(query={'master_id': master_id}, projection_model=MasterViewSchema)


@router.post(
    '/{mid}/accept',
    operation_id='task_accept',
    openapi_extra=GatewayEndpointConfig(
        policy='core.masters.base',
        action=MastersActions.ACCEPT,
    ).model_dump(by_alias=True),
)
async def master_accept(
    mid: PyObjectId,
    master_service: Annotated[MasterService, Depends(get_master_service)],
) -> MasterViewSchema:
    async with master_audit.operation(MastersActions.ACCEPT, mid) as event:
        master: MasterModel = await master_service.accept(mid, audit_event=event)
        event.resource_path = f'/masters/{master.master_id}'
        event.details['title'] = master.title

    await notify_master_on_repos_update(master)
    return await master_service.get(query=master.id, projection_model=MasterViewSchema)


@router.post(
    '/{mid}/reject',
    operation_id='task_reject',
    openapi_extra=GatewayEndpointConfig(
        policy='core.masters.base',
        action=MastersActions.REJECT,
    ).model_dump(by_alias=True),
)
async def master_reject(
    mid: PyObjectId,
    master_service: Annotated[MasterService, Depends(get_master_service)],
) -> MasterViewSchema:
    async with master_audit.operation(MastersActions.REJECT, mid) as event:
        master: MasterModel = await master_service.reject(mid)
        event.resource_path = f'/masters/{master.master_id}'
        event.details['title'] = master.title
    return await master_service.get(query=master.id, projection_model=MasterViewSchema)


@router.post(
    '/{mid}/rename',
    operation_id='master_rename',
    openapi_extra=GatewayEndpointConfig(
        policy='core.masters.base',
        action=MastersActions.RENAME,
    ).model_dump(by_alias=True),
)
async def master_rename(
    mid: PyObjectId,
    body: Annotated[MasterRenameSchema, Body()],
    master_service: Annotated[MasterService, Depends(get_master_service)],
) -> MasterViewSchema:
    async with master_audit.operation(MastersActions.RENAME, mid) as event:
        master_obj_id = await master_service.update(query=mid, data={'title': body.title})
        event.complete()
        master = await master_service.get(query=master_obj_id, projection_model=MasterViewSchema)
        event.resource_path = f'/masters/{master.master_id}'
        event.details['title'] = master.title
    return master
