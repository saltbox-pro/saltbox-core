from typing import Annotated

from fastapi import APIRouter, Body, Depends, Response, status

from saltbox_core.pillars.schemas import (
    PillarCreateRequestSchema,
    PillarCreateSchema,
    PillarListBody,
    PillarModel,
    PillarsActions,
    PillarTgtType,
    PillarUpdateSchema,
    PillarWithTgtInfoSchema,
    ReadOnlyFieldsMixin,
)
from saltbox_core.pillars.services.pillar import PillarService, describe_pillar, get_pillar_service
from saltbox_core.utilities import audit
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.schemas_base import PaginatedResponse, UserShort
from saltbox_sdk.discovery_client.schemas import GatewayEndpointConfig
from saltbox_sdk.event_bus.schemas import AuditResourceType
from saltbox_sdk.fastapi_utils.dependencies import get_current_user, get_opa_query

router = APIRouter(prefix='/pillars', tags=['Pillars'])


@router.post(
    '',
    operation_id='pillar_create',
    openapi_extra=GatewayEndpointConfig(
        policy='public',
        action=PillarsActions.CREATE,
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def pillar_create(
    pillar: PillarCreateRequestSchema,
    pillar_service: Annotated[PillarService, Depends(get_pillar_service)],
    user: Annotated[UserShort, Depends(get_current_user)],
) -> PillarModel:
    pillar_create = PillarCreateSchema(**pillar.model_dump(), created_by=user)

    async with audit.operation('pillar.create', AuditResourceType.PILLARS, '/pillars') as event:
        describe_pillar(event, pillar_create)
        pillar_id = await pillar_service.create(data=pillar_create)
        event.resource_id = pillar_id
        event.details['tgt_id'] = str(pillar_create.tgt_id) if pillar_create.tgt_id else None
    return await pillar_service.get(query=pillar_id)


@router.post(
    '/list',
    operation_id='pillars_list',
    openapi_extra=GatewayEndpointConfig(
        policy='core.pillars.list',
        action=PillarsActions.LIST,
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def pillars_list(
    body: Annotated[PillarListBody, Body()],
    opa_query: Annotated[dict, Depends(get_opa_query)],
    pillar_service: Annotated[PillarService, Depends(get_pillar_service)],
) -> PaginatedResponse[PillarWithTgtInfoSchema]:
    query = body.query
    if opa_query:
        query = {'$and': [query, opa_query]}

    query = {
        '$and': [
            query,
            {'tgt_type': {'$in': [PillarTgtType.MINION, PillarTgtType.ROOT]}},
        ]
    }

    return await pillar_service.get_list_paginated(
        query=query, skip=body.skip, limit=body.limit, projection_model=PillarWithTgtInfoSchema, sort=body.sort
    )


@router.put(
    '/{pid}',
    operation_id='pillar_update',
    openapi_extra=GatewayEndpointConfig(
        policy='public',
        action=PillarsActions.UPDATE,
    ).model_dump(by_alias=True),
)
async def pillar_update(
    pid: PyObjectId,
    pillar: PillarUpdateSchema,
    pillar_service: Annotated[PillarService, Depends(get_pillar_service)],
) -> PillarModel:
    pillar_id = await pillar_service.update(query={'_id': pid}, data=pillar)
    return await pillar_service.get(query=pillar_id)


@router.delete(
    '/{pid}',
    operation_id='pillar_delete',
    openapi_extra=GatewayEndpointConfig(
        policy='public',
        action=PillarsActions.DELETE,
    ).model_dump(by_alias=True),
)
async def pillar_delete(
    pid: PyObjectId,
    pillar_service: Annotated[PillarService, Depends(get_pillar_service)],
) -> Response:
    async with audit.operation('pillar.delete', AuditResourceType.PILLARS, '/pillars', pid) as event:
        pillar = await pillar_service.get(query=pid, projection_model=ReadOnlyFieldsMixin)
        describe_pillar(event, pillar)
        if not await pillar_service.delete(query={'_id': pid}):
            event.status = None
    return Response(status_code=status.HTTP_204_NO_CONTENT)
