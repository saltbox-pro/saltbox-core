from typing import Annotated, Any

from fastapi import APIRouter, Body, Depends, HTTPException, Response, status
from fastapi.responses import StreamingResponse

from saltbox_bridge_messages import BridgeGatherMinionsResponse, CoreGatherMinionsRequest, MasterStatus, SaltTgtType
from saltbox_core.config import logger
from saltbox_core.event_bus.redis.masters_bus import send_message_and_wait_response_to_master
from saltbox_core.masters.schemas.master_schemas import MasterModel
from saltbox_core.masters.services.master_service import MasterService, get_master_service
from saltbox_core.minion_collections.schemas.minion import (
    GrainsSchema,
    MinionBulkDeleteBody,
    MinionCreateRequestSchema,
    MinionCreateSchema,
    MinionDetailSchema,
    MinionListBody,
    MinionMergeBody,
    MinionsActions,
    MinionShortSchema,
    MinionTgtOnlySchema,
    MinionUpdateRequestSchema,
)
from saltbox_core.minion_collections.services.collection import CollectionService, get_collection_service
from saltbox_core.minion_collections.services.minion import MinionService, get_minion_service
from saltbox_core.monitoring.deps import history_window
from saltbox_core.monitoring.schemas.periods import History, HistoryWindowSchema
from saltbox_core.tasks.schemas.policy.minion import MinionPolicyGroupSchema
from saltbox_core.tasks.services.policy.minion import PolicyMinionService, get_policy_minion_service
from saltbox_core.utilities import audit
from saltbox_sdk.db.mongo.config import get_mongo_session_with_transaction
from saltbox_sdk.db.mongo.schemas_base import EmptyModel, PyObjectId
from saltbox_sdk.db.schemas_base import PaginatedResponse, UserShort
from saltbox_sdk.discovery_client.schemas import GatewayEndpointConfig
from saltbox_sdk.event_bus.schemas import AuditCategory, AuditResourceType
from saltbox_sdk.exceptions import ObjectNotFoundException
from saltbox_sdk.fastapi_utils.csv_export import csv_response
from saltbox_sdk.fastapi_utils.dependencies import get_current_user

router = APIRouter(prefix='/minions', tags=['Minions'])


@router.post(
    '/list',
    operation_id='minions_list',
    openapi_extra=GatewayEndpointConfig(
        policy='core.minions.list',
        action=MinionsActions.LIST,
    ).model_dump(by_alias=True),
)
async def minions_list(
    body: Annotated[MinionListBody, Body()],
    minion_service: Annotated[MinionService, Depends(get_minion_service)],
    collection_service: Annotated[CollectionService, Depends(get_collection_service)],
) -> PaginatedResponse[MinionShortSchema]:
    search = body.query
    collection = await collection_service.get_by_slug(body.collection_slug)

    if collection.full_query and search:
        query = {'$and': [collection.full_query, search]}
    else:
        query = collection.full_query if collection.full_query else search

    return await minion_service.get_list_paginated(
        query=query,
        skip=body.skip,
        limit=body.limit,
        projection_model=MinionShortSchema,
        sort=body.sort,
    )


@router.post(
    '',
    operation_id='minion_create',
    openapi_extra=GatewayEndpointConfig(
        policy='core.minions.create',
        action=MinionsActions.CREATE,
    ).model_dump(by_alias=True),
)
async def minion_create(
    body: Annotated[MinionCreateRequestSchema, Body()],
    minion_service: Annotated[MinionService, Depends(get_minion_service)],
    master_service: Annotated[MasterService, Depends(get_master_service)],
) -> MinionDetailSchema:
    async with audit.operation('minion.create', AuditResourceType.MINION, '/minions', body=body) as event:
        master = await master_service.get_by_master_id(body.master)

        minion_id = await minion_service.create(
            MinionCreateSchema(minion_id=body.minion_id, master=master.master_id, grains=GrainsSchema())
        )
        event.resource_id = minion_id
    minion = await minion_service.get(query=minion_id)

    return MinionDetailSchema(**minion.model_dump(exclude={'id'}, by_alias=True), _id=minion.id)


@router.post(
    '/export',
    operation_id='minions_export',
    openapi_extra=GatewayEndpointConfig(
        policy='core.minions.export',
        action=MinionsActions.EXPORT,
    ).model_dump(by_alias=True),
    response_class=StreamingResponse,
)
async def minions_export(
    body: Annotated[MinionListBody, Body()],
    minion_service: Annotated[MinionService, Depends(get_minion_service)],
    collection_service: Annotated[CollectionService, Depends(get_collection_service)],
) -> StreamingResponse:
    async with audit.operation(
        'minion.export',
        AuditResourceType.MINION,
        '/minions/export',
        category=AuditCategory.DATA_ACCESS,
        body=body,
        stage='requested',
    ):
        collection = await collection_service.get_by_slug(body.collection_slug)

        if collection.full_query and body.query:
            query = {'$and': [collection.full_query, body.query]}
        else:
            query = collection.full_query if collection.full_query else body.query

        columns = [(name, name) for name in await minion_service.get_export_columns(query)]
        rows = minion_service.iter_export_rows(query, skip=body.skip, limit=body.limit, sort=body.sort)

        response = csv_response(columns, rows, ['minions', collection.slug or ''])
    return response


@router.get(
    '/gather',
    operation_id='minions_gather',
    openapi_extra=GatewayEndpointConfig(
        policy='core.minions.gather',
        action=MinionsActions.GATHER,
    ).model_dump(by_alias=True),
)
async def gather_minions(
    tgt: str,
    tgt_type: SaltTgtType,
    master: str,
    master_service: Annotated[MasterService, Depends(get_master_service)],
) -> BridgeGatherMinionsResponse:
    master_obj: MasterModel = await master_service.get_by_master_id(master)

    if master_obj.status != MasterStatus.ACCEPTED:
        raise HTTPException(status_code=403, detail='Master not accepted')

    gather_minions_req = CoreGatherMinionsRequest(master=master_obj.master_id, tgt=tgt, tgt_type=tgt_type)
    minions = await send_message_and_wait_response_to_master(
        message=gather_minions_req,
        message_tag='gather_minions',
        response_timeout=10.0,
    )
    return BridgeGatherMinionsResponse.model_validate(minions)


@router.get(
    '/{mid}',
    operation_id='minion_get',
    openapi_extra=GatewayEndpointConfig(
        policy='core.minions.read',
        action=MinionsActions.READ,
    ).model_dump(by_alias=True),
)
async def minion_retrieve(
    collection_slug: str,
    mid: PyObjectId,
    minion_service: Annotated[MinionService, Depends(get_minion_service)],
    collection_service: Annotated[CollectionService, Depends(get_collection_service)],
) -> MinionDetailSchema:
    collection = await collection_service.get_by_slug(collection_slug)

    query: dict[str, Any] = {'_id': mid}
    if collection.full_query:
        query = {'$and': [query, collection.full_query]}

    minion = await minion_service.get(query=query)

    # TODO (a.baikov): doing like this because of additional_grains. Need to find a better way
    minion = MinionDetailSchema(**minion.model_dump(exclude={'id'}, by_alias=True), _id=minion.id)

    return minion


@router.get(
    '/{mid}/activity-periods',
    operation_id='minion_activity_periods',
    openapi_extra=GatewayEndpointConfig(policy='core.minions.read', action=MinionsActions.READ).model_dump(
        by_alias=True
    ),
)
async def minion_activity_periods(
    collection_slug: str,
    mid: PyObjectId,
    window: Annotated[HistoryWindowSchema, Depends(history_window)],
    minion_service: Annotated[MinionService, Depends(get_minion_service)],
    collection_service: Annotated[CollectionService, Depends(get_collection_service)],
) -> History:
    collection = await collection_service.get_by_slug(collection_slug)
    return await minion_service.get_activity_history(mid, collection, window)


@router.get(
    '/{mid}/policies',
    operation_id='minion_policies_list',
    openapi_extra=GatewayEndpointConfig(
        policy='core.minions.read',
        action=MinionsActions.READ,
    ).model_dump(by_alias=True),
)
async def minion_policies_list(
    mid: PyObjectId,
    policy_minion_service: Annotated[PolicyMinionService, Depends(get_policy_minion_service)],
) -> list[MinionPolicyGroupSchema]:
    return await policy_minion_service.get_policy_groups_for_minion(minion_inner_id=mid)


@router.get(
    '/{master_id}/{minion_id}',
    operation_id='minion_get_by_master_and_id',
    openapi_extra=GatewayEndpointConfig(
        policy='core.minions.read',
        action=MinionsActions.READ,
    ).model_dump(by_alias=True),
)
async def minion_retrieve_by_master_and_id(
    master_id: str,
    minion_id: str,
    minion_service: Annotated[MinionService, Depends(get_minion_service)],
) -> MinionDetailSchema:
    minion = await minion_service.get_by_master_and_id(master=master_id, minion_id=minion_id)

    # TODO (a.baikov): doing like this because of additional_grains. Need to find a better way
    minion = MinionDetailSchema(**minion.model_dump(exclude={'id'}), _id=minion.id)

    return minion


@router.patch(
    '/{mid}',
    operation_id='minion_update',
    openapi_extra=GatewayEndpointConfig(
        policy='core.minions.update',
        action=MinionsActions.UPDATE,
    ).model_dump(by_alias=True),
)
async def minion_update(
    collection_slug: str,
    mid: PyObjectId,
    body: Annotated[MinionUpdateRequestSchema, Body()],
    minion_service: Annotated[MinionService, Depends(get_minion_service)],
    master_service: Annotated[MasterService, Depends(get_master_service)],
    collection_service: Annotated[CollectionService, Depends(get_collection_service)],
) -> MinionDetailSchema:
    async with audit.operation(
        'minion.update', AuditResourceType.MINION, '/minions', mid, collection_slug=collection_slug
    ) as event:
        collection = await collection_service.get_by_slug(collection_slug)
        data = body.model_dump(exclude_none=True)

        if body.master:
            await master_service.get_by_master_id(body.master)

        await minion_service.update_never_active(mid, collection, data.copy())
        event.complete(changed=bool(data))
        event.details.update(data)
        minion = await minion_service.get(query=mid)
        event.details.setdefault('minion_id', minion.minion_id)

    return MinionDetailSchema(**minion.model_dump(exclude={'id'}, by_alias=True), _id=minion.id)


@router.post(
    '/merge',
    operation_id='minion_merge',
    openapi_extra=GatewayEndpointConfig(
        policy='core.minions.merge',
        action=MinionsActions.MERGE,
    ).model_dump(by_alias=True),
)
async def minion_merge(
    body: Annotated[MinionMergeBody, Body()],
    minion_service: Annotated[MinionService, Depends(get_minion_service)],
    collection_service: Annotated[CollectionService, Depends(get_collection_service)],
) -> MinionDetailSchema:
    async with audit.operation(
        'minion.merge', AuditResourceType.MINION, '/minions', body.target_id, body=body
    ) as event:
        collection = await collection_service.get_by_slug(body.collection_slug)

        async with get_mongo_session_with_transaction() as session:
            await minion_service.merge(
                body.source_id,
                body.target_id,
                collection,
                extra_data_strategy=body.extra_data_strategy,
                conflict_strategy=body.conflict_strategy,
                session=session,
            )

        event.complete()
        minion = await minion_service.get(query=body.target_id)
        event.details['minion_id'] = minion.minion_id

    return MinionDetailSchema(**minion.model_dump(exclude={'id'}, by_alias=True), _id=minion.id)


@router.delete(
    '/delete/{mid}',
    operation_id='minion_delete',
    openapi_extra=GatewayEndpointConfig(
        policy='core.minions.delete',
        action=MinionsActions.DELETE,
    ).model_dump(by_alias=True),
    status_code=status.HTTP_204_NO_CONTENT,
)
async def minion_delete(
    collection_slug: str,
    mid: PyObjectId,
    minion_service: Annotated[MinionService, Depends(get_minion_service)],
    collection_service: Annotated[CollectionService, Depends(get_collection_service)],
) -> Response:
    async with audit.operation(
        'minion.delete', AuditResourceType.MINION, '/minions', mid, collection_slug=collection_slug
    ) as event:
        collection = await collection_service.get_by_slug(collection_slug)

        try:
            minion = await minion_service.get_in_collection(mid, collection, projection_model=MinionTgtOnlySchema)
        except ObjectNotFoundException:
            raise HTTPException(status_code=404, detail='Minion not found') from None

        event.details.update(minion_id=minion.minion_id, master=minion.master)
        if not await minion_service.delete_by_ids([mid], audit_event=event):
            event.status = None

    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.delete(
    '/bulk_delete',
    operation_id='minion_bulk_delete',
    openapi_extra=GatewayEndpointConfig(
        policy='core.minions.delete',
        action=MinionsActions.DELETE,
    ).model_dump(by_alias=True),
    status_code=status.HTTP_204_NO_CONTENT,
)
async def minion_bulk_delete(
    body: Annotated[MinionBulkDeleteBody, Body()],
    user: Annotated[UserShort, Depends(get_current_user)],
    minion_service: Annotated[MinionService, Depends(get_minion_service)],
    collection_service: Annotated[CollectionService, Depends(get_collection_service)],
) -> Response:
    async with audit.operation(
        'minion.bulk_delete', AuditResourceType.MINION, '/minions', collection_slug=body.collection_slug
    ) as event:
        minion_ids: list[PyObjectId] = []
        collection = await collection_service.get_by_slug(body.collection_slug)

        query: dict[str, Any] = {'_id': {'$in': body.minions}}
        if collection.full_query:
            query = {'$and': [query, collection.full_query]}

        for minion in await minion_service.get_list(query, projection_model=EmptyModel):
            minion_ids.append(minion.id)

        deleted_count = await minion_service.delete_by_ids(minion_ids, audit_event=event)
        if not deleted_count:
            event.status = None

    logger.debug(
        f'Deleted {deleted_count} minions from "{body.collection_slug}" collection '
        f'by {user.name} [{user.email}] ({user.sub})'
    )

    return Response(status_code=status.HTTP_204_NO_CONTENT)
