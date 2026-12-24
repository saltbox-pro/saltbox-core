from typing import Annotated, Any
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Body, Depends, HTTPException, Path, Query, Response, status
from pydantic import AwareDatetime
from pydantic_extra_types.timezone_name import TimeZoneName

from saltbox_core.minion_collections.repositories.collection_membership import (
    CollectionMembershipRepository,
    get_collection_membership_repository,
)
from saltbox_core.minion_collections.schemas.collection import (
    CollectionActions,
    CollectionCreateRequestSchema,
    CollectionCreateSchema,
    CollectionDetailSchema,
    CollectionFlatListBody,
    CollectionFlatListItemSchema,
    CollectionListBody,
    CollectionModel,
    CollectionMoveRequestSchema,
    CollectionTreeNodeSchema,
    CollectionUpdateSchema,
)
from saltbox_core.minion_collections.schemas.collection_membership import CollectionCountStatistics, StatisticsInterval
from saltbox_core.minion_collections.services import collection_audit
from saltbox_core.minion_collections.services.collection import CollectionService, get_collection_service
from saltbox_core.minion_collections.utils.membership_statistics import build_points, sample_times
from saltbox_core.tasks.schemas.policy.policy import PolicyForCollectionSchema
from saltbox_core.tasks.services.policy.policy import PolicyService, get_policy_service
from saltbox_sdk.db.mongo.config import get_mongo_session_with_transaction
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.schemas_base import PaginatedResponse, UserShort
from saltbox_sdk.discovery_client.schemas import GatewayEndpointConfig
from saltbox_sdk.fastapi_utils.dependencies import get_current_user, get_opa_query
from saltbox_sdk.utilities.helpers import utc_now
from saltbox_sdk.utilities.tree import iter_bfs

DEFAULT_TIMEZONE = TimeZoneName('UTC')

router = APIRouter(prefix='/collections', tags=['Minion Collections'])


@router.post(
    '/list',
    operation_id='minion_collections_list',
    openapi_extra=GatewayEndpointConfig(
        policy='core.collections.list',
        action=CollectionActions.LIST,
        cache_ttl=0,
    ).model_dump(by_alias=True),  # need to use by_alias=True to match the OpenAPI schema format
)
async def collections_list(
    params: Annotated[CollectionListBody, Body()],
    opa_query: Annotated[dict, Depends(get_opa_query)],
    collection_service: Annotated[CollectionService, Depends(get_collection_service)],
) -> PaginatedResponse[CollectionModel]:
    query: dict[str, Any] = {}
    queries: list[dict[str, Any]] = []

    if opa_query:
        queries.append(opa_query)
    if params.query:
        queries.append(params.query)

    if len(queries) == 1:
        query = queries[0]
    elif len(queries) > 1:
        query = {'$and': queries}

    return await collection_service.get_list_paginated(
        query=query,
        skip=params.skip,
        limit=params.limit,
        sort=params.sort,
    )


@router.post(
    '/flat-list',
    operation_id='minion_collections_flat_list',
    openapi_extra=GatewayEndpointConfig(
        policy='public',
        action=CollectionActions.LIST,
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def collections_flat_list(
    body: Annotated[CollectionFlatListBody, Body()],
    collection_service: Annotated[CollectionService, Depends(get_collection_service)],
) -> list[CollectionFlatListItemSchema]:
    return await collection_service.get_flat_list(body.search)


@router.post(
    '/tree',
    operation_id='minion_collections_tree',
    openapi_extra=GatewayEndpointConfig(
        policy='core.collections.list',
        action=CollectionActions.LIST,
        cache_ttl=0,
    ).model_dump(by_alias=True),  # need to use by_alias=True to match the OpenAPI schema format
)
async def collections_tree(
    opa_query: Annotated[dict, Depends(get_opa_query)],
    collection_service: Annotated[CollectionService, Depends(get_collection_service)],
    membership_repo: Annotated[CollectionMembershipRepository, Depends(get_collection_membership_repository)],
    minion_inner_id: Annotated[PyObjectId | None, Query()] = None,
    only_available: Annotated[bool, Query()] = True,
) -> list[CollectionTreeNodeSchema]:
    collection_ids = (
        await membership_repo.get_minion_collection_ids(minion_inner_id) if minion_inner_id is not None else None
    )
    return await collection_service.get_available_tree(
        opa_query, only_available=only_available, collection_ids=collection_ids
    )


@router.get(
    '/default',
    operation_id='minion_collection_default',
    openapi_extra=GatewayEndpointConfig(
        policy='core.collections.default',
        action=CollectionActions.READ,
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def collection_default(
    opa_query: Annotated[dict, Depends(get_opa_query)],
    collection_service: Annotated[CollectionService, Depends(get_collection_service)],
) -> CollectionDetailSchema:
    response = await collection_service.get_list(query=opa_query, limit=1, skip=0)
    first_collection = response[0] if response else None
    if not first_collection or not first_collection.id:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail='No collections found')
    return CollectionDetailSchema(**first_collection.model_dump(exclude={'id'}), _id=first_collection.id)


@router.get(
    '/{slug}',
    operation_id='minion_collection_read',
    openapi_extra=GatewayEndpointConfig(
        policy='core.collections.read',
        action=CollectionActions.READ,
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def collection_retrieve(
    slug: str,
    collection_service: Annotated[CollectionService, Depends(get_collection_service)],
) -> CollectionDetailSchema:
    response = await collection_service.get(query={'slug': slug})
    return CollectionDetailSchema(**response.model_dump(exclude={'id'}), _id=response.id)


@router.get(
    '/{slug}/policies',
    operation_id='minion_collection_policies_list',
    openapi_extra=GatewayEndpointConfig(
        policy='core.collections.read',
        action=CollectionActions.READ,
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def collection_policies_list(
    slug: str,
    collection_service: Annotated[CollectionService, Depends(get_collection_service)],
    policy_service: Annotated[PolicyService, Depends(get_policy_service)],
) -> list[PolicyForCollectionSchema]:
    collection = await collection_service.get_by_slug(slug)
    return await policy_service.get_policies_for_collection(target_collection_id=collection.id)


@router.post(
    '',
    operation_id='minion_collection_create',
    openapi_extra=GatewayEndpointConfig(
        policy='core.collections.create',
        action=CollectionActions.CREATE,
    ).model_dump(by_alias=True),
)
async def collection_create(
    collection: CollectionCreateRequestSchema,
    user: Annotated[UserShort, Depends(get_current_user)],
    collection_service: Annotated[CollectionService, Depends(get_collection_service)],
) -> CollectionModel:
    creation_data = collection.model_dump()
    parent_slug = creation_data.pop('parent_slug')

    async with collection_audit.operation('create', collection.slug) as event:
        parent_collection = await collection_service.get_by_slug(parent_slug)
        creation_data['parent_id'] = parent_collection.id
        creation_data['owner_id'] = user.sub

        collection_id = await collection_service.create(CollectionCreateSchema.model_validate(creation_data))
        event.resource_id = collection_id
        event.complete()
        created = await collection_service.get(query=collection_id)
        event.resource_path = f'/collections/{created.slug}' if created.slug else '/collections'
        event.body = created
    return created


@router.put(
    '/{slug}',
    operation_id='minion_collection_update',
    openapi_extra=GatewayEndpointConfig(
        policy='core.collections.update',
        action=CollectionActions.UPDATE,
    ).model_dump(by_alias=True),
)
async def collection_update(
    slug: str,
    collection: CollectionUpdateSchema,
    collection_service: Annotated[CollectionService, Depends(get_collection_service)],
) -> CollectionDetailSchema:
    response = await collection_service.update_by_slug(slug, collection)
    # TODO (a.baikov): Add allowed actions to response
    return CollectionDetailSchema(**response.model_dump(exclude={'id'}), _id=response.id)


@router.post(
    '/move',
    operation_id='minion_collection_move',
    openapi_extra=GatewayEndpointConfig(
        policy='core.collections.move',
        action=CollectionActions.UPDATE,
    ).model_dump(by_alias=True),
)
async def collection_move(
    opa_query: Annotated[dict, Depends(get_opa_query)],
    collection_move_data: CollectionMoveRequestSchema,
    collection_service: Annotated[CollectionService, Depends(get_collection_service)],
) -> list[CollectionTreeNodeSchema]:
    target_id = collection_move_data.target_id
    async with collection_audit.operation('move', 'move', target_id, collection_move_data) as event:
        await collection_service.move(
            target_id=collection_move_data.target_id,
            parent_id=collection_move_data.parent_id,
            insert_before_id=collection_move_data.insert_before_id,
        )
        event.complete()
        tree = await collection_service.get_tree(
            query=opa_query,
            projection_model=CollectionTreeNodeSchema,
            sort=CollectionService.TREE_SORT,
        )
        title = next((node.title for node in iter_bfs(tree, lambda node: node.children) if node.id == target_id), None)
        if title:
            event.details['title'] = title
    return tree


@router.delete(
    '/{slug}',
    operation_id='minion_collection_delete',
    status_code=status.HTTP_204_NO_CONTENT,
    openapi_extra=GatewayEndpointConfig(
        policy='core.collections.delete',
        action=CollectionActions.DELETE,
    ).model_dump(by_alias=True),
    deprecated=True,
)
async def collection_delete(
    slug: str,
    collection_service: Annotated[CollectionService, Depends(get_collection_service)],
) -> Response:
    async with collection_audit.operation('delete', slug) as event:
        async with get_mongo_session_with_transaction() as session:
            collection = await collection_service.get_by_slug(
                slug, projection_model=CollectionFlatListItemSchema, session=session
            )
            event.resource_id = collection.id
            deleted = await collection_service.delete_by_slug(slug, session=session)

        if not deleted:
            event.status = None
        elif collection.title:
            event.details['title'] = collection.title
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.get(
    '/{slug}/statistics/minions-count',
    operation_id='minion_collection_minions_count_statistics',
    openapi_extra=GatewayEndpointConfig(
        policy='core.collections.read',
        action=CollectionActions.READ,
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def collection_minions_count_statistics(
    slug: Annotated[str, Path(description='Collection slug')],
    date_from: Annotated[AwareDatetime, Query(alias='from', description='Inclusive period start with UTC offset')],
    date_to: Annotated[AwareDatetime, Query(alias='to', description='Inclusive period end with UTC offset')],
    interval: Annotated[StatisticsInterval, Query(description='Calendar interval; weeks start on Monday')],
    timezone: Annotated[TimeZoneName, Query(description='IANA timezone for calendar boundaries')] = DEFAULT_TIMEZONE,
    *,
    collection_service: Annotated[CollectionService, Depends(get_collection_service)],
    membership_repo: Annotated[CollectionMembershipRepository, Depends(get_collection_membership_repository)],
) -> CollectionCountStatistics:
    if date_from > date_to:
        raise HTTPException(status_code=422, detail='"date_from" must be less than or equal to "date_to"')

    collection = await collection_service.get_by_slug(slug)
    events = await membership_repo.get_count_events(collection.id)

    return CollectionCountStatistics(
        interval=interval,
        timezone=timezone,
        history_from=events[0][0] if events else None,
        points=build_points(sample_times(date_from, date_to, interval, ZoneInfo(timezone)), events, utc_now()),
    )
