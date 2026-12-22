from fastapi import APIRouter, Response, status

from saltbox_core.configuration_boxes.deps import ExpectedVersion, build_read_headers
from saltbox_core.configuration_boxes.schemas.common import ConfigurationBoxListRequestSchema, VersionResultSchema
from saltbox_core.configuration_boxes.schemas.file import TreeEntrySchema
from saltbox_core.configuration_boxes.schemas.source import (
    SourceAction,
    SourceCreateRequestSchema,
    SourceCreateResultSchema,
    SourceUpdateRequestSchema,
    SourceViewSchema,
)
from saltbox_core.configuration_boxes.services.source import SourceServiceDependency
from saltbox_core.configuration_boxes.services.working_copy import WorkingCopyServiceDependency
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.schemas_base import PaginatedResponse
from saltbox_sdk.discovery_client.schemas import GatewayEndpointConfig

router = APIRouter(prefix='/configuration-boxes/sources', tags=['Configuration boxes'])


@router.post(
    '',
    operation_id='configuration_source_create',
    status_code=status.HTTP_201_CREATED,
    openapi_extra=GatewayEndpointConfig(
        action=SourceAction.CREATE,
        policy='public',
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def create_source(
    data: SourceCreateRequestSchema, working_copy_service: WorkingCopyServiceDependency
) -> SourceCreateResultSchema:
    return await working_copy_service.create_source(data)


@router.post(
    '/list',
    operation_id='configuration_source_list',
    openapi_extra=GatewayEndpointConfig(
        action=SourceAction.LIST,
        policy='public',
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def list_sources(
    params: ConfigurationBoxListRequestSchema, source_service: SourceServiceDependency, response: Response
) -> PaginatedResponse[SourceViewSchema]:
    response.headers['Cache-Control'] = 'no-store'
    return await source_service.list_sources(params)


@router.get(
    '/{source_id}',
    operation_id='configuration_source_get',
    openapi_extra=GatewayEndpointConfig(
        action=SourceAction.READ,
        policy='public',
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def get_source(
    source_id: PyObjectId, source_service: SourceServiceDependency, response: Response
) -> SourceViewSchema:
    source = await source_service.get_source(source_id)
    response.headers.update(build_read_headers(source.version))
    return source


@router.patch(
    '/{source_id}',
    operation_id='configuration_source_update',
    openapi_extra=GatewayEndpointConfig(
        action=SourceAction.UPDATE,
        policy='public',
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def update_source(
    source_id: PyObjectId,
    data: SourceUpdateRequestSchema,
    version: ExpectedVersion,
    working_copy_service: WorkingCopyServiceDependency,
) -> VersionResultSchema:
    return await working_copy_service.update_source(source_id, version, data)


@router.post(
    '/{source_id}/tree',
    operation_id='configuration_source_tree',
    openapi_extra=GatewayEndpointConfig(
        action=SourceAction.READ,
        policy='public',
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def tree(
    source_id: PyObjectId, working_copy_service: WorkingCopyServiceDependency, response: Response
) -> list[TreeEntrySchema]:
    version, entries = await working_copy_service.get_file_tree(source_id)
    response.headers.update(build_read_headers(version))
    return entries
