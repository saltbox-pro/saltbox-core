from fastapi import APIRouter, Response, status

from saltbox_core.configuration_boxes.deps import ExpectedVersion, build_read_headers
from saltbox_core.configuration_boxes.schemas.common import ConfigurationBoxListRequestSchema, VersionResultSchema
from saltbox_core.configuration_boxes.schemas.source import SourceAction
from saltbox_core.configuration_boxes.schemas.template import (
    TemplateCreateRequestSchema,
    TemplateDetailSchema,
    TemplateResultSchema,
    TemplateUpdateRequestSchema,
    TemplateViewSchema,
)
from saltbox_core.configuration_boxes.services.working_copy import WorkingCopyServiceDependency
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.schemas_base import PaginatedResponse
from saltbox_sdk.discovery_client.schemas import GatewayEndpointConfig

router = APIRouter(prefix='/configuration-boxes/sources/{source_id}/templates', tags=['Configuration boxes'])


@router.post(
    '/list',
    operation_id='configuration_template_list',
    response_model_exclude_unset=True,
    openapi_extra=GatewayEndpointConfig(
        action=SourceAction.LIST,
        policy='public',
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def list_templates(
    source_id: PyObjectId,
    params: ConfigurationBoxListRequestSchema,
    working_copy_service: WorkingCopyServiceDependency,
    response: Response,
) -> PaginatedResponse[TemplateViewSchema]:
    version, page = await working_copy_service.list_templates(
        source_id, query=params.query, sort=params.sort, skip=params.skip, limit=params.limit
    )
    response.headers.update(build_read_headers(version))
    return page


@router.get(
    '/{template_id}',
    operation_id='configuration_template_get',
    openapi_extra=GatewayEndpointConfig(
        action=SourceAction.READ,
        policy='public',
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def read_template(
    source_id: PyObjectId,
    template_id: PyObjectId,
    working_copy_service: WorkingCopyServiceDependency,
    response: Response,
) -> TemplateDetailSchema:
    template = await working_copy_service.get_template(source_id, template_id)
    response.headers.update(build_read_headers(template.version))
    return template


@router.post(
    '',
    operation_id='configuration_template_create',
    status_code=status.HTTP_201_CREATED,
    openapi_extra=GatewayEndpointConfig(
        action=SourceAction.CREATE,
        policy='public',
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def create_template(
    source_id: PyObjectId,
    data: TemplateCreateRequestSchema,
    version: ExpectedVersion,
    working_copy_service: WorkingCopyServiceDependency,
) -> TemplateResultSchema:
    return await working_copy_service.create_template(source_id, version, data)


@router.put(
    '/{template_id}',
    operation_id='configuration_template_update',
    openapi_extra=GatewayEndpointConfig(
        action=SourceAction.UPDATE,
        policy='public',
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def change_template(
    source_id: PyObjectId,
    template_id: PyObjectId,
    data: TemplateUpdateRequestSchema,
    version: ExpectedVersion,
    working_copy_service: WorkingCopyServiceDependency,
) -> TemplateResultSchema:
    return await working_copy_service.update_template(source_id, template_id, version, data)


@router.delete(
    '/{template_id}',
    operation_id='configuration_template_delete',
    openapi_extra=GatewayEndpointConfig(
        action=SourceAction.DELETE,
        policy='public',
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def delete_template(
    source_id: PyObjectId,
    template_id: PyObjectId,
    version: ExpectedVersion,
    working_copy_service: WorkingCopyServiceDependency,
) -> VersionResultSchema:
    return await working_copy_service.delete_template(source_id, template_id, version)
