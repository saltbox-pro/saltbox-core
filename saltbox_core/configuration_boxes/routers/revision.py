from fastapi import APIRouter, Response, status
from fastapi.responses import StreamingResponse
from taskiq.exceptions import SendTaskError

from saltbox_core.configuration_boxes.deps import ExpectedVersion
from saltbox_core.configuration_boxes.exceptions import RevisionDispatchException
from saltbox_core.configuration_boxes.schemas.common import ConfigurationBoxListRequestSchema
from saltbox_core.configuration_boxes.schemas.file import TreeEntrySchema, WorkingCopyPath
from saltbox_core.configuration_boxes.schemas.revision import (
    RevisionAction,
    RevisionCreateRequestSchema,
    RevisionUpdateRequestSchema,
    RevisionUpdateSchema,
    RevisionViewSchema,
)
from saltbox_core.configuration_boxes.schemas.template import RevisionTemplateDetailSchema, TemplateViewSchema
from saltbox_core.configuration_boxes.services.revision import RevisionServiceDependency
from saltbox_core.configuration_boxes.tiq_tasks import create_revision
from saltbox_core.db.schemas_base import TaskiqTaskIdResponse
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.schemas_base import PaginatedResponse
from saltbox_sdk.discovery_client.schemas import GatewayEndpointConfig

router = APIRouter(prefix='/configuration-boxes/sources/{source_id}/revisions', tags=['Configuration boxes'])


@router.post(
    '',
    operation_id='configuration_revision_create',
    status_code=status.HTTP_202_ACCEPTED,
    openapi_extra=GatewayEndpointConfig(
        action=RevisionAction.CREATE,
        policy='public',
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def submit_revision(
    source_id: PyObjectId,
    version: ExpectedVersion,
    data: RevisionCreateRequestSchema | None = None,
) -> TaskiqTaskIdResponse:
    """Queue revision creation. The worker checks If-Match when reading the working copy.

    Poll GET /bg-task-result/{task_id}. Check is_err first. On error or timeout, check the
    revision list before retrying. A null return_value means no result is available yet.
    Otherwise return_value.status_code is 201 (new) or 200 (existing) with revision as in
    the revision list, or 404, 409, 412, 422 or 503 with detail explaining the rejection.
    """
    try:
        task = await create_revision.kiq(str(source_id), version, data.description if data else None)
    except SendTaskError:
        raise RevisionDispatchException() from None
    return TaskiqTaskIdResponse(task_id=task.task_id)


@router.post(
    '/list',
    operation_id='configuration_revision_list',
    openapi_extra=GatewayEndpointConfig(
        action=RevisionAction.LIST,
        policy='public',
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def list_revisions(
    source_id: PyObjectId,
    params: ConfigurationBoxListRequestSchema,
    revision_service: RevisionServiceDependency,
    response: Response,
) -> PaginatedResponse[RevisionViewSchema]:
    response.headers['Cache-Control'] = 'no-store'
    return await revision_service.list_revisions(
        source_id, query=params.query, sort=params.sort, skip=params.skip, limit=params.limit
    )


@router.patch(
    '/{revision_id}',
    operation_id='configuration_revision_update',
    openapi_extra=GatewayEndpointConfig(
        action=RevisionAction.UPDATE,
        policy='public',
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def update_revision(
    source_id: PyObjectId,
    revision_id: PyObjectId,
    data: RevisionUpdateRequestSchema,
    revision_service: RevisionServiceDependency,
) -> RevisionViewSchema:
    changes = RevisionUpdateSchema.model_validate(
        data.model_dump(include={'description', 'published'}, exclude_unset=True)
    )
    return await revision_service.update_revision(source_id, revision_id, changes)


@router.post(
    '/{revision_id}/tree',
    operation_id='configuration_revision_tree',
    openapi_extra=GatewayEndpointConfig(
        action=RevisionAction.READ,
        policy='public',
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def read_tree(
    source_id: PyObjectId,
    revision_id: PyObjectId,
    revision_service: RevisionServiceDependency,
    response: Response,
) -> list[TreeEntrySchema]:
    response.headers['Cache-Control'] = 'no-store'
    return await revision_service.get_file_tree(source_id, revision_id)


@router.get(
    '/{revision_id}/files',
    operation_id='configuration_revision_file_get',
    response_class=StreamingResponse,
    responses={
        status.HTTP_200_OK: {
            'content': {'application/octet-stream': {'schema': {'type': 'string', 'format': 'binary'}}},
        },
    },
    openapi_extra=GatewayEndpointConfig(
        action=RevisionAction.READ,
        policy='public',
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def read_file(
    source_id: PyObjectId,
    revision_id: PyObjectId,
    path: WorkingCopyPath,
    revision_service: RevisionServiceDependency,
) -> StreamingResponse:
    size, chunks = await revision_service.read_file(source_id, revision_id, path)
    return StreamingResponse(
        chunks,
        media_type='application/octet-stream',
        headers={'Cache-Control': 'no-store', 'Content-Length': str(size)},
    )


@router.post(
    '/{revision_id}/templates/list',
    operation_id='configuration_revision_template_list',
    response_model_exclude_unset=True,
    openapi_extra=GatewayEndpointConfig(
        action=RevisionAction.LIST,
        policy='public',
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def list_templates(
    source_id: PyObjectId,
    revision_id: PyObjectId,
    params: ConfigurationBoxListRequestSchema,
    revision_service: RevisionServiceDependency,
    response: Response,
) -> PaginatedResponse[TemplateViewSchema]:
    response.headers['Cache-Control'] = 'no-store'
    return await revision_service.list_templates(
        source_id, revision_id, query=params.query, sort=params.sort, skip=params.skip, limit=params.limit
    )


@router.get(
    '/{revision_id}/templates/{template_id}',
    operation_id='configuration_revision_template_get',
    openapi_extra=GatewayEndpointConfig(
        action=RevisionAction.READ,
        policy='public',
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def read_template(
    source_id: PyObjectId,
    revision_id: PyObjectId,
    template_id: PyObjectId,
    revision_service: RevisionServiceDependency,
    response: Response,
) -> RevisionTemplateDetailSchema:
    response.headers['Cache-Control'] = 'no-store'
    return await revision_service.get_template(source_id, revision_id, template_id)
