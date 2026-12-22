from fastapi import APIRouter, Request, status
from fastapi.responses import StreamingResponse

from saltbox_core.configuration_boxes.deps import ExpectedVersion, OptionalVersion, build_read_headers
from saltbox_core.configuration_boxes.schemas.common import VersionResultSchema
from saltbox_core.configuration_boxes.schemas.file import WorkingCopyPath
from saltbox_core.configuration_boxes.schemas.source import SourceAction
from saltbox_core.configuration_boxes.services.working_copy import WorkingCopyServiceDependency
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.discovery_client.schemas import GatewayEndpointConfig

router = APIRouter(prefix='/configuration-boxes/sources/{source_id}/files', tags=['Configuration boxes'])


@router.get(
    '',
    operation_id='configuration_file_get',
    response_class=StreamingResponse,
    responses={
        status.HTTP_200_OK: {
            'content': {'application/octet-stream': {'schema': {'type': 'string', 'format': 'binary'}}},
        },
    },
    openapi_extra=GatewayEndpointConfig(
        action=SourceAction.READ,
        policy='public',
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def read_file(
    source_id: PyObjectId,
    path: WorkingCopyPath,
    working_copy_service: WorkingCopyServiceDependency,
    version: OptionalVersion,
) -> StreamingResponse:
    file = await working_copy_service.read_file(source_id, path, version)
    return StreamingResponse(
        file.chunks,
        media_type='application/octet-stream',
        headers={**build_read_headers(file.version), 'Content-Length': str(file.size)},
    )


@router.put(
    '',
    operation_id='configuration_file_put',
    openapi_extra={
        **GatewayEndpointConfig(
            action=SourceAction.UPDATE,
            policy='public',
            cache_ttl=0,
            request_body_stream=True,
        ).model_dump(by_alias=True),
        'requestBody': {'content': {'application/octet-stream': {'schema': {'type': 'string', 'format': 'binary'}}}},
    },
)
async def write_file(
    source_id: PyObjectId,
    path: WorkingCopyPath,
    request: Request,
    version: ExpectedVersion,
    working_copy_service: WorkingCopyServiceDependency,
) -> VersionResultSchema:
    return await working_copy_service.write_attachment(source_id, version, path, request.stream())


@router.delete(
    '',
    operation_id='configuration_file_delete',
    openapi_extra=GatewayEndpointConfig(
        action=SourceAction.DELETE,
        policy='public',
        cache_ttl=0,
    ).model_dump(by_alias=True),
)
async def delete_file(
    source_id: PyObjectId,
    path: WorkingCopyPath,
    version: ExpectedVersion,
    working_copy_service: WorkingCopyServiceDependency,
) -> VersionResultSchema:
    return await working_copy_service.delete_attachment(source_id, version, path)
