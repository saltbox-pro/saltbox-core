from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, Request

from saltbox_core.masters.schemas.configuration import (
    ConfigurationChange,
    ConfigurationRevisionInfo,
    ConfigurationUpdate,
    MasterConfigurationView,
)
from saltbox_core.masters.schemas.master_schemas import MastersActions
from saltbox_core.masters.services.configuration_operations import (
    ACTIVE,
    RECOVERABLE,
    ConfigurationOperations,
    controller_key,
)
from saltbox_core.masters.services.master_service import MasterService, get_master_service
from saltbox_sdk.db.schemas_base import PaginatedResponse, UserShort
from saltbox_sdk.discovery_client.schemas import GatewayEndpointConfig
from saltbox_sdk.fastapi_utils.dependencies import get_current_user

router = APIRouter(prefix='/{master_id}/configuration')
read_access = GatewayEndpointConfig(policy='core.masters.base', action=MastersActions.READ).model_dump(by_alias=True)
Service = Annotated[MasterService, Depends(get_master_service)]


def is_admin(request: Request) -> bool:
    return 'saltbox_admin' in request.headers.get('x-user-roles', '').split(',')


def with_access(view: MasterConfigurationView, master_id: str, request: Request) -> MasterConfigurationView:
    allowed = (
        is_admin(request)
        and bool(controller_key(master_id))
        and bool(view.revision)
        and not (view.operation and view.operation.result in ACTIVE)
    )
    view.editable = allowed and not (view.error or view.stale)
    view.can_rollback = view.can_rollback and (view.editable or (allowed and view.error in RECOVERABLE))
    return view


@router.get('', operation_id='master_configuration_get', openapi_extra=read_access)
async def get_configuration(master_id: str, service: Service, request: Request) -> MasterConfigurationView:
    return with_access(await service.get_configuration(master_id), master_id, request)


@router.post('/refresh', operation_id='master_configuration_refresh', openapi_extra=read_access)
async def refresh_configuration(master_id: str, service: Service, request: Request) -> MasterConfigurationView:
    await service.refresh_configuration(master_id)
    return await get_configuration(master_id, service, request)


@router.post(
    '/operations',
    operation_id='master_configuration_update',
    openapi_extra=GatewayEndpointConfig(policy='core.masters.configuration', action='configure').model_dump(
        by_alias=True
    ),
)
async def update_configuration(
    master_id: str,
    body: ConfigurationUpdate,
    service: Service,
    request: Request,
    user: Annotated[UserShort, Depends(get_current_user)],
) -> MasterConfigurationView:
    if not is_admin(request):
        raise HTTPException(403, 'Configuration permission required')
    name = user.model_dump()['name'] if user.name != 'Anonymous' else None
    view = await ConfigurationOperations(service).submit(master_id, body, user.sub, name)
    return with_access(view, master_id, request)


@router.get('/history', operation_id='master_configuration_history', openapi_extra=read_access)
async def configuration_history(
    master_id: str,
    service: Service,
    skip: Annotated[int, Query(ge=0)] = 0,
    limit: Annotated[int, Query(ge=1, le=100)] = 10,
) -> PaginatedResponse[ConfigurationRevisionInfo]:
    return await service.configuration_history(master_id, skip, limit)


@router.get('/compare', operation_id='master_configuration_compare', openapi_extra=read_access)
async def compare_configuration(
    master_id: str,
    service: Service,
    from_revision: Annotated[int, Query(ge=1)],
    to_revision: Annotated[int, Query(ge=1)],
) -> list[ConfigurationChange]:
    return await service.compare_configuration(master_id, from_revision, to_revision)
