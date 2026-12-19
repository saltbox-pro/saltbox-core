from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, Body, Depends, Request

from saltbox_core.masters.schemas.configuration import (
    ConfigurationEditorSchema,
    ConfigurationUpdateRequestSchema,
    EditSessionSchema,
    MasterConfigurationAction,
    MasterConfigurationView,
)
from saltbox_core.masters.schemas.master_schemas import MastersActions
from saltbox_core.masters.services.configuration_lock import Editor, exchange_lock
from saltbox_core.masters.services.configuration_operations import ConfigurationOperations
from saltbox_core.masters.services.master_service import MasterService, get_master_service
from saltbox_sdk.db.schemas_base import UserShort
from saltbox_sdk.discovery_client.schemas import GatewayEndpointConfig
from saltbox_sdk.exceptions import PermissionDeniedException
from saltbox_sdk.fastapi_utils.dependencies import get_current_user

router = APIRouter(prefix='/{master_id}/configuration')
read_access = GatewayEndpointConfig(policy='core.masters.base', action=MastersActions.READ).model_dump(by_alias=True)
Service = Annotated[MasterService, Depends(get_master_service)]
# Keep the published OpenAPI component name used by the generated client.
type ConfigurationUpdate = ConfigurationUpdateRequestSchema


def is_admin(request: Request) -> bool:
    return 'saltbox_admin' in request.headers.get('x-user-roles', '').split(',')


def with_access(view: MasterConfigurationView, request: Request) -> MasterConfigurationView:
    view.editable = view.editable and is_admin(request)
    return view


@router.get('', operation_id='master_configuration_get', openapi_extra=read_access)
async def get_configuration(master_id: str, service: Service, request: Request) -> MasterConfigurationView:
    return with_access(await service.get_configuration(master_id), request)


@router.post('/refresh', operation_id='master_configuration_refresh', openapi_extra=read_access)
async def refresh_configuration(master_id: str, service: Service, request: Request) -> MasterConfigurationView:
    return with_access(await service.refresh_configuration(master_id), request)


write_access = GatewayEndpointConfig(
    policy='core.masters.configuration', action=MasterConfigurationAction.CONFIGURE
).model_dump(by_alias=True)


def require_admin(request: Request, user: Annotated[UserShort, Depends(get_current_user)]) -> UserShort:
    if not is_admin(request):
        raise PermissionDeniedException()
    return user


Admin = Annotated[UserShort, Depends(require_admin)]


@router.post('/edit', operation_id='master_configuration_edit', openapi_extra=write_access)
async def begin_edit(master_id: str, service: Service, user: Admin) -> ConfigurationEditorSchema:
    return await ConfigurationOperations(service).begin(master_id, user)


@router.post('/edit/renew', operation_id='master_configuration_renew', openapi_extra=write_access)
async def renew_edit(master_id: str, body: EditSessionSchema, service: Service, user: Admin) -> None:
    master = await service.get_accepted_by_master_id(master_id)
    await Editor(master.id, user.sub, body.session_id).renew()


@router.post('/edit/release', operation_id='master_configuration_release', openapi_extra=write_access)
async def release_edit(master_id: str, body: EditSessionSchema, service: Service, user: Admin) -> None:
    master = await service.get_accepted_by_master_id(master_id)
    async with exchange_lock(master.id):
        await Editor(master.id, user.sub, body.session_id).release()


@router.post('/operations', operation_id='master_configuration_update', openapi_extra=write_access)
async def update_configuration(
    master_id: str,
    body: Annotated[ConfigurationUpdate, Body()],
    service: Service,
    user: Admin,
    background: BackgroundTasks,
) -> MasterConfigurationView:
    return await ConfigurationOperations(service).submit(master_id, body, user, background)
