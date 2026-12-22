from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, Body, Request

from saltbox_core.masters.deps import Admin, is_admin
from saltbox_core.masters.schemas.configuration import (
    ConfigurationEditorSchema,
    ConfigurationUpdateRequestSchema,
    EditSessionSchema,
    MasterConfigurationAction,
    MasterConfigurationView,
)
from saltbox_core.masters.schemas.master_schemas import MastersActions
from saltbox_core.masters.services.configuration_operations import ConfigurationOperationsDependency
from saltbox_core.masters.services.master_service import MasterServiceDependency
from saltbox_sdk.discovery_client.schemas import GatewayEndpointConfig

router = APIRouter(prefix='/{master_id}/configuration')
# Keep the published OpenAPI component name used by the generated client.
type ConfigurationUpdate = ConfigurationUpdateRequestSchema


def with_access(view: MasterConfigurationView, request: Request) -> MasterConfigurationView:
    view.editable = view.editable and is_admin(request)
    return view


@router.get(
    '',
    operation_id='master_configuration_get',
    openapi_extra=GatewayEndpointConfig(policy='core.masters.base', action=MastersActions.READ).model_dump(
        by_alias=True
    ),
)
async def get_configuration(
    master_id: str, master_service: MasterServiceDependency, request: Request
) -> MasterConfigurationView:
    return with_access(await master_service.get_configuration(master_id), request)


@router.post(
    '/refresh',
    operation_id='master_configuration_refresh',
    openapi_extra=GatewayEndpointConfig(policy='core.masters.base', action=MastersActions.READ).model_dump(
        by_alias=True
    ),
)
async def refresh_configuration(
    master_id: str, master_service: MasterServiceDependency, request: Request
) -> MasterConfigurationView:
    return with_access(await master_service.refresh_configuration(master_id), request)


@router.post(
    '/edit',
    operation_id='master_configuration_edit',
    openapi_extra=GatewayEndpointConfig(
        policy='core.masters.configuration', action=MasterConfigurationAction.CONFIGURE
    ).model_dump(by_alias=True),
)
async def begin_edit(
    master_id: str, configuration_service: ConfigurationOperationsDependency, user: Admin
) -> ConfigurationEditorSchema:
    return await configuration_service.begin(master_id, user)


@router.post(
    '/edit/renew',
    operation_id='master_configuration_renew',
    openapi_extra=GatewayEndpointConfig(
        policy='core.masters.configuration', action=MasterConfigurationAction.CONFIGURE
    ).model_dump(by_alias=True),
)
async def renew_edit(
    master_id: str,
    body: Annotated[EditSessionSchema, Body()],
    configuration_service: ConfigurationOperationsDependency,
    user: Admin,
) -> None:
    await configuration_service.renew(master_id, user, body.session_id)


@router.post(
    '/edit/release',
    operation_id='master_configuration_release',
    openapi_extra=GatewayEndpointConfig(
        policy='core.masters.configuration', action=MasterConfigurationAction.CONFIGURE
    ).model_dump(by_alias=True),
)
async def release_edit(
    master_id: str,
    body: Annotated[EditSessionSchema, Body()],
    configuration_service: ConfigurationOperationsDependency,
    user: Admin,
) -> None:
    await configuration_service.release(master_id, user, body.session_id)


@router.post(
    '/operations',
    operation_id='master_configuration_update',
    openapi_extra=GatewayEndpointConfig(
        policy='core.masters.configuration', action=MasterConfigurationAction.CONFIGURE
    ).model_dump(by_alias=True),
)
async def update_configuration(
    master_id: str,
    body: Annotated[ConfigurationUpdate, Body()],
    configuration_service: ConfigurationOperationsDependency,
    user: Admin,
    background: BackgroundTasks,
) -> MasterConfigurationView:
    return await configuration_service.submit(master_id, body, user, background)
