from typing import Annotated

from fastapi import Depends, Request

from saltbox_core.masters.services.master_service import MasterService, get_master_service
from saltbox_sdk.db.schemas_base import UserShort
from saltbox_sdk.exceptions import PermissionDeniedException
from saltbox_sdk.fastapi_utils.dependencies import get_current_user


def is_admin(request: Request) -> bool:
    return 'saltbox_admin' in request.headers.get('x-user-roles', '').split(',')


def require_admin(request: Request, user: Annotated[UserShort, Depends(get_current_user)]) -> UserShort:
    if not is_admin(request):
        raise PermissionDeniedException()
    return user


Admin = Annotated[UserShort, Depends(require_admin)]
Service = Annotated[MasterService, Depends(get_master_service)]
