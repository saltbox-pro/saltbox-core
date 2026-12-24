from contextlib import AbstractAsyncContextManager
from typing import Literal

from pydantic import BaseModel

from saltbox_core.config import logger
from saltbox_core.tasks.schemas.policy.policy import PolicyCreateSchema
from saltbox_core.tasks.schemas.task.task import TaskCreateSchema
from saltbox_core.tasks.services.base.minion import BaseMinionService
from saltbox_core.utilities import audit
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.event_bus.schemas import AuditCategory, AuditResourceType


class TaskLabel(BaseModel):
    description: str = ''
    fun: str


async def export_name(kind: str, obj_id: PyObjectId, service: BaseMinionService) -> str | None:
    try:
        item = await service.object_repository.get(query=obj_id, projection_model=TaskLabel)
        return item.description or item.fun
    except Exception as exc:
        logger.warning('Could not read %s name for export audit (%s)', kind, type(exc).__name__)
        return None


def operation(
    kind: Literal['task', 'policy'],
    action: str,
    obj_id: PyObjectId | None = None,
    body: BaseModel | None = None,
) -> AbstractAsyncContextManager[audit.OperationResult]:
    resource = AuditResourceType.TASKS if kind == 'task' else AuditResourceType.POLICIES
    fields = None
    if action == 'create':
        schema = TaskCreateSchema if kind == 'task' else PolicyCreateSchema
        fields = schema.model_fields.keys() - {'user', 'last_sync_dt'}
    return audit.operation(
        f'{kind}.{action}',
        resource,
        f'/{resource.value}' if action != 'bulk_stop' else f'/{resource.value}/{action}',
        obj_id,
        body=body,
        body_fields=fields,
        category=AuditCategory.DATA_ACCESS if action == 'export' else AuditCategory.LIFECYCLE,
    )
