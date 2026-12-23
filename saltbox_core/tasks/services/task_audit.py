from typing import Any, Literal

from pydantic import BaseModel

from saltbox_core.config import logger
from saltbox_core.tasks.schemas.policy.policy import PolicyCreateSchema
from saltbox_core.tasks.schemas.task.task import TaskCreateSchema
from saltbox_core.tasks.services.base.minion import BaseMinionService
from saltbox_core.utilities import audit
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.event_bus.schemas import AuditCategory, AuditResourceType, AuditStatus
from saltbox_sdk.utilities.audit import build_audit_event


class TaskLabel(BaseModel):
    description: str = ''
    fun: str


async def publish_export(
    kind: Literal['task', 'policy'], obj_id: PyObjectId, body: BaseModel, service: BaseMinionService
) -> None:
    name = None
    try:
        item = await service.object_repository.get(query=obj_id, projection_model=TaskLabel)
        name = item.description or item.fun
    except Exception as exc:
        logger.warning('Could not read %s name for export audit (%s)', kind, type(exc).__name__)

    await publish(kind, 'export', obj_id, body, stage='requested', name=name)


async def publish(
    kind: Literal['task', 'policy'],
    action: str,
    obj_id: PyObjectId | None = None,
    body: BaseModel | None = None,
    **details: Any,
) -> None:
    try:
        resource = AuditResourceType.TASKS if kind == 'task' else AuditResourceType.POLICIES
        if body is not None:
            if action == 'create':
                schema = TaskCreateSchema if kind == 'task' else PolicyCreateSchema
                details.update(
                    body.model_dump(mode='json', include=schema.model_fields.keys() - {'user', 'last_sync_dt'})
                )
            else:
                details.update(body.model_dump(mode='json', exclude_unset=True))

        event = build_audit_event(
            action=f'{kind}.{action}',
            category=AuditCategory.DATA_ACCESS if action == 'export' else AuditCategory.LIFECYCLE,
            status=AuditStatus.SUCCESS,
            resource_path=f'/{resource.value}/{obj_id or action}',
            resource_id=str(obj_id) if obj_id else None,
            resource_type=resource,
            details=details,
        )
        await audit.publish(event)
    except Exception as exc:
        logger.warning('Could not publish %s.%s audit for %s (%s)', kind, action, obj_id, type(exc).__name__)
