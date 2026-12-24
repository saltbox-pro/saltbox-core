import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

from pydantic import BaseModel

from saltbox_core.config import logger
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.schemas_base import UserShort
from saltbox_sdk.event_bus.faststream_app import get_faststream_broker
from saltbox_sdk.event_bus.schemas import (
    AuditCategory,
    AuditEventSchema,
    AuditResourceType,
    AuditSeverity,
    AuditStatus,
    AuditSubjectType,
)
from saltbox_sdk.fastapi_utils.middlewares import AuditRequestContext, get_audit_ctx
from saltbox_sdk.utilities.audit import AuditEventPublisher, build_audit_event

broker = get_faststream_broker()
publisher = AuditEventPublisher(broker, max_concurrent=8)


@asynccontextmanager
async def audit_lifespan() -> AsyncIterator[None]:
    await publisher.start()
    try:
        yield
    finally:
        await publisher.stop()
        await broker.close()


def actor(user: UserShort | None = None) -> AuditRequestContext:
    current = get_audit_ctx() if user else None
    return AuditRequestContext(
        service='core',
        subject_type=AuditSubjectType.USER if user else AuditSubjectType.SYSTEM,
        subject_id=user.sub if user else None,
        subject_name=user.model_dump()['name'] if user else None,
        subject_roles=current.subject_roles if current else [],
        source_ip=current.source_ip if current else None,
        correlation_id=current.correlation_id if current else None,
    )


def _severity(action: str) -> AuditSeverity:
    if action in {'minion.bulk_delete', 'salt_key.accept_all', 'salt_key.reject_all', 'salt_key.delete_all'}:
        return AuditSeverity.CRITICAL
    if action.startswith(('master.configuration.', 'salt_key.')) or action in {
        'master.accept',
        'master.reject',
        'minion.delete',
        'minion.merge',
    }:
        return AuditSeverity.HIGH
    if action in {'collection.create', 'collection.update', 'collection.move', 'master.rename', 'minion.update'}:
        return AuditSeverity.LOW
    return AuditSeverity.MEDIUM


async def publish(event: AuditEventSchema) -> None:
    event.severity = _severity(event.action)
    async with asyncio.timeout(2):
        await broker.connect()
        await publisher.publish(event)


@dataclass
class OperationResult:
    resource_id: PyObjectId | str | None
    details: dict[str, Any]
    body: BaseModel | None = None
    resource_path: str | None = None
    status: AuditStatus | None = AuditStatus.SUCCESS
    completed: bool = False

    def complete(self, *, changed: bool = True) -> None:
        """Keep the mutation outcome if reading back the updated object fails."""
        self.completed = True
        if not changed:
            self.status = None


@asynccontextmanager
async def operation(
    action: str,
    resource_type: AuditResourceType,
    path: str,
    resource_id: PyObjectId | str | None = None,
    *,
    body: BaseModel | None = None,
    body_fields: set[str] | None = None,
    category: AuditCategory = AuditCategory.LIFECYCLE,
    context_factory: Callable[[], AuditRequestContext] | None = None,
    resource_path: str | None = None,
    **details: Any,
) -> AsyncIterator[OperationResult]:
    """Audit the operation once. Set status to None when no change took place."""
    result = OperationResult(resource_id, details, body, resource_path)

    async def record(error: Exception | None = None) -> None:
        if result.status is None:
            return
        try:
            status = result.status
            event_details = result.details
            if error is not None and not result.completed:
                code = getattr(error, 'status_code', None)
                status = AuditStatus.DENIED if code in (401, 403) else AuditStatus.FAILURE
                event_details = {'error_type': type(error).__name__}
                if isinstance(code, int) and 400 <= code <= 599:
                    event_details['status_code'] = code
            elif result.body is not None:
                event_details.update(
                    result.body.model_dump(mode='json', include=body_fields, exclude_unset=body_fields is None)
                )

            obj_id = str(result.resource_id) if result.resource_id is not None else None
            event = build_audit_event(
                action=action,
                category=category,
                status=status,
                resource_path=result.resource_path or (f'{path}/{obj_id}' if obj_id is not None else path),
                resource_id=obj_id,
                resource_type=resource_type,
                details=event_details,
                audit_ctx=context_factory() if context_factory else None,
            )
            await publish(event)
        except Exception as exc:
            logger.warning('Could not publish %s audit for %s (%s)', action, result.resource_id, type(exc).__name__)

    try:
        yield result
    except Exception as exc:
        await record(exc)
        raise
    else:
        await record()
