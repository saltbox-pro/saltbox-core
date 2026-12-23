import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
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


async def publish_action(
    action: str,
    resource_type: AuditResourceType,
    path: str,
    resource_id: PyObjectId | str | None = None,
    *,
    body: BaseModel | None = None,
    category: AuditCategory = AuditCategory.LIFECYCLE,
    status: AuditStatus = AuditStatus.SUCCESS,
    **details: Any,
) -> None:
    try:
        if body is not None:
            details.update(body.model_dump(mode='json', exclude_unset=True))
        event = build_audit_event(
            action=action,
            category=category,
            status=status,
            resource_path=f'{path}/{resource_id}' if resource_id is not None else path,
            resource_id=str(resource_id) if resource_id is not None else None,
            resource_type=resource_type,
            details=details,
        )
        await publish(event)
    except Exception as exc:
        logger.warning('Could not publish %s audit for %s (%s)', action, resource_id, type(exc).__name__)
