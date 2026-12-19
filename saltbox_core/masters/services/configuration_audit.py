import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from saltbox_bridge_messages import ControllerConfiguration
from saltbox_core.config import logger
from saltbox_sdk.db.schemas_base import UserShort
from saltbox_sdk.event_bus.faststream_app import get_faststream_broker
from saltbox_sdk.event_bus.schemas import AuditCategory, AuditResourceType, AuditStatus, AuditSubjectType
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


def _changed_keys(before: dict[str, Any], after: dict[str, Any]) -> set[str]:
    missing = object()
    return {key for key in before.keys() | after.keys() if before.get(key, missing) != after.get(key, missing)}


def differences(
    before: ControllerConfiguration, after: ControllerConfiguration, *, external: bool
) -> list[dict[str, Any]]:
    changes = []
    for group in ('salt', 'bridge', 'custom'):
        old_managed, new_managed = getattr(before.managed, group), getattr(after.managed, group)
        old_saved, new_saved = getattr(before.saved, group), getattr(after.saved, group)
        keys = _changed_keys(old_managed, new_managed)
        # A user save must not attribute unrelated changes in inherited settings to the editor.
        if external:
            keys.update(_changed_keys(old_saved, new_saved))
        for key in sorted(keys):
            change: dict[str, Any] = {'section': group, 'name': key}
            if key in old_saved:
                change['before'] = old_saved[key]
            if key in new_saved:
                change['after'] = new_saved[key]
            if (key in old_managed) != (key in new_managed):
                change['override'] = 'added' if key in new_managed else 'removed'
            changes.append(change)
    return changes


async def publish(
    name: str, action: str, changes: list[dict[str, Any]], context: AuditRequestContext, *, result: str = 'success'
) -> None:
    try:
        event = build_audit_event(
            action=f'master.configuration.{action}',
            category=AuditCategory.CONFIG,
            status=AuditStatus.SUCCESS if result in {'success', 'applied'} else AuditStatus.FAILURE,
            resource_path=f'/masters/{name}/configuration',
            resource_id=name,
            resource_type=AuditResourceType.MASTERS,
            details={'changes': changes, 'result': result},
            audit_ctx=context,
        )
        async with asyncio.timeout(2):
            await broker.connect()
            await publisher.publish(event)
    except Exception as exc:
        logger.warning('Could not publish configuration audit for %s (%s)', name, type(exc).__name__)
