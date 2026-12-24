from typing import Any

from saltbox_bridge_messages import ControllerConfiguration
from saltbox_core.config import logger
from saltbox_core.masters.schemas.configuration import MasterConfigurationProjectionSchema
from saltbox_core.utilities import audit
from saltbox_core.utilities.audit import actor as actor
from saltbox_sdk.event_bus.schemas import AuditCategory, AuditResourceType, AuditStatus
from saltbox_sdk.fastapi_utils.middlewares import AuditRequestContext
from saltbox_sdk.utilities.audit import build_audit_event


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
    card: MasterConfigurationProjectionSchema,
    action: str,
    changes: list[dict[str, Any]],
    context: AuditRequestContext,
    *,
    result: str = 'success',
) -> None:
    try:
        event = build_audit_event(
            action=f'master.configuration.{action}',
            category=AuditCategory.CONFIG,
            status=AuditStatus.SUCCESS if result in {'success', 'applied'} else AuditStatus.FAILURE,
            resource_path=f'/masters/{card.master_id}/configuration',
            resource_id=str(card.id),
            resource_type=AuditResourceType.MASTERS,
            details={'changes': changes, 'result': result},
            audit_ctx=context,
        )
        await audit.publish(event)
    except Exception as exc:
        logger.warning('Could not publish configuration audit for %s (%s)', card.master_id, type(exc).__name__)
