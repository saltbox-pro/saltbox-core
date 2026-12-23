from saltbox_core.masters.schemas.master_schemas import MastersActions
from saltbox_core.utilities import audit
from saltbox_sdk.event_bus.schemas import AuditResourceType


async def publish(action: MastersActions, master_id: str, title: str) -> None:
    await audit.publish_action(f'master.{action}', AuditResourceType.MASTERS, '/masters', master_id, title=title)
