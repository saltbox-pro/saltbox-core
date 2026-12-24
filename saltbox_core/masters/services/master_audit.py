from contextlib import AbstractAsyncContextManager

from saltbox_core.masters.schemas.master_schemas import MastersActions
from saltbox_core.utilities import audit
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.event_bus.schemas import AuditResourceType


def operation(action: MastersActions, mid: PyObjectId) -> AbstractAsyncContextManager[audit.OperationResult]:
    return audit.operation(f'master.{action}', AuditResourceType.MASTERS, '/masters', mid)
