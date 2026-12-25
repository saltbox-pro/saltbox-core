from typing import Any

from taskiq import TaskiqDepends

from saltbox_core.configuration_boxes.exceptions import ConfigurationBoxException
from saltbox_core.configuration_boxes.schemas.revision import RevisionCreateErrorSchema, RevisionCreateResultSchema
from saltbox_core.configuration_boxes.services.revision import RevisionService, get_revision_service
from saltbox_core.tkq import broker, queue_default
from saltbox_sdk.db.mongo.schemas_base import PyObjectId


# Redelivery after commit could report a version mismatch for a revision that already exists.
@broker.task(queue_name=queue_default.name, retry_on_error=False, ack_type='when_received')
async def create_revision(
    source_id: str,
    expected_version: int,
    description: str | None,
    service: RevisionService = TaskiqDepends(get_revision_service),
) -> dict[str, Any]:
    try:
        revision, created = await service.create_revision(PyObjectId(source_id), expected_version, description)
    except ConfigurationBoxException as exc:
        error = RevisionCreateErrorSchema(status_code=exc.status_code, detail=exc.detail)
        return error.model_dump(mode='json', by_alias=True)

    result = RevisionCreateResultSchema(status_code=201 if created else 200, revision=revision)
    return result.model_dump(mode='json', by_alias=True)
