from saltbox_core.config import logger
from saltbox_core.minion_collections.schemas.collection import (
    CollectionCreateSchema,
    CollectionModel,
    CollectionMoveRequestSchema,
)
from saltbox_core.utilities import audit
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.event_bus.schemas import AuditCategory, AuditResourceType, AuditStatus
from saltbox_sdk.utilities.audit import build_audit_event


async def publish(
    action: str,
    collection_id: PyObjectId,
    path: str | None,
    body: CollectionModel | CollectionMoveRequestSchema | None = None,
    *,
    title: str | None = None,
) -> None:
    try:
        fields = set(CollectionCreateSchema.model_fields) if isinstance(body, CollectionModel) else None
        details = body.model_dump(mode='json', include=fields) if body is not None else {}
        if title:
            details['title'] = title
        event = build_audit_event(
            action=f'collection.{action}',
            category=AuditCategory.LIFECYCLE,
            status=AuditStatus.SUCCESS,
            resource_path=f'/collections/{path}' if path else '/collections',
            resource_id=str(collection_id),
            resource_type=AuditResourceType.COLLECTIONS,
            details=details,
        )
        await audit.publish(event)
    except Exception as exc:
        logger.warning('Could not publish collection.%s audit for %s (%s)', action, collection_id, type(exc).__name__)
