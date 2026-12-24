from contextlib import AbstractAsyncContextManager

from saltbox_core.minion_collections.schemas.collection import CollectionCreateSchema, CollectionMoveRequestSchema
from saltbox_core.utilities import audit
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.event_bus.schemas import AuditResourceType


def operation(
    action: str,
    slug: str | None = None,
    collection_id: PyObjectId | None = None,
    body: CollectionMoveRequestSchema | None = None,
) -> AbstractAsyncContextManager[audit.OperationResult]:
    return audit.operation(
        f'collection.{action}',
        AuditResourceType.COLLECTIONS,
        '/collections',
        collection_id,
        body=body,
        body_fields=set(CollectionCreateSchema.model_fields) if action in {'create', 'update'} else None,
        resource_path=f'/collections/{slug}' if slug else '/collections',
    )
