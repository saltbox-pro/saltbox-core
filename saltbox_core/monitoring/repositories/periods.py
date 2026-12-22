from datetime import datetime
from typing import Annotated, Any, ClassVar

from bson import ObjectId
from fastapi import Depends
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.operations import _IndexKeyHint

from saltbox_core.monitoring.schemas.periods import (
    AvailabilityPeriodModel,
    HistoryViewSchema,
    HistoryWindowSchema,
    Kind,
    PeriodProjectionSchema,
    State,
)
from saltbox_core.monitoring.utils.periods import timeline
from saltbox_sdk.db.mongo.config import get_mongo
from saltbox_sdk.db.mongo.repository_base import BaseMongoRepository
from saltbox_sdk.db.mongo.schemas_base import SortOrder


class PeriodRepository(BaseMongoRepository[AvailabilityPeriodModel]):
    class Meta:
        collection_name = 'availability_periods'
        collection_index_to_keys: ClassVar[dict[str, _IndexKeyHint]] = {
            'subject_history': [('kind', 1), ('subject_id', 1), ('started_at', -1)],
            'unique_open_period': [('kind', 1), ('subject_id', 1)],
        }
        collection_index_options: ClassVar[dict[str, dict[str, Any]]] = {
            'unique_open_period': {'unique': True, 'partialFilterExpression': {'ended_at': None}},
        }

    async def transition(
        self, kind: Kind, ids: list[ObjectId], state: State, at: datetime, session: AsyncClientSession
    ) -> None:
        """Called only for changed subjects, in the same transaction as their current state."""
        if not ids:
            return
        current = {'kind': kind, 'subject_id': {'$in': ids}, 'ended_at': None}
        # BSON dates have millisecond precision. Do not retain zero-length transitions.
        await self.delete_many({**current, 'started_at': {'$gte': at}}, session=session)
        await self.collection.update_many(current, {'$set': {'ended_at': at}}, session=session)
        # Gaps encode unknown, including the time before monitoring began.
        if state != 'unknown':
            await self.bulk_create(
                [
                    {
                        'kind': kind,
                        'subject_id': oid,
                        'status': state,
                        'started_at': at,
                        'ended_at': None,
                    }
                    for oid in ids
                ],
                session=session,
            )

    async def get_history(
        self,
        kind: Kind,
        oid: ObjectId,
        window: HistoryWindowSchema,
        *,
        session: AsyncClientSession,
    ) -> HistoryViewSchema:
        # Periods never overlap. At most one earlier period can cover the left boundary.
        subject = {'kind': kind, 'subject_id': oid}
        prior = await self.get_list(
            query={**subject, 'started_at': {'$lt': window.start}},
            projection_model=PeriodProjectionSchema,
            sort={'started_at': SortOrder.DESC},
            limit=1,
            session=session,
        )
        rows = await self.get_list(
            query={**subject, 'started_at': {'$gte': window.start, '$lt': window.end}},
            projection_model=PeriodProjectionSchema,
            sort={'started_at': SortOrder.ASC},
            session=session,
        )
        return timeline(window, prior + rows)


def get_period_repository(db: Annotated[AsyncDatabase, Depends(get_mongo)]) -> PeriodRepository:
    return PeriodRepository(db)
