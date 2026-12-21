from datetime import datetime
from typing import Any, ClassVar

from bson import ObjectId
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.operations import _IndexKeyHint

from saltbox_core.monitoring.schemas.periods import (
    AvailabilityPeriodModel,
    HistoryViewSchema,
    HistoryWindowSchema,
    Kind,
    State,
)
from saltbox_core.monitoring.utils.periods import timeline
from saltbox_sdk.db.mongo.repository_base import BaseMongoRepository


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
        prior = await self.collection.find_one(
            {**subject, 'started_at': {'$lt': window.start}},
            {'_id': 0, 'started_at': 1},
            sort=[('started_at', -1)],
            session=session,
        )
        lower = prior['started_at'] if prior else window.start
        rows = await self.collection.find(
            {**subject, 'started_at': {'$gte': lower, '$lt': window.end}},
            {'_id': 0, 'started_at': 1, 'ended_at': 1, 'status': 1},
            sort=[('started_at', 1)],
            session=session,
        ).to_list()
        return timeline(window, rows)
