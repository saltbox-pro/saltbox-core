from datetime import UTC, datetime
from typing import Any, ClassVar, Literal

from bson import ObjectId
from pydantic import BaseModel, ConfigDict
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.operations import _IndexKeyHint

from saltbox_sdk.db.mongo.repository_base import BaseMongoRepository
from saltbox_sdk.db.mongo.schemas_base import IDMixin, PyObjectId

type Kind = Literal['master', 'minion']
type State = Literal['available', 'unavailable', 'unknown', 'online', 'offline']


def utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


class HistoryWindowSchema(BaseModel):
    start: datetime
    end: datetime


class PeriodSchema(BaseModel):
    model_config = ConfigDict(title='Period')

    status: State
    started_at: datetime
    ended_at: datetime


# Preserve the component names used by the published API.
type Period = PeriodSchema


class HistoryViewSchema(BaseModel):
    model_config = ConfigDict(title='History')

    start: datetime
    end: datetime
    periods: list[Period]


type History = HistoryViewSchema


class AvailabilityPeriodModel(IDMixin):
    kind: Kind
    subject_id: PyObjectId
    status: State
    started_at: datetime
    ended_at: datetime | None


def timeline(
    window: HistoryWindowSchema,
    rows: list[dict[str, Any]],
) -> HistoryViewSchema:
    result: list[PeriodSchema] = []
    cursor = window.start

    def append(status: State, end: datetime) -> None:
        nonlocal cursor
        end = min(end, window.end)
        if end <= cursor:
            return
        if result and result[-1].status == status:
            result[-1].ended_at = end
        else:
            result.append(PeriodSchema(status=status, started_at=cursor, ended_at=end))
        cursor = end

    for row in rows:
        append('unknown', utc(row['started_at']))
        end = row['ended_at'] or window.end
        append(row['status'], utc(end))
    append('unknown', window.end)
    return HistoryViewSchema(start=window.start, end=window.end, periods=result)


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
        await self.collection.delete_many({**current, 'started_at': {'$gte': at}}, session=session)
        await self.collection.update_many(current, {'$set': {'ended_at': at}}, session=session)
        # Gaps encode unknown, including the time before monitoring began.
        if state != 'unknown':
            await self.collection.insert_many(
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

    async def history(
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
