from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, ClassVar, Literal

from bson import ObjectId
from fastapi import Query
from pydantic import AwareDatetime, BaseModel
from pymongo import DeleteMany, UpdateMany
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.operations import _IndexKeyHint

from saltbox_sdk.db.mongo.repository_base import BaseMongoRepository
from saltbox_sdk.db.mongo.schemas_base import IDMixin, PyObjectId
from saltbox_sdk.exceptions import SaltBoxValidationException
from saltbox_sdk.utilities.helpers import utc_now

type Kind = Literal['master', 'minion']
type State = Literal['available', 'unavailable', 'unknown', 'online', 'offline']


RECONNECT = timedelta(seconds=15)


def utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


class Window(BaseModel):
    start: datetime
    end: datetime


def history_window(
    start: Annotated[AwareDatetime, Query(alias='from')], end: Annotated[AwareDatetime, Query(alias='to')]
) -> Window:
    start, end = utc(start), utc(end)
    now = utc_now()
    if start >= min(end, now) or end - start > timedelta(days=30):
        msg = 'Expected a non-empty interval of up to 30 days starting in the past'
        raise SaltBoxValidationException(msg)
    return Window(start=start, end=min(end, now))


class Period(BaseModel):
    status: State
    started_at: datetime
    ended_at: datetime


class History(Window):
    periods: list[Period]


class AvailabilityPeriodModel(IDMixin):
    kind: Kind
    subject_id: PyObjectId
    master_id: str
    status: State
    started_at: datetime
    ended_at: datetime | None


def timeline(
    window: Window, rows: list[dict[str, Any]], cutoff: datetime | None = None, offline_from: datetime | None = None
) -> History:
    result: list[Period] = []
    cursor = window.start

    def append(status: State, end: datetime) -> None:
        nonlocal cursor
        end = min(end, window.end)
        if end <= cursor:
            return
        if result and result[-1].status == status:
            result[-1].ended_at = end
        else:
            result.append(Period(status=status, started_at=cursor, ended_at=end))
        cursor = end

    for row in rows:
        append('unknown', utc(row['started_at']))
        end = row['ended_at'] or offline_from or cutoff or window.end
        append(row['status'], utc(end))
    if offline_from is not None:
        append('unknown', offline_from)
        append('offline', cutoff or window.end)
    append('unknown', window.end)
    return History(start=window.start, end=window.end, periods=result)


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

    async def replace_tails(
        self,
        rewinds: dict[datetime, list[ObjectId]],
        changes: dict[ObjectId, tuple[str, list[tuple[State, datetime]]]],
        session: AsyncClientSession,
    ) -> None:
        """Replace only the affected suffix. Close open rows before inserting their successors."""
        removals = []
        updates: list[UpdateMany] = []
        for at, ids in rewinds.items():
            subjects = {'kind': 'minion', 'subject_id': {'$in': ids}}
            removals.append(DeleteMany({**subjects, 'started_at': {'$gte': at}}))
            updates.append(UpdateMany({**subjects, 'ended_at': {'$gte': at}}, {'$set': {'ended_at': None}}))
        if removals:
            await self.collection.bulk_write(removals, session=session)
        closing: dict[datetime, list[ObjectId]] = {}
        periods = []
        for oid, (master, transitions) in changes.items():
            closing.setdefault(transitions[0][1], []).append(oid)
            for i, (state, at) in enumerate(transitions):
                if state != 'unknown':
                    periods.append(
                        {
                            'kind': 'minion',
                            'subject_id': oid,
                            'master_id': master,
                            'status': state,
                            'started_at': at,
                            'ended_at': transitions[i + 1][1] if i + 1 < len(transitions) else None,
                        }
                    )
        for at, ids in closing.items():
            current = {'kind': 'minion', 'subject_id': {'$in': ids}, 'ended_at': None}
            updates.append(UpdateMany(current, {'$set': {'ended_at': at}}))
        if updates:
            await self.collection.bulk_write(updates, session=session)
        if periods:
            await self.collection.insert_many(periods, session=session)

    async def transition(
        self, kind: Kind, ids: list[ObjectId], master_id: str, state: State, at: datetime, session: AsyncClientSession
    ) -> None:
        """Called only for changed subjects, in the same transaction as their current state."""
        if not ids:
            return
        current = {'kind': kind, 'subject_id': {'$in': ids}, 'ended_at': None}
        await self.collection.update_many(current, {'$set': {'ended_at': at}}, session=session)
        # Gaps encode unknown, including the time before monitoring began.
        if state != 'unknown':
            await self.collection.insert_many(
                [
                    {
                        'kind': kind,
                        'subject_id': oid,
                        'master_id': master_id,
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
        window: Window,
        cutoff: datetime | None = None,
        offline_from: datetime | None = None,
        *,
        session: AsyncClientSession,
    ) -> History:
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
        return timeline(window, rows, cutoff, offline_from)
