from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, ClassVar, Literal

from bson import ObjectId
from fastapi import Query
from pydantic import AwareDatetime, BaseModel
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.operations import _IndexKeyHint

from saltbox_sdk.db.mongo.repository_base import BaseMongoRepository
from saltbox_sdk.db.mongo.schemas_base import IDMixin, PyObjectId
from saltbox_sdk.exceptions import SaltBoxValidationException
from saltbox_sdk.utilities.helpers import utc_now

type Kind = Literal['master', 'minion']
type State = Literal['available', 'unavailable', 'unknown', 'online', 'offline']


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


class StoredPeriod(IDMixin):
    kind: Kind
    subject_id: PyObjectId
    master_id: str
    status: State
    started_at: datetime
    ended_at: datetime | None


def timeline(window: Window, rows: list[dict[str, Any]], cutoff: datetime | None = None) -> History:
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
        end = row['ended_at'] or cutoff or window.end
        append(row['status'], utc(end))
    append('unknown', window.end)
    return History(start=window.start, end=window.end, periods=result)


class PeriodRepository(BaseMongoRepository[StoredPeriod]):
    class Meta:
        collection_name = 'availability_periods'
        collection_index_to_keys: ClassVar[dict[str, _IndexKeyHint]] = {
            'subject_history': [('kind', 1), ('subject_id', 1), ('started_at', -1)],
            'unique_open_period': [('kind', 1), ('subject_id', 1)],
        }
        collection_index_options: ClassVar[dict[str, dict[str, Any]]] = {
            'unique_open_period': {'unique': True, 'partialFilterExpression': {'ended_at': None}},
        }

    async def restore_online(self, ids: list[ObjectId], lost: datetime, session: AsyncClientSession) -> None:
        subjects = {'kind': 'minion', 'subject_id': {'$in': ids}}
        await self.collection.delete_many(
            {**subjects, 'status': 'offline', 'started_at': lost, 'ended_at': None}, session=session
        )
        await self.collection.update_many(
            {**subjects, 'status': 'online', 'ended_at': lost}, {'$set': {'ended_at': None}}, session=session
        )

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

    async def history(self, kind: Kind, oid: ObjectId, window: Window, cutoff: datetime | None = None) -> History:
        query = {
            'kind': kind,
            'subject_id': oid,
            'started_at': {'$lt': window.end},
            '$or': [{'ended_at': None}, {'ended_at': {'$gt': window.start}}],
        }
        rows = await self.collection.find(query).sort('started_at', 1).to_list()
        return timeline(window, rows, cutoff)
