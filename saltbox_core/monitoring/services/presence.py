from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
from typing import Annotated, Any

from bson import ObjectId
from fastapi import Depends
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.asynchronous.database import AsyncDatabase

from saltbox_core.masters.repositories.master_repository import MasterRepository, get_master_repository
from saltbox_core.monitoring.repositories.periods import PeriodRepository, get_period_repository
from saltbox_core.monitoring.repositories.presence import PresenceRepository, get_presence_repository
from saltbox_core.monitoring.schemas.periods import HistoryViewSchema, HistoryWindowSchema, State
from saltbox_core.monitoring.utils.periods import utc
from saltbox_sdk.db.mongo.transaction import MongoTransaction, transact


@dataclass
class PresenceService:
    masters: MasterRepository
    clients: PresenceRepository
    periods: PeriodRepository

    async def get_history(
        self, mid: ObjectId, window: HistoryWindowSchema, session: AsyncClientSession
    ) -> HistoryViewSchema:
        return await self.periods.get_history('minion', mid, window, session=session)

    async def forget(self, ids: list[ObjectId], session: AsyncClientSession) -> None:
        await self.periods.delete_many({'kind': 'minion', 'subject_id': {'$in': ids}}, session=session)

    async def observe(self, name: str, at: datetime, present: list[str], *, full: bool = False) -> None:
        positives = set(present)
        query: dict[str, Any] = {'master': name}
        if not full:
            query['minion_id'] = {'$in': present}

        async def record(tx: MongoTransaction) -> None:
            if not await self.masters.get_accepted(name, tx.session):
                return
            changed: dict[State, list[ObjectId]] = defaultdict(list)
            online = []
            async for row in self.clients.iter_observations(query, tx.session):
                status: State
                if row['minion_id'] in positives:
                    status = 'online'
                    online.append(row['_id'])
                elif row.get('last_activity') is not None:
                    status = 'offline'
                else:
                    continue
                if row.get('presence_status') != status:
                    changed[status].append(row['_id'])
            await self.clients.record(online, 'online', at, tx.session)
            await self.clients.record(changed.get('offline', []), 'offline', at, tx.session)
            for status, ids in changed.items():
                await self.periods.transition('minion', ids, status, at, tx.session)

        await transact(record)

    async def pause_observations(self, name: str, at: datetime, session: AsyncClientSession) -> None:
        query = {'master': name, 'presence_status': {'$in': ['online', 'offline']}}
        # A client can answer while the controller ping is in flight.
        ids = [
            row['_id']
            async for row in self.clients.iter_observations(query, session)
            if not row.get('last_activity') or utc(row['last_activity']) <= utc(at)
        ]
        await self.clients.record(ids, 'unknown', at, session)
        await self.periods.transition('minion', ids, 'unknown', at, session)


def get_presence_service(
    masters: Annotated[MasterRepository, Depends(get_master_repository)],
    clients: Annotated[PresenceRepository, Depends(get_presence_repository)],
    periods: Annotated[PeriodRepository, Depends(get_period_repository)],
) -> PresenceService:
    return PresenceService(masters, clients, periods)


PresenceServiceDependency = Annotated[PresenceService, Depends(get_presence_service)]


def build_presence_service(db: AsyncDatabase, masters: MasterRepository) -> PresenceService:
    return get_presence_service(masters, get_presence_repository(db), get_period_repository(db))
