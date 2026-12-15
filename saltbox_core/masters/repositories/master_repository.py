from datetime import datetime
from typing import Annotated, Any, ClassVar

import pymongo
from bson import ObjectId
from fastapi import Depends
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.operations import _IndexKeyHint

from saltbox_core.masters.repositories.configuration import MasterConfigurationRepository
from saltbox_core.masters.schemas.master_schemas import MasterModel
from saltbox_core.minion_collections.utils.activity_filter import get_never_active_condition, get_not_active_condition
from saltbox_core.monitoring.periods import utc
from saltbox_core.monitoring.timing import LEASE
from saltbox_sdk.db.mongo.aggregations import (
    AbstractAggregationStage,
    AddFieldsAggregationStage,
    AggregatedField,
    AggregationsStore,
    LookupAggregationStage,
    UnwindAggregationStage,
)
from saltbox_sdk.db.mongo.config import get_mongo
from saltbox_sdk.db.mongo.repository_base import BaseMongoRepository


class MinionsActivityGroupStage(AbstractAggregationStage):
    def render_stage(self) -> dict[str, Any]:
        return {
            '$group': {
                '_id': None,
                'total': {'$sum': 1},
                'never_active': {'$sum': {'$cond': [get_never_active_condition(), 1, 0]}},
                'not_active': {'$sum': {'$cond': [get_not_active_condition(), 1, 0]}},
            }
        }


PRESENCE_MODE_KEYS = ('transport', 'presence_events', 'minion_data_cache')

MINIONS_STATS_STAGES: list[AbstractAggregationStage] = [
    LookupAggregationStage(
        from_collection='minions',
        local_field='master_id',
        foreign_field='master',
        as_field='minions_stats',
        pipeline=[MinionsActivityGroupStage()],
    ),
    UnwindAggregationStage(path='$minions_stats', preserve_null_and_empty_arrays=True),
]


def observation_query(name: str, at: datetime) -> dict[str, Any]:
    return {'master_id': name, 'status': 'accepted', '$or': [{'created': None}, {'created': {'$lte': at}}]}


def due_query(now: datetime) -> dict[str, Any]:
    return {
        'status': 'accepted',
        '$and': [
            {'$or': [{'ping_started': None}, {'ping_started': {'$lte': now - LEASE}}]},
            {
                '$or': [
                    {'ping_retry': {'$lte': now}},
                    {'ping_retry': None, 'ping_due': None},
                    {'ping_due': {'$lte': now}},
                    {'ping_started': {'$lte': now - LEASE}},
                ]
            },
        ],
    }


class MasterRepository(BaseMongoRepository[MasterModel]):
    async def ping_targets(self, due_at: datetime | None = None) -> list[str]:
        query = due_query(due_at) if due_at else {'status': 'accepted'}
        return [row['master_id'] async for row in self.collection.find(query, {'master_id': 1})]

    async def claim_ping(self, name: str, started: datetime, token: str, *, manual: bool) -> dict[str, Any] | None:
        query: dict[str, Any] = due_query(started)
        if manual:
            query = {'status': 'accepted', '$or': [{'ping_started': None}, {'ping_started': {'$lte': started - LEASE}}]}
        query['master_id'] = name
        previous: dict[str, Any] | None = await self.collection.find_one_and_update(
            query,
            {'$set': {'ping_started': started, 'ping_token': token}},
            projection={'availability': 1, 'ping_due': 1, 'ping_started': 1, 'ping_retry': 1, 'ping_failed': 1},
        )
        return previous

    async def complete_ping(
        self, oid: ObjectId, token: str, fields: dict[str, Any], session: AsyncClientSession
    ) -> bool:
        updated = await self.collection.update_one(
            {'_id': oid, 'status': 'accepted', 'ping_token': token},
            {'$set': fields},
            session=session,
        )
        return bool(updated.matched_count)

    async def ping_deadlines(
        self, query: ObjectId | dict[str, Any], *, session: AsyncClientSession | None = None
    ) -> dict[str, Any]:
        where = query if isinstance(query, dict) else {'_id': query}
        return (
            await self.collection.find_one(where, {'ping_started': 1, 'ping_due': 1, 'ping_retry': 1}, session=session)
            or {}
        )

    async def observation_source(
        self, name: str, at: datetime, session: AsyncClientSession
    ) -> tuple[ObjectId, dict[str, Any]] | None:
        eligible = [{'applied_at': {'$lte': at}}, {'saved_at': {'$lte': at}}]
        fields = {f'snapshot.running.salt.{key}': 1 for key in (*PRESENCE_MODE_KEYS, 'loop_interval')}
        lookup = LookupAggregationStage(
            from_collection=MasterConfigurationRepository.Meta.collection_name,
            local_field='_id',
            foreign_field='controller_id',
            pipeline=[
                {'$match': {'$or': eligible}},
                {'$sort': {'revision': -1}},
                {'$limit': 2},
                {'$project': {'applied_at': 1, **fields}},
            ],
            as_field='versions',
        )
        pipeline: list[dict[str, Any]] = [
            {'$match': observation_query(name, at)},
            {'$project': {'configuration.confirmed_at': 1}},
            lookup.render_stage(),
        ]
        rows = await (await self.collection.aggregate(pipeline, session=session)).to_list()
        if not rows:
            return None
        master = rows[0]
        versions = master['versions']
        if not versions or not (master.get('configuration') or {}).get('confirmed_at'):
            return master['_id'], {}
        current = versions[0]
        options = current['snapshot']['running']['salt']
        if current.get('applied_at') and utc(current['applied_at']) > at:
            # Confirmation replaced the running values in this version. Never
            # extend an old TCP session across an uncertain transport change.
            previous = versions[1]['snapshot']['running']['salt'] if len(versions) > 1 else {}
            options = previous if all(previous.get(k) == options.get(k) for k in PRESENCE_MODE_KEYS) else {}
        return master['_id'], options

    async def record_presence_time(self, oid: ObjectId, at: datetime, session: AsyncClientSession) -> None:
        await self.collection.update_one({'_id': oid}, {'$max': {'last_presence_at': at}}, session=session)

    class Meta:
        collection_name = 'master'
        auto_now_add_fields: ClassVar[list[str]] = ['created']
        auto_now_fields: ClassVar[list[str]] = ['modified']
        collection_index_to_keys: ClassVar[dict[str, _IndexKeyHint]] = {
            'master_id_unique_index_asc': [('master_id', pymongo.ASCENDING)],
            'status_asc': [('status', pymongo.ASCENDING)],
        }
        aggregations: ClassVar[AggregationsStore] = AggregationsStore(
            aggregations=[
                AggregatedField(
                    field_name='minions_count',
                    stages=[
                        *MINIONS_STATS_STAGES,
                        AddFieldsAggregationStage(fields={'minions_count': {'$ifNull': ['$minions_stats.total', 0]}}),
                    ],
                ),
                AggregatedField(
                    field_name='never_active_minions_count',
                    stages=[
                        *MINIONS_STATS_STAGES,
                        AddFieldsAggregationStage(
                            fields={'never_active_minions_count': {'$ifNull': ['$minions_stats.never_active', 0]}}
                        ),
                    ],
                ),
                AggregatedField(
                    field_name='not_active_minions_count',
                    stages=[
                        *MINIONS_STATS_STAGES,
                        AddFieldsAggregationStage(
                            fields={'not_active_minions_count': {'$ifNull': ['$minions_stats.not_active', 0]}}
                        ),
                    ],
                ),
            ]
        )

    async def get_by_master_id(self, value: str) -> MasterModel:
        return await self.get(query={'master_id': value})


def get_master_repository(db: Annotated[AsyncDatabase, Depends(get_mongo)]) -> MasterRepository:
    return MasterRepository(db)
