from datetime import datetime
from typing import Annotated, Any, ClassVar

import pymongo
from bson import ObjectId
from fastapi import Depends
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.operations import _IndexKeyHint

from saltbox_core.masters.schemas.master_schemas import MasterMasterIdOnlySchema, MasterModel
from saltbox_core.minion_collections.utils.activity_filter import (
    get_never_active_condition,
    get_not_active_condition,
)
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


class MasterRepository(BaseMongoRepository[MasterModel]):
    async def ping_targets(self) -> list[str]:
        return [
            row.master_id
            async for row in self.iter_list({'status': 'accepted'}, projection_model=MasterMasterIdOnlySchema)
        ]

    async def get_accepted(self, name: str, session: AsyncClientSession | None = None) -> dict[str, Any] | None:
        return await self.collection.find_one(
            {'master_id': name, 'status': 'accepted'},
            {'availability': 1, 'availability_checked_at': 1},
            session=session,
        )

    async def set_availability(
        self, oid: ObjectId, status: str, checked_at: datetime | None, session: AsyncClientSession
    ) -> bool:
        updated = await self.collection.update_one(
            {'_id': oid, 'status': 'accepted'},
            {'$set': {'availability': status, 'availability_checked_at': checked_at}},
            session=session,
        )
        return bool(updated.matched_count)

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
