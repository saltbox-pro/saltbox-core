import re
from functools import cached_property
from typing import ClassVar

import pymongo
from pydantic import BaseModel
from pymongo.operations import _IndexKeyHint

from saltbox_core.pillars.schemas import PillarTgtType
from saltbox_core.tasks.repositories.base.minion import BaseMinionRepository
from saltbox_core.tasks.repositories.base.status import BaseTaskStatusRepository
from saltbox_core.tasks.schemas.base.base_task import BaseTaskModel
from saltbox_core.tasks.schemas.base.status import BaseTaskStatusCode, TaskRunReason
from saltbox_sdk.db.mongo.aggregations import (
    AddFieldsAggregationStage,
    AggregatedField,
    AggregationsStore,
    LookupAggregationStage,
    UnwindAggregationStage,
)
from saltbox_sdk.db.mongo.repository_base import BaseMongoRepository, MultilanguageFieldRepositoryMixin
from saltbox_sdk.utilities.model_fields import get_field_type


class BaseTaskRepository[TaskModelT: BaseTaskModel](BaseMongoRepository[TaskModelT], MultilanguageFieldRepositoryMixin):
    @property
    def status_code_type(self) -> type[BaseTaskStatusCode]:
        status_model = get_field_type(self.default_model, 'status', BaseModel)
        return get_field_type(status_model, 'type', BaseTaskStatusCode)

    class Meta(BaseMongoRepository.Meta, MultilanguageFieldRepositoryMixin.Meta):
        pillar_tgt_type: ClassVar[PillarTgtType]
        minion_repository: ClassVar[type[BaseMinionRepository]]
        status_repository: ClassVar[type[BaseTaskStatusRepository]]
        auto_now_add_fields: ClassVar[list[str]] = ['created']
        auto_now_fields: ClassVar[list[str]] = ['modified']
        query_overrides: ClassVar[dict[re.Pattern, str]] = {
            re.compile(r'^task_template\.title$'): 'multilanguage_field_query_override',
            re.compile(r'^task_template\.description$'): 'multilanguage_field_query_override',
        }
        collection_index_to_keys: ClassVar[dict[str, _IndexKeyHint]] = {
            'source_asc': [('source.type', pymongo.ASCENDING), ('source.id', pymongo.ASCENDING)],
        }

    @cached_property
    def aggregations(self) -> AggregationsStore:
        minion_repository = self.Meta.minion_repository(self._database)
        minion_codes = minion_repository.status_code_type.values
        minions_collection = minion_repository.Meta.collection_name
        statuses_collection = self.Meta.status_repository.Meta.collection_name
        status_counts = {code: {'$sum': {'$cond': [{'$eq': ['$status', code]}, 1, 0]}} for code in minion_codes}
        return AggregationsStore(
            aggregations=[
                AggregatedField(
                    field_name='target_collection',
                    stages=[
                        LookupAggregationStage(
                            from_collection='minion_collections',
                            local_field='target_collection_id',
                            foreign_field='_id',
                            as_field='target_collection',
                        ),
                        UnwindAggregationStage(path='$target_collection', preserve_null_and_empty_arrays=True),
                    ],
                ),
                AggregatedField(
                    field_name='task_template',
                    stages=[
                        LookupAggregationStage(
                            from_collection='task_templates',
                            local_field='task_template_id',
                            foreign_field='_id',
                            as_field='task_template',
                        ),
                        UnwindAggregationStage(path='$task_template', preserve_null_and_empty_arrays=True),
                    ],
                ),
                AggregatedField(
                    field_name='status',
                    stages=[
                        LookupAggregationStage(
                            from_collection=statuses_collection,
                            local_field='_id',
                            foreign_field='obj_id',
                            as_field='status',
                            pipeline=[{'$sort': {'created': -1, '_id': -1}}, {'$limit': 1}],
                        ),
                        UnwindAggregationStage(path='$status', preserve_null_and_empty_arrays=True),
                    ],
                ),
                AggregatedField(
                    field_name='status_data',
                    parent_aggregations=['status'],
                    stages=[
                        AddFieldsAggregationStage(fields={'status_data': {'$ifNull': ['$status.data', {}]}}),
                    ],
                ),
                AggregatedField(
                    field_name='status_dt',
                    parent_aggregations=['status'],
                    stages=[
                        AddFieldsAggregationStage(fields={'status_dt': '$status.created'}),
                    ],
                ),
                AggregatedField(
                    field_name='last_started_dt',
                    stages=[
                        LookupAggregationStage(
                            from_collection=statuses_collection,
                            local_field='_id',
                            foreign_field='obj_id',
                            as_field='last_started',
                            pipeline=[
                                {
                                    '$match': {
                                        'type': self.status_code_type.running,
                                        'data.reason': TaskRunReason.started,
                                    }
                                },
                                {'$sort': {'created': -1, '_id': -1}},
                                {'$limit': 1},
                            ],
                        ),
                        UnwindAggregationStage(path='$last_started', preserve_null_and_empty_arrays=True),
                        AddFieldsAggregationStage(fields={'last_started_dt': '$last_started.created'}),
                    ],
                ),
                AggregatedField(
                    field_name='minions_count',
                    stages=[
                        LookupAggregationStage(
                            from_collection=minions_collection,
                            local_field='_id',
                            foreign_field='obj_id',
                            as_field='minions_count',
                            pipeline=[{'$group': {'_id': None, 'total': {'$sum': 1}, **status_counts}}],
                        ),
                        UnwindAggregationStage(path='$minions_count', preserve_null_and_empty_arrays=True),
                        AddFieldsAggregationStage(
                            fields={
                                'minions_count': {
                                    name: {'$ifNull': [f'$minions_count.{name}', 0]}
                                    for name in ('total', *minion_codes)
                                }
                            }
                        ),
                    ],
                ),
                AggregatedField(
                    field_name='pillars',
                    stages=[
                        LookupAggregationStage(
                            from_collection='pillars',
                            let={'obj_id': '$_id'},
                            pipeline=[
                                {
                                    '$match': {
                                        '$expr': {
                                            '$and': [
                                                {'$eq': ['$tgt_id', '$$obj_id']},
                                                {'$eq': ['$tgt_type', self.Meta.pillar_tgt_type.value]},
                                            ]
                                        }
                                    }
                                },
                                {
                                    '$project': {
                                        '_id': 0,
                                        'name': 1,
                                        'value': {
                                            '$cond': [
                                                {'$eq': ['$is_secret', True]},
                                                '*******',
                                                '$value',
                                            ]
                                        },
                                    }
                                },
                            ],
                            as_field='pillars',
                        ),
                        AddFieldsAggregationStage(
                            fields={
                                'pillars': {
                                    '$arrayToObject': {
                                        '$map': {
                                            'input': {'$ifNull': ['$pillars', []]},
                                            'as': 'pillar',
                                            'in': {'k': '$$pillar.name', 'v': '$$pillar.value'},
                                        }
                                    }
                                }
                            }
                        ),
                    ],
                ),
            ]
        )
