import re
from typing import ClassVar

import pymongo
from pymongo.operations import _IndexKeyHint

from saltbox_core.jobs.schemas.job_return_schemas import JobReturnStatus
from saltbox_core.tasks.schemas.base.minion import BaseMinionModel, BaseMinionStatusCode
from saltbox_sdk.db.mongo.aggregations import (
    AddFieldsAggregationStage,
    AggregatedField,
    AggregationsStore,
    LookupAggregationStage,
    UnwindAggregationStage,
)
from saltbox_sdk.db.mongo.repository_base import BaseMongoRepository, MultilanguageFieldRepositoryMixin
from saltbox_sdk.utilities.model_fields import get_field_type


class BaseMinionRepository[MinionModelT: BaseMinionModel](
    BaseMongoRepository[MinionModelT], MultilanguageFieldRepositoryMixin
):
    @property
    def status_code_type(self) -> type[BaseMinionStatusCode]:
        return get_field_type(self.default_model, 'status', BaseMinionStatusCode)

    class Meta(BaseMongoRepository.Meta, MultilanguageFieldRepositoryMixin.Meta):
        auto_now_add_fields: ClassVar[list[str]] = ['created']
        auto_now_fields: ClassVar[list[str]] = ['modified']
        query_overrides: ClassVar[dict[re.Pattern, str]] = {
            re.compile(r'^task_template\.title$'): 'multilanguage_field_query_override',
            re.compile(r'^task_template\.description$'): 'multilanguage_field_query_override',
        }
        collection_index_to_keys: ClassVar[dict[str, _IndexKeyHint]] = {
            'obj_id_minion_inner_id_unique': [('obj_id', pymongo.ASCENDING), ('minion_inner_id', pymongo.ASCENDING)],
            'status_asc': [('status', pymongo.ASCENDING)],
        }


def build_minion_aggregations(obj_collection: str, job_source_type: str) -> AggregationsStore:
    return AggregationsStore(
        aggregations=[
            AggregatedField(
                field_name='minion',
                stages=[
                    LookupAggregationStage(
                        from_collection='minions',
                        local_field='minion_inner_id',
                        foreign_field='_id',
                        as_field='minion',
                    ),
                    UnwindAggregationStage(path='$minion'),
                ],
            ),
            AggregatedField(
                field_name='minion_id',
                stages=[AddFieldsAggregationStage(fields={'minion_id': '$minion.minion_id'})],
                parent_aggregations=['minion'],
            ),
            AggregatedField(
                field_name='master',
                stages=[AddFieldsAggregationStage(fields={'master': '$minion.master'})],
                parent_aggregations=['minion'],
            ),
            AggregatedField(
                field_name='last_activity',
                stages=[AddFieldsAggregationStage(fields={'last_activity': '$minion.last_activity'})],
                parent_aggregations=['minion'],
            ),
            AggregatedField(
                field_name='job_returns',
                stages=[
                    LookupAggregationStage(
                        from_collection='job_returns',
                        let={'minion': '$minion', 'obj_id': {'$toString': '$obj_id'}},
                        pipeline=[
                            {
                                '$match': {
                                    '$expr': {
                                        '$and': [
                                            {'$eq': ['$source.type', job_source_type]},
                                            {'$eq': ['$source.id', '$$obj_id']},
                                            {'$eq': ['$salt_master', '$$minion.master']},
                                            {'$eq': ['$minion_id', '$$minion.minion_id']},
                                        ]
                                    }
                                }
                            }
                        ],
                        as_field='job_returns',
                    )
                ],
                parent_aggregations=['minion'],
            ),
            AggregatedField(
                field_name='jobs',
                stages=[
                    AddFieldsAggregationStage(
                        fields={
                            'jobs': {
                                '$arrayToObject': {
                                    '$map': {
                                        'input': '$job_returns',
                                        'as': 'ret',
                                        'in': {'k': '$$ret.jid', 'v': '$$ret.status'},
                                    }
                                }
                            }
                        }
                    )
                ],
                parent_aggregations=['job_returns'],
            ),
            AggregatedField(
                field_name='count_runs',
                stages=[AddFieldsAggregationStage(fields={'count_runs': {'$size': '$job_returns'}})],
                parent_aggregations=['job_returns'],
            ),
            AggregatedField(
                field_name='unfinished_job_returns_count',
                stages=[
                    AddFieldsAggregationStage(
                        fields={
                            'unfinished_job_returns_count': {
                                '$size': {
                                    '$filter': {
                                        'input': '$job_returns',
                                        'as': 'job_return',
                                        'cond': {'$eq': ['$$job_return.status', JobReturnStatus.waiting]},
                                    }
                                }
                            }
                        }
                    )
                ],
                parent_aggregations=['job_returns'],
            ),
            AggregatedField(
                field_name='task',
                stages=[
                    LookupAggregationStage(
                        from_collection=obj_collection,
                        local_field='obj_id',
                        foreign_field='_id',
                        as_field='task',
                    ),
                    UnwindAggregationStage(path='$task'),
                ],
            ),
            AggregatedField(
                field_name='task_template',
                stages=[
                    LookupAggregationStage(
                        from_collection='task_templates',
                        local_field='task.task_template_id',
                        foreign_field='_id',
                        as_field='task_template',
                    ),
                    UnwindAggregationStage(path='$task_template', preserve_null_and_empty_arrays=True),
                ],
                parent_aggregations=['task'],
            ),
            AggregatedField(
                field_name='target_collection',
                stages=[
                    LookupAggregationStage(
                        from_collection='minion_collections',
                        local_field='task.target_collection_id',
                        foreign_field='_id',
                        as_field='target_collection',
                    ),
                    UnwindAggregationStage(path='$target_collection', preserve_null_and_empty_arrays=True),
                ],
                parent_aggregations=['task'],
            ),
        ]
    )
