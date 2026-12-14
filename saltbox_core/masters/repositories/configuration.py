from typing import Any, ClassVar

from pymongo.operations import _IndexKeyHint

from saltbox_core.masters.schemas.configuration import ConfigurationRevision, OperationRecord
from saltbox_sdk.db.mongo.repository_base import BaseMongoRepository


class ConfigurationHistoryRepository(BaseMongoRepository[ConfigurationRevision]):
    class Meta:
        collection_name = 'master_configuration_history'
        collection_index_to_keys: ClassVar[dict[str, _IndexKeyHint]] = {
            'controller_revision_unique': [('controller_id', 1), ('revision', -1)],
        }
        collection_index_options: ClassVar[dict[str, dict[str, Any]]] = {
            'controller_revision_unique': {'unique': True},
        }


class ConfigurationOperationRepository(BaseMongoRepository[OperationRecord]):
    class Meta:
        collection_name = 'master_configuration_operations'
        collection_index_to_keys: ClassVar[dict[str, _IndexKeyHint]] = {
            'controller_operation_unique': [('controller_id', 1), ('operation_id', 1)],
        }
        collection_index_options: ClassVar[dict[str, dict[str, Any]]] = {
            'controller_operation_unique': {'unique': True},
        }
