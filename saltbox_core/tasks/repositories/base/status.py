from typing import ClassVar

import pymongo
from pymongo.operations import _IndexKeyHint

from saltbox_core.tasks.schemas.base.status import BaseTaskStatusCode, BaseTaskStatusModel
from saltbox_sdk.db.mongo.repository_base import BaseMongoRepository
from saltbox_sdk.utilities.model_fields import get_field_type


class BaseTaskStatusRepository[StatusModelT: BaseTaskStatusModel](BaseMongoRepository[StatusModelT]):
    @property
    def status_code_type(self) -> type[BaseTaskStatusCode]:
        return get_field_type(self.default_model, 'type', BaseTaskStatusCode)

    class Meta(BaseMongoRepository.Meta):
        auto_now_add_fields: ClassVar[list[str]] = ['created']
        auto_now_fields: ClassVar[list[str]] = ['modified']
        collection_index_to_keys: ClassVar[dict[str, _IndexKeyHint]] = {
            'obj_id_asc': [('obj_id', pymongo.ASCENDING)],
        }
