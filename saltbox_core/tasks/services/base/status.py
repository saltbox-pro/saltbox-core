from saltbox_core.tasks.repositories.base.status import BaseTaskStatusRepository
from saltbox_core.tasks.schemas.base.status import (
    BaseTaskStatusCode,
    BaseTaskStatusCreateSchema,
    BaseTaskStatusModel,
    BaseTaskStatusUpdateSchema,
)
from saltbox_sdk.serivces.mongo_base_service import MongoBaseService


class BaseTaskStatusService[
    RepositoryT: BaseTaskStatusRepository,
    ModelT: BaseTaskStatusModel,
    CreateSchemaT: BaseTaskStatusCreateSchema,
](MongoBaseService[RepositoryT, ModelT, CreateSchemaT, BaseTaskStatusUpdateSchema]):
    @property
    def status_code_type(self) -> type[BaseTaskStatusCode]:
        return self.repo.status_code_type
