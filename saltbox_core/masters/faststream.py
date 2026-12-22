from typing import Annotated

from faststream import Depends as FSDepends

from saltbox_core.masters.repositories.master_repository import MasterRepository
from saltbox_core.masters.services.master_service import MasterService, get_master_service
from saltbox_core.monitoring.services.presence import build_presence_service
from saltbox_sdk.faststream_utils.dependencies import FSMongoDependency


def fs_get_master_repository(db: FSMongoDependency) -> MasterRepository:
    return MasterRepository(db)


FSMasterRepositoryDependency = Annotated[MasterRepository, FSDepends(fs_get_master_repository)]


def fs_get_master_service(repo: FSMasterRepositoryDependency, db: FSMongoDependency) -> MasterService:
    return get_master_service(repo, build_presence_service(db, repo))


FSMasterServiceDependency = Annotated[MasterService, FSDepends(fs_get_master_service)]
