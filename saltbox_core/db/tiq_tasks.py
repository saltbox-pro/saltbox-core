from typing import Annotated, ClassVar

from taskiq import TaskiqDepends

from saltbox_core.pillars.repository import get_pillar_repository
from saltbox_core.tkq import broker, queue_notify
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.serivces.mongo_base_with_notify_service import MongoBaseWithNotifyService
from saltbox_sdk.utilities.taskiq_lock import UniqueTaskLock
from saltbox_sdk.utilities.taskiq_rabbit import get_unique_task_lock


class _NotifyServicesStoreSingleton:
    instance: ClassVar['_NotifyServicesStoreSingleton | None'] = None
    services: dict[str, MongoBaseWithNotifyService]

    def __new__(cls) -> '_NotifyServicesStoreSingleton':
        if cls.instance is None:
            cls.instance = super().__new__(cls)
            cls.instance.services = cls.__get_services()

        return cls.instance

    @classmethod
    def __get_services(cls) -> dict[str, MongoBaseWithNotifyService]:
        from saltbox_core.jobs.repositories.job_repository import JobRepository
        from saltbox_core.jobs.repositories.job_return_repository import JobReturnRepository
        from saltbox_core.jobs.services.job_return_service import JobReturnService
        from saltbox_core.jobs.services.job_services import JobService
        from saltbox_core.masters.repositories.master_repository import MasterRepository
        from saltbox_core.masters.services.master_service import get_master_service
        from saltbox_core.minion_collections.repositories.collection import CollectionRepository
        from saltbox_core.minion_collections.repositories.extra_data import ExtraDataRepository
        from saltbox_core.minion_collections.repositories.extra_data_category import ExtraDataCategoryRepository
        from saltbox_core.minion_collections.repositories.minion import MinionRepository
        from saltbox_core.minion_collections.services.collection import CollectionService
        from saltbox_core.minion_collections.services.minion import get_minion_service
        from saltbox_core.task_templates.repositories.template import TaskTemplateRepository
        from saltbox_core.task_templates.services.template import TaskTemplateService
        from saltbox_core.tasks.repositories.policy.minion import PolicyMinionRepository
        from saltbox_core.tasks.repositories.policy.policy import PolicyRepository
        from saltbox_core.tasks.repositories.policy.status import PolicyStatusRepository
        from saltbox_core.tasks.repositories.task.minion import TaskMinionRepository
        from saltbox_core.tasks.repositories.task.status import TaskStatusRepository
        from saltbox_core.tasks.repositories.task.task import TaskRepository
        from saltbox_core.tasks.services.policy.minion import PolicyMinionService
        from saltbox_core.tasks.services.policy.policy import PolicyService
        from saltbox_core.tasks.services.policy.status import PolicyStatusService
        from saltbox_core.tasks.services.task.minion import TaskMinionService
        from saltbox_core.tasks.services.task.status import TaskStatusService
        from saltbox_core.tasks.services.task.task import TaskService
        from saltbox_sdk.db.mongo.config import get_mongo_db
        from saltbox_sdk.db.redis.config import get_redis_now

        rdb = get_redis_now()
        mongo_db = get_mongo_db()

        master_repository = MasterRepository(database=mongo_db)
        master_service = get_master_service(repo=master_repository)
        job_return_repository = JobReturnRepository(database=mongo_db, rdb=rdb)
        job_return_service = JobReturnService(repo=job_return_repository, rdb=rdb)
        job_repository = JobRepository(database=mongo_db)

        collection_repository = CollectionRepository(database=mongo_db)
        collection_service = CollectionService(repo=collection_repository)
        extra_data_category_repository = ExtraDataCategoryRepository(database=mongo_db)
        extra_data_repository = ExtraDataRepository(
            database=mongo_db, extra_data_category_repository=extra_data_category_repository
        )
        minion_repository = MinionRepository(
            database=mongo_db,
            extra_data_repository=extra_data_repository,
            collection_repository=collection_repository,
        )
        minion_service = get_minion_service(repo=minion_repository)

        task_status_repository = TaskStatusRepository(database=mongo_db)
        task_status_service = TaskStatusService(repo=task_status_repository)
        task_template_repository = TaskTemplateRepository(database=mongo_db)
        pillar_repository = get_pillar_repository(db=mongo_db)
        task_template_service = TaskTemplateService(repo=task_template_repository, pillar_repo=pillar_repository)
        task_minion_repository = TaskMinionRepository(database=mongo_db)
        task_repository = TaskRepository(database=mongo_db)
        task_minion_service = TaskMinionService(task_minion_repository, rdb, task_repository)
        policy_repository = PolicyRepository(database=mongo_db)
        policy_minion_service = PolicyMinionService(
            PolicyMinionRepository(mongo_db), rdb, policy_repository, collection_repository
        )
        job_service = JobService(
            rdb=rdb,
            job_repository=job_repository,
            task_template_service=task_template_service,
            job_return_service=job_return_service,
            master_service=master_service,
        )
        task_service = TaskService(
            repo=task_repository,
            rdb=rdb,
            task_status_service=task_status_service,
            task_template_service=task_template_service,
            task_minion_service=task_minion_service,
            collections_service=collection_service,
            minion_service=minion_service,
            job_service=job_service,
        )

        policy_service = PolicyService(
            repo=policy_repository,
            rdb=rdb,
            task_status_service=PolicyStatusService(PolicyStatusRepository(mongo_db)),
            task_template_service=task_template_service,
            task_minion_service=policy_minion_service,
            collections_service=collection_service,
            minion_service=minion_service,
            job_service=job_service,
        )
        return {
            'job_return_service': job_return_service,
            'job_service': job_service,
            'task_service': task_service,
            'task_minion_service': task_minion_service,
            'policy_service': policy_service,
            'policy_minion_service': policy_minion_service,
        }


@broker.task(
    queue_name=queue_notify.name,
    unique_kwargs=['service_name', 'document_id', 'action'],
    unique_lock_timeout=120,
)
async def send_notify_by_mongo_service(
    service_name: str,
    document_id: str,
    action: str,
    unique_lock: Annotated[UniqueTaskLock, TaskiqDepends(get_unique_task_lock)],
) -> None:
    did = PyObjectId(document_id)

    service = _NotifyServicesStoreSingleton().services.get(service_name)

    if service is None:
        msg = f'Service {service_name} not found'
        raise RuntimeError(msg)

    await unique_lock.release_enqueue_lock()
    if action == 'delete':
        await service.run_delete_notify(obj_id=did)
    else:
        await service.run_notify(obj_id=did, action=action)
