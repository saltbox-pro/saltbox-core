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
        from saltbox_core.jobs.repositories.job_repository import get_job_repository
        from saltbox_core.jobs.repositories.job_return_repository import get_job_return_repository
        from saltbox_core.jobs.services.job_return_service import get_job_return_service
        from saltbox_core.jobs.services.job_services import get_job_service
        from saltbox_core.masters.repositories.master_repository import get_master_repository
        from saltbox_core.masters.services.master_service import get_master_service
        from saltbox_core.minion_collections.repositories.collection import get_collection_repository
        from saltbox_core.minion_collections.repositories.extra_data import get_extra_data_repository
        from saltbox_core.minion_collections.repositories.extra_data_category import get_extra_data_category_repository
        from saltbox_core.minion_collections.repositories.minion import get_minion_repository
        from saltbox_core.minion_collections.services.collection import get_collection_service
        from saltbox_core.minion_collections.services.minion import get_minion_service
        from saltbox_core.monitoring.services.presence import build_presence_service
        from saltbox_core.task_templates.repositories.template import get_task_template_repository
        from saltbox_core.task_templates.services.template import get_task_tpl_service
        from saltbox_core.tasks.repositories.policy.minion import get_policy_minion_repository
        from saltbox_core.tasks.repositories.policy.policy import get_policy_repository
        from saltbox_core.tasks.repositories.policy.status import get_policy_status_repository
        from saltbox_core.tasks.repositories.task.minion import get_task_minion_repository
        from saltbox_core.tasks.repositories.task.status import get_task_status_repository
        from saltbox_core.tasks.repositories.task.task import get_task_repository
        from saltbox_core.tasks.services.policy.minion import get_policy_minion_service
        from saltbox_core.tasks.services.policy.policy import get_policy_service
        from saltbox_core.tasks.services.policy.status import get_policy_status_service
        from saltbox_core.tasks.services.task.minion import get_task_minion_service
        from saltbox_core.tasks.services.task.status import get_task_status_service
        from saltbox_core.tasks.services.task.task import get_task_service
        from saltbox_sdk.db.mongo.config import get_mongo_db
        from saltbox_sdk.db.redis.config import get_redis_now

        rdb = get_redis_now()
        mongo_db = get_mongo_db()

        master_repository = get_master_repository(db=mongo_db)
        presence = build_presence_service(mongo_db, master_repository)
        master_service = get_master_service(repo=master_repository, presence=presence)
        job_return_repository = get_job_return_repository(db=mongo_db, rdb=rdb)
        job_return_service = get_job_return_service(repo=job_return_repository, rdb=rdb)
        job_repository = get_job_repository(db=mongo_db)

        collection_repository = get_collection_repository(db=mongo_db)
        collection_service = get_collection_service(collection_repository=collection_repository, rdb=rdb)
        extra_data_category_repository = get_extra_data_category_repository(db=mongo_db)
        extra_data_repository = get_extra_data_repository(
            db=mongo_db, extra_data_category_repository=extra_data_category_repository
        )
        minion_repository = get_minion_repository(
            db=mongo_db,
            extra_data_repository=extra_data_repository,
            collection_repository=collection_repository,
        )
        minion_service = get_minion_service(repo=minion_repository, presence=presence)

        task_status_repository = get_task_status_repository(db=mongo_db)
        task_status_service = get_task_status_service(repo=task_status_repository)
        task_template_repository = get_task_template_repository(db=mongo_db)
        pillar_repository = get_pillar_repository(db=mongo_db)
        task_template_service = get_task_tpl_service(repo=task_template_repository, pillar_repo=pillar_repository)
        task_minion_repository = get_task_minion_repository(db=mongo_db)
        task_repository = get_task_repository(db=mongo_db)
        task_minion_service = get_task_minion_service(task_minion_repository, rdb, task_repository)
        policy_repository = get_policy_repository(db=mongo_db)
        policy_minion_service = get_policy_minion_service(
            get_policy_minion_repository(mongo_db), rdb, policy_repository, collection_service
        )
        job_service = get_job_service(
            rdb=rdb,
            job_repository=job_repository,
            task_template_service=task_template_service,
            job_return_service=job_return_service,
            master_service=master_service,
        )
        task_service = get_task_service(
            task_repository=task_repository,
            rdb=rdb,
            task_status_service=task_status_service,
            task_template_service=task_template_service,
            task_minion_service=task_minion_service,
            collections_service=collection_service,
            minion_service=minion_service,
            job_service=job_service,
        )

        policy_service = get_policy_service(
            policy_repository=policy_repository,
            rdb=rdb,
            task_status_service=get_policy_status_service(get_policy_status_repository(mongo_db)),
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
