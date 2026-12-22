import asyncio
from datetime import timedelta
from typing import Any

from redis.asyncio import Redis

from saltbox_core.config import SETTINGS, logger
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
from saltbox_core.pillars.repository import get_pillar_repository
from saltbox_core.task_templates.repositories.template import get_task_template_repository
from saltbox_core.task_templates.services.template import get_task_tpl_service
from saltbox_core.tasks.repositories.policy.minion import get_policy_minion_repository
from saltbox_core.tasks.repositories.policy.policy import get_policy_repository
from saltbox_core.tasks.repositories.policy.status import get_policy_status_repository
from saltbox_core.tasks.repositories.task.minion import get_task_minion_repository
from saltbox_core.tasks.repositories.task.status import get_task_status_repository
from saltbox_core.tasks.repositories.task.task import get_task_repository
from saltbox_core.tasks.schemas.base.base_task import TaskForStatusUpdateSchema
from saltbox_core.tasks.schemas.base.minion import TaskMinionLockedSchema
from saltbox_core.tasks.schemas.policy.policy import PolicyForLifespanModel
from saltbox_core.tasks.schemas.task.task import TaskForLifespanModel
from saltbox_core.tasks.services.base.base_task import BaseTaskService
from saltbox_core.tasks.services.policy.lifespan import PolicyLifespanService
from saltbox_core.tasks.services.policy.minion import get_policy_minion_service
from saltbox_core.tasks.services.policy.policy import get_policy_service
from saltbox_core.tasks.services.policy.status import get_policy_status_service
from saltbox_core.tasks.services.task.lifespan import TaskLifespanService
from saltbox_core.tasks.services.task.minion import get_task_minion_service
from saltbox_core.tasks.services.task.status import get_task_status_service
from saltbox_core.tasks.services.task.task import get_task_service
from saltbox_core.tkq import shutdown_broker, startup_broker
from saltbox_core.utilities.shutdown import run_until_sigterm
from saltbox_sdk.db.mongo.config import get_mongo_db, reset_mongo_client
from saltbox_sdk.db.redis.config import get_redis_now
from saltbox_sdk.exceptions import ObjectNotFoundException, ObjectUpdateException
from saltbox_sdk.utilities.helpers import utc_now


class TasksWatcher:
    def __init__(self, rdb: Redis) -> None:
        db = get_mongo_db()
        collection_repository = get_collection_repository(db)
        collection_service = get_collection_service(collection_repository, rdb)
        extra_data_repository = get_extra_data_repository(db, get_extra_data_category_repository(db))
        master_repository = get_master_repository(db)
        presence = build_presence_service(db, master_repository)
        minion_repository = get_minion_repository(db, extra_data_repository, collection_repository)
        minion_service = get_minion_service(minion_repository, presence)
        task_template_service = get_task_tpl_service(get_task_template_repository(db), get_pillar_repository(db))
        master_service = get_master_service(master_repository, presence)
        job_return_service = get_job_return_service(rdb=rdb, repo=get_job_return_repository(db, rdb))
        job_service = get_job_service(
            rdb=rdb,
            job_repository=get_job_repository(db),
            task_template_service=task_template_service,
            job_return_service=job_return_service,
            master_service=master_service,
        )

        task_repository = get_task_repository(db)
        task_minion_service = get_task_minion_service(get_task_minion_repository(db), rdb, task_repository)
        self.task_service = get_task_service(
            task_repository=task_repository,
            rdb=rdb,
            task_status_service=get_task_status_service(get_task_status_repository(db)),
            task_template_service=task_template_service,
            task_minion_service=task_minion_service,
            collections_service=collection_service,
            minion_service=minion_service,
            job_service=job_service,
        )
        policy_repository = get_policy_repository(db)
        policy_minion_service = get_policy_minion_service(
            get_policy_minion_repository(db), rdb, policy_repository, collection_service
        )
        self.policy_service = get_policy_service(
            policy_repository=policy_repository,
            rdb=rdb,
            task_status_service=get_policy_status_service(get_policy_status_repository(db)),
            task_template_service=task_template_service,
            task_minion_service=policy_minion_service,
            collections_service=collection_service,
            minion_service=minion_service,
            job_service=job_service,
        )
        self.task_lifespan_service = TaskLifespanService(
            service=self.task_service,
            minion_service=task_minion_service,
            other_minion_service=policy_minion_service,
            master_service=master_service,
            job_return_service=job_return_service,
        )
        self.policy_lifespan_service = PolicyLifespanService(
            service=self.policy_service,
            minion_service=policy_minion_service,
            other_minion_service=task_minion_service,
            master_service=master_service,
            job_return_service=job_return_service,
        )

    @staticmethod
    async def release_locked_minions(service: BaseTaskService) -> None:
        minion_service = service.task_minion_service
        codes = minion_service.status_code_type
        locked = await minion_service.get_list(
            query={
                'status': codes.in_work,
                'start_last_dt': {'$lt': utc_now() - timedelta(seconds=SETTINGS.tasks_locked_minion_min_age)},
                'unfinished_job_returns_count': 0,
            },
            projection_model=TaskMinionLockedSchema,
        )
        for minion in locked:
            try:
                owner = await service.get(query=minion.obj_id, projection_model=TaskForStatusUpdateSchema)
                max_retries = owner.max_retries
            except ObjectNotFoundException:
                logger.warning('Missing %s %s for locked minion %s', service.object_channel, minion.obj_id, minion.id)
                max_retries = 0

            data: dict[str, Any] = {'status': codes.pending}
            if minion.count_runs >= max_retries:
                data = {'status': codes.failed, 'finished_dt': utc_now()}

            query = {'_id': minion.id, 'status': codes.in_work}
            try:
                await minion_service.update(query=query, data=data)
            except (ObjectNotFoundException, ObjectUpdateException):
                if await minion_service.exists(query):
                    raise
                continue
            logger.warning('Releasing locked %s client %s as %s', service.object_channel, minion.id, data['status'])

    async def process_active(self) -> None:
        tasks = await self.task_service.get_list(
            query={'status.type': {'$in': self.task_service.status_code_type.get_active_codes()}},
            projection_model=TaskForLifespanModel,
        )
        policies = await self.policy_service.get_list(
            query={'status.type': {'$in': self.policy_service.status_code_type.get_active_codes()}},
            projection_model=PolicyForLifespanModel,
        )
        active: list[TaskForLifespanModel | PolicyForLifespanModel] = []
        for obj in [*tasks, *policies]:
            if isinstance(obj, (TaskForLifespanModel, PolicyForLifespanModel)):
                active.append(obj)
            else:
                logger.warning('Skipping unexpected watcher object of type %s', type(obj).__name__)
        active.sort(key=lambda obj: obj.id)

        # A later policy must see all predecessors even on a newly joined client.
        try:
            updated = await self.policy_lifespan_service.prepare(
                [obj for obj in active if isinstance(obj, PolicyForLifespanModel)]
            )
        except Exception:
            updated = set()
            logger.exception('Failed to prepare policy clients, skipping policy dispatch for this pass')
            active = [
                obj
                for obj in active
                if isinstance(obj, TaskForLifespanModel) or not self.policy_lifespan_service.needs_preparation(obj)
            ]

        for obj in active:
            if isinstance(obj, TaskForLifespanModel):
                await self.task_lifespan_service.process(obj)
            elif isinstance(obj, PolicyForLifespanModel):
                await self.policy_lifespan_service.process(obj, minions_added=obj.id in updated)

    async def process(self) -> None:
        interval = timedelta(seconds=SETTINGS.tasks_locked_minions_check_interval)
        last_check = utc_now() - interval
        while True:
            if utc_now() - last_check >= interval:
                await self.release_locked_minions(self.task_service)
                await self.release_locked_minions(self.policy_service)
                last_check = utc_now()
            await self.process_active()
            await asyncio.sleep(1)


async def async_main() -> None:
    logger.info('Starting task and policy watcher')
    await startup_broker()
    try:
        async with get_redis_now() as rdb:
            await TasksWatcher(rdb).process()
    finally:
        await shutdown_broker()
        await reset_mongo_client()
        logger.info('Task and policy watcher stopped')


def main() -> None:
    run_until_sigterm(async_main)


if __name__ == '__main__':
    main()
