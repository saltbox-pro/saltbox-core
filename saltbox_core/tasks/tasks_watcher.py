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
        collection_repo = get_collection_repository(db)
        collections = get_collection_service(collection_repo)
        extra_data = get_extra_data_repository(db, get_extra_data_category_repository(db))
        minion_service = get_minion_service(get_minion_repository(db, extra_data, collection_repo))
        templates = get_task_tpl_service(get_task_template_repository(db), get_pillar_repository(db))
        masters = get_master_service(get_master_repository(db))
        returns = get_job_return_service(rdb=rdb, repo=get_job_return_repository(db, rdb))
        jobs = get_job_service(
            rdb=rdb,
            job_repository=get_job_repository(db),
            task_template_service=templates,
            job_return_service=returns,
            master_service=masters,
        )

        task_repo = get_task_repository(db)
        task_minions = get_task_minion_service(get_task_minion_repository(db), rdb, task_repo)
        self.tasks = get_task_service(
            repo=task_repo,
            rdb=rdb,
            task_status_service=get_task_status_service(get_task_status_repository(db)),
            task_template_service=templates,
            task_minion_service=task_minions,
            collections_service=collections,
            minion_service=minion_service,
            job_service=jobs,
        )
        policy_repo = get_policy_repository(db)
        policy_minions = get_policy_minion_service(get_policy_minion_repository(db), rdb, policy_repo, collection_repo)
        self.policies = get_policy_service(
            repo=policy_repo,
            rdb=rdb,
            task_status_service=get_policy_status_service(get_policy_status_repository(db)),
            task_template_service=templates,
            task_minion_service=policy_minions,
            collections_service=collections,
            minion_service=minion_service,
            job_service=jobs,
        )
        self.task_lifespan = TaskLifespanService(
            service=self.tasks,
            minions=task_minions,
            other_minions=policy_minions,
            master_service=masters,
            job_return_service=returns,
        )
        self.policy_lifespan = PolicyLifespanService(
            service=self.policies,
            minions=policy_minions,
            other_minions=task_minions,
            master_service=masters,
            job_return_service=returns,
        )

    @staticmethod
    async def release_locked_minions(service: BaseTaskService) -> None:
        minions = service.task_minion_service
        codes = minions.status_code_type
        locked = await minions.get_list(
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
                await minions.update(query=query, data=data)
            except (ObjectNotFoundException, ObjectUpdateException):
                if await minions.exists(query):
                    raise
                continue
            logger.warning('Releasing locked %s client %s as %s', service.object_channel, minion.id, data['status'])

    async def process_active(self) -> None:
        tasks = await self.tasks.get_list(
            query={'status.type': {'$in': self.tasks.status_code_type.get_active_codes()}},
            projection_model=TaskForLifespanModel,
        )
        policies = await self.policies.get_list(
            query={'status.type': {'$in': self.policies.status_code_type.get_active_codes()}},
            projection_model=PolicyForLifespanModel,
        )
        active: list[TaskForLifespanModel | PolicyForLifespanModel] = [*tasks, *policies]
        active.sort(key=lambda obj: obj.id)
        for obj in active:
            if isinstance(obj, TaskForLifespanModel):
                await self.task_lifespan.process(obj)
            else:
                await self.policy_lifespan.process(obj)

    async def process(self) -> None:
        interval = timedelta(seconds=SETTINGS.tasks_locked_minions_check_interval)
        last_check = utc_now() - interval
        while True:
            if utc_now() - last_check >= interval:
                await self.release_locked_minions(self.tasks)
                await self.release_locked_minions(self.policies)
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
