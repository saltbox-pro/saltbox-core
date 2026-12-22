import asyncio
from datetime import datetime

from redis import asyncio as aioredis

from saltbox_core.config import logger
from saltbox_core.jobs.repositories.job_repository import get_job_repository
from saltbox_core.jobs.repositories.job_return_repository import get_job_return_repository
from saltbox_core.jobs.schemas.job_return_schemas import JobReturnForJobWatcherSchema, JobReturnStatus
from saltbox_core.jobs.schemas.job_schemas import JobSimpleWithSourceSchema, JobStatus
from saltbox_core.jobs.services.job_return_service import get_job_return_service
from saltbox_core.jobs.services.job_services import get_job_service
from saltbox_core.masters.repositories.master_repository import get_master_repository
from saltbox_core.masters.services.master_service import get_master_service
from saltbox_core.minion_collections.repositories.collection import get_collection_repository
from saltbox_core.minion_collections.services.collection import get_collection_service
from saltbox_core.monitoring.services.presence import build_presence_service
from saltbox_core.pillars.repository import get_pillar_repository
from saltbox_core.task_templates.repositories.template import get_task_template_repository
from saltbox_core.task_templates.services.template import get_task_tpl_service
from saltbox_core.tasks.repositories.policy.minion import get_policy_minion_repository
from saltbox_core.tasks.repositories.policy.policy import get_policy_repository
from saltbox_core.tasks.repositories.task.minion import get_task_minion_repository
from saltbox_core.tasks.repositories.task.task import get_task_repository
from saltbox_core.tasks.services.policy.minion import get_policy_minion_service
from saltbox_core.tasks.services.task.minion import get_task_minion_service
from saltbox_core.tasks.tiq_tasks import process_task_job_error
from saltbox_core.tkq import shutdown_broker, startup_broker
from saltbox_core.utilities.shutdown import run_until_sigterm
from saltbox_sdk.config.redis_config import REDIS_SETTINGS
from saltbox_sdk.db.mongo.config import get_mongo_db, reset_mongo_client
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.exceptions import MultipleObjectsFoundException, ObjectNotFoundException
from saltbox_sdk.utilities.helpers import utc_now


class JobsWatcher:
    def __init__(self, redis: aioredis.Redis) -> None:
        db = get_mongo_db()

        task_template_service = get_task_tpl_service(get_task_template_repository(db), get_pillar_repository(db))
        collection_service = get_collection_service(get_collection_repository(db), redis)
        self.task_minion_service = get_task_minion_service(
            get_task_minion_repository(db), redis, get_task_repository(db)
        )
        self.policy_minion_service = get_policy_minion_service(
            get_policy_minion_repository(db), redis, get_policy_repository(db), collection_service
        )

        master_repository = get_master_repository(db)
        presence = build_presence_service(db, master_repository)
        self.job_return_service = get_job_return_service(rdb=redis, repo=get_job_return_repository(db, redis))
        self.job_service = get_job_service(
            rdb=redis,
            job_repository=get_job_repository(db),
            job_return_service=self.job_return_service,
            task_template_service=task_template_service,
            master_service=get_master_service(master_repository, presence),
        )

    async def timeout_job_return(self, job_return: JobReturnForJobWatcherSchema) -> None:
        try:
            await self.job_return_service.update(
                query={'_id': job_return.id, 'status': JobReturnStatus.waiting},
                data={'status': JobReturnStatus.timeout},
            )
        except ObjectNotFoundException:
            return

        logger.debug(f'Job: #{job_return.jid} for minion {job_return.minion_id} is timeout')

        if job_return.source and job_return.source.type in ('task', 'policy') and job_return.source.id:
            minion_service = (
                self.task_minion_service if job_return.source.type == 'task' else self.policy_minion_service
            )
            try:
                await minion_service.apply_job_result(
                    PyObjectId(job_return.source.id),
                    job_return.salt_master,
                    job_return.minion_id,
                    JobReturnStatus.timeout,
                )
            except (ObjectNotFoundException, MultipleObjectsFoundException) as e:
                logger.warning(
                    f'Cannot update client of {job_return.source.type} {job_return.source.id} '
                    f'for minion {job_return.minion_id} on timeout: {e}'
                )

    async def finish_completed_jobs(self, job_ids: set[PyObjectId]) -> None:
        if not job_ids:
            return

        job_ids_to_finish = job_ids - await self.job_return_service.get_job_ids_by_return_status(
            job_ids=job_ids, status=JobReturnStatus.waiting
        )

        if not job_ids_to_finish:
            return

        await self.job_service.bulk_update(
            query={'_id': {'$in': list(job_ids_to_finish)}, 'status': JobStatus.running},
            data={'status': JobStatus.finished},
        )

    async def process_expired_jobs(self, now: datetime) -> None:
        jobs = await self.job_service.get_list(
            query={'status': {'$in': [JobStatus.starting, JobStatus.running]}, 'waiting_expires_at_dt': {'$lt': now}},
            projection_model=JobSimpleWithSourceSchema,
        )

        starting_jobs = []
        running_jobs = []
        for job in jobs:
            if job.status == JobStatus.starting:
                starting_jobs.append(job)
            elif job.status == JobStatus.running:
                running_jobs.append(job)

        await self._process_expired_starting_jobs(starting_jobs)
        await self._process_expired_running_jobs(running_jobs)

    async def _process_expired_running_jobs(self, jobs: list[JobSimpleWithSourceSchema]) -> None:
        job_ids: set[PyObjectId] = set()

        for job in jobs:
            job_returns = await self.job_return_service.get_list(
                query={'job_id': job.id, 'status': JobReturnStatus.waiting, 'ttl': None},
                projection_model=JobReturnForJobWatcherSchema,
            )

            for job_return in job_returns:
                await self.timeout_job_return(job_return)

            job_ids.add(job.id)

        await self.finish_completed_jobs(job_ids)

    async def _process_expired_starting_jobs(self, jobs: list[JobSimpleWithSourceSchema]) -> None:
        job_ids = []
        for job in jobs:
            if await self._remove_from_create_queue(job):
                job_ids.append(job.id)

        if not job_ids:
            return

        expired_ids = set(
            await self.job_service.bulk_update(
                query={'_id': {'$in': job_ids}, 'status': JobStatus.starting},
                data={'status': JobStatus.launch_error, 'launch_error_type': 'expired'},
            )
        )

        for job in jobs:
            if job.id not in expired_ids:
                continue

            logger.debug(f'Job: #{job.jid} on master {job.salt_master} expired before start')

            if job.source.type in ('task', 'task_system', 'policy', 'policy_system'):
                await process_task_job_error.kiq(jid=job.jid, salt_master=job.salt_master)  # type: ignore

    async def _remove_from_create_queue(self, job: JobSimpleWithSourceSchema) -> bool:
        # TODO: remove the job from the Redis queue of jobs to create, until then the master can still start it
        return True

    async def process_expired_job_returns(self, now: datetime) -> None:
        job_returns = await self.job_return_service.get_list(
            query={
                'status': JobReturnStatus.waiting,
                'ttl': {'$ne': None},
                'waiting_expires_at_dt': {'$lt': now},
            },
            projection_model=JobReturnForJobWatcherSchema,
        )

        job_ids: set[PyObjectId] = set()

        for job_return in job_returns:
            await self.timeout_job_return(job_return)
            job_ids.add(job_return.job_id)

        await self.finish_completed_jobs(job_ids)

    async def process(self) -> None:
        logger.info('Processing jobs...')

        while True:
            now = utc_now()

            await self.process_expired_jobs(now)
            await self.process_expired_job_returns(now)

            await asyncio.sleep(1)


async def async_main() -> None:
    logger.info('Starting jobs watcher')
    redis = await aioredis.from_url(REDIS_SETTINGS.redis_url, **REDIS_SETTINGS.redis_connection_kwargs)
    watcher = JobsWatcher(redis=redis)

    await startup_broker()
    try:
        await watcher.process()
    finally:
        await shutdown_broker()
        await reset_mongo_client()

        logger.info('Jobs watcher finished')


def main() -> None:
    run_until_sigterm(async_main)


if __name__ == '__main__':
    main()
