from abc import ABC, abstractmethod
from collections import defaultdict
from datetime import datetime, timedelta
from typing import Any

from saltbox_core.config import SETTINGS, logger
from saltbox_core.jobs.schemas.job_return_schemas import JobReturnStatus, JobReturnTgtOnlySchema
from saltbox_core.jobs.schemas.job_schemas import JobCreateSchema, JobStatus, JobWithJidAndSaltMasterOnlySchema
from saltbox_core.jobs.services.job_return_service import JobReturnService
from saltbox_core.masters.services.master_service import MasterService
from saltbox_core.tasks.schemas.base.base_task import BaseTaskForLifespanModel
from saltbox_core.tasks.schemas.base.minion import BaseMinionStatusCode, TaskMinionTgtOnlySchema
from saltbox_core.tasks.schemas.base.status import TaskStopReason
from saltbox_core.tasks.services.base.base_task import BaseTaskService
from saltbox_core.tasks.services.base.minion import BaseMinionService
from saltbox_core.utilities.jid import JID
from saltbox_sdk.db.schemas_base import Source
from saltbox_sdk.utilities.helpers import utc_now


class BaseTaskLifespanService[
    ServiceT: BaseTaskService,
    MinionsT: BaseMinionService,
    LifeModelT: BaseTaskForLifespanModel,
](ABC):
    def __init__(
        self,
        service: ServiceT,
        minions: MinionsT,
        other_minions: BaseMinionService,
        master_service: MasterService,
        job_return_service: JobReturnService,
    ) -> None:
        self.service = service
        self.minions = minions
        self.other_minions = other_minions
        self.master_service = master_service
        self.job_return_service = job_return_service

    async def process(self, obj: LifeModelT) -> None:
        codes = self.service.status_code_type
        if obj.status.type not in codes.get_active_codes():
            return

        if obj.status.type == codes.stopping:
            await self._handle_stopping(obj)
            return

        if obj.ttl_task is not None and obj.last_started_dt is not None:
            if utc_now() >= obj.last_started_dt + timedelta(seconds=obj.ttl_task):
                await self.service.stop(query=obj.id, reason=TaskStopReason.timeout)
                return

        await self._process_active(obj)

    @abstractmethod
    async def _process_active(self, obj: LifeModelT) -> None: ...

    @staticmethod
    def _active_since() -> datetime:
        return utc_now() - timedelta(seconds=SETTINGS.tasks_minion_active_period)

    @staticmethod
    def _sync_interval() -> timedelta:
        return timedelta(seconds=SETTINGS.tasks_sync_interval)

    async def sync_jobs(self, obj: LifeModelT) -> None:
        logger.debug('Syncing jobs for %s %s', self.service.object_channel, obj.id)

        task_jobs = await self.service.job_service.get_list(
            query={
                'source.type': self.service.object_channel,
                'source.id': str(obj.id),
                'status': JobStatus.running,
            },
            limit=0,
            skip=0,
            projection_model=JobWithJidAndSaltMasterOnlySchema,
        )

        for task_job in task_jobs:
            await self.service.job_service.update_status(
                jid=JID(task_job.jid), salt_master=task_job.salt_master, notify=True
            )

    async def check_unactive_minions(self, obj: LifeModelT, master: str, batch_size: int) -> None:
        codes = self.minions.status_code_type
        minions = await self.minions.get_list(
            query={
                'obj_id': obj.id,
                'master': master,
                'status': codes.pending,
                'last_activity': {'$lt': self._active_since()},
                '$and': [
                    {
                        '$or': [
                            {'last_check_unactive_dt': None},
                            {'last_check_unactive_dt': {'$lt': utc_now() - self._sync_interval() * 2}},
                        ],
                    },
                    {
                        '$or': [
                            {'check_unactive_last_job_dt': None},
                            {'check_unactive_last_job_dt': {'$lt': utc_now() - self._sync_interval()}},
                        ]
                    },
                ],
            },
            limit=batch_size * 3,
            skip=0,
            projection_model=TaskMinionTgtOnlySchema,
        )

        if minions:
            await self.minions.bulk_update(
                query={'_id': {'$in': [minion.id for minion in minions]}},
                data={'check_unactive_last_job_dt': utc_now()},
            )

            await self.service.job_service.create(
                data=JobCreateSchema.model_validate(
                    {
                        'tgt': [minion.minion_id for minion in minions],
                        'tgt_type': 'list',
                        'salt_master': master,
                        'fun': 'test.ping',
                        'ttl': SETTINGS.tasks_minion_ping_ttl,
                        'source': Source(type=f'{self.service.object_channel}_system', id=str(obj.id)),
                        'user': obj.user,
                    },
                ),
                validate_data=False,
            )

    async def get_busy_minions_by_tgt(self, obj: LifeModelT, tgt: dict[str, list[str]]) -> set[tuple[str, str]]:
        busy: set[tuple[str, str]] = set()
        for master, minion_ids in tgt.items():
            if obj.fun == 'state.apply':
                returns = await self.job_return_service.get_list(
                    query={
                        'fun': 'state.apply',
                        'status': JobReturnStatus.waiting,
                        'salt_master': master,
                        'minion_id': {'$in': minion_ids},
                    },
                    projection_model=JobReturnTgtOnlySchema,
                )
                busy.update((item.salt_master, item.minion_id) for item in returns)

            for minions in (self.minions, self.other_minions):
                query: dict[str, Any] = {
                    'master': master,
                    'minion_id': {'$in': minion_ids},
                    'status': minions.status_code_type.in_work,
                }
                if minions is self.minions:
                    query['obj_id'] = {'$ne': obj.id}
                occupied = await minions.get_list(query=query, projection_model=TaskMinionTgtOnlySchema)
                busy.update((item.master, item.minion_id) for item in occupied)
        return busy

    async def _check_busy_minions(self, obj: LifeModelT) -> None:
        codes = self.minions.status_code_type
        for current, new in ((codes.pending, codes.busy), (codes.busy, codes.pending)):
            candidates = await self.minions.get_list(
                query={'obj_id': obj.id, 'status': current}, projection_model=TaskMinionTgtOnlySchema
            )
            if not candidates:
                continue

            targets: dict[str, list[str]] = defaultdict(list)
            for candidate in candidates:
                targets[candidate.master].append(candidate.minion_id)
            busy = await self.get_busy_minions_by_tgt(obj, targets)
            ids = [
                candidate.id
                for candidate in candidates
                if ((candidate.master, candidate.minion_id) in busy) == (new == codes.busy)
            ]
            if ids:
                await self.minions.bulk_update(
                    query={'_id': {'$in': ids}, 'status': current},
                    data={'status': new},
                )

    async def create_job(self, obj: LifeModelT, master: str, batch_size: int) -> int:
        codes = self.minions.status_code_type
        minions = await self.minions.get_list(
            query={
                'obj_id': obj.id,
                'master': master,
                'status': codes.pending,
                '$or': [
                    {'start_last_dt': None},
                    {'start_last_dt': {'$lte': utc_now() - timedelta(seconds=obj.retry_delay)}},
                ],
                'last_activity': {'$gte': self._active_since()},
            },
            skip=0,
            limit=batch_size,
            projection_model=TaskMinionTgtOnlySchema,
        )

        if not minions:
            return 0

        taken_minion_ids = set(
            await self.minions.bulk_update(
                query={'_id': {'$in': [minion.id for minion in minions]}, 'status': codes.pending},
                data={
                    'status': codes.in_work,
                    'start_last_dt': utc_now(),
                },
            )
        )
        taken_minions = [minion for minion in minions if minion.id in taken_minion_ids]

        if not taken_minions:
            return 0

        ttl: int | None = obj.ttl_jobs

        if ttl is None and obj.task_template and obj.task_template.defaults:
            ttl = obj.task_template.defaults.ttl

        try:
            await self.service.job_service.create(
                data=JobCreateSchema.model_validate(
                    {
                        'tgt': [minion.minion_id for minion in taken_minions],
                        'tgt_type': 'list',
                        'salt_master': master,
                        'fun': obj.fun,
                        'arg': obj.arg,
                        'kwarg': obj.kwarg,
                        'ttl': ttl,
                        'source': Source(type=self.service.object_channel, id=str(obj.id)),
                        'user': obj.user,
                        'template_id': obj.task_template_id,
                    }
                ),
                validate_data=False,
                extra_pillarenv=[f'{self.service.pillar_tgt_type}:{obj.id}'],
            )
        except Exception:
            await self.minions.bulk_update(
                query={'_id': {'$in': list(taken_minion_ids)}, 'status': codes.in_work},
                data={'status': codes.pending},
            )
            raise

        return len(taken_minions)

    async def _dispatch_jobs(self, obj: LifeModelT, unfinished_statuses: tuple[BaseMinionStatusCode, ...]) -> bool:
        """Dispatch available jobs and return whether all work for the object has finished."""
        await self._check_busy_minions(obj)
        total_active = 0
        for master in await self.master_service.get_accepted_list():
            active = await self.service.job_service.count(
                query={
                    'source.type': self.service.object_channel,
                    'source.id': str(obj.id),
                    'salt_master': master.master_id,
                    'status': {'$in': [JobStatus.starting, JobStatus.running]},
                }
            )
            while active < obj.max_jobs_count_at_same_time:
                taken = await self.create_job(obj, master.master_id, obj.batch_size)
                if taken:
                    active += 1
                if not taken or taken < obj.batch_size:
                    await self.check_unactive_minions(obj, master.master_id, obj.batch_size)
                    break
            total_active += active

        if not total_active and not await self.minions.exists(
            query={'obj_id': obj.id, 'status': {'$in': unfinished_statuses}}
        ):
            return True

        if utc_now() - obj.modified > self._sync_interval():
            await self.sync_jobs(obj)
        return False

    async def _handle_stopping(self, obj: LifeModelT) -> None:
        if await self.service.job_service.exists(
            query={
                'source.type': self.service.object_channel,
                'source.id': str(obj.id),
                'status': {'$nin': [JobStatus.finished, JobStatus.launch_error]},
            }
        ):
            if utc_now() - obj.modified > self._sync_interval():
                await self.sync_jobs(obj)
            return

        await self.service.update(
            query=obj.id, data={'status': self.service.status_code_type.stopped, 'status_data': obj.status.data}
        )
