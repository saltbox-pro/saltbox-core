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
from saltbox_core.tasks.schemas.base.minion import (
    BaseMinionStatusCode,
    TaskMinionForBusyCheckSchema,
    TaskMinionTgtOnlySchema,
)
from saltbox_core.tasks.schemas.base.status import TaskStopReason
from saltbox_core.tasks.services.base.base_task import BaseTaskService
from saltbox_core.tasks.services.base.minion import BaseMinionService
from saltbox_core.utilities.jid import JID
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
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
        minion_service: MinionsT,
        other_minion_service: BaseMinionService,
        master_service: MasterService,
        job_return_service: JobReturnService,
    ) -> None:
        self.service = service
        self.minion_service = minion_service
        self.other_minion_service = other_minion_service
        self.master_service = master_service
        self.job_return_service = job_return_service

    async def process(self, obj: LifeModelT) -> None:
        codes = self.service.status_code_type
        if obj.status.type not in codes.get_active_codes():
            return

        if obj.status.type == codes.stopping:
            await self._handle_stopping(obj)
            return

        if self.is_expired(obj):
            await self.service.stop(query=obj.id, reason=TaskStopReason.timeout)
            return

        await self._process_active(obj)

    @staticmethod
    def is_expired(obj: LifeModelT) -> bool:
        return (
            obj.ttl_task is not None
            and obj.last_started_dt is not None
            and utc_now() >= obj.last_started_dt + timedelta(seconds=obj.ttl_task)
        )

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

    async def _is_running(self, obj: LifeModelT) -> bool:
        statuses = await self.service.get_task_statuses([obj.id])
        return statuses.get(obj.id) == self.service.status_code_type.running

    async def check_unactive_minions(
        self, obj: LifeModelT, master: str, batch_size: int, ready_minion_ids: set[PyObjectId]
    ) -> bool:
        """Return False when dispatch must stop for all remaining masters."""
        if not ready_minion_ids:
            return True
        codes = self.minion_service.status_code_type
        minions = await self.minion_service.get_list(
            query={
                'obj_id': obj.id,
                'master': master,
                '_id': {'$in': list(ready_minion_ids)},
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
            if not await self._is_running(obj):
                return False
            await self.minion_service.bulk_update(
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

        return True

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

            for minion_service in (self.minion_service, self.other_minion_service):
                query: dict[str, Any] = {
                    'master': master,
                    'minion_id': {'$in': minion_ids},
                    'status': minion_service.status_code_type.in_work,
                }
                if minion_service is self.minion_service:
                    query['obj_id'] = {'$ne': obj.id}
                occupied = await minion_service.get_list(query=query, projection_model=TaskMinionTgtOnlySchema)
                busy.update((item.master, item.minion_id) for item in occupied)
        return busy

    async def _check_busy_minions(self, obj: LifeModelT, allowed_minion_ids: set[PyObjectId] | None) -> set[PyObjectId]:
        codes = self.minion_service.status_code_type
        query: dict[str, Any] = {'obj_id': obj.id, 'status': {'$in': [codes.pending, codes.busy]}}
        if allowed_minion_ids is not None:
            if not allowed_minion_ids:
                return set()
            query['_id'] = {'$in': list(allowed_minion_ids)}

        candidates = await self.minion_service.get_list(query=query, projection_model=TaskMinionForBusyCheckSchema)
        targets: dict[str, list[str]] = defaultdict(list)

        for candidate in candidates:
            targets[candidate.master].append(candidate.minion_id)

        busy = await self.get_busy_minions_by_tgt(obj, targets)
        ready_minion_ids: set[PyObjectId] = set()
        busy_ids = []
        released_ids = []

        for candidate in candidates:
            if (candidate.master, candidate.minion_id) in busy:
                if candidate.status == codes.pending:
                    busy_ids.append(candidate.id)
            elif candidate.status == codes.busy:
                released_ids.append(candidate.id)
            else:
                ready_minion_ids.add(candidate.id)

        if busy_ids:
            await self.minion_service.bulk_update(
                query={'_id': {'$in': busy_ids}, 'status': codes.pending}, data={'status': codes.busy}
            )
        if released_ids:
            released = await self.minion_service.bulk_update(
                query={'_id': {'$in': released_ids}, 'status': codes.busy}, data={'status': codes.pending}
            )
            ready_minion_ids.update(released)
        return ready_minion_ids

    async def create_job(
        self, obj: LifeModelT, master: str, batch_size: int, ready_minion_ids: set[PyObjectId]
    ) -> int | None:
        """Return the batch size, or None if the owner is no longer running."""
        if not ready_minion_ids:
            return 0
        codes = self.minion_service.status_code_type
        minions = await self.minion_service.get_list(
            query={
                'obj_id': obj.id,
                'master': master,
                '_id': {'$in': list(ready_minion_ids)},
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

        if not await self._is_running(obj):
            return None

        taken_minion_ids = set(
            await self.minion_service.bulk_update(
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
            await self.minion_service.bulk_update(
                query={'_id': {'$in': list(taken_minion_ids)}, 'status': codes.in_work},
                data={'status': codes.pending},
            )
            raise

        # A zero-delay retry must pass the checks again, even between batches.
        ready_minion_ids.difference_update(taken_minion_ids)
        return len(taken_minions)

    async def _dispatch_jobs(
        self,
        obj: LifeModelT,
        unfinished_statuses: tuple[BaseMinionStatusCode, ...],
        *,
        allowed_minion_ids: set[PyObjectId] | None = None,
    ) -> bool:
        """Dispatch available jobs and return whether all work for the object has finished."""
        ready_minion_ids = await self._check_busy_minions(obj, allowed_minion_ids)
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
                taken = await self.create_job(obj, master.master_id, obj.batch_size, ready_minion_ids)
                if taken is None:
                    return False
                if taken:
                    active += 1
                if not taken or taken < obj.batch_size:
                    if not await self.check_unactive_minions(obj, master.master_id, obj.batch_size, ready_minion_ids):
                        return False
                    break
            total_active += active

        if not total_active and not await self.minion_service.exists(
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
            query=obj.id,
            expected_status=obj.status.type,
            data={'status': self.service.status_code_type.stopped, 'status_data': obj.status.data},
        )
