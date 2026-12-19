import json
import re
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar

import redis.asyncio as aioredis
from faststream.rabbit import RabbitBroker

from saltbox_core.config import SETTINGS, logger
from saltbox_core.event_bus.rabbit.common_messages import InventoryPutEventBusMessage, InventoryPutForMinion
from saltbox_core.jobs.schemas.job_return_schemas import JobReturnModel, JobReturnStatus, JobReturnUpdateSchema
from saltbox_core.jobs.schemas.job_schemas import AUTO_PILLAR_REFRESH_SOURCE, JobForJobReturnSaltHandlerSchema
from saltbox_core.jobs.services.job_return_service import JobReturnService
from saltbox_core.jobs.services.job_services import JobService
from saltbox_core.minion_collections.services.minion import MinionService
from saltbox_core.salt.exceptions import StopProcessing
from saltbox_core.salt.handlers.base_handler import MessageDataType, event_time
from saltbox_core.salt.handlers.base_job_handler import BaseJobMessageHandler
from saltbox_core.tasks.tiq_tasks import process_task_job_return
from saltbox_core.utilities.jid import JID
from saltbox_core.utilities.salt import fill_salt_kwarg_from_arg
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.schemas_base import Source
from saltbox_sdk.event_bus.utils import send_message
from saltbox_sdk.exceptions import ObjectNotFoundException
from saltbox_sdk.utilities.helpers import format_iso8601_z, make_aware, utc_now


class JobReturnMessageHandler(BaseJobMessageHandler[JobForJobReturnSaltHandlerSchema]):
    """
    A message handler that handles salt job return messages
    """

    tag_patterns: ClassVar[list[re.Pattern[str]]] = [re.compile(r'salt/job/(?P<jid>\d{20})/ret/(?P<mid>.+)')]
    METRIC_EVENT = 'job_return'
    METRIC_TAG = f'metrics:{METRIC_EVENT}'
    INVENTORY_SAVED_MSG_TAG = 'inventory_saved'
    INVENTORY_STATE = 'inventory'
    PILLAR_RENDER_ERROR = 'Pillar failed to render with the following messages:'

    _STATUS_SUCCESS = 'success'
    _STATUS_PARTIAL_SUCCESS = 'partial_success'
    _STATUS_FAILED = 'failed'

    def __init__(
        self,
        redis_client: aioredis.Redis,
        minion_service: MinionService,
        job_service: JobService,
        job_return_service: JobReturnService,
        broker: RabbitBroker,
    ) -> None:
        super().__init__(
            redis_client=redis_client,
            minion_service=minion_service,
            job_service=job_service,
            job_return_service=job_return_service,
        )

        self.broker = broker

    def extract_minion_ids(self, match: re.Match, master_id: str, data: MessageDataType) -> list[str]:
        return [match.group('mid')]

    def is_should_create_minions(self, data: MessageDataType) -> bool:
        return True

    def is_should_request_grains(self, data: MessageDataType) -> bool:
        return data.get('fun') != 'grains.items'

    async def normalize_data(self, match: re.Match, master_id: str, tag: str, data: MessageDataType) -> MessageDataType:
        normalized_data = await super().normalize_data(match=match, master_id=master_id, tag=tag, data=data)

        system_user = normalized_data.pop('user', 'undefined')  # NOTE: KeyError - field `user` in 3005.1 does not exist
        minion_id = normalized_data.pop('id', match.group('mid'))
        salt_master = normalized_data.pop('master_id', master_id)

        normalized_data['fun_args'], normalized_data['fun_kwarg'] = fill_salt_kwarg_from_arg(
            normalized_data.get('fun_args'), normalized_data.get('fun_kwarg')
        )

        enriched_data = {
            **normalized_data,
            'user': system_user,  # NOTE: field `user` in 3005.1 does not exist
            'system_user': system_user,
            'minion_id': minion_id,
            'salt_master': salt_master,
        }

        if enriched_data.get('retcode', None) == 0:
            enriched_data['status'] = JobReturnStatus.success
        else:
            enriched_data['status'] = JobReturnStatus.failed

        enriched_data['stamp'] = make_aware(event_time(enriched_data.pop('_stamp', None)))

        return enriched_data

    async def get_job(self, jid: str, master_id: str, data: MessageDataType) -> JobForJobReturnSaltHandlerSchema:
        return await self.job_service.get(
            query={'jid': str(jid), 'salt_master': str(master_id)}, projection_model=JobForJobReturnSaltHandlerSchema
        )

    async def process(
        self,
        match: re.Match,
        master_id: str,
        data: MessageDataType,
        job: JobForJobReturnSaltHandlerSchema | None = None,
    ) -> None:
        if not job:
            return

        jid: str = match.group('jid')
        mid: str = match.group('mid')
        return_data = data.pop('return')

        is_new_return, job_return = await self._update_job_return(
            master_id=master_id, jid=jid, mid=mid, job=job, data=data, return_data=return_data
        )

        # TODO (@): "force=True" is temporary! Remove this after frontend changes to use WS with job-returns
        await self.job_service.update_status(jid=JID(jid), salt_master=master_id, force=True, notify=True)

        if job.source and job.source.type in ('task', 'policy') and job.source.id:
            await process_task_job_return.kiq(jid=jid, salt_master=master_id, minion_id=mid)  # type: ignore

        await self._refresh_broken_pillar(master_id=master_id, mid=mid, return_data=return_data)

        if data.get('_observed_at', True) is not None:
            try:
                await self.minion_service.process_presence(
                    master_id, [mid], stamp=data.get('_observed_at') or utc_now()
                )
            except Exception:
                # Do not replay an already processed job when only monitoring failed.
                logger.exception('Could not record presence for job %s on controller %s', jid, master_id)
            # A redelivery can differ from the first return archived for this JID.
            if (
                job_return.fun == 'grains.items'
                and data['status'] == JobReturnStatus.success
                and isinstance(return_data, dict)
                and return_data
            ):
                await self.minion_service.process_grains(master_id, mid, return_data, registered=True)

        await self._process_return(job_return=job_return, is_new_return=is_new_return)
        raise StopProcessing()

    async def _refresh_broken_pillar(self, master_id: str, mid: str, return_data: Any) -> None:
        if not isinstance(return_data, list) or not return_data or return_data[0] != self.PILLAR_RENDER_ERROR:
            return

        if await self.job_service.get_minion_ids_with_active_jobs(
            master_id=master_id, minion_ids=[mid], source=AUTO_PILLAR_REFRESH_SOURCE
        ):
            return

        await self._create_auto_job(
            master_id=master_id,
            fun='saltutil.refresh_pillar',
            tgt=mid,
            tgt_type='glob',
            source=AUTO_PILLAR_REFRESH_SOURCE,
            ttl=SETTINGS.auto_pillar_refresh_ttl,
            kwarg={'wait': True},
        )

    @classmethod
    def _inventory_state_predicate(cls, job_return: JobReturnModel) -> bool:
        if job_return.fun not in ('state.apply', 'state.sls'):
            return False

        fun_args = job_return.fun_args or []
        if cls.INVENTORY_STATE in fun_args:
            return True

        def check_kwargs(ret_kwargs: dict[str, Any]) -> bool:
            mods = ret_kwargs.get('mods')
            if mods == cls.INVENTORY_STATE or (isinstance(mods, list) and cls.INVENTORY_STATE in mods):
                return True

            return False

        # Check inventory in kwargs
        for arg in fun_args:
            if isinstance(arg, dict) and check_kwargs(arg):
                return True

        return check_kwargs(job_return.fun_kwarg or {})

    async def _process_return(self, job_return: JobReturnModel, is_new_return: bool) -> None:
        if is_new_return and job_return.source and job_return.source.type == 'migration':
            await self._send_to_migration(job_return)

        if job_return.fun == 'inventory.get':
            logger.debug('Got inventory.get return for %s', job_return.minion_id)
            await self._notify_on_inventory_fun(job_return=job_return)
        elif self._inventory_state_predicate(job_return=job_return):
            logger.debug('Got inventory state return for %s', job_return.minion_id)
            await self._notify_on_inventory_state(job_return=job_return)

    async def _save_job_return_data(
        self, master_id: str, jid: str, mid: str, return_data: Any, *, first_only: bool
    ) -> None:
        hash_name = f'master:{master_id}:job:{jid}:return-data'
        async with self.redis_client.pipeline() as pipe:
            save = pipe.hsetnx if first_only else pipe.hset
            save(name=hash_name, key=mid, value=json.dumps(return_data))
            if SETTINGS.jobs_return_data_expire_ttl is not None:
                pipe.expire(name=hash_name, time=SETTINGS.jobs_return_data_expire_ttl)
            await pipe.execute()

    async def _update_job_return_object(
        self, master_id: str, jid: str, mid: str, job: JobForJobReturnSaltHandlerSchema, data: dict
    ) -> tuple[bool, PyObjectId | None]:
        stamp = data.get('stamp')
        if job.stamp and stamp and stamp >= job.stamp:
            duration = stamp - job.stamp
        else:
            duration = max(datetime.now(UTC) - job.created, timedelta(0))

        try:
            job_return_id = await self.job_return_service.update(
                query={'jid': jid, 'salt_master': master_id, 'minion_id': mid, 'retcode': None},
                data=JobReturnUpdateSchema.model_validate(
                    {
                        'source': job.source,
                        'user': job.user,
                        'stamp_job': job.stamp,
                        'duration_ms': int(duration.total_seconds() * 1000),
                        **data,
                    }
                ),
                notify=True,
            )
            return True, job_return_id
        except ObjectNotFoundException as e:
            if await self.job_return_service.exists(
                query={'jid': jid, 'salt_master': master_id, 'minion_id': mid, 'retcode': {'$ne': None}}
            ):
                return False, None

            raise e

    async def _update_job_return(
        self, master_id: str, jid: str, mid: str, job: JobForJobReturnSaltHandlerSchema, data: dict, return_data: Any
    ) -> tuple[bool, JobReturnModel]:
        # MongoDB retains the first completed return. Keep its grains payload paired with it.
        await self._save_job_return_data(master_id, jid, mid, return_data, first_only=data.get('fun') == 'grains.items')
        is_new_return, job_return_id = await self._update_job_return_object(
            master_id=master_id, jid=jid, mid=mid, job=job, data=data
        )

        if job_return_id is None:
            job_return = await self.job_return_service.get(
                query={'jid': jid, 'salt_master': master_id, 'minion_id': mid}
            )
        else:
            job_return = await self.job_return_service.get(query=job_return_id)

        return is_new_return, job_return

    async def _send_to_migration(self, job_return: JobReturnModel) -> None:
        await self.broker.connect()
        await self.broker.publish(job_return, 'migration_job_return')

    @staticmethod
    async def _send_inventory_data(job_return: JobReturnModel, path: list[str | int]) -> None:
        if not SETTINGS.is_module_inventory_on:
            return

        message_to_inventory = InventoryPutEventBusMessage(sender='core', target='inventory', path=path)

        message_to_inventory.minions.append(
            InventoryPutForMinion(
                minion_id=job_return.minion_id,
                master_id=job_return.salt_master,
                job_return={'return': job_return.data},
            )
        )

        await send_message(message=message_to_inventory, queue='inventory_put_data')

    async def _notify_on_inventory_fun(self, job_return: JobReturnModel) -> None:
        if job_return.retcode != 0:
            logger.warning('inventory.get failed for JID=%s, minion=%s', job_return.jid, job_return.minion_id)
            return

        await self._send_inventory_data(job_return=job_return, path=['return'])

    async def _notify_on_inventory_state(self, job_return: JobReturnModel) -> None:
        if job_return.retcode != 0:
            logger.warning(
                '"state.apply inventory" get failed for JID=%s, minion=%s', job_return.jid, job_return.minion_id
            )
            return

        if not job_return.data:
            logger.warning(
                'No data found in inventory state return for JID=%s, minion=%s', job_return.jid, job_return.minion_id
            )
            return

        mod_name = None
        for mod, mod_data in job_return.data.items():
            if mod_data.get('name') == 'inventory.get':
                if mod_data['result'] is not True:
                    logger.warning(
                        'Calling inventory.get from state seems failed for JID=%s, minion=%s',
                        job_return.jid,
                        job_return.minion_id,
                    )
                    return
                mod_name = mod
                break
        else:
            logger.error(
                'Failed to find inventory.get data for JID=%s, minion=%s',
                job_return.jid,
                job_return.minion_id,
            )
            return

        await self._send_inventory_data(job_return=job_return, path=['return', mod_name, 'changes', 'ret'])

    def _extract_job_status(self, data: MessageDataType) -> str:
        if data.get(self._STATUS_SUCCESS, False):
            return self._STATUS_SUCCESS
        elif isinstance(data['return'], dict):
            stage_results = []
            for stage in data['return'].values():
                stage_results.append(stage.get('result', False))
            if all(r is False for r in stage_results):
                return self._STATUS_FAILED
            elif any(r is True for r in stage_results):
                return self._STATUS_PARTIAL_SUCCESS
        return self._STATUS_FAILED

    def _execution_metric_fields(self, source: Source, data: MessageDataType) -> MessageDataType:
        return {**super()._execution_metric_fields(source, data), 'job_status': self._extract_job_status(data)}

    async def _prepare_metrics_data(self, match: re.Match, master_id: str, tag: str, data: MessageDataType) -> dict:
        metrics_data = await super()._prepare_metrics_data(match=match, master_id=master_id, tag=tag, data=data)
        metrics_data.update(
            {
                'jid': match.group('jid'),
                'minion_id': match.group('mid'),
                'stamp': format_iso8601_z(data['stamp']),
            }
        )

        return metrics_data
