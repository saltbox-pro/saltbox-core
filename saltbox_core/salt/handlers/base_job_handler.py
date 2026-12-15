import abc
import asyncio
import json
import re

import redis.asyncio as aioredis

from saltbox_core.config import logger
from saltbox_core.jobs.schemas.job_schemas import JobForSaltHandlerBaseSchema
from saltbox_core.jobs.services.job_return_service import JobReturnService
from saltbox_core.jobs.services.job_services import JobService
from saltbox_core.minion_collections.services.minion import MinionService
from saltbox_core.salt.handlers.base_handler import BaseMessageHandler, MessageDataType
from saltbox_sdk.db.schemas_base import Source


class BaseJobMessageHandler[JobModel: JobForSaltHandlerBaseSchema](BaseMessageHandler, abc.ABC):
    """
    A base message handler for new job salt message when
    """

    METRIC_TAG: str
    METRIC_EVENT: str

    def __init__(
        self,
        redis_client: aioredis.Redis,
        minion_service: MinionService,
        job_service: JobService,
        job_return_service: JobReturnService,
    ) -> None:
        super().__init__(redis_client=redis_client, minion_service=minion_service, job_service=job_service)

        self.job_return_service = job_return_service

    async def _handle(self, match: re.Match, master_id: str, tag: str, data: MessageDataType) -> None:
        normalized_data = await self.normalize_data(match=match, master_id=master_id, tag=tag, data=data)
        jid = match.group('jid')
        job = await self.get_job(jid=jid, master_id=master_id, data=normalized_data)

        process_metrics_task = None
        if normalized_data.get('stamp') is not None and self.can_process_metrics():
            process_metrics_task = asyncio.create_task(
                self.process_metrics(match, master_id, tag, normalized_data.copy(), source=job.source)
            )
        try:
            await self.process(match=match, master_id=master_id, data=normalized_data, job=job)
        finally:
            if process_metrics_task is not None:
                try:
                    await process_metrics_task
                except Exception:
                    logger.exception('Failed to publish job metrics for jid=%s on master=%s', jid, master_id)

    @abc.abstractmethod
    async def get_job(self, jid: str, master_id: str, data: MessageDataType) -> JobModel: ...

    @abc.abstractmethod
    async def process(
        self,
        match: re.Match,
        master_id: str,
        data: MessageDataType,
        job: JobModel | None = None,
    ) -> None: ...

    def _execution_metric_fields(self, source: Source, data: MessageDataType) -> MessageDataType:
        id_field = 'tid' if source.type == 'task' else 'pid'
        return {id_field: source.id}

    async def process_metrics(
        self, match: re.Match, master_id: str, tag: str, data: MessageDataType, source: Source | None = None
    ) -> None:
        metric_data = await self._prepare_metrics_data(match, master_id, tag, data)
        await self.redis_client.publish(channel=self.METRIC_TAG, message=json.dumps(metric_data))
        if source and source.type in ('task', 'policy') and source.id:
            metric_data.update(self._execution_metric_fields(source, data))
            await self.redis_client.publish(
                channel=f'metrics:{source.type}:{self.METRIC_EVENT}', message=json.dumps(metric_data)
            )
