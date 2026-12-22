import json
from datetime import datetime

from redis import asyncio as aioredis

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
from saltbox_core.minion_collections.services.minion import get_minion_service
from saltbox_core.monitoring.services.presence import build_presence_service
from saltbox_core.pillars.repository import get_pillar_repository
from saltbox_core.salt.exceptions import StopProcessing
from saltbox_core.salt.handlers.base_handler import BaseMessageHandler
from saltbox_core.salt.handlers.job_error import JobErrorHandler
from saltbox_core.salt.handlers.job_return_handler import JobReturnMessageHandler
from saltbox_core.salt.handlers.metrics_handler import SaltMessageMetricMessageHandler
from saltbox_core.salt.handlers.minion_started_handler import MinionStartedMessageHandler
from saltbox_core.salt.handlers.new_job_handler import JobNewMessageHandler
from saltbox_core.salt.handlers.presence_handler import PresenceMessageHandler
from saltbox_core.task_templates.repositories.template import get_task_template_repository
from saltbox_core.task_templates.services.template import get_task_tpl_service
from saltbox_sdk.db.mongo.config import get_mongo_db
from saltbox_sdk.db.redis.config import get_redis_now
from saltbox_sdk.event_bus.faststream_app import get_faststream_broker
from saltbox_sdk.utilities.helpers import utc_now


class SaltEventsHandler:
    BUFFER_LIST_PATTERN = 'salt-events:{master_id}:to_process'

    def __init__(self) -> None:
        self.redis: aioredis.Redis = get_redis_now()
        self.mongo_db = get_mongo_db()
        self.master_repository = get_master_repository(db=self.mongo_db)
        presence = build_presence_service(self.mongo_db, self.master_repository)
        self.master_service = get_master_service(repo=self.master_repository, presence=presence)
        self.extra_data_category_repository = get_extra_data_category_repository(db=self.mongo_db)
        self.extra_data_repository = get_extra_data_repository(
            db=self.mongo_db, extra_data_category_repository=self.extra_data_category_repository
        )
        self.collection_repository = get_collection_repository(db=self.mongo_db)
        self.minion_repository = get_minion_repository(
            db=self.mongo_db,
            extra_data_repository=self.extra_data_repository,
            collection_repository=self.collection_repository,
        )
        self.minion_service = get_minion_service(repo=self.minion_repository, presence=presence)

        self.job_return_repository = get_job_return_repository(db=self.mongo_db, rdb=self.redis)
        self.job_return_service = get_job_return_service(rdb=self.redis, repo=self.job_return_repository)
        self.job_repository = get_job_repository(db=self.mongo_db)

        self.pillar_repository = get_pillar_repository(db=self.mongo_db)
        self.task_template_repository = get_task_template_repository(db=self.mongo_db)
        self.task_template_service = get_task_tpl_service(
            repo=self.task_template_repository, pillar_repo=self.pillar_repository
        )
        self.job_service = get_job_service(
            rdb=self.redis,
            job_repository=self.job_repository,
            task_template_service=self.task_template_service,
            job_return_service=self.job_return_service,
            master_service=self.master_service,
        )

        self.broker = get_faststream_broker()

        self.salt_handlers: list[BaseMessageHandler] = [
            SaltMessageMetricMessageHandler(
                redis_client=self.redis, minion_service=self.minion_service, job_service=self.job_service
            ),
            JobNewMessageHandler(
                redis_client=self.redis,
                minion_service=self.minion_service,
                job_service=self.job_service,
                job_return_service=self.job_return_service,
            ),
            JobErrorHandler(redis_client=self.redis, minion_service=self.minion_service, job_service=self.job_service),
            JobReturnMessageHandler(
                redis_client=self.redis,
                minion_service=self.minion_service,
                job_service=self.job_service,
                job_return_service=self.job_return_service,
                broker=self.broker,
            ),
            PresenceMessageHandler(
                redis_client=self.redis, minion_service=self.minion_service, job_service=self.job_service
            ),
            MinionStartedMessageHandler(
                redis_client=self.redis, minion_service=self.minion_service, job_service=self.job_service
            ),
        ]

    async def push_failed_event(self, master_id: str, tag: str, data: dict, retries: int) -> None:
        if tag in {'salt/presence/change', 'salt/presence/present'}:
            return
        retries += 1

        if retries >= SETTINGS.salt_buffer_manager_event_process_retries:
            logger.error('Dropped event %s from %s after %s attempts', tag, master_id, retries)
        else:
            await self.redis.rpush(
                self.BUFFER_LIST_PATTERN.format(master_id=master_id),
                json.dumps({'master_id': master_id, 'tag': tag, 'data': data, 'retries': retries}),
            )

    async def process_buffered(self, master: str, raw: bytes) -> None:
        received = utc_now()
        try:
            event = json.loads(raw)
            if event['master_id'] != master or not isinstance(event['data'], dict):
                return
            tag = event['tag']
            retries = event.get('retries', 0)
            if not isinstance(tag, str) or not isinstance(retries, int):
                raise ValueError
        except (KeyError, TypeError, ValueError):
            logger.warning('Invalid queued event for %s', master)
            return
        await self.process_event(master, tag, event['data'], retries, observed_at=None if retries else received)

    async def process_event(
        self, master_id: str, tag: str, data: dict, retries: int, *, observed_at: datetime | None = None
    ) -> None:
        if tag == 'salt/presence/change' or (tag == 'salt/presence/present' and observed_at is None):
            return
        logger.debug('Processing salt event for master "%s" with tag "%s"', master_id, tag)

        for handler in self.salt_handlers:
            try:
                await handler.handle(master_id=master_id, tag=tag, data={**data, '_observed_at': observed_at})
            except StopProcessing:
                break
            except Exception as e:
                if tag == 'salt/presence/present':
                    logger.error('Failed to process %s from %s: %s', tag, master_id, type(e).__name__)
                    return
                logger.warning('Failed to process %s from %s: %s', tag, master_id, type(e).__name__)
                await self.push_failed_event(master_id=master_id, tag=tag, data=data, retries=retries)
                break


salt_events_handler = SaltEventsHandler()
