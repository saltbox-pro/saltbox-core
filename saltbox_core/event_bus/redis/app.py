import asyncio
import os
import ssl
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from faststream import ContextRepo, FastStream
from faststream.broker.types import BrokerMiddleware
from faststream.redis import RedisBroker
from faststream.security import SASLPlaintext
from redis import asyncio as aioredis

from saltbox_core.config import logger
from saltbox_core.event_bus.redis.master_bus_middlewares import MastersAuthMiddleware
from saltbox_core.event_bus.redis.masters_subscribers import router as masters_router
from saltbox_core.event_bus.redis.masters_subscribers import router_not_auth as masters_router_not_auth
from saltbox_core.jobs.repositories.job_repository import JobRepository, get_job_repository
from saltbox_core.jobs.repositories.job_return_repository import JobReturnRepository, get_job_return_repository
from saltbox_core.jobs.services.job_return_service import JobReturnService, get_job_return_service
from saltbox_core.jobs.services.job_services import JobService, get_job_service
from saltbox_core.masters.repositories.master_repository import MasterRepository, get_master_repository
from saltbox_core.masters.services.configuration_audit import audit_lifespan
from saltbox_core.masters.services.master_service import MasterService, get_master_service
from saltbox_core.minion_collections.repositories.collection import CollectionRepository, get_collection_repository
from saltbox_core.minion_collections.repositories.extra_data import get_extra_data_repository
from saltbox_core.minion_collections.repositories.extra_data_category import get_extra_data_category_repository
from saltbox_core.minion_collections.repositories.minion import MinionRepository, get_minion_repository
from saltbox_core.minion_collections.services.collection import CollectionService, get_collection_service
from saltbox_core.minion_collections.services.minion import MinionService, get_minion_service
from saltbox_core.monitoring.services.presence import build_presence_service
from saltbox_core.pillars.repository import PillarRepository, get_pillar_repository
from saltbox_core.pillars.services.pillar import PillarService, get_pillar_service
from saltbox_core.pillars.services.pillar_crypto import PillarCryptoService, get_pillar_crypto_service
from saltbox_core.task_templates.repositories.template import get_task_template_repository
from saltbox_core.task_templates.services.template import get_task_tpl_service
from saltbox_core.tkq import shutdown_broker, startup_broker
from saltbox_sdk.config.redis_config import REDIS_SETTINGS
from saltbox_sdk.db.mongo.config import get_mongo_db, reset_mongo_client


def get_faststream_broker(middlewares: list[BrokerMiddleware] | None = None) -> RedisBroker:
    if REDIS_SETTINGS.redis_username is None or REDIS_SETTINGS.redis_password is None:
        msg = 'You must provide both `redis_username` and `redis_password`'
        raise ValueError(msg)

    if REDIS_SETTINGS.redis_url.startswith('rediss:'):
        ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS)
        ssl_context.verify_mode = {
            'none': ssl.CERT_NONE,
            'required': ssl.CERT_REQUIRED,
            'optional': ssl.CERT_OPTIONAL,
        }[REDIS_SETTINGS.redis_tls_verification]

        if REDIS_SETTINGS.redis_ca_cert:
            ssl_context.load_verify_locations(
                cafile=os.path.relpath(REDIS_SETTINGS.redis_ca_cert), capath=None, cadata=None
            )

        security = SASLPlaintext(
            username=REDIS_SETTINGS.redis_username, password=REDIS_SETTINGS.redis_password, ssl_context=ssl_context
        )
    else:
        security = SASLPlaintext(username=REDIS_SETTINGS.redis_username, password=REDIS_SETTINGS.redis_password)

    if middlewares:
        return RedisBroker(url=REDIS_SETTINGS.redis_url, security=security, middlewares=middlewares)

    return RedisBroker(url=REDIS_SETTINGS.redis_url, security=security)


default_master_broker = get_faststream_broker(middlewares=[MastersAuthMiddleware])


@asynccontextmanager
async def lifespan(context: ContextRepo) -> AsyncIterator[None]:
    mongo_db = get_mongo_db()
    redis_db = await aioredis.from_url(REDIS_SETTINGS.redis_url, **REDIS_SETTINGS.redis_connection_kwargs)
    master_repository: MasterRepository = get_master_repository(db=mongo_db)
    presence = build_presence_service(mongo_db, master_repository)
    master_service: MasterService = get_master_service(repo=master_repository, presence=presence)
    extra_data_category_repository = get_extra_data_category_repository(db=mongo_db)
    extra_data_repository = get_extra_data_repository(
        db=mongo_db, extra_data_category_repository=extra_data_category_repository
    )
    collection_repository: CollectionRepository = get_collection_repository(db=mongo_db)
    minion_repository: MinionRepository = get_minion_repository(
        db=mongo_db, extra_data_repository=extra_data_repository, collection_repository=collection_repository
    )
    minion_service: MinionService = get_minion_service(repo=minion_repository, presence=presence)
    job_return_repository: JobReturnRepository = get_job_return_repository(db=mongo_db, rdb=redis_db)
    job_return_service: JobReturnService = get_job_return_service(rdb=redis_db, repo=job_return_repository)
    job_repository: JobRepository = get_job_repository(db=mongo_db)

    collection_service: CollectionService = get_collection_service(
        collection_repository=collection_repository, rdb=redis_db
    )
    pillar_repository: PillarRepository = get_pillar_repository(db=mongo_db)
    pillar_crypto_service: PillarCryptoService = get_pillar_crypto_service()
    pillar_service: PillarService = get_pillar_service(
        repo=pillar_repository,
        collection_service=collection_service,
        minion_service=minion_service,
        crypto_service=pillar_crypto_service,
    )
    task_template_repository = get_task_template_repository(db=mongo_db)
    task_template_service = get_task_tpl_service(repo=task_template_repository, pillar_repo=pillar_repository)

    job_service: JobService = get_job_service(
        rdb=redis_db,
        job_repository=job_repository,
        task_template_service=task_template_service,
        job_return_service=job_return_service,
        master_service=master_service,
    )

    context.set_global('master_service', master_service)
    context.set_global('minion_service', minion_service)
    context.set_global('job_service', job_service)
    context.set_global('pillar_service', pillar_service)
    context.set_global('collection_service', collection_service)

    try:
        async with audit_lifespan():
            yield
    finally:
        await reset_mongo_client()


def get_faststream_app() -> FastStream:
    # broker: RedisBroker = get_faststream_broker(middlewares=[MastersAuthMiddleware])
    broker: RedisBroker = get_faststream_broker()

    # Include your FastStream routers here
    broker.include_router(masters_router_not_auth)
    broker.include_router(masters_router)

    return FastStream(broker, lifespan=lifespan)


async def async_main() -> None:
    await startup_broker()
    app: FastStream = get_faststream_app()
    logger.info('Starting faststream app')
    await app.run()
    await shutdown_broker()


def main() -> None:
    asyncio.run(async_main())


if __name__ == '__main__':
    main()
