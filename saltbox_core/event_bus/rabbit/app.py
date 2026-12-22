import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from aiormq import AMQPConnectionError
from faststream import ContextRepo

from saltbox_core.event_bus.rabbit.exchanges import exchanges
from saltbox_core.event_bus.rabbit.routers.jobs import router as job_router
from saltbox_core.event_bus.rabbit.routers.minions import router as minion_router
from saltbox_core.event_bus.rabbit.routers.scheduler import router as scheduler_router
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
from saltbox_core.minion_collections.services.extra_data import get_extra_data_service
from saltbox_core.minion_collections.services.extra_data_category import get_extra_data_category_service
from saltbox_core.minion_collections.services.minion import get_minion_service
from saltbox_core.monitoring.services.presence import build_presence_service
from saltbox_core.pillars.repository import get_pillar_repository
from saltbox_core.pillars.services.pillar import get_pillar_service
from saltbox_core.pillars.services.pillar_crypto import get_pillar_crypto_service
from saltbox_core.task_templates.repositories.template import get_task_template_repository
from saltbox_core.task_templates.services.template import get_task_tpl_service
from saltbox_core.tasks.repositories.task.minion import get_task_minion_repository
from saltbox_core.tasks.repositories.task.status import get_task_status_repository
from saltbox_core.tasks.repositories.task.task import get_task_repository
from saltbox_core.tasks.services.task.minion import get_task_minion_service
from saltbox_core.tasks.services.task.status import get_task_status_service
from saltbox_core.tasks.services.task.task import get_task_service
from saltbox_core.tkq import shutdown_broker, startup_broker
from saltbox_sdk.config.logger_config import logger
from saltbox_sdk.db.mongo.config import get_mongo_db, reset_mongo_client
from saltbox_sdk.db.redis.config import get_redis_now
from saltbox_sdk.event_bus.faststream_app import get_faststream_app, get_faststream_broker


@asynccontextmanager
async def lifespan(context: ContextRepo) -> AsyncIterator[None]:
    mongo_db = get_mongo_db()
    redis_db = get_redis_now()

    master_repository = get_master_repository(db=mongo_db)
    presence = build_presence_service(mongo_db, master_repository)
    master_service = get_master_service(repo=master_repository, presence=presence)
    collection_repository = get_collection_repository(db=mongo_db)
    collection_service = get_collection_service(collection_repository=collection_repository, rdb=redis_db)
    extra_data_category_repository = get_extra_data_category_repository(db=mongo_db)
    extra_data_repository = get_extra_data_repository(
        db=mongo_db, extra_data_category_repository=extra_data_category_repository
    )
    minion_repository = get_minion_repository(
        db=mongo_db, extra_data_repository=extra_data_repository, collection_repository=collection_repository
    )
    minion_service = get_minion_service(repo=minion_repository, presence=presence)
    extra_data_service = get_extra_data_service(repo=extra_data_repository, minion_repo=minion_repository)
    extra_data_category_service = get_extra_data_category_service(
        repo=extra_data_category_repository, extra_data_service=extra_data_service
    )
    job_repository = get_job_repository(db=mongo_db)
    job_return_repository = get_job_return_repository(db=mongo_db, rdb=redis_db)
    job_return_service = get_job_return_service(rdb=redis_db, repo=job_return_repository)

    task_template_repository = get_task_template_repository(db=mongo_db)
    pillar_repository = get_pillar_repository(db=mongo_db)
    pillar_service = get_pillar_service(
        repo=pillar_repository,
        minion_service=minion_service,
        collection_service=collection_service,
        crypto_service=get_pillar_crypto_service(),
    )
    task_template_service = get_task_tpl_service(repo=task_template_repository, pillar_repo=pillar_repository)
    task_repository = get_task_repository(db=mongo_db)
    task_minion_repository = get_task_minion_repository(db=mongo_db)
    task_minion_service = get_task_minion_service(
        repo=task_minion_repository, rdb=redis_db, object_repository=task_repository
    )
    task_status_repository = get_task_status_repository(db=mongo_db)
    task_status_service = get_task_status_service(repo=task_status_repository)
    job_service = get_job_service(
        rdb=redis_db,
        job_repository=job_repository,
        task_template_service=task_template_service,
        job_return_service=job_return_service,
        master_service=master_service,
    )
    task_service = get_task_service(
        task_repository=task_repository,
        rdb=redis_db,
        task_status_service=task_status_service,
        task_template_service=task_template_service,
        task_minion_service=task_minion_service,
        collections_service=collection_service,
        minion_service=minion_service,
        job_service=job_service,
        pillar_service=pillar_service,
    )

    context.set_global('service_name', 'core')
    context.set_global('redis_db', redis_db)
    context.set_global('mongo_db', mongo_db)
    context.set_global('master_service', master_service)
    context.set_global('collection_service', collection_service)
    context.set_global('extra_data_category_service', extra_data_category_service)
    context.set_global('extra_data_service', extra_data_service)
    context.set_global('minion_service', minion_service)
    context.set_global('job_service', job_service)
    context.set_global('job_return_service', job_return_service)
    context.set_global('task_template_service', task_template_service)
    context.set_global('task_minion_service', task_minion_service)
    context.set_global('task_service', task_service)

    try:
        yield
    finally:
        del task_service
        del task_repository
        del task_minion_service
        del task_minion_repository
        del task_template_service
        del task_template_repository
        del job_return_service
        del job_return_repository
        del job_service
        del job_repository
        del minion_service
        del minion_repository
        del extra_data_service
        del extra_data_repository
        del extra_data_category_service
        del extra_data_category_repository
        del collection_service
        del collection_repository
        del master_service
        del master_repository
        await reset_mongo_client()


async def async_main() -> None:
    broker = get_faststream_broker()
    app = get_faststream_app(broker=broker, lifespan=lifespan, routers=[job_router, scheduler_router, minion_router])

    @app.after_startup
    async def declare_exchanges() -> None:
        for exchange in exchanges.values():
            await broker.declare_exchange(exchange)

    try:
        await startup_broker()
        logger.info('Starting faststream app')
        await app.run()
        await shutdown_broker()
    except AMQPConnectionError as ex:
        logger.warning(f'RabbitMQ is unavailable during startup: {ex}. The broker will reconnect automatically.')


def main() -> None:
    asyncio.run(async_main())


if __name__ == '__main__':
    main()
