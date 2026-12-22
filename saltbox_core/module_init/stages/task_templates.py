from saltbox_core.config import logger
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
from saltbox_core.pillars.services.pillar import get_pillar_service
from saltbox_core.pillars.services.pillar_crypto import get_pillar_crypto_service
from saltbox_core.task_templates.repositories.source import get_template_source_repository
from saltbox_core.task_templates.repositories.sshfs_file import get_sshfs_file_repository
from saltbox_core.task_templates.repositories.template import get_task_template_repository
from saltbox_core.task_templates.schemas.source import SourceType, TemplateSourceCreateLocalSchema
from saltbox_core.task_templates.services.source import get_tpl_source_service
from saltbox_core.task_templates.services.sshfs_file import get_sshfs_file_service
from saltbox_core.task_templates.services.template import get_task_tpl_service
from saltbox_core.task_templates.utils.manifest import get_sshfs_sync
from saltbox_core.task_templates.utils.orchestrator import get_sync_orchestrator
from saltbox_core.tasks.repositories.policy.minion import get_policy_minion_repository
from saltbox_core.tasks.repositories.policy.policy import get_policy_repository
from saltbox_core.tasks.repositories.policy.status import get_policy_status_repository
from saltbox_core.tasks.repositories.task.minion import get_task_minion_repository
from saltbox_core.tasks.repositories.task.status import get_task_status_repository
from saltbox_core.tasks.repositories.task.task import get_task_repository
from saltbox_core.tasks.services.policy.minion import get_policy_minion_service
from saltbox_core.tasks.services.policy.policy import get_policy_service
from saltbox_core.tasks.services.policy.status import get_policy_status_service
from saltbox_core.tasks.services.task.minion import get_task_minion_service
from saltbox_core.tasks.services.task.status import get_task_status_service
from saltbox_core.tasks.services.task.task import get_task_service
from saltbox_sdk.db.mongo.config import get_mongo_db
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.redis.config import get_redis_now
from saltbox_sdk.exceptions import ObjectNotFoundException


async def run_stage() -> None:
    logger.info('Initializing task template sources...')
    db = get_mongo_db()

    template_source_repository = get_template_source_repository(db)
    template_repository = get_task_template_repository(db)
    pillar_repository = get_pillar_repository(db)
    file_repository = get_sshfs_file_repository(db)
    collection_repository = get_collection_repository(db)
    extra_data_category_repository = get_extra_data_category_repository(db)
    minion_extra_data_repository = get_extra_data_repository(db, extra_data_category_repository)
    minion_repository = get_minion_repository(db, minion_extra_data_repository, collection_repository)
    master_repository = get_master_repository(db)

    sshfs_sync_service = await get_sshfs_sync()
    template_service = get_task_tpl_service(template_repository, pillar_repository)
    file_service = get_sshfs_file_service(repo=file_repository, sshfs_sync_service=sshfs_sync_service)
    presence = build_presence_service(db, master_repository)
    master_service = get_master_service(repo=master_repository, presence=presence)
    tpl_source_service = get_tpl_source_service(
        repo=template_source_repository, template_service=template_service, file_service=file_service
    )

    is_base_local_exists = await tpl_source_service.exists({'source_type': SourceType.LOCAL_BUNDLE})
    created_id: PyObjectId | None = None
    if not is_base_local_exists:
        logger.info('Creating base local template source...')
        source_in = TemplateSourceCreateLocalSchema(
            name='Local templates',
            description='Built-in source for storing user configuration templates.',
            namespace='baselocal',
        )

        created_id = await tpl_source_service.create_local(source_in)

        logger.info('Base local template source created with id %s. Discovering...', created_id)
    else:
        logger.info('Base local template source already exists. Skipping creation.')

    try:
        default_local = await tpl_source_service.get(
            {'source_type': SourceType.LOCAL_BUNDLE, 'name': 'Local templates'}
        )
        created_id = default_local.id
    except ObjectNotFoundException:
        created_id = None
    if not created_id:
        return

    async with get_redis_now() as rdb:
        collections_service = get_collection_service(collection_repository=collection_repository, rdb=rdb)
        minion_service = get_minion_service(repo=minion_repository, presence=presence)
        crypto_service = get_pillar_crypto_service()
        pillar_service = get_pillar_service(
            repo=pillar_repository,
            minion_service=minion_service,
            collection_service=collections_service,
            crypto_service=crypto_service,
        )

        job_return_service = get_job_return_service(rdb=rdb, repo=get_job_return_repository(db=db, rdb=rdb))
        job_service = get_job_service(
            rdb=rdb,
            job_repository=get_job_repository(db),
            task_template_service=template_service,
            job_return_service=job_return_service,
            master_service=master_service,
        )
        task_repository = get_task_repository(db)
        task_minion_service = get_task_minion_service(
            repo=get_task_minion_repository(db), rdb=rdb, object_repository=task_repository
        )
        task_service = get_task_service(
            task_repository=task_repository,
            rdb=rdb,
            task_status_service=get_task_status_service(get_task_status_repository(db)),
            task_template_service=template_service,
            task_minion_service=task_minion_service,
            collections_service=collections_service,
            minion_service=minion_service,
            job_service=job_service,
            pillar_service=pillar_service,
        )
        policy_repository = get_policy_repository(db)
        policy_minion_service = get_policy_minion_service(
            policy_minion_repository=get_policy_minion_repository(db),
            rdb=rdb,
            object_repository=policy_repository,
            collection_service=collections_service,
        )
        policy_service = get_policy_service(
            policy_repository=policy_repository,
            rdb=rdb,
            task_status_service=get_policy_status_service(get_policy_status_repository(db)),
            task_template_service=template_service,
            task_minion_service=policy_minion_service,
            collections_service=collections_service,
            minion_service=minion_service,
            job_service=job_service,
            pillar_service=pillar_service,
        )
        orchestrator = await get_sync_orchestrator(
            source_service=tpl_source_service,
            template_service=template_service,
            sshfs_file_service=file_service,
            pillar_service=pillar_service,
            master_service=master_service,
            sshfs_sync_service=sshfs_sync_service,
            task_service=task_service,
            policy_service=policy_service,
        )
        await orchestrator.discover(created_id)
