from saltbox_core.config import logger
from saltbox_core.pillars.repository import get_pillar_repository
from saltbox_core.task_templates.repositories.source import get_template_source_repository
from saltbox_core.task_templates.repositories.sshfs_file import get_sshfs_file_repository
from saltbox_core.task_templates.repositories.template import get_task_template_repository
from saltbox_core.task_templates.schemas.source import SourceType
from saltbox_core.task_templates.services.source import get_tpl_source_service
from saltbox_core.task_templates.services.sshfs_file import get_sshfs_file_service
from saltbox_core.task_templates.services.template import get_task_tpl_service
from saltbox_core.task_templates.utils.manifest import get_sshfs_sync
from saltbox_sdk.db.mongo.config import get_mongo_db
from saltbox_sdk.db.mongo.schemas_base import EmptyModel


async def fix_task_template_empty_namespaces() -> None:
    logger.info('Fixing task template empty namespaces...')

    db = get_mongo_db()
    tpl_source_repo = get_template_source_repository(db)

    updated_ids = await tpl_source_repo.bulk_update(
        query={'namespace': ''},
        data={'namespace': None},
    )

    logger.info(
        'Blank task template namespace set to None: %s documents changed',
        len(updated_ids),
    )


async def remove_local_sources_without_namespace() -> None:
    logger.info('Removing local sources without namespace...')
    db = get_mongo_db()

    tpl_source_repo = get_template_source_repository(db)
    tpl_repo = get_task_template_repository(db)
    pillar_repo = get_pillar_repository(db)
    file_repo = get_sshfs_file_repository(db)

    sshfs_sync_service = await get_sshfs_sync()
    template_service = get_task_tpl_service(tpl_repo, pillar_repo)
    file_service = get_sshfs_file_service(repo=file_repo, sshfs_sync_service=sshfs_sync_service)
    tpl_source_service = get_tpl_source_service(
        repo=tpl_source_repo, template_service=template_service, file_service=file_service
    )

    sources_to_delete = await tpl_source_service.get_list(
        query={'namespace': None, 'source_type': SourceType.LOCAL_BUNDLE},
        projection_model=EmptyModel,
    )
    for source in sources_to_delete:
        await tpl_source_service.delete(query=source.id)

    logger.info(
        'Local sources without namespace cleanup completed: %s documents deleted',
        len(sources_to_delete),
    )


async def run_stage() -> None:
    logger.info('Pre-initializing Fixies...')
    await fix_task_template_empty_namespaces()
    await remove_local_sources_without_namespace()
