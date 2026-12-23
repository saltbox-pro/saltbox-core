from saltbox_core.config import logger
from saltbox_core.jobs.schemas.job_schemas import JobCreateSchema
from saltbox_core.utilities import audit
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.event_bus.schemas import AuditCategory, AuditResourceType, AuditStatus
from saltbox_sdk.utilities.audit import build_audit_event


async def publish_create(data: JobCreateSchema, job_id: PyObjectId) -> None:
    try:
        event = build_audit_event(
            action='job.create',
            category=AuditCategory.LIFECYCLE,
            status=AuditStatus.SUCCESS,
            resource_path=f'/jobs/{job_id}',
            resource_id=str(job_id),
            resource_type=AuditResourceType.JOBS,
            details=data.model_dump(
                mode='json',
                include={
                    'jid',
                    'salt_master',
                    'fun',
                    'tgt',
                    'tgt_type',
                    'arg',
                    'kwarg',
                    'ttl',
                    'template_id',
                    'source',
                },
            ),
            audit_ctx=audit.actor(data.user),
        )
        await audit.publish(event)
    except Exception as exc:
        logger.warning('Could not publish job creation audit for %s (%s)', job_id, type(exc).__name__)
