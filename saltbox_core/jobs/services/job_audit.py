from contextlib import AbstractAsyncContextManager, nullcontext

from saltbox_core.jobs.schemas.job_schemas import JobCreateSchema, JobStatus
from saltbox_core.utilities import audit
from saltbox_sdk.event_bus.schemas import AuditResourceType


def creation(data: JobCreateSchema) -> AbstractAsyncContextManager[audit.OperationResult | None]:
    if data.source.type != 'rest' or data.status != JobStatus.starting:
        return nullcontext()
    return audit.operation(
        'job.create',
        AuditResourceType.JOBS,
        '/jobs',
        body=data,
        body_fields={'jid', 'salt_master', 'fun', 'tgt', 'tgt_type', 'arg', 'kwarg', 'ttl', 'template_id', 'source'},
        context_factory=lambda: audit.actor(data.user),
    )
