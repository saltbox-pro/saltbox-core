import csv
import io
from typing import Annotated, Any

from fastapi import APIRouter, Body, Depends
from fastapi.responses import Response

from saltbox_core.jobs.schemas.job_return_schemas import (
    JobReturnDataListPaginatedResponse,
    JobReturnDataOnlyScheme,
    JobReturnListResponse,
    JobReturnsDataCSVBody,
    JobReturnsListBody,
    JobReturnStatus,
)
from saltbox_core.jobs.schemas.job_schemas import (
    CreateJobRequest,
    JobCreateSchema,
    JobListBody,
    JobModel,
    JobsActions,
    JobSetTtlBody,
    JobSetTtlResponse,
    JobsListResponse,
)
from saltbox_core.jobs.services.job_return_service import JobReturnService, get_job_return_service
from saltbox_core.jobs.services.job_services import JobService, get_job_service
from saltbox_core.utilities import audit
from saltbox_sdk.db.mongo.schemas_base import PyObjectId, SortOrder
from saltbox_sdk.db.schemas_base import PaginatedResponse, Source, UserShort
from saltbox_sdk.discovery_client.schemas import GatewayEndpointConfig
from saltbox_sdk.event_bus.schemas import AuditCategory, AuditResourceType
from saltbox_sdk.fastapi_utils.dependencies import get_current_user, get_opa_query

router = APIRouter(prefix='/jobs', tags=['Jobs'])


@router.post(
    '/list',
    operation_id='jobs_list',
    openapi_extra=GatewayEndpointConfig(
        policy='core.jobs.list',
        action=JobsActions.LIST,
    ).model_dump(by_alias=True),
)
async def jobs_list(
    opa_query: Annotated[dict, Depends(get_opa_query)],
    body: Annotated[JobListBody, Body()],
    job_service: Annotated[JobService, Depends(get_job_service)],
) -> PaginatedResponse[JobsListResponse]:
    query = body.query

    if opa_query:
        query = {'$and': [query, opa_query]}

    jobs = await job_service.get_list_paginated(
        query=query,
        skip=body.skip,
        limit=body.limit,
        projection_model=JobsListResponse,
        sort=body.sort,
    )

    return jobs


@router.get(
    '/{job_id}',
    operation_id='job_retrieve',
    openapi_extra=GatewayEndpointConfig(
        policy='core.jobs.base',
        action=JobsActions.READ,
    ).model_dump(by_alias=True),
)
async def job_retrieve(
    job_id: PyObjectId,
    job_service: Annotated[JobService, Depends(get_job_service)],
) -> JobModel:
    return await job_service.get(query={'_id': job_id})


@router.post(
    '',
    operation_id='job_create',
    openapi_extra=GatewayEndpointConfig(
        policy='core.jobs.base',
        action=JobsActions.CREATE,
    ).model_dump(by_alias=True),
)
async def job_create(
    item: CreateJobRequest,
    user: Annotated[UserShort, Depends(get_current_user)],
    job_service: Annotated[JobService, Depends(get_job_service)],
) -> JobModel:
    job_obj_id = await job_service.create(
        data=JobCreateSchema.model_validate(
            {
                'user': user.model_dump(),
                'source': Source(type='rest'),
                **item.model_dump(by_alias=True),
            }
        ),
        notify=True,
    )
    return await job_service.get(query=job_obj_id)


@router.post(
    '/set-ttl',
    operation_id='job_set_ttl',
    summary='Set the TTL of a job or of some of its minions',
    description=(
        'Sets the TTL of the job, or of its job returns when `minions` is not empty.\n\n'
        '`minions` switches what is changed:\n\n'
        '- **Non-empty** — the TTL is applied to the job returns of the listed minions only, and such a per-minion '
        'value takes priority over the TTL of the job. `0` expires those minions immediately, `null` drops the '
        'override and puts them back under the TTL of the job.\n'
        '- **Empty** — the TTL of the job itself is changed and no job return is touched. Here the value follows the '
        'job creation rules, which are different: `0` means the maximum allowed TTL, and `null` resets to the default '
        'of the task template of the job, or to the system default when there is none. Note that an entire job '
        'therefore cannot be expired immediately; use `1` to expire it as soon as possible.'
    ),
    openapi_extra=GatewayEndpointConfig(
        policy='core.jobs.base',
        action=JobsActions.RUN,
    ).model_dump(by_alias=True),
)
async def job_set_ttl(
    body: Annotated[JobSetTtlBody, Body()],
    job_service: Annotated[JobService, Depends(get_job_service)],
) -> JobSetTtlResponse:
    async with audit.operation('job.set_ttl', AuditResourceType.JOBS, '/jobs', body.job_id, ttl=body.ttl) as event:
        result = await job_service.set_ttl(job_id=body.job_id, ttl=body.ttl, minions=body.minions, audit_event=event)
        event.body = result
    return result


@router.post(
    '/returns/list',
    operation_id='job_returns_list',
    openapi_extra=GatewayEndpointConfig(
        policy='core.jobs.base',
        action=JobsActions.READ,
    ).model_dump(by_alias=True),
)
async def job_returns_list(
    opa_query: Annotated[dict, Depends(get_opa_query)],
    body: Annotated[JobReturnsListBody, Body()],
    job_return_service: Annotated[JobReturnService, Depends(get_job_return_service)],
) -> PaginatedResponse[JobReturnListResponse]:
    query = body.query

    if opa_query:
        query = {'$and': [query, opa_query]}

    job_returns = await job_return_service.get_list_paginated(
        query=query,
        skip=body.skip,
        limit=body.limit,
        projection_model=JobReturnListResponse,
        sort=body.sort,
    )

    return job_returns


@router.post(
    '/returns/table',
    operation_id='job_returns_table',
    openapi_extra=GatewayEndpointConfig(
        policy='core.jobs.base',
        action=JobsActions.READ,
    ).model_dump(by_alias=True),
)
async def job_returns_table(
    opa_query: Annotated[dict, Depends(get_opa_query)],
    body: Annotated[JobReturnsListBody, Body()],
    job_return_service: Annotated[JobReturnService, Depends(get_job_return_service)],
) -> JobReturnDataListPaginatedResponse:
    base_query = {'status': JobReturnStatus.success}
    sort = body.sort

    query: dict[str, Any]
    if body.query:
        query = {'$and': [base_query, body.query]}
    else:
        query = base_query

    if opa_query:
        query = {'$and': [query, opa_query]}

    if not sort:
        sort = {'minion_id': SortOrder.ASC}

    data_table = await job_return_service.get_data_list_paginated(
        query=query,
        skip=body.skip,
        limit=body.limit,
        sort=sort,
    )

    return data_table


@router.post(
    '/returns/csv',
    operation_id='job_returns_csv',
    openapi_extra=GatewayEndpointConfig(
        policy='core.jobs.base',
        action=JobsActions.READ,
    ).model_dump(by_alias=True),
)
async def job_returns_csv(
    opa_query: Annotated[dict, Depends(get_opa_query)],
    body: Annotated[JobReturnsDataCSVBody, Body()],
    job_return_service: Annotated[JobReturnService, Depends(get_job_return_service)],
) -> Response:
    base_query = {'status': JobReturnStatus.success}
    sort = body.sort

    query: dict[str, Any]
    if body.query:
        query = {'$and': [base_query, body.query]}
    else:
        query = base_query

    if opa_query:
        query = {'$and': [query, opa_query]}

    if not sort:
        sort = {'minion_id': SortOrder.ASC}

    async with audit.operation(
        'job.export', AuditResourceType.JOBS, '/jobs/returns/csv', category=AuditCategory.DATA_ACCESS, body=body
    ) as event:
        data = await job_return_service.get_data_list(
            query=query,
            sort=sort,
        )

        buffer = io.StringIO()
        writer = csv.writer(buffer)
        writer.writerow(data.columns)
        for item in data.data:
            writer.writerow([item.get(column_name) for column_name in data.columns])

        response = Response(
            content=buffer.getvalue(),
            media_type='text/csv; charset=utf-8',
            headers={'Content-Disposition': 'attachment; filename="job_returns_data.csv"'},
        )
        event.details.update(row_count=len(data.data), fun=data.fun)
    return response


@router.get(
    '/returns/data',
    operation_id='job_return_data',
    openapi_extra=GatewayEndpointConfig(
        policy='core.jobs.base',
        action=JobsActions.READ,
    ).model_dump(by_alias=True),
)
async def job_return_data(
    job_return_mongo_id: PyObjectId,
    opa_query: Annotated[dict, Depends(get_opa_query)],
    job_return_service: Annotated[JobReturnService, Depends(get_job_return_service)],
) -> Any:
    query: dict[str, Any] = {'_id': job_return_mongo_id}

    if opa_query:
        query = {'$and': [query, opa_query]}

    job_return = await job_return_service.get(
        query=query,
        projection_model=JobReturnDataOnlyScheme,
    )

    return job_return.data
