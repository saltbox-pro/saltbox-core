from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from saltbox_core import __version__
from saltbox_core.config import APP_DESC, APP_NAME, SETTINGS
from saltbox_core.configuration_boxes.routers.file import router as configuration_file_router
from saltbox_core.configuration_boxes.routers.revision import router as configuration_revision_router
from saltbox_core.configuration_boxes.routers.source import router as configuration_source_router
from saltbox_core.configuration_boxes.routers.template import router as configuration_template_router
from saltbox_core.jobs.routers.jobs_router import router as jobs_router
from saltbox_core.masters.routers.master_route import router as masters_router
from saltbox_core.masters.routers.system_route import router as system_router
from saltbox_core.minion_collections.routers.collections import router as collections_router
from saltbox_core.minion_collections.routers.extra_data import router as extra_data_router
from saltbox_core.minion_collections.routers.filters import router as filters_router
from saltbox_core.minion_collections.routers.minion import router as minions_router
from saltbox_core.pillars.routers import router as pillars_router
from saltbox_core.routers import router as utils_router
from saltbox_core.salt.routers.salt_keys import router as salt_keys_router
from saltbox_core.task_templates.routers.schema import router as task_template_schema_router
from saltbox_core.task_templates.routers.source import router as task_template_source_router
from saltbox_core.task_templates.routers.sshfs_file import router as task_template_file_router
from saltbox_core.task_templates.routers.template import router as task_template_router
from saltbox_core.tasks.routers.policy import router as policy_router
from saltbox_core.tasks.routers.task import router as task_router
from saltbox_core.tkq import broker, shutdown_broker, startup_broker
from saltbox_core.utilities.audit import audit_lifespan
from saltbox_core.utilities.httpx_client import HttpxClientSingletoneFactory
from saltbox_core.utilities.redis_cache import CustomRedisCache
from saltbox_sdk.db.mongo.config import reset_mongo_client
from saltbox_sdk.db.redis.config import POOL, get_redis_now
from saltbox_sdk.discovery_client.client import DiscoveryClient
from saltbox_sdk.exceptions import SaltBoxBaseException
from saltbox_sdk.fastapi_utils.custom_openapi import custom_openapi, patch_swagger_config
from saltbox_sdk.fastapi_utils.exception_handlers import custom_http_handler
from saltbox_sdk.fastapi_utils.middlewares import AuditContextMiddleware, ServerTimingMiddleware
from saltbox_sdk.fastapi_utils.promethes_metrics.exporter import PrometheusExporter


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator:
    if not broker.is_worker_process:
        await startup_broker()

        discovery_client = DiscoveryClient(
            openapi_schema=app.openapi(),
            httpx_client=HttpxClientSingletoneFactory.get_instance(),
        )
        await discovery_client.register()

    try:
        async with audit_lifespan():
            yield
    finally:
        await CustomRedisCache.clear_cache(get_redis_now())
        if not broker.is_worker_process:
            await shutdown_broker()
        await POOL.aclose()  # type: ignore[attr-defined] # ty: ignore[unresolved-attribute]
        await reset_mongo_client()


app_config: dict[str, Any] = {
    'title': APP_NAME,
    'lifespan': lifespan,
    'version': __version__,
    'description': APP_DESC,
    'root_path': SETTINGS.base_url_root_path,
    'healthcheck_path': '/discovery/health',
    # 'docs_url': '/docs', # or None to disable
    # 'openapi_url': '/openapi.json', # or None to disable
}

app_config = patch_swagger_config(app_config)


class _App(FastAPI):
    def openapi(self) -> dict[str, Any]:
        return custom_openapi(self, app_config, servers=[{'url': SETTINGS.base_url_root_path}])


app = _App(**app_config)

app.add_middleware(
    AuditContextMiddleware,
    service='core',
    gen_cor_id_if_missing=False,
    add_to_response=True,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=SETTINGS.origins,
    allow_credentials=True,
    allow_methods=['*'],
    allow_headers=['*'],
)

app.add_middleware(ServerTimingMiddleware, service='core')

app.add_exception_handler(SaltBoxBaseException, custom_http_handler)
PrometheusExporter(app).expose_metrics()


app.include_router(router=task_template_source_router)
app.include_router(router=task_template_router)
app.include_router(router=task_template_file_router)
app.include_router(router=task_template_schema_router)
app.include_router(configuration_source_router)
app.include_router(configuration_file_router)
app.include_router(configuration_revision_router)
app.include_router(configuration_template_router)
app.include_router(filters_router)
app.include_router(jobs_router)
app.include_router(task_router)
app.include_router(policy_router)
app.include_router(collections_router)
app.include_router(extra_data_router)
app.include_router(minions_router)
app.include_router(masters_router)
app.include_router(system_router)
app.include_router(pillars_router)
app.include_router(salt_keys_router)
app.include_router(router=utils_router)
