from taskiq import TaskiqDepends

from saltbox_core.config import SETTINGS
from saltbox_core.masters.services.master_service import MasterService, get_master_service
from saltbox_core.tkq import broker, queue_default


@broker.task(queue_name=queue_default.name)
async def check_controller(name: str, service: MasterService = TaskiqDepends(get_master_service)) -> None:
    await service.ping_due(name)


@broker.task(
    queue_name=queue_default.name,
    schedule=[{'interval': SETTINGS.master_ping_interval, 'labels': {'queue_name': queue_default.name}}],
)
async def dispatch_controller_checks(service: MasterService = TaskiqDepends(get_master_service)) -> None:
    for name in await service.list_due_controllers():
        await check_controller.kiq(name)
