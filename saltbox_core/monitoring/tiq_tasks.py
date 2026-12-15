from typing import Any

from taskiq import TaskiqDepends

from saltbox_core.masters.services.master_service import MasterService, get_master_service
from saltbox_core.minion_collections.services.minion import MinionService, get_minion_service
from saltbox_core.monitoring.presence import PresenceService, get_presence_service
from saltbox_core.tkq import broker, queue_default
from saltbox_sdk.utilities.taskiq import TaskAlreadyRunningException


@broker.task(
    queue_name=queue_default.name, unique_kwargs=['name'], unique_lock_timeout=8, unique_execution_lock_timeout=8
)
async def check_controller(name: str, service: MasterService = TaskiqDepends(get_master_service)) -> None:
    await service.ping_due(name)


@broker.task(queue_name=queue_default.name, schedule=[{'interval': 1, 'labels': {'queue_name': queue_default.name}}])
async def dispatch_controller_checks(service: MasterService = TaskiqDepends(get_master_service)) -> None:
    for name in await service.due_controllers():
        try:
            await check_controller.kiq(name)
        except TaskAlreadyRunningException:
            continue


@broker.task(
    queue_name=queue_default.name,
    schedule=[{'interval': 5, 'labels': {'queue_name': queue_default.name}}],
    unique_lock_timeout=30,
    unique_execution_lock_timeout=30,
)
async def expire_client_observations(service: MinionService = TaskiqDepends(get_minion_service)) -> None:
    await service.expire_observations()


@broker.task(
    queue_name=queue_default.name,
    retry_on_error=True,
    max_retries=10,
    retry_delay=3,
    use_jitter=True,
    use_delay_exponent=True,
    max_delay_exponent=30,
)
async def mark_presence_gap(
    master_id: str, marker: dict[str, Any], full: bool, service: PresenceService = TaskiqDepends(get_presence_service)
) -> None:
    await service.lost_observation(master_id, marker, full=full)
