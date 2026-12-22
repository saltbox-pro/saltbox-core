from typing import Any

from faststream.redis import RedisBroker, RedisMessage

from saltbox_bridge_messages import CoreEmptyMessage, CoreMessageBase, MasterStatus
from saltbox_core.masters.exceptions import TimeoutResponseToMasterException
from saltbox_core.masters.repositories.master_repository import MasterRepository
from saltbox_core.masters.schemas.master_schemas import MasterMasterIdOnlySchema, MasterModel
from saltbox_core.masters.services.master_service import get_master_service
from saltbox_core.monitoring.services.presence import build_presence_service
from saltbox_sdk.db.mongo.config import get_mongo_db


async def send_message_to_master(message: CoreMessageBase, message_tag: str, broker: RedisBroker | None = None) -> None:
    if not broker:
        from saltbox_core.event_bus.redis.app import default_master_broker

        broker = default_master_broker

    async with broker as br:
        br_channel = f'master_{message.master}_{message_tag}'
        await br.publish(message=message, channel=br_channel)


async def send_message_and_wait_response_to_master(
    message: CoreMessageBase, message_tag: str, response_timeout: float = 3.0, broker: RedisBroker | None = None
) -> Any:
    if not broker:
        from saltbox_core.event_bus.redis.app import default_master_broker

        broker = default_master_broker

    async with broker as br:
        try:
            br_channel = f'master_{message.master}_{message_tag}'
            response: RedisMessage = await br.request(  # type: ignore
                message,
                channel=br_channel,
                timeout=response_timeout,
            )
        except TimeoutError:
            raise TimeoutResponseToMasterException() from None
        return await response.decode()


async def send_sync_message_and_wait_response_to_master(
    message: CoreMessageBase, message_tag: str, broker: RedisBroker, response_timeout: float = 10.0
) -> Any:
    try:
        br_channel = f'master_{message.master}_{message_tag}'
        response = await broker.request(
            message,
            channel=br_channel,
            timeout=response_timeout,
        )
    except TimeoutError:
        raise TimeoutResponseToMasterException() from None
    return await response.decode()


async def send_message_to_every_master(
    message_tag: str,
    message_type: type[CoreMessageBase],
    query: dict[str, Any] | None = None,
    **message_kwargs: Any,
) -> None:
    """
    Send message of `message_type` with `message_kwargs` for all masters by `query`

    By default `query` matches accepted only masters.
    """
    if query is None:
        query = {'status': MasterStatus.ACCEPTED.value}
    message_kwargs.pop('master', None)
    mongo_db = get_mongo_db()
    master_repo = MasterRepository(mongo_db)
    presence = build_presence_service(mongo_db, master_repo)
    masters = await get_master_service(master_repo, presence).get_list(
        query=query, skip=0, limit=0, projection_model=MasterMasterIdOnlySchema
    )

    for m_obj in masters:
        msg = message_type(master=m_obj.master_id, **message_kwargs)
        await send_message_to_master(message=msg, message_tag=message_tag)


async def notify_master_on_repos_update(master: MasterModel) -> None:
    msg = CoreEmptyMessage(master=master.master_id)
    await send_message_to_master(message=msg, message_tag='sync_saltbox')


async def notify_accepted_masters_on_repos_update() -> None:
    await send_message_to_every_master(message_tag='sync_saltbox', message_type=CoreEmptyMessage)
