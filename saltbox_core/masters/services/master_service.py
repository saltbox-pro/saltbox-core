from time import time_ns
from typing import Annotated, Any

from fastapi import Depends
from pymongo.asynchronous.client_session import AsyncClientSession as MongoAsyncClientSession

from saltbox_bridge_messages import CoreEmptyMessage, MasterStatus
from saltbox_bridge_messages.configuration import BridgeConfigurationResponse, ControllerConfiguration
from saltbox_core.masters.repositories.configuration import ConfigurationHistoryRepository
from saltbox_core.masters.repositories.master_repository import MasterRepository, get_master_repository
from saltbox_core.masters.schemas.configuration import (
    ConfigurationError,
    ConfigurationState,
    MasterConfigurationProjection,
)
from saltbox_core.masters.schemas.master_schemas import (
    MasterCreateSchema,
    MasterModel,
    MasterUpdateSchema,
)
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.mongo.transaction import MongoTransaction, transact
from saltbox_sdk.serivces.mongo_base_service import MongoBaseService
from saltbox_sdk.utilities.helpers import utc_now


class MasterService(MongoBaseService[MasterRepository, MasterModel, MasterCreateSchema, MasterUpdateSchema]):
    async def refresh_configuration(self, master_id: str) -> None:
        # The notification is only a trigger. Bind the reply to our own addressed request.
        from saltbox_core.event_bus.redis.app import get_faststream_broker
        from saltbox_core.event_bus.redis.masters_bus import send_message_and_wait_response_to_master

        master = await self.get_accepted_by_master_id(master_id)
        request_time_us = time_ns() // 1000
        snapshot = None
        error: ConfigurationError | None = None
        try:
            data = await send_message_and_wait_response_to_master(
                CoreEmptyMessage(master=master.master_id), 'configuration', broker=get_faststream_broker()
            )
        except Exception:
            error = 'unavailable'
        else:
            try:
                reply = BridgeConfigurationResponse.model_validate(data)
            except ValueError:
                error = 'invalid_response'
            else:
                if reply.master != master.master_id:
                    error = 'invalid_response'
                else:
                    snapshot, error = reply.configuration, reply.error
        await self.record_configuration(master, request_time_us, snapshot, error)

    async def record_configuration(
        self,
        master: MasterModel,
        request_time_us: int,
        snapshot: ControllerConfiguration | None,
        error: ConfigurationError | None,
    ) -> None:
        checked_at = utc_now()
        history = ConfigurationHistoryRepository(self.repo.collection.database)
        query = {'_id': master.id, 'master_id': master.master_id, 'status': MasterStatus.ACCEPTED}

        async def work(tx: MongoTransaction) -> None:
            current = await self.repo.get(query, projection_model=MasterConfigurationProjection, session=tx.session)
            state = current.configuration
            if state is None:
                state = ConfigurationState(request_time_us=request_time_us, checked_at=checked_at)
            elif state.request_time_us >= request_time_us:
                return

            state.checked_at = checked_at
            state.request_time_us = request_time_us
            state.error = error
            changed = snapshot is not None and snapshot != state.snapshot
            if snapshot is not None:
                state.confirmed_at = checked_at
                state.snapshot = snapshot
                if changed:
                    state.revision += 1

            # Serialize concurrent deliveries on the master document before inserting history.
            await self.repo.update(query, {'configuration': state.model_dump()}, session=tx.session)
            if changed and snapshot is not None:
                await history.create(
                    {
                        'controller_id': master.id,
                        'revision': state.revision,
                        'confirmed_at': checked_at,
                        'snapshot': snapshot.model_dump(),
                    },
                    session=tx.session,
                )

        await transact(work)

    async def get_by_master_id(
        self,
        master_id: str,
        *,
        session: MongoAsyncClientSession | None = None,
    ) -> MasterModel:
        return await self.repo.get(query={'master_id': master_id}, session=session)

    async def get_accepted_by_master_id(
        self,
        master_id: str,
        *,
        session: MongoAsyncClientSession | None = None,
    ) -> MasterModel:
        return await self.repo.get(query={'status': MasterStatus.ACCEPTED, 'master_id': master_id}, session=session)

    async def accept(
        self,
        query: dict[str, Any] | PyObjectId,
        *,
        session: MongoAsyncClientSession | None = None,
    ) -> MasterModel:
        obj_id = await self.update(query=query, data={'status': MasterStatus.ACCEPTED}, session=session)

        return await self.get(query=obj_id, session=session)

    async def reject(
        self,
        query: dict[str, Any] | PyObjectId,
        *,
        session: MongoAsyncClientSession | None = None,
    ) -> MasterModel:
        obj_id = await self.update(query=query, data={'status': MasterStatus.REJECTED}, session=session)

        return await self.get(query=obj_id, session=session)

    async def get_accepted_list(
        self,
        *,
        session: MongoAsyncClientSession | None = None,
    ) -> list[MasterModel]:
        return await self.get_list(query={'status': 'accepted'}, skip=0, limit=0, session=session)


def get_master_service(repo: Annotated[MasterRepository, Depends(get_master_repository)]) -> MasterService:
    return MasterService(repo)
