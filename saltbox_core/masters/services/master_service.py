from time import time_ns
from typing import Annotated, Any, override

from fastapi import Depends
from pymongo.asynchronous.client_session import AsyncClientSession as MongoAsyncClientSession
from redis.exceptions import RedisError

from saltbox_bridge_messages import BridgeConfigurationResponse, ControllerConfiguration, CoreEmptyMessage, MasterStatus
from saltbox_core.config import logger
from saltbox_core.masters.exceptions import TimeoutResponseToMasterException
from saltbox_core.masters.repositories.configuration import (
    ConfigurationHistoryRepository,
)
from saltbox_core.masters.repositories.master_repository import MasterRepository, get_master_repository
from saltbox_core.masters.schemas.configuration import (
    ConfigurationChange,
    ConfigurationError,
    ConfigurationRevisionInfo,
    ConfigurationState,
    MasterConfigurationProjection,
    MasterConfigurationView,
)
from saltbox_core.masters.schemas.master_schemas import (
    MasterCreateSchema,
    MasterModel,
    MasterUpdateSchema,
)
from saltbox_core.masters.services.configuration import (
    compare_snapshots,
    configuration_view,
    missing_configuration_channel,
)
from saltbox_core.monitoring.controllers import check_masters, check_one
from saltbox_core.monitoring.periods import History, PeriodRepository, Window
from saltbox_core.monitoring.presence import pause_observations
from saltbox_core.monitoring.timing import missed_at
from saltbox_sdk.db.mongo.schemas_base import PyObjectId, SortOrder
from saltbox_sdk.db.mongo.transaction import MongoTransaction, transact
from saltbox_sdk.db.schemas_base import PaginatedResponse
from saltbox_sdk.serivces.mongo_base_service import MongoBaseService
from saltbox_sdk.utilities.helpers import utc_now


class MasterService(MongoBaseService[MasterRepository, MasterModel, MasterCreateSchema, MasterUpdateSchema]):
    async def availability_history(self, master_id: str, window: Window) -> History:
        master = await self.get_by_master_id(master_id)
        row = await self.repo.ping_deadlines(master.id)
        return await PeriodRepository(self.repo.collection.database).history(
            'master', master.id, window, missed_at(row, utc_now())
        )

    async def ping_accepted(self) -> dict[str, str]:
        return await check_masters(self.repo.collection.database)

    async def due_controllers(self) -> list[str]:
        return await self.repo.ping_targets(utc_now())

    async def ping_due(self, name: str) -> str:
        return await check_one(self.repo.collection.database, name, manual=False)

    async def get_configuration(self, master_id: str) -> MasterConfigurationView:
        master = await self.repo.get({'master_id': master_id}, projection_model=MasterConfigurationProjection)
        view = configuration_view(master)
        if (master.configuration is None or view.error == 'unavailable') and await missing_configuration_channel(
            master_id
        ):
            view.error = 'unsupported'
        return view

    async def configuration_history(
        self, master_id: str, skip: int, limit: int
    ) -> PaginatedResponse[ConfigurationRevisionInfo]:
        master = await self.get_by_master_id(master_id)
        history = ConfigurationHistoryRepository(self.repo.collection.database)
        query = {'controller_id': master.id}
        # Include the preceding snapshot for the last visible revision, even across pages.
        versions = await history.get_list(query, skip=skip, limit=limit + 1, sort={'revision': SortOrder.DESC})
        items = [
            ConfigurationRevisionInfo(
                revision=version.revision,
                confirmed_at=version.confirmed_at,
                actor=version.actor,
                result=version.result,
                changes=compare_snapshots(versions[index + 1].snapshot, version.snapshot)
                if index + 1 < len(versions)
                else [],
            )
            for index, version in enumerate(versions[:limit])
        ]
        return PaginatedResponse[ConfigurationRevisionInfo](data=items, total=await history.count(query))

    async def compare_configuration(
        self, master_id: str, from_revision: int, to_revision: int
    ) -> list[ConfigurationChange]:
        master = await self.get_by_master_id(master_id)
        history = ConfigurationHistoryRepository(self.repo.collection.database)
        before = await history.get({'controller_id': master.id, 'revision': from_revision})
        after = await history.get({'controller_id': master.id, 'revision': to_revision})
        return compare_snapshots(before.snapshot, after.snapshot)

    async def configuration_revision(self, controller_id: PyObjectId, revision: int) -> ControllerConfiguration:
        history = ConfigurationHistoryRepository(self.repo.collection.database)
        return (await history.get({'controller_id': controller_id, 'revision': revision})).snapshot

    async def refresh_configuration(self, master_id: str) -> None:
        # The notification is only a trigger. Bind the reply to our own addressed request.
        from saltbox_core.event_bus.redis.app import get_faststream_broker
        from saltbox_core.event_bus.redis.masters_bus import send_message_and_wait_response_to_master
        from saltbox_core.masters.services.configuration_operations import ConfigurationOperations

        master = await self.get_accepted_by_master_id(master_id)
        if await ConfigurationOperations(self).reconcile(master):
            return
        request_time_us = time_ns() // 1000
        snapshot = None
        error: ConfigurationError | None = None
        try:
            data = await send_message_and_wait_response_to_master(
                CoreEmptyMessage(master=master.master_id), 'configuration', broker=get_faststream_broker()
            )
        except (TimeoutResponseToMasterException, RedisError, OSError) as exc:
            logger.warning('Controller %s configuration refresh failed (%s)', master_id, type(exc).__name__)
            error = 'unavailable'
        except Exception:
            logger.exception('Unexpected configuration refresh failure for %s', master_id)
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
        *,
        actor: str | None = None,
        result: str | None = None,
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
            # Re-rendering identical files on boot changes their metadata. Keep the latest
            # conflict token but only record revisions that the history API can explain.
            changed = snapshot is not None and (
                state.snapshot is None or bool(compare_snapshots(state.snapshot, snapshot))
            )
            if snapshot is not None:
                if state.snapshot is not None:
                    old = state.snapshot.running.salt
                    new = snapshot.running.salt
                    restarted = result == 'applied'
                    if restarted or any(
                        old.get(k) != new.get(k) for k in ('transport', 'presence_events', 'minion_data_cache')
                    ):
                        operation = current.configuration_operation
                        boundary = operation.requested_at if restarted and operation else checked_at
                        await pause_observations(self.repo.collection.database, master.master_id, boundary, tx.session)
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
                        'actor': actor,
                        'result': result,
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
        async def pause(current: MongoAsyncClientSession) -> MasterModel:
            deadlines = await self.repo.ping_deadlines(query, session=current)
            obj_id = await self.update(
                query=query,
                data={
                    'status': MasterStatus.REJECTED,
                    'availability': 'unknown',
                    'availability_checked_at': None,
                    'ping_due': None,
                    'ping_started': None,
                    'ping_token': None,
                    'ping_failed': None,
                    'ping_retry': None,
                },
                session=current,
            )
            master = await self.get(query=obj_id, session=current)
            now = utc_now()
            db = self.repo.collection.database
            await PeriodRepository(db).transition(
                'master', [obj_id], master.master_id, 'unknown', missed_at(deadlines, now) or now, current
            )
            await pause_observations(db, master.master_id, now, current)
            return master

        if session is not None:
            return await pause(session)
        return await transact(lambda tx: pause(tx.session))

    @override
    async def delete(
        self, query: dict[str, Any] | PyObjectId, *, session: MongoAsyncClientSession | None = None
    ) -> int:
        async def remove(current: MongoAsyncClientSession) -> int:
            master = await self.get(query=query, session=current)
            count = await self.repo.delete(query=query, session=current)
            await PeriodRepository(self.repo.collection.database).delete_many(
                {'kind': 'master', 'subject_id': master.id}, session=current
            )
            return count

        if session is not None:
            return await remove(session)
        return await transact(lambda tx: remove(tx.session))

    async def get_accepted_list(
        self,
        *,
        session: MongoAsyncClientSession | None = None,
    ) -> list[MasterModel]:
        return await self.get_list(query={'status': 'accepted'}, skip=0, limit=0, session=session)


def get_master_service(repo: Annotated[MasterRepository, Depends(get_master_repository)]) -> MasterService:
    return MasterService(repo)
