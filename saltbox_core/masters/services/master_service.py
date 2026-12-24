import asyncio
from datetime import datetime
from functools import partial
from typing import Annotated, Any, override

from fastapi import BackgroundTasks, Depends
from pymongo.asynchronous.client_session import AsyncClientSession as MongoAsyncClientSession
from redis.asyncio.lock import Lock
from redis.exceptions import RedisError

from saltbox_bridge_messages import BridgeConfigurationResponse, ControllerConfiguration, CoreEmptyMessage, MasterStatus
from saltbox_core.config import logger
from saltbox_core.masters.exceptions import (
    ConfigurationExchangeException,
    InvalidConfigurationException,
    TimeoutResponseToMasterException,
)
from saltbox_core.masters.repositories.configuration import snapshot_fields
from saltbox_core.masters.repositories.master_repository import (
    MasterRepository,
    get_master_repository,
)
from saltbox_core.masters.schemas.configuration import (
    ConfigurationError,
    MasterConfigurationProjectionSchema,
    MasterConfigurationViewSchema,
)
from saltbox_core.masters.schemas.master_schemas import (
    MasterCreateSchema,
    MasterModel,
    MasterUpdateSchema,
)
from saltbox_core.masters.services import configuration_audit as audit
from saltbox_core.masters.services.configuration import (
    configuration_view,
    missing_configuration_channel,
)
from saltbox_core.masters.services.configuration_lock import exchange_lock
from saltbox_core.monitoring.repositories.periods import PeriodRepository
from saltbox_core.monitoring.schemas.periods import HistoryViewSchema, HistoryWindowSchema
from saltbox_core.monitoring.services.controllers import check_masters, check_one
from saltbox_core.monitoring.services.presence import PresenceService, PresenceServiceDependency
from saltbox_core.monitoring.utils.periods import utc
from saltbox_core.monitoring.utils.timing import missed_at
from saltbox_core.utilities.audit import OperationResult
from saltbox_sdk.db.mongo.config import get_mongo_session_with_transaction
from saltbox_sdk.db.mongo.repository_base import MongoUpdateOperator
from saltbox_sdk.db.mongo.schemas_base import EmptyModel, PyObjectId
from saltbox_sdk.db.mongo.transaction import MongoTransaction, transact
from saltbox_sdk.exceptions import SaltBoxValidationException
from saltbox_sdk.fastapi_utils.middlewares import AuditRequestContext
from saltbox_sdk.serivces.mongo_base_service import MongoBaseService
from saltbox_sdk.utilities.helpers import utc_now


class MasterService(MongoBaseService[MasterRepository, MasterModel, MasterCreateSchema, MasterUpdateSchema]):
    def __init__(
        self,
        repo: MasterRepository,
        periods: PeriodRepository,
        presence: PresenceService,
    ) -> None:
        super().__init__(repo)
        self.periods = periods
        self.presence = presence

    async def get_availability_history(self, master_id: str, window: HistoryWindowSchema) -> HistoryViewSchema:
        async def read(tx: MongoTransaction) -> HistoryViewSchema:
            master = await self.repo.get({'master_id': master_id}, projection_model=EmptyModel, session=tx.session)
            return await self.periods.get_history('master', master.id, window, session=tx.session)

        return await transact(read)

    async def ping_accepted(self, background: BackgroundTasks) -> dict[str, str]:
        reconnected: list[tuple[str, datetime | None]] = []

        async def queue_refresh(name: str, last_check: datetime | None) -> None:
            reconnected.append((name, last_check))

        async def refresh_reconnected() -> None:
            await asyncio.gather(*(self.on_connect(name, since) for name, since in reconnected))

        results = await check_masters(self.repo, self.presence, queue_refresh)
        # Waiting for the configuration lock can exceed the Gateway timeout.
        if reconnected:
            background.add_task(refresh_reconnected)
        return results

    async def list_due_controllers(self) -> list[str]:
        return await self.repo.ping_targets()

    async def ping_due(self, name: str) -> str:
        return await check_one(self.repo, self.presence, name, self.on_connect)

    async def resume_observations(self, *, stopping: bool = False) -> None:
        now = utc_now()

        async def pause(name: str, tx: MongoTransaction) -> None:
            row = await self.repo.get_accepted(name, tx.session)
            if not row:
                return
            at = now if stopping else missed_at(row.get('availability_checked_at'), now)
            if at is None:
                return
            if await self.repo.set_availability(row['_id'], 'unknown', row.get('availability_checked_at'), tx.session):
                await self.periods.transition('master', [row['_id']], 'unknown', at, tx.session)
                await self.presence.pause_observations(name, at, tx.session)
                logger.info('Observation gap for %s on %s', name, 'shutdown' if stopping else 'recovery')

        for name in await self.repo.ping_targets():
            await transact(partial(pause, name))

    async def get_configuration_card(self, master_id: str) -> MasterConfigurationProjectionSchema:
        return await self.repo.get({'master_id': master_id}, projection_model=MasterConfigurationProjectionSchema)

    async def get_configuration(self, master_id: str) -> MasterConfigurationViewSchema:
        return configuration_view(await self.get_configuration_card(master_id))

    async def on_connect(self, name: str, last_check: datetime | None) -> None:
        try:
            await self.refresh_configuration(name, since=last_check or utc_now())
        except Exception as exc:
            logger.warning('Configuration unavailable on connection to %s (%s)', name, type(exc).__name__)

    async def refresh_configuration(
        self, master_id: str, *, since: datetime | None = None
    ) -> MasterConfigurationViewSchema:
        from saltbox_core.event_bus.redis.app import get_faststream_broker
        from saltbox_core.event_bus.redis.masters_bus import send_message_and_wait_response_to_master

        master = await self.get_accepted_by_master_id(master_id)
        error: ConfigurationError | None = None
        try:
            async with exchange_lock(master.id) as lock:
                card = await self.get_configuration_card(master_id)
                if card.id != master.id or card.status != MasterStatus.ACCEPTED:
                    raise ConfigurationExchangeException()
                # Another connection signal may have refreshed the card while we waited.
                if since and card.configuration and card.configuration.confirmed_at > utc(since):
                    return configuration_view(card)
                data = await send_message_and_wait_response_to_master(
                    CoreEmptyMessage(master=master_id), 'configuration', broker=get_faststream_broker()
                )
                if isinstance(data, dict) and (
                    data.get('schema_version') != 1
                    or (isinstance(data.get('configuration'), dict) and 'managed' not in data['configuration'])
                ):
                    error = 'unsupported'
                else:
                    reply = BridgeConfigurationResponse.model_validate(data)
                    if reply.master != master_id:
                        error = 'invalid_response'
                    elif reply.configuration is None:
                        error = reply.error
                    else:
                        await self.record_configuration(card, reply.configuration, lock)
        except (ValueError, TypeError, InvalidConfigurationException):
            error = 'invalid_response'
        except (TimeoutResponseToMasterException, RedisError, OSError, ConfigurationExchangeException):
            error = 'unsupported' if await missing_configuration_channel(master_id) else 'unavailable'
        if error:
            logger.warning('Configuration refresh for %s failed (%s)', master_id, error)
        view = await self.get_configuration(master_id)
        view.error = error
        if error == 'unsupported':
            view.editable = False
        return view

    async def record_configuration(
        self,
        card: MasterConfigurationProjectionSchema,
        snapshot: ControllerConfiguration,
        lock: Lock,
        context: AuditRequestContext | None = None,
    ) -> None:
        previous = card.get_snapshot()
        fields = snapshot_fields(snapshot)
        if not await lock.owned():
            raise ConfigurationExchangeException()
        await self.repo.update({'_id': card.id, 'status': MasterStatus.ACCEPTED}, fields)
        if previous is None:
            return
        changes = audit.differences(previous, snapshot, external=context is None)
        if changes:
            await audit.publish(card, 'save' if context else 'external', changes, context or audit.actor())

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

    @staticmethod
    def _validate_status_update(
        data: MasterUpdateSchema | dict[str, Any], operator: MongoUpdateOperator, exclude_unset: bool
    ) -> None:
        # Only reject() closes both the controller and client periods.
        fields = data.model_dump(exclude_unset=exclude_unset) if isinstance(data, MasterUpdateSchema) else data
        if operator == MongoUpdateOperator.rename:
            if 'status' not in fields.values():
                return
        elif fields.get('status') != MasterStatus.REJECTED:
            return
        msg = 'Use reject() to reject a controller'
        raise SaltBoxValidationException(msg)

    @override
    async def update(
        self,
        query: dict[str, Any] | PyObjectId,
        data: MasterUpdateSchema | dict[str, Any],
        exclude_unset: bool = True,
        *,
        operator: MongoUpdateOperator = MongoUpdateOperator.set,
        session: MongoAsyncClientSession | None = None,
    ) -> PyObjectId:
        self._validate_status_update(data, operator, exclude_unset)
        return await super().update(query, data, exclude_unset, operator=operator, session=session)

    @override
    async def update_or_create(
        self,
        query: dict[str, Any],
        data: dict[str, Any],
        exclude_unset: bool = True,
        *,
        operator: MongoUpdateOperator = MongoUpdateOperator.set,
        session: MongoAsyncClientSession | None = None,
    ) -> PyObjectId:
        self._validate_status_update(data, operator, exclude_unset)
        return await super().update_or_create(query, data, exclude_unset, operator=operator, session=session)

    @override
    async def bulk_update(
        self,
        query: dict[str, Any] | PyObjectId,
        data: MasterUpdateSchema | dict[str, Any],
        exclude_unset: bool = True,
        *,
        operator: MongoUpdateOperator = MongoUpdateOperator.set,
        session: MongoAsyncClientSession | None = None,
    ) -> list[PyObjectId]:
        self._validate_status_update(data, operator, exclude_unset)
        return await super().bulk_update(query, data, exclude_unset, operator=operator, session=session)

    async def accept(
        self,
        query: dict[str, Any] | PyObjectId,
        *,
        session: MongoAsyncClientSession | None = None,
        audit_event: OperationResult | None = None,
    ) -> MasterModel:
        obj_id = await self.update(query=query, data={'status': MasterStatus.ACCEPTED}, session=session)
        if audit_event is not None and session is None:
            audit_event.complete()
        return await self.get(query=obj_id, session=session)

    async def reject(
        self,
        query: dict[str, Any] | PyObjectId,
        *,
        session: MongoAsyncClientSession | None = None,
    ) -> MasterModel:
        async def pause(current: MongoAsyncClientSession) -> MasterModel:
            obj_id = await self.repo.update(
                query=query,
                data={
                    'status': MasterStatus.REJECTED,
                    'availability': 'unknown',
                    'availability_checked_at': None,
                },
                session=current,
            )
            master = await self.get(query=obj_id, session=current)
            now = utc_now()
            await self.periods.transition('master', [obj_id], 'unknown', now, current)
            await self.presence.pause_observations(master.master_id, now, current)
            return master

        if session is not None:
            async with get_mongo_session_with_transaction(session) as current:
                return await pause(current)
        return await transact(lambda tx: pause(tx.session))

    @override
    async def delete(
        self, query: dict[str, Any] | PyObjectId, *, session: MongoAsyncClientSession | None = None
    ) -> int:
        return await self._delete(query, session, single=True)

    @override
    async def delete_many(self, query: dict[str, Any], *, session: MongoAsyncClientSession | None = None) -> int:
        return await self._delete(query, session, single=False)

    async def _delete(
        self, query: dict[str, Any] | PyObjectId, session: MongoAsyncClientSession | None, *, single: bool
    ) -> int:
        async def remove(current: MongoAsyncClientSession) -> int:
            if single:
                masters = [await self.get(query, session=current, projection_model=EmptyModel)]
            else:
                masters = await self.get_list(query, session=current, projection_model=EmptyModel)
            if not masters:
                return 0
            ids = {'$in': [master.id for master in masters]}
            count = await self.repo.delete_many({'_id': ids}, session=current)
            await self.periods.delete_many({'kind': 'master', 'subject_id': ids}, session=current)
            return count

        if session is None:
            return await transact(lambda tx: remove(tx.session))
        async with get_mongo_session_with_transaction(session) as current:
            return await remove(current)

    async def get_accepted_list(
        self,
        *,
        session: MongoAsyncClientSession | None = None,
    ) -> list[MasterModel]:
        return await self.get_list(query={'status': 'accepted'}, skip=0, limit=0, session=session)


def get_master_service(
    repo: Annotated[MasterRepository, Depends(get_master_repository)],
    presence: PresenceServiceDependency,
) -> MasterService:
    return MasterService(
        repo,
        periods=presence.periods,
        presence=presence,
    )


MasterServiceDependency = Annotated[MasterService, Depends(get_master_service)]
