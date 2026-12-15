from datetime import datetime
from time import time_ns
from typing import Annotated, Any, override

from fastapi import Depends
from pymongo.asynchronous.client_session import AsyncClientSession as MongoAsyncClientSession
from redis.exceptions import RedisError

from saltbox_bridge_messages import BridgeConfigurationResponse, ControllerConfiguration, CoreEmptyMessage, MasterStatus
from saltbox_core.config import logger
from saltbox_core.masters.exceptions import TimeoutResponseToMasterException
from saltbox_core.masters.repositories.configuration import MasterConfigurationRepository
from saltbox_core.masters.repositories.master_repository import (
    PRESENCE_MODE_KEYS,
    MasterRepository,
    get_master_repository,
)
from saltbox_core.masters.schemas.configuration import (
    ConfigurationAttempt,
    ConfigurationChange,
    ConfigurationError,
    ConfigurationRevisionInfo,
    ConfigurationState,
    MasterConfigurationModel,
    MasterConfigurationProjection,
    MasterConfigurationView,
)
from saltbox_core.masters.schemas.master_schemas import (
    MasterCreateSchema,
    MasterModel,
    MasterUpdateSchema,
)
from saltbox_core.masters.services.configuration import (
    ACTIVE,
    compare_snapshots,
    configuration_view,
    confirms_pending,
    is_applied,
    missing_configuration_channel,
)
from saltbox_core.monitoring.controllers import check_masters, check_one
from saltbox_core.monitoring.periods import History, PeriodRepository, Window
from saltbox_core.monitoring.presence import PresenceService, get_presence_service
from saltbox_core.monitoring.timing import missed_at
from saltbox_sdk.db.mongo.schemas_base import EmptyModel, PyObjectId
from saltbox_sdk.db.mongo.transaction import MongoTransaction, transact
from saltbox_sdk.db.schemas_base import PaginatedResponse
from saltbox_sdk.serivces.mongo_base_service import MongoBaseService
from saltbox_sdk.utilities.helpers import utc_now


def matches_attempt(
    version: MasterConfigurationModel | None, attempt: ConfigurationAttempt | None, *, outdated: bool
) -> bool:
    last = version.latest if version else None
    if last and last.result in ACTIVE:
        if not attempt or last.operation_id != attempt.operation_id:
            return False
        # A later status poll can finish before the original, definitive receipt.
        return (
            not outdated
            or attempt.result not in ACTIVE
            or (last.result == 'unknown' and attempt.result == 'restarting')
        )
    return not outdated and attempt is None


def update_attempt(version: MasterConfigurationModel, attempt: ConfigurationAttempt) -> None:
    version.attempts[-1] = attempt
    if attempt.result == 'restarting':
        version.status = 'applying'
    elif attempt.result == 'unconfirmed':
        version.status = 'unconfirmed'
    elif attempt.result not in (*ACTIVE, 'applied', 'saved'):
        version.status = 'failed'


class MasterService(MongoBaseService[MasterRepository, MasterModel, MasterCreateSchema, MasterUpdateSchema]):
    def __init__(
        self,
        repo: MasterRepository,
        configurations: MasterConfigurationRepository,
        periods: PeriodRepository,
        presence: PresenceService,
    ) -> None:
        super().__init__(repo)
        self.configurations = configurations
        self.periods = periods
        self.presence = presence

    async def availability_history(self, master_id: str, window: Window) -> History:
        async def read(tx: MongoTransaction) -> History:
            master = await self.repo.get({'master_id': master_id}, projection_model=EmptyModel, session=tx.session)
            row = await self.repo.ping_deadlines(master.id, session=tx.session)
            return await self.periods.history(
                'master', master.id, window, missed_at(row, utc_now()), session=tx.session
            )

        return await transact(read)

    async def ping_accepted(self) -> dict[str, str]:
        return await check_masters(self.repo, self.periods)

    async def due_controllers(self) -> list[str]:
        return await self.repo.ping_targets(utc_now())

    async def ping_due(self, name: str) -> str:
        return await check_one(self.repo, self.periods, name, manual=False)

    async def current_version(
        self, master: MasterConfigurationProjection, *, tx: MongoTransaction | None = None
    ) -> MasterConfigurationModel | None:
        if not master.configuration or not master.configuration.revision:
            return None
        return await self.configurations.get_revision(
            master.id, master.configuration.revision, session=tx.session if tx else None
        )

    async def get_configuration(self, master_id: str) -> MasterConfigurationView:
        async def read(tx: MongoTransaction) -> tuple[MasterConfigurationView, bool]:
            master = await self.repo.get(
                {'master_id': master_id}, projection_model=MasterConfigurationProjection, session=tx.session
            )
            view = configuration_view(master, await self.current_version(master, tx=tx))
            if not view.operation and view.revision > 1:
                view.operation = await self.configurations.last_operation(master.id, session=tx.session)
            return view, master.configuration is None or view.error == 'unavailable'

        view, check_channel = await transact(read)
        if check_channel and await missing_configuration_channel(master_id):
            view.error = 'unsupported'
        return view

    async def configuration_history(
        self, master_id: str, skip: int, limit: int
    ) -> PaginatedResponse[ConfigurationRevisionInfo]:
        master = await self.repo.get({'master_id': master_id}, projection_model=EmptyModel)
        history = self.configurations
        query = {'controller_id': master.id}
        # Include the preceding snapshot for the last visible revision, even across pages.
        versions = await history.history(master.id, skip=skip, limit=limit + 1)
        items = [
            ConfigurationRevisionInfo(
                revision=version.revision,
                confirmed_at=version.history_time,
                actor=(version.latest.actor_name or version.latest.actor) if version.latest else None,
                result=version.latest.result if version.latest else None,
                changes=compare_snapshots(versions[index + 1].target, version.target)
                if index + 1 < len(versions)
                else [],
            )
            for index, version in enumerate(versions[:limit])
        ]
        return PaginatedResponse[ConfigurationRevisionInfo](data=items, total=await history.count(query))

    async def compare_configuration(
        self, master_id: str, from_revision: int, to_revision: int
    ) -> list[ConfigurationChange]:
        master = await self.repo.get({'master_id': master_id}, projection_model=EmptyModel)
        history = self.configurations
        before = await history.get_revision(master.id, from_revision, catalog=False)
        if from_revision == to_revision:
            return []
        after = await history.get_revision(master.id, to_revision, catalog=False)
        return compare_snapshots(before.target, after.target)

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
        attempt: ConfigurationAttempt | None = None,
    ) -> None:
        checked_at = utc_now()
        query = {'_id': master.id, 'master_id': master.master_id, 'status': MasterStatus.ACCEPTED}

        async def work(tx: MongoTransaction) -> None:
            current = await self.repo.get(query, projection_model=MasterConfigurationProjection, session=tx.session)
            latest_request = current.configuration.request_time_us if current.configuration else 0
            previous = await self.current_version(current, tx=tx)
            if not matches_attempt(previous, attempt, outdated=latest_request >= request_time_us):
                return

            state = ConfigurationState(
                request_time_us=max(latest_request, request_time_us),
                checked_at=checked_at,
                error=error,
                confirmed_at=current.configuration.confirmed_at if current.configuration else None,
                revision=previous.revision if previous else 0,
            )
            if previous and attempt:
                update_attempt(previous, attempt)
            observed = previous
            changed = snapshot is not None and (not previous or previous.snapshot != snapshot)
            if snapshot is not None:
                state.confirmed_at = checked_at
                if previous:
                    await self._pause_if_restarted(
                        master.master_id, previous.snapshot, snapshot, attempt, checked_at, tx
                    )
                if changed or attempt:
                    observed = self._observe(master.id, state, previous, snapshot)

            # Serialize writers on the controller before inserting a new revision.
            await self.repo.update(query, {'configuration': state.model_dump()}, session=tx.session)
            if previous and (attempt or (changed and observed is previous)):
                await self.configurations.store(previous, tx, snapshot_changed=changed and observed is previous)
            if observed and observed is not previous:
                await self.configurations.store(observed, tx, new=True)

        await transact(work)

    async def _pause_if_restarted(
        self,
        name: str,
        previous: ControllerConfiguration,
        current: ControllerConfiguration,
        attempt: ConfigurationAttempt | None,
        checked_at: datetime,
        tx: MongoTransaction,
    ) -> None:
        if any(previous.running.salt.get(key) != current.running.salt.get(key) for key in PRESENCE_MODE_KEYS):
            # A TCP event during restart still belongs to the old transport.
            boundary = checked_at
        elif attempt and attempt.result == 'applied':
            boundary = attempt.requested_at
        else:
            return
        await self.presence.pause_observations(name, boundary, tx.session)

    @staticmethod
    def _observe(
        controller_id: PyObjectId,
        state: ConfigurationState,
        version: MasterConfigurationModel | None,
        snapshot: ControllerConfiguration,
    ) -> MasterConfigurationModel:
        now = state.checked_at
        pending = not is_applied(snapshot)
        if version:
            target = version.target
            changes = compare_snapshots(target, snapshot)
            if not changes or (not version.applied_at and not pending and confirms_pending(target, changes)):
                version.saved_at = version.saved_at or now
                if not pending:
                    version.applied_at = version.applied_at or now
                if not version.latest or version.latest.result in {'saved', 'applied'} or changes:
                    version.status = 'saved' if pending else 'applied'
                version.snapshot = snapshot
                return version
            if target is not version.snapshot and not compare_snapshots(version.snapshot, snapshot):
                # Rejection before writing: refresh the token, preserve the proposed edit.
                version.snapshot = snapshot
                return version
        # The controller reported a different file or a partial application.
        state.revision += 1
        return MasterConfigurationModel(
            _id=PyObjectId(),
            controller_id=controller_id,
            revision=state.revision,
            snapshot=snapshot,
            created_at=now,
            saved_at=now,
            applied_at=None if pending else now,
            status='saved' if pending else 'applied',
        )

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
            await self.periods.transition(
                'master', [obj_id], master.master_id, 'unknown', missed_at(deadlines, now) or now, current
            )
            await self.presence.pause_observations(master.master_id, now, current)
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
            await self.periods.delete_many({'kind': 'master', 'subject_id': master.id}, session=current)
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
    presence = get_presence_service(repo)
    return MasterService(
        repo,
        configurations=MasterConfigurationRepository(repo.collection.database),
        periods=presence.periods,
        presence=presence,
    )
