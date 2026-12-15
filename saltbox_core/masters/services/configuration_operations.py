from __future__ import annotations

import asyncio
from time import time, time_ns
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4

from pydantic import ValidationError
from redis.exceptions import RedisError

from saltbox_bridge_messages import (
    Action,
    BridgeConfigurationCommandResponse,
    ConfigurationValues,
    ControllerConfiguration,
    CoreConfigurationCommandRequest,
    MasterStatus,
    decode_value,
    fingerprint,
    public_name,
    value_kind,
)
from saltbox_core.config import logger
from saltbox_core.masters.exceptions import (
    ConfigurationConflictException,
    ConfigurationExchangeException,
    InvalidConfigurationException,
    TimeoutResponseToMasterException,
)
from saltbox_core.masters.repositories.configuration import ConfigurationOperationRepository
from saltbox_core.masters.schemas.configuration import (
    ConfigurationUpdate,
    MasterConfigurationProjection,
    MasterConfigurationView,
    OperationReason,
    OperationRecord,
    OperationStatus,
)
from saltbox_core.masters.services.configuration import (
    ACTIVE,
    CONFIRMATION_TIMEOUT,
    SECTIONS,
    configuration_view,
    effective_saved,
)
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.mongo.transaction import MongoTransaction, transact
from saltbox_sdk.exceptions import ObjectNotFoundException, ObjectUpdateException
from saltbox_sdk.utilities.helpers import utc_now

if TYPE_CHECKING:
    from saltbox_core.masters.schemas.master_schemas import MasterModel
    from saltbox_core.masters.services.master_service import MasterService


def validate_custom(view: MasterConfigurationView, name: str, value: Any, exists: bool) -> None:
    if view.catalog is None or name == 'saltbox_bridge' or not public_name(name):
        msg = 'Unavailable option'
        raise InvalidConfigurationException(msg)
    if value is None and exists:
        return
    if not isinstance(value, str):
        msg = 'Expected JSON value'
        raise InvalidConfigurationException(msg)
    try:
        decoded = decode_value(value)
        if name == 'worker_pools' and not decoded:
            raise ValueError
        kind = value_kind(decoded)
    except ValueError:
        msg = 'Invalid additional option'
        raise InvalidConfigurationException(msg) from None
    if name in view.catalog and kind not in view.catalog[name].kinds:
        msg = 'Unexpected option type'
        raise InvalidConfigurationException(msg)


def validate_edits(
    view: MasterConfigurationView, body: ConfigurationUpdate, changes: dict[str, dict[str, Any]]
) -> None:
    rows = {(row.section, row.name): row for row in view.parameters}
    for change in body.changes:
        row = rows.get((change.section, change.name))
        if change.custom:
            if change.section != 'salt' or (row and row.kind != 'custom') or change.name in changes['custom']:
                msg = 'Invalid or duplicate option'
                raise InvalidConfigurationException(msg)
            validate_custom(view, change.name, change.value, row is not None and 'saved' in row.values)
            changes['custom'][change.name] = change.value
            continue
        if row is None or row.kind == 'custom' or change.name in changes[change.section]:
            msg = 'Unknown or duplicate parameter'
            raise InvalidConfigurationException(msg)
        value = change.value
        # Salt accepts fractional intervals in existing files but truncates them in Maintenance.
        if row.kind == 'integer' and value is not None and type(value) is not int:
            msg = 'Expected integer'
            raise InvalidConfigurationException(msg)
        if isinstance(value, (int, float)) and (
            (row.minimum is not None and value < row.minimum) or (row.maximum is not None and value > row.maximum)
        ):
            msg = 'Invalid parameter range'
            raise InvalidConfigurationException(msg)
        changes[change.section][change.name] = value


def build_changes(view: MasterConfigurationView, body: ConfigurationUpdate) -> ConfigurationValues:
    changes: dict[str, dict[str, Any]] = {'salt': {}, 'bridge': {}, 'custom': {}}
    if body.action in {'save', 'save_apply'}:
        validate_edits(view, body, changes)
    if body.action not in {'save', 'save_apply'} and body.changes:
        msg = 'Unexpected changes'
        raise InvalidConfigurationException(msg)
    if body.action != 'apply' and not any(changes.values()):
        msg = 'Empty change set'
        raise InvalidConfigurationException(msg)
    if body.action == 'apply' and not any(row.pending for row in view.parameters):
        msg = 'No applicable configuration'
        raise ConfigurationConflictException(msg)
    try:
        options = ConfigurationValues.model_validate(changes)
        saved = {row.name: row.values.get('saved') for row in view.parameters if row.section == 'salt'}
        saved.update(changes['salt'])
        if saved.get('publish_port') is not None and saved['publish_port'] == saved.get('ret_port'):
            msg = 'Conflicting ports'
            raise InvalidConfigurationException(msg)
        return options
    except ValidationError:
        msg = 'Invalid configuration'
        raise InvalidConfigurationException(msg) from None


async def exchange(
    master_id: str, record: OperationRecord, action: Action, expected: str
) -> BridgeConfigurationCommandResponse:
    from saltbox_core.event_bus.redis.app import get_faststream_broker
    from saltbox_core.event_bus.redis.masters_bus import send_message_and_wait_response_to_master

    command = CoreConfigurationCommandRequest(
        master=master_id,
        operation_id=UUID(record.operation_id),
        nonce=uuid4(),
        issued=int(time()),
        expected=expected,
        changes=record.changes,
        action=action,
    )
    try:
        raw = await send_message_and_wait_response_to_master(
            command, 'configuration_command', broker=get_faststream_broker(), response_timeout=6
        )
        receipt = BridgeConfigurationCommandResponse.model_validate(raw)
    except (ValueError, TypeError) as exc:
        raise ConfigurationExchangeException() from exc
    if receipt.master != master_id or receipt.operation_id != command.operation_id or receipt.nonce != command.nonce:
        raise ConfigurationExchangeException()
    return receipt


def confirmed_values(record: OperationRecord, snapshot: ControllerConfiguration, applied: bool) -> bool:
    saved = snapshot.saved.model_dump()
    running = snapshot.running.model_dump()
    if any(snapshot.saved.custom.get(name) != value for name, value in record.changes.custom.items()):
        return False
    if applied and snapshot.saved.custom != snapshot.running.custom:
        return False
    for section, changes in record.changes.model_dump(exclude={'custom'}).items():
        if any(name not in saved[section] or saved[section][name] != value for name, value in changes.items()):
            return False
    return not applied or all(
        key in running[group] and running[group][key] in (value, effective_saved(snapshot, group, key))
        for group in SECTIONS
        for key, value in saved[group].items()
    )


class ConfigurationOperations:
    def __init__(self, service: MasterService) -> None:
        self.service = service
        self.journal = ConfigurationOperationRepository(service.repo.collection.database)

    async def submit(
        self, master_id: str, body: ConfigurationUpdate, actor: str, actor_name: str | None = None
    ) -> MasterConfigurationView:
        master = await self.service.get_accepted_by_master_id(master_id)
        current = await self.service.repo.get(master.id, projection_model=MasterConfigurationProjection)
        view = configuration_view(current)
        uid = str(body.operation_id)
        lookup = {'controller_id': master.id, 'operation_id': uid}
        if await self.journal.exists(lookup):
            existing = await self.journal.get(lookup)
            if existing.actor != actor or existing.request_hash != fingerprint(body):
                msg = 'Operation already exists'
                raise ConfigurationConflictException(msg)
            return await self.service.get_configuration(master_id)
        state = current.configuration
        if not state or not state.snapshot or state.revision != body.revision or view.edit_token != body.edit_token:
            msg = 'Stale configuration'
            raise ConfigurationConflictException(msg)
        if state.error or view.stale or not view.editable:
            msg = 'Stale or incompatible configuration'
            raise ConfigurationConflictException(msg)
        changes = build_changes(view, body)
        status = OperationStatus(
            operation_id=uid, actor=actor, action=body.action, requested_at=utc_now(), result='sending'
        )
        record = OperationRecord(
            _id=PyObjectId(),
            controller_id=master.id,
            revision=body.revision,
            actor_name=actor_name,
            request_hash=fingerprint(body),
            changes=changes,
            **status.model_dump(),
        )

        async def reserve(tx: MongoTransaction) -> None:
            query = {
                '_id': master.id,
                'status': MasterStatus.ACCEPTED,
                'configuration.revision': body.revision,
                'configuration.snapshot.source_revision': body.edit_token,
                'configuration.error': state.error,
                'configuration_operation.result': {'$nin': list(ACTIVE)},
            }
            await self.service.repo.update(query, {'configuration_operation': status.model_dump()}, session=tx.session)
            record.id = await self.journal.create(record.model_dump(exclude={'id'}), session=tx.session)

        try:
            await transact(reserve)
        except (ObjectNotFoundException, ObjectUpdateException):
            msg = 'Concurrent configuration change'
            raise ConfigurationConflictException(msg) from None
        expected = fingerprint(state.snapshot)
        await self.dispatch(master, record, body.action, expected)
        return await self.service.get_configuration(master_id)

    async def reconcile(self, master: MasterModel) -> bool:
        current = await self.service.repo.get(master.id, projection_model=MasterConfigurationProjection)
        status = current.configuration_operation
        if not status or status.result not in ACTIVE:
            return False
        record = await self.journal.get({'controller_id': master.id, 'operation_id': status.operation_id})
        await self.dispatch(master, record, 'status', '')
        # After expiry the next refresh must read the live configuration, even if the
        # first trigger is a late startup notification rather than an operator request.
        return utc_now() - record.requested_at < CONFIRMATION_TIMEOUT

    @staticmethod
    async def send(
        master: MasterModel, record: OperationRecord, action: Action, expected: str
    ) -> tuple[BridgeConfigurationCommandResponse | None, OperationReason | None]:
        reason: OperationReason
        remaining = (record.requested_at + CONFIRMATION_TIMEOUT - utc_now()).total_seconds()
        if remaining <= 0:
            return None, 'timeout'
        try:
            async with asyncio.timeout(remaining):
                reply = await exchange(master.master_id, record, action, expected)
            return reply, record.reason if reply.result == 'unknown' else None
        except (TimeoutError, TimeoutResponseToMasterException):
            reason = 'timeout'
        except (RedisError, OSError):
            reason = 'transport'
        except ConfigurationExchangeException:
            reason = 'invalid_response'
        except Exception:
            reason = 'internal'
            logger.exception(
                'Unexpected configuration exchange failure on %s for %s', master.master_id, record.operation_id
            )
        logger.warning('Controller %s configuration operation %s: %s', master.master_id, record.operation_id, reason)
        return None, reason

    async def dispatch(self, master: MasterModel, record: OperationRecord, action: Action, expected: str) -> None:
        requested = time_ns() // 1000
        reply, reason = await self.send(master, record, action, expected)
        snapshot = reply.snapshot if reply else None
        result = await self.verify_result(record, reply)
        if result == 'unconfirmed' or (not snapshot and result in {'failed', 'conflict', 'invalid'}):
            # A timeout can carry an old receipt. Require a fresh read before another write.
            await self.service.record_configuration(master, requested, None, 'unavailable')
        elif snapshot:
            # The first receipt of a restart confirms the saved values only.
            outcome = 'saved' if result == 'restarting' else result
            if outcome in {'saved', 'applied'}:
                await self.service.record_configuration(
                    master, requested, snapshot, None, actor=record.actor_name or record.actor, result=outcome
                )
            else:
                await self.service.record_configuration(master, requested, snapshot, None)

        async def finish(tx: MongoTransaction) -> None:
            query = {
                '_id': master.id,
                'status': MasterStatus.ACCEPTED,
                'configuration_operation.operation_id': record.operation_id,
                'configuration_operation.result': {'$in': list(ACTIVE)},
            }
            status = OperationStatus.model_validate(record, from_attributes=True)
            status.result = result
            status.reason = reason
            await self.service.repo.update(query, {'configuration_operation': status.model_dump()}, session=tx.session)
            await self.journal.update(record.id, {'result': result, 'reason': reason}, session=tx.session)

        try:
            await transact(finish)
        except ObjectNotFoundException:
            # Another status poll already recorded the terminal result.
            return

    async def verify_result(self, record: OperationRecord, reply: BridgeConfigurationCommandResponse | None) -> str:
        if utc_now() - record.requested_at >= CONFIRMATION_TIMEOUT:
            return 'unconfirmed'
        if not reply or reply.result in {'unknown', 'restarting'}:
            return reply.result if reply else 'unknown'
        result = reply.result
        snapshot = reply.snapshot
        if result in {'saved', 'applied'}:
            if not snapshot or not confirmed_values(record, snapshot, result == 'applied'):
                result = 'failed'
        if result == 'applied' and record.action in {'apply', 'save_apply'} and snapshot:
            original = await self.service.configuration_revision(record.controller_id, record.revision)
            expected_values = original.saved.model_dump(exclude={'custom'})
            custom = original.saved.custom.copy()
            for name, value in record.changes.custom.items():
                if value is None:
                    custom.pop(name, None)
                else:
                    custom[name] = value
            for group, items in record.changes.model_dump(exclude={'custom'}).items():
                expected_values[group].update(items)
            if snapshot.saved.custom != custom or snapshot.saved.model_dump(exclude={'custom'}) != expected_values:
                result = 'failed'
        return result
