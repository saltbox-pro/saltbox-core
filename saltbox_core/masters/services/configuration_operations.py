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
from saltbox_core.masters.schemas.configuration import (
    ConfigurationAttempt,
    ConfigurationError,
    ConfigurationUpdateRequestSchema,
    MasterConfigurationModel,
    MasterConfigurationProjection,
    MasterConfigurationView,
    OperationReason,
)
from saltbox_core.masters.services.configuration import (
    ACTIVE,
    CONFIRMATION_TIMEOUT,
    compare_snapshots,
    configuration_view,
    is_applied,
)
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.mongo.transaction import MongoTransaction, transact
from saltbox_sdk.utilities.helpers import utc_now

if TYPE_CHECKING:
    from saltbox_core.masters.schemas.master_schemas import MasterModel
    from saltbox_core.masters.services.master_service import MasterService


def validate_custom(view: MasterConfigurationView, name: str, value: Any, exists: bool) -> None:
    if view.catalog is None or name == 'saltbox_bridge' or not public_name(name, allow_legacy=value is None and exists):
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
    view: MasterConfigurationView, body: ConfigurationUpdateRequestSchema, changes: dict[str, dict[str, Any]]
) -> None:
    rows = {(row.section, row.name): row for row in view.parameters}
    for change in body.changes:
        row = rows.get((change.section, change.name))
        if change.custom:
            if change.section != 'salt' or (row and row.kind != 'custom') or change.name in changes['custom']:
                msg = 'Invalid or duplicate option'
                raise InvalidConfigurationException(msg)
            exists = row is not None and ('saved' in row.values or body.action == 'save_apply')
            validate_custom(view, change.name, change.value, exists)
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
    # A previous save may already have removed the override. Keep the pending
    # restart, but never ask Bridge to remove the same entry a second time.
    changes['custom'] = {
        name: value
        for name, value in changes['custom'].items()
        if value is not None or 'saved' in rows['salt', name].values
    }


def build_changes(view: MasterConfigurationView, body: ConfigurationUpdateRequestSchema) -> ConfigurationValues:
    changes: dict[str, dict[str, Any]] = {'salt': {}, 'bridge': {}, 'custom': {}}
    if body.action in {'save', 'save_apply'}:
        validate_edits(view, body, changes)
    if body.action not in {'save', 'save_apply'} and body.changes:
        msg = 'Unexpected changes'
        raise InvalidConfigurationException(msg)
    if body.action != 'apply' and not body.changes:
        msg = 'Empty change set'
        raise InvalidConfigurationException(msg)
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
    master_id: str, record: ConfigurationAttempt, action: Action, expected: str
) -> BridgeConfigurationCommandResponse:
    from saltbox_core.event_bus.redis.app import get_faststream_broker
    from saltbox_core.event_bus.redis.masters_bus import send_message_and_wait_response_to_master

    command = CoreConfigurationCommandRequest(
        master=master_id,
        operation_id=UUID(record.operation_id),
        nonce=uuid4(),
        issued=int(time()),
        expected=expected,
        changes=ConfigurationValues(salt={}, bridge={}) if action == 'apply' else record.changes,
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


def confirmed_values(expected: ConfigurationValues, snapshot: ControllerConfiguration, applied: bool) -> bool:
    return expected == snapshot.saved and (not applied or is_applied(snapshot))


class ConfigurationOperations:
    def __init__(self, service: MasterService) -> None:
        self.service = service

    async def submit(
        self, master_id: str, body: ConfigurationUpdateRequestSchema, actor: str, actor_name: str | None = None
    ) -> MasterConfigurationView:
        master = await self.service.get_accepted_by_master_id(master_id)
        uid = str(body.operation_id)
        digest = fingerprint(body)
        requested = utc_now()

        async def reserve(tx: MongoTransaction) -> MasterConfigurationModel | None:
            versions = self.service.configurations
            existing = await versions.get_attempt(master.id, uid, session=tx.session)
            if existing:
                if existing.actor != actor or existing.request_hash != digest:
                    msg = 'Operation already exists'
                    raise ConfigurationConflictException(msg)
                return None

            current = await self.service.repo.get(
                {'_id': master.id, 'status': MasterStatus.ACCEPTED},
                projection_model=MasterConfigurationProjection,
                session=tx.session,
            )
            version = await self.service.current_version(current, tx=tx)
            view = configuration_view(current, version)
            if (
                not current.configuration
                or not version
                or not view.editable
                or view.revision != body.revision
                or view.edit_token != body.edit_token
            ):
                msg = 'Stale or incompatible configuration'
                raise ConfigurationConflictException(msg)

            record = ConfigurationAttempt(
                operation_id=uid,
                actor=actor,
                actor_name=actor_name,
                action=body.action,
                request_hash=digest,
                changes=build_changes(view, body),
                requested_at=requested,
                result='sending',
            )
            # A failed write is retried in place. A different edit owns a new version.
            try:
                target = version.snapshot.saved.with_changes(record.changes)
            except ValidationError:
                msg = 'Invalid combined configuration'
                raise InvalidConfigurationException(msg) from None
            if (
                body.action in {'apply', 'save_apply'}
                and target == version.snapshot.saved
                and not any(row.pending for row in view.parameters)
            ):
                msg = 'No applicable configuration'
                raise ConfigurationConflictException(msg)

            new = target != version.target.saved
            if new:
                version = MasterConfigurationModel(
                    _id=PyObjectId(),
                    controller_id=master.id,
                    revision=version.revision + 1,
                    snapshot=version.snapshot,
                    created_at=requested,
                    status='saving',
                )
            version.attempts.append(record)
            version.status = 'saving' if body.action == 'save' else 'applying'
            current.configuration.revision = version.revision
            await self.service.repo.update(
                {'_id': master.id, 'status': MasterStatus.ACCEPTED},
                {'configuration': current.configuration.model_dump()},
                session=tx.session,
            )
            await versions.store(version, tx, new=new)
            return version

        reserved = await transact(reserve)
        if reserved:
            await self.dispatch(master, reserved, body.action)
        return await self.service.get_configuration(master_id)

    async def reconcile(self, master: MasterModel) -> bool:
        version = await self.service.configurations.latest(master.id)
        if not version or not version.latest or version.latest.result not in ACTIVE:
            return False
        await self.dispatch(master, version, 'status')
        # After expiry the next refresh must read the live configuration, even if the
        # first trigger is a late startup notification rather than an operator request.
        return utc_now() - version.latest.requested_at < CONFIRMATION_TIMEOUT

    @staticmethod
    async def send(
        master: MasterModel, record: ConfigurationAttempt, action: Action, expected: str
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

    async def dispatch(self, master: MasterModel, version: MasterConfigurationModel, action: Action) -> None:
        record = version.attempts[-1]
        requested = time_ns() // 1000
        expected = '' if action == 'status' else fingerprint(version.snapshot)
        if action == 'save_apply' and version.saved_at:
            action = 'apply'

        reply, reason = await self.send(master, record, action, expected)
        snapshot = reply.snapshot if reply else None
        result: str = reply.result if reply else 'unknown'
        if utc_now() - record.requested_at >= CONFIRMATION_TIMEOUT:
            result = 'unconfirmed'
        elif result in {'saved', 'applied'} and (
            not snapshot or not confirmed_values(version.target.saved, snapshot, result == 'applied')
        ):
            result = 'failed'
        # A concurrent edit cannot replace the version while we are waiting for its receipt.
        if result == 'unknown' or (result == 'restarting' and snapshot and compare_snapshots(version.target, snapshot)):
            snapshot = None
        error: ConfigurationError | None = None
        if result == 'unconfirmed' or (not snapshot and result in {'failed', 'conflict', 'invalid', 'blocked'}):
            snapshot = None
            error = 'unavailable'
        updated = record.model_copy(
            update={'result': result, 'reason': reason, 'finished_at': None if result in ACTIVE else utc_now()}
        )
        await self.service.record_configuration(master, requested, snapshot, error, attempt=updated)
