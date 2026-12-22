from __future__ import annotations

import asyncio
from datetime import datetime
from time import time
from typing import Annotated, Any
from uuid import UUID, uuid4

from fastapi import BackgroundTasks, Depends
from pydantic import ValidationError
from redis.asyncio.lock import Lock
from redis.exceptions import RedisError

from saltbox_bridge_messages import (
    READ_ONLY_SALT,
    BridgeConfigurationCommandResponse,
    ConfigurationValues,
    ControllerConfiguration,
    CoreConfigurationCommandRequest,
    MasterStatus,
    decode_value,
    get_pending_parameters,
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
    ConfigurationEditorSchema,
    ConfigurationParameterSchema,
    ConfigurationUpdateRequestSchema,
    MasterConfigurationProjectionSchema,
    MasterConfigurationViewSchema,
)
from saltbox_core.masters.services import configuration_audit as audit
from saltbox_core.masters.services.configuration import configuration_view
from saltbox_core.masters.services.configuration_lock import Editor, exchange_lock
from saltbox_core.masters.services.master_service import MasterService, MasterServiceDependency
from saltbox_sdk.db.schemas_base import UserShort
from saltbox_sdk.fastapi_utils.middlewares import AuditRequestContext


def validate_custom(view: MasterConfigurationViewSchema, name: str, value: Any, exists: bool) -> None:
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


def build_target(
    view: MasterConfigurationViewSchema, body: ConfigurationUpdateRequestSchema, managed: ConfigurationValues
) -> ConfigurationValues:
    rows = {(row.section, row.name): row for row in view.parameters}
    target = managed.model_dump()
    seen = set()
    for change in body.changes:
        key = (change.section, change.name)
        row = rows.get(key)
        if key in seen or (row and not row.editable) or change.name in READ_ONLY_SALT:
            raise InvalidConfigurationException()
        seen.add(key)
        section = 'custom' if change.custom else change.section
        if change.custom:
            if change.section != 'salt' or (row and row.kind != 'custom'):
                raise InvalidConfigurationException()
            validate_custom(view, change.name, change.value, bool(row and row.managed))
        elif not row or row.kind == 'custom':
            raise InvalidConfigurationException()
        if change.reset or (change.custom and change.value is None):
            if change.value is not None or not row or not row.managed:
                raise InvalidConfigurationException()
            del target[section][change.name]
        else:
            if row:
                validate_scalar(row, change.value)
            target[section][change.name] = change.value
    try:
        return ConfigurationValues.model_validate(target)
    except ValidationError:
        raise InvalidConfigurationException() from None


def validate_scalar(row: ConfigurationParameterSchema, value: Any) -> None:
    if value is None and not row.nullable:
        raise InvalidConfigurationException()
    if row.kind == 'integer' and value is not None and type(value) is not int:
        raise InvalidConfigurationException()
    if isinstance(value, (int, float)) and (
        (row.minimum is not None and value < row.minimum) or (row.maximum is not None and value > row.maximum)
    ):
        raise InvalidConfigurationException()


async def exchange(
    master_id: str, body: ConfigurationUpdateRequestSchema, target: ConfigurationValues
) -> BridgeConfigurationCommandResponse:
    from saltbox_core.event_bus.redis.app import get_faststream_broker
    from saltbox_core.event_bus.redis.masters_bus import send_message_and_wait_response_to_master

    command = CoreConfigurationCommandRequest(
        master=master_id,
        operation_id=body.operation_id,
        nonce=uuid4(),
        issued=int(time()),
        managed=target,
        action=body.action,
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


def log_receipt_result(
    name: str, operation_id: UUID, receipt: BridgeConfigurationCommandResponse, view: MasterConfigurationViewSchema
) -> None:
    if receipt.result == 'failed':
        logger.error('Configuration operation %s failed for %s', operation_id, name)
    elif view.result == 'unknown':
        logger.warning('Unconfirmed configuration operation %s for %s', operation_id, name)


class ConfigurationOperations:
    def __init__(self, service: MasterService) -> None:
        self.service = service

    async def begin(self, name: str, user: UserShort) -> ConfigurationEditorSchema:
        master = await self.service.get_accepted_by_master_id(name)
        async with exchange_lock(master.id):
            card = await self.service.get_configuration_card(name)
            view = configuration_view(card)
            if master.id != card.id or not view.editable:
                raise ConfigurationExchangeException()
            editor = Editor(master.id, user.sub)
            await editor.acquire()
            return ConfigurationEditorSchema(session_id=editor.session_id, configuration=view)

    async def renew(self, name: str, user: UserShort, session_id: UUID) -> None:
        master = await self.service.get_accepted_by_master_id(name)
        await Editor(master.id, user.sub, session_id).renew()

    async def release(self, name: str, user: UserShort, session_id: UUID) -> None:
        master = await self.service.get_accepted_by_master_id(name)
        async with exchange_lock(master.id):
            await Editor(master.id, user.sub, session_id).release()

    async def submit(
        self, name: str, body: ConfigurationUpdateRequestSchema, user: UserShort, background: BackgroundTasks
    ) -> MasterConfigurationViewSchema:
        if body.action == 'apply' and body.changes:
            raise InvalidConfigurationException()
        master = await self.service.get_accepted_by_master_id(name)
        async with exchange_lock(master.id) as lock:
            card = await self.service.get_configuration_card(name)
            view = configuration_view(card)
            snapshot = card.get_snapshot()
            if card.id != master.id or not view.editable or not snapshot:
                raise ConfigurationExchangeException()
            editor = Editor(card.id, user.sub, body.session_id)
            if body.session_id:
                await editor.renew()
            elif body.action == 'apply':
                await editor.acquire()
            else:
                raise ConfigurationConflictException()
            try:
                target = build_target(view, body, snapshot.managed)
                if target == snapshot.managed and (body.action == 'save' or not get_pending_parameters(snapshot)):
                    view.result = 'saved' if body.action == 'save' else 'applied'
                else:
                    await editor.renew()
                    if not await lock.owned():
                        raise ConfigurationExchangeException()
                    view = await self.send(card, body, target, lock, audit.actor(user), background)
            except Exception:
                if not body.session_id:
                    await editor.release()
                raise
            await editor.release()
            return view

    async def send(
        self,
        card: MasterConfigurationProjectionSchema,
        body: ConfigurationUpdateRequestSchema,
        target: ConfigurationValues,
        lock: Lock,
        context: AuditRequestContext,
        background: BackgroundTasks,
    ) -> MasterConfigurationViewSchema:
        name = card.master_id
        view = configuration_view(card)
        try:
            receipt = await exchange(name, body, target)
        except (TimeoutResponseToMasterException, ConfigurationExchangeException, RedisError, OSError) as exc:
            logger.warning('Unconfirmed configuration operation for %s (%s)', name, type(exc).__name__)
            view.result = 'unknown'
        else:
            if receipt.result == 'invalid':
                raise InvalidConfigurationException()
            snapshot = receipt.snapshot
            if receipt.result in {'saved', 'restarting', 'applied'} and snapshot and snapshot.managed == target:
                previous = card.get_snapshot()
                if previous is None:
                    raise ConfigurationExchangeException()
                snapshot.running = previous.running
                await self.service.record_configuration(card, snapshot, lock, context)
                view = await self.service.get_configuration(name)
                view.result = 'saved'
                if body.action != 'save':
                    if receipt.result == 'restarting' and view.confirmed_at:
                        view.result = 'restarting'
                        background.add_task(self.confirm, card, snapshot, view.confirmed_at, context)
                    elif not get_pending_parameters(snapshot):
                        view.result = 'applied'
                    else:
                        view.result = 'unknown'
            else:
                view.result = 'unknown' if receipt.result in {'unknown', 'restarting', 'saved', 'applied'} else 'failed'
            log_receipt_result(name, body.operation_id, receipt, view)
        if body.action != 'save' and view.result != 'restarting':
            await audit.publish(name, 'apply', [], context, result=view.result)
        return view

    async def confirm(
        self,
        card: MasterConfigurationProjectionSchema,
        expected: ControllerConfiguration,
        since: datetime,
        context: AuditRequestContext,
    ) -> None:
        # Runs after the HTTP response, independent of the lifetime of the tab.
        result = 'unconfirmed'
        try:
            async with asyncio.timeout(180):
                while True:
                    await asyncio.sleep(3)
                    current = await self.service.get_configuration_card(card.master_id)
                    if current.id != card.id or current.status != MasterStatus.ACCEPTED:
                        break
                    if current.configuration and current.configuration.confirmed_at > since:
                        snapshot = current.get_snapshot()
                        if snapshot and snapshot.saved == expected.saved and not get_pending_parameters(snapshot):
                            result = 'applied'
                            break
        except Exception as exc:
            logger.warning('No confirmation of configuration on %s (%s)', card.master_id, type(exc).__name__)
        await audit.publish(card.master_id, 'apply', [], context, result=result)


def get_configuration_operations(master_service: MasterServiceDependency) -> ConfigurationOperations:
    return ConfigurationOperations(master_service)


ConfigurationOperationsDependency = Annotated[ConfigurationOperations, Depends(get_configuration_operations)]
