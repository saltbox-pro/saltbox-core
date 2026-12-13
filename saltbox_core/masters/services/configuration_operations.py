from __future__ import annotations

import re
from pathlib import Path
from time import time, time_ns
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4

from fastapi import HTTPException
from pydantic import ValidationError

from saltbox_bridge_messages import MasterStatus
from saltbox_bridge_messages.configuration import ConfigurationValues, ControllerConfiguration
from saltbox_bridge_messages.configuration_command import (
    Action,
    ConfigurationCommand,
    ConfigurationReceipt,
    fingerprint,
)
from saltbox_core.masters.repositories.configuration import ConfigurationOperationRepository
from saltbox_core.masters.schemas.configuration import (
    ConfigurationUpdate,
    MasterConfigurationProjection,
    MasterConfigurationView,
    OperationRecord,
    OperationStatus,
)
from saltbox_core.masters.services.configuration import configuration_view
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.db.mongo.transaction import MongoTransaction, transact
from saltbox_sdk.exceptions import ObjectNotFoundException, ObjectUpdateException
from saltbox_sdk.utilities.helpers import utc_now

if TYPE_CHECKING:
    from saltbox_core.masters.schemas.master_schemas import MasterModel
    from saltbox_core.masters.services.master_service import MasterService

ACTIVE = ('sending', 'restarting', 'unknown')
KEYS = Path('/run/saltbox-configuration')


def controller_key(master_id: str) -> bytes | None:
    if not re.fullmatch(r'[A-Za-z0-9_][A-Za-z0-9_.-]{0,199}', master_id):
        return None
    try:
        key = (KEYS / f'{master_id}.key').read_bytes()
    except OSError:
        return None
    return key if len(key) == 32 else None


def validate_edits(
    view: MasterConfigurationView, body: ConfigurationUpdate, changes: dict[str, dict[str, Any]]
) -> None:
    rows = {(row.section, row.name): row for row in view.parameters}
    for change in body.changes:
        row = rows.get((change.section, change.name))
        if row is None or change.name in changes[change.section]:
            raise HTTPException(422, 'Unknown or duplicate parameter')
        value = change.value
        # Salt accepts fractional intervals in existing files but truncates them in Maintenance.
        if row.kind == 'integer' and value is not None and type(value) is not int:
            raise HTTPException(422, 'Expected integer')
        if isinstance(value, (int, float)) and (
            (row.minimum is not None and value < row.minimum) or (row.maximum is not None and value > row.maximum)
        ):
            raise HTTPException(422, 'Invalid parameter range')
        changes[change.section][change.name] = value


def build_changes(view: MasterConfigurationView, body: ConfigurationUpdate) -> ConfigurationValues:
    changes: dict[str, dict[str, Any]] = {'salt': {}, 'bridge': {}}
    if body.action in {'save', 'save_apply'}:
        validate_edits(view, body, changes)
    if body.action not in {'save', 'save_apply'} and body.changes:
        raise HTTPException(422, 'Unexpected changes')
    if body.action not in {'apply', 'rollback'} and not any(changes.values()):
        raise HTTPException(422, 'Empty change set')
    if body.action == 'apply' and not any(row.pending for row in view.parameters):
        raise HTTPException(409, 'No applicable configuration')
    try:
        options = ConfigurationValues.model_validate(changes)
        saved = {row.name: row.values.get('saved') for row in view.parameters if row.section == 'salt'}
        saved.update(changes['salt'])
        if ('publish_port' in options.salt or 'ret_port' in options.salt) and saved.get('publish_port') == saved.get(
            'ret_port'
        ):
            raise HTTPException(422, 'Conflicting ports')
        return options
    except ValidationError:
        raise HTTPException(422, 'Invalid configuration') from None


async def exchange(
    master_id: str, record: OperationRecord, action: Action, expected: str
) -> ConfigurationReceipt | None:
    from saltbox_core.event_bus.redis.app import get_faststream_broker
    from saltbox_core.event_bus.redis.masters_bus import send_message_and_wait_response_to_master

    key = controller_key(master_id)
    if not key:
        return None
    command = ConfigurationCommand(
        master=master_id,
        operation_id=UUID(record.operation_id),
        nonce=uuid4(),
        issued=int(time()),
        expected=expected,
        changes=record.changes,
        action=action,
    )
    command.sign(key)
    try:
        raw = await send_message_and_wait_response_to_master(
            command, 'configuration_command', broker=get_faststream_broker(), response_timeout=6
        )
        receipt = ConfigurationReceipt.model_validate(raw)
    except Exception:
        return None
    if (
        receipt.master != master_id
        or receipt.operation_id != command.operation_id
        or receipt.nonce != command.nonce
        or not receipt.verified(key)
    ):
        return None
    return receipt


def confirmed_values(record: OperationRecord, snapshot: ControllerConfiguration, applied: bool) -> bool:
    saved = snapshot.saved.model_dump()
    running = snapshot.running.model_dump()
    for section, changes in record.changes.model_dump().items():
        if any(name not in saved[section] or saved[section][name] != value for name, value in changes.items()):
            return False
    return not applied or all(
        key in running[group] and running[group][key] == value
        for group, items in saved.items()
        for key, value in items.items()
    )


class ConfigurationOperations:
    def __init__(self, service: MasterService):
        self.service = service
        self.journal = ConfigurationOperationRepository(service.repo.collection.database)

    async def submit(self, master_id: str, body: ConfigurationUpdate, actor: str) -> MasterConfigurationView:
        master = await self.service.get_accepted_by_master_id(master_id)
        if not controller_key(master_id):
            raise HTTPException(403, 'Configuration control disabled')
        current = await self.service.repo.get(master.id, projection_model=MasterConfigurationProjection)
        view = configuration_view(current)
        uid = str(body.operation_id)
        lookup = {'controller_id': master.id, 'operation_id': uid}
        if await self.journal.exists(lookup):
            existing = await self.journal.get(lookup)
            if existing.actor != actor or existing.request_hash != fingerprint(body):
                raise HTTPException(409, 'Operation already exists')
            return await self.service.get_configuration(master_id)
        state = current.configuration
        if not state or not state.snapshot or state.error or view.stale or state.revision != body.revision:
            raise HTTPException(409, 'Stale configuration')
        changes = build_changes(view, body)
        status = OperationStatus(
            operation_id=uid, actor=actor, action=body.action, requested_at=utc_now(), result='sending'
        )
        record = OperationRecord(
            _id=PyObjectId(),
            controller_id=master.id,
            revision=body.revision,
            request_hash=fingerprint(body),
            changes=changes,
            **status.model_dump(),
        )

        async def reserve(tx: MongoTransaction) -> None:
            query = {
                '_id': master.id,
                'status': MasterStatus.ACCEPTED,
                'configuration.revision': body.revision,
                'configuration.error': None,
                'configuration_operation.result': {'$nin': list(ACTIVE)},
            }
            await self.service.repo.update(query, {'configuration_operation': status.model_dump()}, session=tx.session)
            record.id = await self.journal.create(record.model_dump(exclude={'id'}), session=tx.session)

        try:
            await transact(reserve)
        except (ObjectNotFoundException, ObjectUpdateException):
            raise HTTPException(409, 'Concurrent configuration change') from None
        await self.dispatch(master, record, body.action, fingerprint(state.snapshot))
        return await self.service.get_configuration(master_id)

    async def reconcile(self, master: MasterModel) -> bool:
        current = await self.service.repo.get(master.id, projection_model=MasterConfigurationProjection)
        status = current.configuration_operation
        if not status or status.result not in ACTIVE:
            return False
        record = await self.journal.get({'controller_id': master.id, 'operation_id': status.operation_id})
        await self.dispatch(master, record, 'status', '')
        return True

    async def dispatch(self, master: MasterModel, record: OperationRecord, action: Action, expected: str) -> None:
        requested = time_ns() // 1000
        reply = await exchange(master.master_id, record, action, expected)
        snapshot = reply.snapshot if reply else None
        if snapshot:
            await self.service.record_configuration(master, requested, snapshot, None)
        result = await self.verify_result(record, reply)

        async def finish(tx: MongoTransaction) -> None:
            query = {
                '_id': master.id,
                'status': MasterStatus.ACCEPTED,
                'configuration_operation.operation_id': record.operation_id,
                'configuration_operation.result': {'$in': list(ACTIVE)},
            }
            status = OperationStatus.model_validate(record, from_attributes=True)
            status.result = result
            await self.service.repo.update(query, {'configuration_operation': status.model_dump()}, session=tx.session)
            await self.journal.update(record.id, {'result': result}, session=tx.session)

        try:
            await transact(finish)
        except ObjectNotFoundException:
            # Another status poll already recorded the terminal result.
            return

    async def verify_result(self, record: OperationRecord, reply: ConfigurationReceipt | None) -> str:
        if not reply:
            return 'unknown'
        result = reply.result
        snapshot = reply.snapshot
        if result in {'saved', 'applied'}:
            if not snapshot or not confirmed_values(record, snapshot, result == 'applied'):
                result = 'failed'
        if result == 'applied' and record.action in {'apply', 'save_apply'} and snapshot:
            original = await self.service.configuration_revision(record.controller_id, record.revision)
            expected_values = original.saved.model_dump()
            for group, items in record.changes.model_dump().items():
                expected_values[group].update(items)
            if snapshot.saved.model_dump() != expected_values:
                result = 'failed'
        if result == 'unknown' and (utc_now() - record.requested_at).total_seconds() > 65:
            result = 'failed'
        return result
