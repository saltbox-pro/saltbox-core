import asyncio
from datetime import timedelta
from typing import Any, Literal

from redis.exceptions import RedisError

from saltbox_bridge_messages import MAX_LOOP_INTERVAL, ConfigurationValues, ControllerConfiguration, MasterStatus
from saltbox_core.masters.schemas.configuration import (
    ConfigurationChange,
    ConfigurationParameter,
    MasterConfigurationModel,
    MasterConfigurationProjection,
    MasterConfigurationView,
    OperationStatus,
)
from saltbox_sdk.db.redis.config import get_redis_now
from saltbox_sdk.utilities.helpers import utc_now

# Two missed five-minute Bridge checks.
STALE_AFTER = timedelta(minutes=10)
ACTIVE = ('sending', 'restarting', 'unknown')
CONFIRMATION_TIMEOUT = timedelta(minutes=3)
SECTIONS: tuple[Literal['salt', 'bridge'], ...] = ('salt', 'bridge')
SOURCES: tuple[Literal['running', 'saved'], ...] = ('running', 'saved')


async def missing_configuration_channel(master_id: str) -> bool:
    # Only a connected Bridge listening for ping can indicate a missing configuration handler.
    try:
        async with asyncio.timeout(1), get_redis_now() as redis:
            (_, ping), (_, configuration) = await redis.pubsub_numsub(
                f'master_{master_id}_ping', f'master_{master_id}_configuration'
            )
    except (TimeoutError, RedisError):
        return False
    return ping > 0 and configuration == 0


OPTIONS = ConfigurationValues.model_json_schema()['$defs']


def editor_fields(section: str, name: str) -> dict[str, Any]:
    field = OPTIONS['SaltOptions' if section == 'salt' else 'BridgeOptions']['properties'][name]
    types = field.get('anyOf', [field])
    rule = types[0]
    minimum = rule.get('minimum')
    maximum = min(rule.get('maximum', 2**53 - 1), 2**53 - 1) if rule['type'] == 'integer' else None
    if name == 'loop_interval':
        maximum = MAX_LOOP_INTERVAL
    if name in {
        'loop_interval',
        'maintenance_interval',
        'delator_wait_time',
        'worker_threads',
        'runner_batch_size',
        'max_count_of_gather_minions',
        'file_buffer_size',
        'max_event_size',
    }:
        minimum = 1
    return {
        'kind': rule['type'],
        'options': rule.get('enum', []),
        'nullable': any(option['type'] == 'null' for option in types),
        'minimum': minimum,
        'maximum': maximum,
    }


def effective_saved(snapshot: ControllerConfiguration, section: str, name: str) -> Any:
    saved = getattr(snapshot.saved, section)
    value = saved[name]
    # Salt inherits the general log level when no separate file level is set.
    if section == 'salt' and name == 'log_level_logfile' and value is None:
        return saved.get('log_level')
    return value


def is_applied(snapshot: ControllerConfiguration) -> bool:
    for group in SECTIONS:
        running = getattr(snapshot.running, group)
        for key, value in getattr(snapshot.saved, group).items():
            if key not in running or running[key] not in (value, effective_saved(snapshot, group, key)):
                return False
    return snapshot.saved.custom == snapshot.running.custom


def parameters(snapshot: ControllerConfiguration) -> list[ConfigurationParameter]:
    result = []
    for section in SECTIONS:
        running = getattr(snapshot.running, section)
        saved = getattr(snapshot.saved, section)
        for name in dict.fromkeys([*running, *saved]):
            result.append(
                ConfigurationParameter(
                    section=section,
                    name=name,
                    **editor_fields(section, name),
                    values={
                        **({'running': running[name]} if name in running else {}),
                        **({'saved': saved[name]} if name in saved else {}),
                    },
                    pending=name in running
                    and name in saved
                    and running[name] != effective_saved(snapshot, section, name)
                    and running[name] != saved[name],
                )
            )
    for name in sorted(snapshot.running.custom.keys() | snapshot.saved.custom.keys()):
        custom: dict[Literal['running', 'saved'], bool | int | float | str | None] = {}
        for source in SOURCES:
            entries = getattr(snapshot, source).custom
            if name in entries:
                custom[source] = entries[name]
        result.append(
            ConfigurationParameter(
                section='salt',
                name=name,
                kind='custom',
                values=custom,
                pending=custom.get('running') != custom.get('saved'),
                nullable=True,
                minimum=None,
                maximum=None,
                options=[],
            )
        )
    return result


def confirms_pending(target: ControllerConfiguration, changes: list[ConfigurationChange]) -> bool:
    # Do not attribute an independent runtime change to the author of the saved file.
    pending = {(row.section, row.name) for row in parameters(target) if row.pending or 'running' not in row.values}
    return all(change.source == 'running' and (change.section, change.name) in pending for change in changes)


def configuration_view(
    master: MasterConfigurationProjection, version: MasterConfigurationModel | None
) -> MasterConfigurationView:
    state = master.configuration
    snapshot = version.snapshot if version else None
    confirmed = state.confirmed_at if state else None
    now = utc_now()
    operation = OperationStatus.model_validate(version.latest.model_dump()) if version and version.latest else None
    waiting = bool(operation and operation.result in ACTIVE)
    error = state.error if state else None
    if waiting and operation and now - operation.requested_at >= CONFIRMATION_TIMEOUT:
        # A browser that was closed during restart must see the timeout on its first GET.
        operation = operation.model_copy(update={'result': 'unconfirmed', 'reason': 'timeout'})
        error = 'unavailable'
    stale = confirmed is None or now - confirmed >= STALE_AFTER or bool(error)
    return MasterConfigurationView(
        editable=bool(
            master.status == MasterStatus.ACCEPTED
            and snapshot
            and snapshot.write_protocol == 2
            and not stale
            and not waiting
        ),
        edit_token=snapshot.source_revision if snapshot else None,
        catalog=snapshot.catalog if snapshot else None,
        operation=operation,
        revision=state.revision if state else 0,
        checked_at=state.checked_at if state else None,
        confirmed_at=confirmed,
        error=error,
        stale=stale and confirmed is not None,
        salt_version=snapshot.salt_version if snapshot else None,
        bridge_version=snapshot.bridge_version if snapshot else None,
        parameters=parameters(snapshot) if snapshot else [],
    )


def compare_snapshots(before: ControllerConfiguration, after: ControllerConfiguration) -> list[ConfigurationChange]:
    changes = []
    for section in SECTIONS:
        version = f'{section}_version'
        if getattr(before, version) != getattr(after, version):
            changes.append(
                ConfigurationChange(
                    section=section,
                    name=version,
                    source='version',
                    values={'before': getattr(before, version), 'after': getattr(after, version)},
                )
            )
        for source in SOURCES:
            old = getattr(getattr(before, source), section)
            new = getattr(getattr(after, source), section)
            for name in dict.fromkeys([*old, *new]):
                if name in old and name in new and old[name] == new[name]:
                    continue
                changes.append(
                    ConfigurationChange(
                        section=section,
                        name=name,
                        source=source,
                        values={
                            **({'before': old[name]} if name in old else {}),
                            **({'after': new[name]} if name in new else {}),
                        },
                    )
                )
    for source in SOURCES:
        previous = getattr(before, source).custom
        current = getattr(after, source).custom
        for name in sorted(previous.keys() | current.keys()):
            if previous.get(name) != current.get(name):
                changes.append(
                    ConfigurationChange(
                        section='salt',
                        name=name,
                        source=source,
                        values={
                            **({'before': previous[name]} if name in previous else {}),
                            **({'after': current[name]} if name in current else {}),
                        },
                    )
                )
    return changes
