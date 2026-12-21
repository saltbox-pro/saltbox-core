import asyncio
from typing import Any, Literal

from redis.exceptions import RedisError

from saltbox_bridge_messages import (
    MAX_LOOP_INTERVAL,
    READ_ONLY_SALT,
    ConfigurationValues,
    ControllerConfiguration,
    MasterStatus,
)
from saltbox_core.masters.schemas.configuration import (
    ConfigurationParameterSchema,
    MasterConfigurationProjectionSchema,
    MasterConfigurationViewSchema,
)
from saltbox_sdk.db.redis.config import get_redis_now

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


def parameters(snapshot: ControllerConfiguration) -> list[ConfigurationParameterSchema]:
    result = []
    for section in SECTIONS:
        running = getattr(snapshot.running, section)
        saved = getattr(snapshot.saved, section)
        managed = getattr(snapshot.managed, section)
        for name in dict.fromkeys([*running, *saved, *managed]):
            result.append(
                ConfigurationParameterSchema(
                    section=section,
                    name=name,
                    editable=section != 'salt' or name not in READ_ONLY_SALT,
                    managed=name in managed,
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
            ConfigurationParameterSchema(
                section='salt',
                name=name,
                kind='custom',
                editable=snapshot.catalog is not None,
                managed=name in snapshot.managed.custom,
                values=custom,
                pending=custom.get('running') != custom.get('saved'),
                nullable=True,
                minimum=None,
                maximum=None,
                options=[],
            )
        )
    return result


def configuration_view(master: MasterConfigurationProjectionSchema) -> MasterConfigurationViewSchema:
    snapshot = master.get_snapshot()
    return MasterConfigurationViewSchema(
        editable=bool(master.status == MasterStatus.ACCEPTED and master.availability == 'available' and snapshot),
        catalog=snapshot.catalog if snapshot else None,
        confirmed_at=master.configuration.confirmed_at if master.configuration else None,
        error=None,
        salt_version=master.salt_version,
        bridge_version=master.bridge_version,
        parameters=parameters(snapshot) if snapshot else [],
    )
