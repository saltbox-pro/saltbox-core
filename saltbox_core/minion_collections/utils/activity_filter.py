from typing import Any

from saltbox_sdk.exceptions import SaltBoxValidationException


def get_never_active_query() -> dict[str, Any]:
    return {'last_activity': None, 'grains.id': None}


def get_never_active_condition() -> dict[str, Any]:
    return {'$eq': [{'$ifNull': ['$last_activity', None]}, None]}


def get_active_query() -> dict[str, Any]:
    return {'presence_status': 'online'}


def get_not_active_condition() -> dict[str, Any]:
    return {'$ne': [{'$ifNull': ['$presence_status', 'unknown']}, 'online']}


def parse_bool_filter(field_name: str, value: Any) -> bool:
    if isinstance(value, dict) and len(value) == 1:
        lookup, lookup_value = next(iter(value.items()))

        if lookup in ('$eq', '$ne') and isinstance(lookup_value, bool):
            return lookup_value if lookup == '$eq' else not lookup_value
    elif isinstance(value, bool):
        return value

    msg = f'Field `{field_name}` supports only `$eq` and `$ne` operators with a boolean value'
    raise SaltBoxValidationException(msg)
