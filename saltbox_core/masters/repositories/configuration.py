from typing import Any

from bson import encode

from saltbox_bridge_messages import ControllerConfiguration
from saltbox_core.masters.exceptions import InvalidConfigurationException
from saltbox_sdk.utilities.helpers import utc_now


def snapshot_fields(snapshot: ControllerConfiguration) -> dict[str, Any]:
    fields = {
        'salt_version': snapshot.salt_version,
        'bridge_version': snapshot.bridge_version,
        'configuration': {
            **snapshot.model_dump(exclude={'salt_version', 'bridge_version'}),
            'confirmed_at': utc_now(),
        },
    }
    # Leave space for the controller metadata and keys in the same BSON document.
    if len(encode(fields)) > 15 * 1024 * 1024:
        raise InvalidConfigurationException()
    return fields
