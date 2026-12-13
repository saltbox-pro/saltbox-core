from typing import Literal

from pydantic import BaseModel

from saltbox_bridge_messages.configuration import ControllerConfiguration
from saltbox_sdk.db.mongo.schemas_base import IDMixin, PyObjectId
from saltbox_sdk.utilities.helpers import Iso8601ZDatetime

ConfigurationError = Literal['unavailable', 'invalid_response', 'read_failed', 'invalid_configuration']


class ConfigurationState(BaseModel):
    request_time_us: int
    checked_at: Iso8601ZDatetime
    confirmed_at: Iso8601ZDatetime | None = None
    error: ConfigurationError | None = None
    revision: int = 0
    snapshot: ControllerConfiguration | None = None


class MasterConfigurationProjection(IDMixin):
    configuration: ConfigurationState | None = None


class ConfigurationRevision(IDMixin):
    controller_id: PyObjectId
    revision: int
    confirmed_at: Iso8601ZDatetime
    snapshot: ControllerConfiguration
