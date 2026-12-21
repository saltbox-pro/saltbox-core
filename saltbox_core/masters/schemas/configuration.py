from enum import StrEnum
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from saltbox_bridge_messages import ConfigurationValues, ControllerConfiguration, MasterStatus
from saltbox_bridge_messages import OptionHint as BridgeOptionHint
from saltbox_sdk.db.mongo.schemas_base import IDMixin
from saltbox_sdk.utilities.helpers import Iso8601ZDatetime

# Keep the client-facing name independent of the Bridge Messages model.
type OptionHint = BridgeOptionHint

ConfigurationError = Literal['unavailable', 'invalid_response', 'read_failed', 'invalid_configuration', 'unsupported']


class MasterConfigurationAction(StrEnum):
    CONFIGURE = 'configure'


class ConfigurationStateSchema(BaseModel):
    running: ConfigurationValues
    saved: ConfigurationValues
    managed: ConfigurationValues
    confirmed_at: Iso8601ZDatetime
    catalog: dict[str, OptionHint] | None = None


class MasterConfigurationProjectionSchema(IDMixin):
    master_id: str
    status: MasterStatus
    availability: Literal['available', 'unavailable', 'unknown'] = 'unknown'
    salt_version: str | None = None
    bridge_version: str | None = None
    configuration: ConfigurationStateSchema | None = None

    def get_snapshot(self) -> ControllerConfiguration | None:
        if not self.configuration or not self.salt_version or not self.bridge_version:
            return None
        return ControllerConfiguration(
            salt_version=self.salt_version,
            bridge_version=self.bridge_version,
            running=self.configuration.running,
            saved=self.configuration.saved,
            managed=self.configuration.managed,
            catalog=self.configuration.catalog,
        )


type ConfigurationScalar = bool | int | float | str | None


class ConfigurationParameterSchema(BaseModel):
    model_config = ConfigDict(title='ConfigurationParameter')

    section: Literal['salt', 'bridge']
    name: str
    values: dict[Literal['running', 'saved'], ConfigurationScalar]
    pending: bool
    editable: bool
    managed: bool
    kind: str
    options: list[str]
    nullable: bool
    minimum: float | None
    maximum: int | None


type ConfigurationParameter = ConfigurationParameterSchema


class MasterConfigurationViewSchema(BaseModel):
    model_config = ConfigDict(title='MasterConfigurationView')

    catalog: dict[str, OptionHint] | None = None
    editable: bool = False
    result: Literal['saved', 'restarting', 'applied', 'failed', 'unknown'] | None = None
    confirmed_at: Iso8601ZDatetime | None
    error: ConfigurationError | None
    salt_version: str | None
    bridge_version: str | None
    parameters: list[ConfigurationParameter]


type MasterConfigurationView = MasterConfigurationViewSchema


class EditSessionUpdateRequestSchema(BaseModel):
    model_config = ConfigDict(extra='forbid', title='EditSession')
    session_id: UUID


type EditSessionSchema = EditSessionUpdateRequestSchema


class ConfigurationEditorSchema(BaseModel):
    model_config = ConfigDict(extra='forbid', title='EditSession')
    session_id: UUID
    configuration: MasterConfigurationView


class ConfigurationPatchSchema(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True, title='ConfigurationPatch')
    section: Literal['salt', 'bridge']
    name: str = Field(pattern=r'^[a-z][a-z0-9_]*$', max_length=96)
    custom: bool = False
    reset: bool = False
    value: ConfigurationScalar


type ConfigurationPatch = ConfigurationPatchSchema


class ConfigurationUpdateRequestSchema(BaseModel):
    model_config = ConfigDict(extra='forbid', title='ConfigurationUpdate')
    session_id: UUID | None = None
    operation_id: UUID
    action: Literal['save', 'save_apply', 'apply']
    changes: list[ConfigurationPatch] = Field(max_length=192)
